import base64
import importlib
import json
import sys
import types
import unittest
from unittest import mock

from tests.test_base import BaseUnitTest, Context


def _import_with_mocked_gcp(module_name):
    if module_name in sys.modules:
        return sys.modules[module_name]
    try:
        return importlib.import_module(module_name)
    except ImportError:
        google_pkg = sys.modules.get('google') or types.ModuleType('google')
        cloud_pkg = sys.modules.get('google.cloud') or types.ModuleType('google.cloud')
        bigquery_mod = types.ModuleType('google.cloud.bigquery')
        bigquery_mod.Client = mock.MagicMock()
        bigquery_mod.Table = mock.MagicMock()
        bigquery_mod.QueryJobConfig = mock.MagicMock()
        bigquery_mod.WriteDisposition = mock.MagicMock(WRITE_TRUNCATE='WRITE_TRUNCATE')
        storage_mod = types.ModuleType('google.cloud.storage')
        storage_mod.Client = mock.MagicMock()
        cloud_pkg.bigquery = bigquery_mod
        cloud_pkg.storage = storage_mod
        google_pkg.cloud = cloud_pkg
        with mock.patch.dict(
            sys.modules,
            {
                'google': google_pkg,
                'google.cloud': cloud_pkg,
                'google.cloud.bigquery': bigquery_mod,
                'google.cloud.storage': storage_mod,
            },
        ):
            return importlib.import_module(module_name)


def _make_pubsub_event(project_id, dataset_id, table_id):
    payload = {
        'protoPayload': {
            'serviceData': {
                'jobCompletedEvent': {
                    'job': {
                        'jobConfiguration': {
                            'load': {
                                'destinationTable': {
                                    'projectId': project_id,
                                    'datasetId': dataset_id,
                                    'tableId': table_id,
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    return {
        '@type': 'type.googleapis.com/google.pubsub.v1.PubsubMessage',
        'data': base64.b64encode(json.dumps(payload).encode('utf-8')),
    }


class TestSecurityRemediation(BaseUnitTest):

    def setUp(self):
        super().setUp()
        self.cf_main = _import_with_mocked_gcp('cf.main')
        self.cfg_main = _import_with_mocked_gcp('cfconfigbuilder.main')
        self.cfgps_main = _import_with_mocked_gcp('cfconfigbuilderps.main')

    def test_valid_identifiers_accepted(self):
        valid_projects = [
            'YOUR_GCP_PROJECT_ID',
            'my-gcp-project-123',
            'example.com:my-project-123',
        ]
        valid_tables = [
            'ga_sessions',
            'ga_sessions_intraday',
            'ga_sessions_intra',
            'ga_sessions_realtime',
        ]
        for project in valid_projects:
            for table in valid_tables:
                storage_obj = self.cf_main.GaExportedNestedDataStorage(
                    gcp_project=project,
                    dataset='123456789',
                    table_name=table,
                    date_shard='20210719',
                )
                expected_ref = f'`{project}.123456789.{table}_20210719`'
                self.assertIn(expected_ref, storage_obj.get_session_query())
                self.assertIn(expected_ref, storage_obj.get_hit_query())
                self.assertIn(expected_ref, storage_obj.get_hit_product_query())
                self.assertIn(expected_ref, storage_obj.get_hit_promotion_query())
                self.assertIn(expected_ref, storage_obj.get_hit_experiment_query())

    def test_sql_injection_rejected_in_storage_init(self):
        bad_projects = [
            'proj`; DROP TABLE x; --',
            'proj.other',
            'proj..name:abc',
            'proj\n',
            '',
            None,
        ]
        for bad_project in bad_projects:
            with self.assertRaises(ValueError):
                self.cf_main.GaExportedNestedDataStorage(
                    gcp_project=bad_project,
                    dataset='123456789',
                    table_name='ga_sessions',
                    date_shard='20210719',
                )

        bad_datasets = [
            'ds`; SELECT 1; --',
            'ds-with-dash',
            'ds.dotted',
            '123456789\n',
            '',
            None,
        ]
        for bad_dataset in bad_datasets:
            with self.assertRaises(ValueError):
                self.cf_main.GaExportedNestedDataStorage(
                    gcp_project='my-project-123',
                    dataset=bad_dataset,
                    table_name='ga_sessions',
                    date_shard='20210719',
                )

        bad_tables = [
            'ga_sessions` UNION SELECT 1 --',
            'ga_other_table',
            'sessions',
            'ga_sessions\n',
            '',
            None,
        ]
        for bad_table in bad_tables:
            with self.assertRaises(ValueError):
                self.cf_main.GaExportedNestedDataStorage(
                    gcp_project='my-project-123',
                    dataset='123456789',
                    table_name=bad_table,
                    date_shard='20210719',
                )

        bad_shards = [
            '20210719` UNION SELECT 1 --',
            '19990101',
            '2021071',
            '20210719\n',
            '',
            None,
        ]
        for bad_shard in bad_shards:
            with self.assertRaises(ValueError):
                self.cf_main.GaExportedNestedDataStorage(
                    gcp_project='my-project-123',
                    dataset='123456789',
                    table_name='ga_sessions',
                    date_shard=bad_shard,
                )

    def test_post_init_mutation_rejected_before_query(self):
        storage_obj = self.cf_main.GaExportedNestedDataStorage(
            gcp_project='my-project-123',
            dataset='123456789',
            table_name='ga_sessions',
            date_shard='20210719',
        )
        storage_obj.dataset = '123456789` UNION SELECT 1 --'
        with self.assertRaises(ValueError):
            storage_obj.get_session_query()

    def test_run_query_job_rejects_invalid_table_type(self):
        storage_obj = self.cf_main.GaExportedNestedDataStorage(
            gcp_project='my-project-123',
            dataset='123456789',
            table_name='ga_sessions',
            date_shard='20210719',
        )
        with self.assertRaises(ValueError):
            storage_obj.run_query_job(query='SELECT 1', table_type='ga_flat_evil; DROP TABLE x')

    def test_input_validator_uses_in_memory_download_and_validates(self):
        mock_blob = mock.MagicMock()
        mock_blob.download_as_text.return_value = json.dumps({'123456789': ['sessions']})
        mock_bucket = mock.MagicMock()
        mock_bucket.blob.return_value = mock_blob
        mock_client = mock.MagicMock()
        mock_client.bucket.return_value = mock_bucket

        c = Context()
        event = _make_pubsub_event(c.env['project'], '123456789', 'ga_sessions_20210719')
        with mock.patch.object(self.cf_main.storage, 'Client', return_value=mock_client):
            iv = self.cf_main.InputValidator(event)

        self.assertEqual(iv.gcp_project, c.env['project'])
        self.assertEqual(iv.dataset, '123456789')
        self.assertEqual(iv.table_name, 'ga_sessions')
        self.assertEqual(iv.table_date_shard, '20210719')
        self.assertTrue(iv.valid_dataset())
        mock_blob.download_as_text.assert_called_once_with()
        mock_blob.download_to_filename.assert_not_called()

    def test_input_validator_rejects_malicious_pubsub_payloads(self):
        bad_events = [
            _make_pubsub_event('proj`; SELECT 1--', '123456789', 'ga_sessions_20210719'),
            _make_pubsub_event('my-project-123', '123456789; DROP TABLE x', 'ga_sessions_20210719'),
            _make_pubsub_event('my-project-123', '123456789', 'ga_sessions` UNION SELECT 1--_20210719'),
            _make_pubsub_event('my-project-123', '123456789', 'ga_arbitrary_20210719'),
        ]
        for event in bad_events:
            with self.assertRaises(ValueError):
                self.cf_main.InputValidator(event)

    def test_config_builders_use_in_memory_upload(self):
        for mod in (self.cfg_main, self.cfgps_main):
            mock_blob = mock.MagicMock()
            mock_bucket = mock.MagicMock()
            mock_bucket.blob.return_value = mock_blob
            mock_client = mock.MagicMock()
            mock_client.bucket.return_value = mock_bucket

            store = mod.FlattenerDatasetConfigStorage()
            payload = {'123456789': ['sessions', 'hits']}
            with mock.patch.object(mod.storage, 'Client', return_value=mock_client):
                store.upload_config(payload)

            mock_blob.upload_from_string.assert_called_once_with(
                json.dumps(payload), content_type='application/json'
            )
            mock_blob.upload_from_filename.assert_not_called()


if __name__ == '__main__':
    unittest.main()
