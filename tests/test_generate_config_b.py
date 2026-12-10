from tests.test_base import BaseUnitTest
from tests.test_base import Context
from dmt_bucket import GenerateConfig


class TestGenerateConfigB(BaseUnitTest):

    def test_generate_config(self):
        c = Context()
        config = GenerateConfig(c)
        self.assertIsInstance(config, dict)
        props = config['resources'][0]['properties']
        self.assertNotIn('predefinedAcl', props)
        self.assertTrue(props['iamConfiguration']['uniformBucketLevelAccess']['enabled'])
        self.assertEqual(props['iamConfiguration']['publicAccessPrevention'], 'enforced')
