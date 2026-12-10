from dm_helper import GaFlattenerDeploymentConfiguration
def GenerateConfig(ctx):

    config = GaFlattenerDeploymentConfiguration(ctx.env)

    resources = {
      'resources': [{
          'name': config.get_bucket_name(),
          'type': 'gcp-types/storage-v1:buckets',
          'properties': {
                'projection': 'full',
                'location': 'US',
                'storageClass': 'STANDARD',
                'iamConfiguration': {
                    'uniformBucketLevelAccess': {
                        'enabled': True
                    },
                    'publicAccessPrevention': 'enforced'
                }
          }
          }]
      }
    return resources