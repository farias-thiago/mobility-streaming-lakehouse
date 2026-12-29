-- Init file when MOBILITY_CATALOG=aws: the same Iceberg tables on Amazon S3 with the Glue catalog (terraform/).
-- The job SQL does not change: the Glue databases are named bronze, silver, gold and ops, like the local ones.
-- Credentials: the containers' AWS_* variables hold the runner user's key (docker/compose.aws.yaml). Checkpoints
-- stay on the local SeaweedFS, which Flink's own S3 filesystem reaches with its own keys.
CREATE CATALOG lake WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.aws.glue.GlueCatalog',
  'warehouse' = 's3://{{MOBILITY_AWS_BUCKET}}/warehouse',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  'client.region' = 'us-east-1'
);
SET 'execution.runtime-mode' = 'streaming';
