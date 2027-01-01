# Running BeeTek

## Existing lab

If the two stages and the Airflow connection already work, skip provisioning. To use the packaged version, back up the existing DAG outside the watched folder and replace the single file with the same name. Avoid two copies with the same DAG ID. You can publish this repository without changing the running lab.

## Starting from scratch

The original lab used Docker Compose, Airflow 3.4.1, the Snowflake provider 6.22.0 and a Snowflake warehouse named COMPUTE_WH. This repository assumes an existing Airflow installation and warehouse. Cloud services may incur charges.

### 1. Upload the sample data

| Local file | Location relative to bucket root | Stage |
| --- | --- | --- |
| data/shifts.csv | Test/shifts.csv | LANDING |
| data/rates.csv | rates/rates.csv | GCS_RATES |

Keep both buckets private. File paths and capitalization matter. The SQL template uses the Snowflake gcs:// scheme for Google Cloud Storage.

### 2. Connect Snowflake to storage

Use an authorized provisioning role. Copy [the template](../sql/storage_integrations.sql.template) to an ignored file named setup.local.sql and replace the three placeholders. Do not run placeholders directly. Use a fresh lab environment or review existing object definitions first. IF NOT EXISTS leaves existing configuration unchanged.

1. Create the database, schema and integrations from the template. Run both DESC statements locally.
2. For S3, allow the AWS role to list the source prefix, read the sample objects and get the bucket location. Set the trust relationship using the Snowflake IAM identity and external ID from the S3 integration. See [Snowflake S3 setup](https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration).
3. For GCS, grant the service account returned by the integration read access on the dedicated bucket. The lab used storage.buckets.get, storage.objects.get and storage.objects.list. See [Snowflake GCS setup](https://docs.snowflake.com/en/user-guide/data-load-gcs-config).
4. Create the two stages and run LIST on each. Verify that each stage sees its intended CSV. An empty result often means the file was uploaded to the bucket root instead of the expected folder.
5. Run [create_tables.sql](../sql/create_tables.sql) followed by [access_control.sql](../sql/access_control.sql). The warehouse must already exist. Keep the integrations accessible to the stage owner.

### 3. Configure Airflow

Use a dedicated Snowflake service user assigned BEETEK_ETL_ROLE. Have the administrator apply an approved network policy to the service user allowing the worker's outbound IP. The lab used a role-restricted [programmatic access token](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens). Store the secret in the Airflow connection or an approved secrets backend. Rotate it before expiry. If the worker's outbound IP changes, review the service user's network policy.

In Airflow, create a Snowflake connection with the following values. These settings reflect the working lab's token-as-password configuration.

| Field | Value |
| --- | --- |
| Connection ID | aby_cost_sf |
| Account | Your Snowflake organization-account identifier |
| Login | The service user's LOGIN_NAME |
| Password | The service user's token secret, entered privately |
| Authenticator | snowflake |
| Role | BEETEK_ETL_ROLE |
| Warehouse | COMPUTE_WH |
| Database | ABY_S3_LAB |
| Schema | PUBLIC |

### 4. Execute and reconcile

Copy [beetek_etl.py](../dags/beetek_etl.py) into the mounted Airflow dags directory. Enable and trigger beetek_etl in Airflow. Run the DAG in Airflow rather than executing the file with a local Python interpreter. Confirm all four tasks succeed.

Run [data_validation.sql](../sql/data_validation.sql) against the sample table. Expect 5 rows, 5 distinct IDs, 40 hours and CAD 1,710. The two exception queries should be empty. Trigger the same batch again and compare the totals and initial load timestamps to test repeatability. The final query groups total costs by hospital.

If authentication succeeds but a task fails, check that the service user's role can use the warehouse and read both external stages. Check the exact file names and that each header is skipped once.
