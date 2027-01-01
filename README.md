# BeeTek | Healthcare staffing costs

How much did each hospital spend on staffing? BeeTek combines shift records from Amazon S3 with hourly rates from Google Cloud Storage. An Apache Airflow workflow calculates the cost of each shift in Python and writes the result to Snowflake.

**Sample result** · 5 shifts · 4 hospitals · 40 hours · **CAD 1,710.00**

![Two cloud sources feed Snowflake stages, Airflow Python tasks and a Snowflake merge](docs/architecture.png)

## What the data tells us

North had the highest total cost. Its two shifts added up to 14 hours at CAD 40 per hour. South had the most expensive single shift at CAD 540.

| Hospital | Shifts | Hours | Rate (CAD/h) | Cost (CAD) |
| --- | ---: | ---: | ---: | ---: |
| North | 2 | 14 | 40 | 560 |
| South | 1 | 12 | 45 | 540 |
| West | 1 | 8 | 50 | 400 |
| East | 1 | 6 | 35 | 210 |
| **Total** | **5** | **40** | | **1,710** |

## How the workflow runs

The [Airflow DAG](dags/beetek_etl.py) has four tasks and runs on demand.

1. **Extract shifts.** Read shift ID, hospital and hours from [shifts.csv](data/shifts.csv) through the LANDING external stage.
2. **Extract rates.** In parallel, read hospital and hourly rate from [rates.csv](data/rates.csv) through GCS_RATES. Snowflake queries both files in place.
3. **Transform.** Airflow passes the two small results through XCom. Python looks up each hospital in a rate dictionary, checks the inputs and multiplies hours by the rate.
4. **Load.** A parameterized MERGE inserts new shift IDs and updates existing ones in ABY_S3_LAB.PUBLIC.SHIFT_COSTS. LOADED_AT records the initial insert time.

## Run the sample locally

From the repository root, use Python 3.10 or newer. No cloud credentials or additional packages are needed for the tests.

```bash
python -m unittest discover -s tests -v
```

The [eight tests](tests/test_pipeline.py) execute the task functions with local CSVs and simulated Airflow and Snowflake calls. They check calculated costs, a rate change, invalid inputs and the parameters prepared for loading. They do not execute SQL or test cloud authentication.

## Run the cloud pipeline

Follow the [setup guide](docs/setup.md) to configure the stages, role, connection and DAG. Use the [validation queries](sql/data_validation.sql) to verify the load and compare a second run.

### Airflow during development

This run shows both extracts and the transformation succeeding before the fourth task was added.

![Airflow showing the three tasks in the extraction and transformation milestone](screenshots/airflow-transform.webp)

### Snowflake results from the lab

![Five loaded shifts with computed costs and load timestamps](screenshots/shift-costs.webp)

![Reconciliation query returning 5 rows, 5 distinct IDs, 40 hours and 1710 CAD](screenshots/reconciliation.webp)

These captures document the original lab run. The packaged DAG preserves its four tasks and adds input checks for missing rates and nonpositive values.

## Design limits

- All records are synthetic. The example assumes whole hours, whole CAD rates, exact hospital names and a single current rate per hospital. A changed rate recalculates earlier shifts on rerun. Historical billing would need effective dates and decimal arithmetic.
- Duplicate shift IDs in the input fail before loading. The DAG limits concurrent runs to one. It assumes a clean destination with one writer and does not delete shifts missing from later files.
- XCom and the single SQL VALUES batch fit this small exercise. For larger volumes, write partitioned output to object storage, pass paths between tasks and bulk load before merging.
