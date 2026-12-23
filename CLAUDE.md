# Project rules

FinanceCorp Bank lakehouse: a practice project on Databricks Free Edition.
Raw files become Bronze, Silver and Gold tables. See `README.md` for the full picture.

## Style

- Write short, simple code comments in plain English.
- Explain changes in simple words. The owner is learning data engineering.

## Where things go

- `src/lakehouse/`: all logic, one folder per layer.
- `notebooks/`: read the parameters and call one function. No logic here.
- `configs/`: settings such as sources, quality rules and maintenance.
- `resources/jobs/`: job tasks, order and schedules.
- `tests/`: pytest tests that use local Spark.

## Commands

```bash
pip install -r requirements-dev.txt   # needs Java 17
pytest -q                             # run all tests
databricks bundle validate            # check the job setup
databricks bundle deploy -t dev       # deploy to dev
```

- Run `pytest -q` before every commit that changes code or config.
- Tests do not cover Auto Loader or `MERGE`. Check those in Databricks dev.
- Ask before you deploy or run anything in `stage` or `prod`.

## Table names

Use the functions in `src/lakehouse/config.py`. Do not type full table names by hand in Python code.

| Layer | Name |
|---|---|
| Bronze | `<catalog>.bronze.bronze_<source>` |
| Bad rows | `<catalog>.bronze.<source>_quarantine` |
| Silver | `<catalog>.silver.streaming_silver_<entity>` |
| Gold | `<catalog>.gold.<name>`, such as `dim_customer`, `fact_loan` or `customer_360` |

Never hardcode the catalog in `src/`. It is passed in as `catalog`.

## Data rules

- **Bronze**: keep data close to the raw file. Do not clean it here.
- **Silver**: flag rows with bad references or balances. Do not drop them.
- **Silver**: write with `upsert_to_delta` (MERGE), so reruns are safe.
- **Gold**: write with `write_gold_table`. It rebuilds the whole table.
- **Gold**: a fact with no matching customer, account or branch gets key `-1` (Unknown).
- **Private data**: hash email, phone, PAN and Aadhaar in Silver. Keep customer names and contact details out of Gold.
- **Run order**: customers and branches, then accounts, then transactions and loans, then Gold.

## Free Edition limits

- Use the `availableNow` trigger. Long-running streams do not work.
- At most 5 job tasks can run at once. Do not run two pipelines together.
- Do not rename or delete checkpoint folders unless asked. They remember which data is already loaded.

## Adding a new source

1. Add it to both `bronze` and `silver` in `configs/sources.yml`.
2. Create `src/lakehouse/silver/<entity>.py` with a `transform` function.
3. Add it to `TRANSFORMS` in `src/lakehouse/silver/runner.py`.
4. Add its folder name to `sources` in `notebooks/00_setup_unity_catalog.py`.
5. Add its Bronze and Silver tasks to `resources/jobs/pipeline.yml`.
6. Add rules to `configs/quality.yml` and tests to `tests/test_silver.py`.

When you add or change a table, update `docs/data_dictionary.md` too.

## Git

- Work on a branch and open a pull request. Do not push to `main`.
- Never commit passwords, tokens or real customer data.
