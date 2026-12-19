# FinanceCorp Bank: Digital Banking Lakehouse

A medallion pipeline on Databricks (Bronze -> Silver -> Gold) for a bank's customers, accounts, transactions,
loans and branches. Gold is a **star schema** with KPI marts for dashboards.

- **Bronze**: Auto Loader lands the 5 raw files in Delta tables and quarantines unparseable rows.
- **Silver**: streaming `foreachBatch` + Delta `MERGE`: dedup, null rules, PII hashing, referential flags.
- **Gold**: dimensions, facts and marts (`customer_360`, monthly KPIs, branch and loan analytics).
- Deployed as a **Databricks Asset Bundle**: notebooks, a tested Python package and job definitions as code.

## Architecture

```mermaid
flowchart LR
    RAW[(Volume raw: csv / json / jsonl)] -->|Auto Loader| B[Bronze tables + quarantine]
    B -->|readStream + foreachBatch MERGE| S[Silver tables]
    S --> D[Gold dimensions]
    D --> F[Gold facts]
    F --> M[Gold marts]
    M --> Q{Quality checks}
    Q --> DASH[Dashboards / Genie]
```

### Gold star schema

```mermaid
erDiagram
    dim_date     ||--o{ fact_transaction : date_key
    dim_customer ||--o{ fact_transaction : customer_sk
    dim_branch   ||--o{ fact_transaction : branch_sk
    dim_account  ||--o{ fact_transaction : "from / to account_sk"
    dim_customer ||--o{ fact_loan : customer_sk
    dim_account  ||--o{ fact_loan : account_sk
    dim_branch   ||--o{ fact_loan : branch_sk
    dim_date     ||--o{ fact_loan : disbursement_date_key
    dim_customer ||--o{ fact_account_balance : customer_sk
    dim_account  ||--o{ fact_account_balance : account_sk
    dim_branch   ||--o{ fact_account_balance : branch_sk
```

A fact whose customer, account or branch cannot be found points to key **-1** (the *Unknown* row of that dimension),
so no record disappears from a join. All tables and columns are described in [docs/data_dictionary.md](docs/data_dictionary.md).

## Repository layout

```
databricks.yml              bundle: variables (catalog, alert e-mail, schedule) and targets (dev, prod)
resources/jobs/             job definitions as code
  setup.yml                   one-time: catalog, schemas, volumes
  pipeline.yml                daily: bronze x5 -> silver x5 -> gold x3 -> quality checks
  maintenance.yml             weekly: OPTIMIZE + ZORDER + VACUUM
configs/                    behaviour that is data, not code
  sources.yml                 Auto Loader format/options per source, Silver keys and references
  quality.yml                 data quality rules and limits
  maintenance.yml             tables, ZORDER columns, VACUUM retention
src/lakehouse/              the Python package (all logic lives here)
  config.py                   table names, paths, YAML loading
  bronze/ silver/ gold/       one module per layer (silver: one per entity + runner + helpers)
  quality/ maintenance.py     checks and Delta maintenance
notebooks/                  thin entry points: read parameters, call the package
tests/                      pytest (local Spark): helpers, Silver rules, Gold model and marts
docs/                       data dictionary, troubleshooting
.github/workflows/ci.yml    tests on every push, bundle validation on pull requests
```

Notebooks hold narrative and parameters only; logic is in `src/` so it can be unit-tested and reused.

## Pipeline (job `lakehouse_pipeline`)

| Stage | Tasks | Notes |
|---|---|---|
| Bronze | `bronze_customers`, `_accounts`, `_transactions`, `_loans`, `_branches` | one notebook, `source` parameter |
| Silver | `silver_customers`, `_branches` -> `silver_accounts` -> `silver_transactions`, `silver_loans` | order matters: orphan flags look up the parent table |
| Gold | `gold_dimensions` -> `gold_facts` -> `gold_marts` | facts look up the dimensions' keys |
| Quality | `quality_checks` | fails the job (and sends the e-mail) when a rule in `configs/quality.yml` is broken |

## Getting started

Requirements: a Databricks workspace (Free Edition works), the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html), Python 3.10+ for local tests.

```bash
databricks auth login --host https://<your-workspace>        # once
databricks bundle validate
databricks bundle deploy -t dev                              # uploads files, creates the jobs
databricks bundle run setup_job -t dev                       # creates catalog, schemas, volumes
#   then upload the 5 data files to the raw volume (see notebooks/00_setup_unity_catalog.py)
databricks bundle run lakehouse_pipeline -t dev
```

Before the first deploy set **your e-mail** in `databricks.yml` (`alert_email`) or pass `--var alert_email=you@example.com`.

| Variable | dev | stage | prod | Meaning |
|---|---|---|---|---|
| `catalog` | `practice_project` | `practice_project_stage` | `practice_project_prod` | Unity Catalog catalog for every layer |
| `schedule_status` | `PAUSED` (dev mode pauses schedules anyway) | `PAUSED` | `UNPAUSED` | switches the daily and weekly schedules on or off |
| `alert_email` | placeholder (all targets) | | | receives job-failure e-mails |

You can also skip the CLI: import the repository into the workspace (Git folder) and run the notebooks by hand in this order:
`00_setup_unity_catalog` -> `bronze/ingest_source` (once per source) -> `silver/transform_entity` (customers, branches, accounts, transactions, loans) -> `gold/build_dimensions` -> `gold/build_facts` -> `gold/build_marts` -> `quality/run_quality_checks`.

## Environments and workflow (VS Code -> dev -> stage -> prod)

The code lives in this repository and is edited in VS Code. Databricks is where it is **tested and run**, never where it is edited.

**Free Edition has one workspace and one metastore per account**, so dev, stage and prod cannot be separate workspaces.
They are separate **catalogs** in the same workspace instead. Each target also deploys its own copy of the files and jobs,
and job names carry a prefix (`[dev <you>]`, `[stage]`, `[prod]`).

| Environment | Target | Catalog | Purpose |
|---|---|---|---|
| dev | `-t dev` | `practice_project` | your experiments; schedules paused |
| stage | `-t stage` | `practice_project_stage` | full run by hand before a release |
| prod | `-t prod` | `practice_project_prod` | the version that runs on schedule |

Per-environment setup (once each; the data files must be uploaded into **each** environment's raw volume):

```bash
databricks bundle deploy -t stage && databricks bundle run setup_job -t stage
databricks bundle deploy -t prod  && databricks bundle run setup_job -t prod
```

Daily loop:

1. **Edit in VS Code**, run `pytest -q` (local Spark, no Databricks needed).
2. `databricks bundle deploy -t dev`, then `databricks bundle run lakehouse_pipeline -t dev`. Fix and repeat.
3. Commit on a branch and open a pull request; CI runs the tests.
4. After the merge: `databricks bundle deploy -t stage` and run the pipeline there. Check the quality task and the dashboards.
5. If stage is green: `databricks bundle deploy -t prod`. Prod runs on its schedule.

VS Code setup: install the Databricks extension (recommended automatically from `.vscode/extensions.json`) and the Databricks CLI,
then `databricks auth login --host https://<your-workspace>`. The extension can deploy and run bundle targets from its panel;
the commands above do the same from the terminal.

Things to know on Free Edition:
- Compute quota and the limit of **5 concurrent job tasks are shared by all environments**. Do not run two pipelines at the same time.
- Prod does not use `mode: production`, because that mode expects a service principal (`run_as`) and Free Edition has none.
- Deployment from CI is not set up: the CI workflow runs tests (and validates the bundle if you add repository secrets).
  Deploying stays a manual CLI step.
- If creating more catalogs is ever refused, keep one catalog and separate the environments by schema instead (this needs
  a small change in `config.py`, where the schema names are defined).

## Local development

```bash
pip install -r requirements-dev.txt     # needs Java 17 for local Spark
pytest -q
```

Tests run Silver rules and the whole Gold build on a tiny dataset in local Spark. Auto Loader and Delta `MERGE`
need Databricks, so those two pieces are the only code the tests do not execute.

## Design decisions

- **Config-driven**: adding a source means a block in `configs/sources.yml` plus a Silver module with a `transform` function.
- **Flag, don't drop**: orphaned references and invalid balances get a boolean flag; rows are never silently removed.
- **MERGE, not overwrite**, in Silver, so reruns update rows in place. Gold is rebuilt completely on every run (small data, always consistent).
- **Free Edition**: serverless compute, `availableNow` triggers (no continuous streaming), at most 5 concurrent job tasks per account, one workspace (environments are separated by catalog).
- **Checkpoint and schema locations** follow the original naming (`_checkpoints/<source>/<source>_batch`, `streaming_silver_<entity>_batch`), so an existing environment continues where it stopped.

## Known limitations

These are properties of the data and the current rules, not hidden bugs; each is a good next improvement.

- **Duplicates with different IDs are not removed.** In the sample data about 500 transactions and 300 customers repeat every field except the ID. Silver only deduplicates on the ID, so Gold totals include them.
- **No history (SCD Type 2).** Dimensions hold only the latest values; a changed customer attribute overwrites the old one.
- **Late data**: the Silver MERGE does not compare timestamps, so an older record that arrives later overwrites a newer one.
- **Orphan flags are set at load time.** If a parent arrives later, rows already flagged keep the flag until they are loaded again.
- **PII**: only email, phone, PAN and Aadhaar are hashed (plain SHA-256, no secret salt). Names, date of birth, pincode and IP address stay in clear text in Silver; Gold excludes them.
- **Closed and Pre-Closed loans still show an outstanding amount** in the source; `loan_portfolio` sums it as is.
- Segment limits (wealth, 90-day activity) and quality thresholds are example values, not business-approved rules.
- Not covered: dashboards, Genie space, alerts on KPIs, row-level security.
