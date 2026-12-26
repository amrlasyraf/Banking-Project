# Conventions

One naming rule for each kind of column, used in every layer.

## Column names

| Pattern | Meaning | Example |
|---|---|---|
| `*_id` | Business identifier from the source | `customer_id`, `transaction_id` |
| `*_key` | Key built by the pipeline for joins in gold | `customer_key`, `date_key` |
| `*_dt` | Business timestamp from the source | `transaction_dt`, `created_dt`, `modified_dt` |
| `*_ts` | Timestamp set by the pipeline | `ingestion_ts`, `loaded_ts`, `updated_ts` |
| `*_date` | Calendar date in Malaysia time | `transaction_date`, `rate_date` |
| `*_myr` | Amount in Malaysian ringgit | `amount_myr`, `settled_net_myr` |
| `*_count` | Number of rows or items | `transaction_count` |
| `is_*`, `has_*` | True or false | `is_current`, `has_provisional_fx` |
| `dq_status`, `dq_issues` | Data-quality result and its check codes | `flagged`, `A12_created_before_transaction` |

## Which timestamp to use

| Column | Meaning | Used for |
|---|---|---|
| `transaction_dt` | When the transaction happened | Reporting day, FX date and date key |
| `created_dt` | When the source wrote the row | Extract windows, and choosing the latest status |
| `modified_dt` | When a customer or account last changed | Extract windows and SCD Type 2 versions |
| `ingestion_ts` | When the pipeline read the row | Tie-break when `created_dt` is equal |
| `updated_ts` | When dbt last changed the row | Finding rows to publish |

## Tables

| Layer | Naming | Example |
|---|---|---|
| Bronze | Source table name | `transactions` |
| Silver | `silver_<subject>` | `silver_transactions` |
| Gold dimension | `dim_<subject>` | `dim_customer` |
| Gold fact | `fact_<subject>` | `fact_transaction` |
| Gold mart | `mart_<subject>` | `mart_customer_daily_totals` |

Every model states its grain in its header comment and in its YAML description.

Gold tables that analysts query directly have an enforced dbt contract: every column is listed with its data type. Money is always `decimal(18, 2)`, and FX rates are `decimal(18, 8)`.

## Time

Everything is in Malaysia time (`Asia/Kuala_Lumpur`): the source, schedules, batch IDs and reporting dates. Timestamps are stored with their time zone. Airflow's internal records remain in UTC.

## Batches

Batch IDs are built from the extract window, so a retry of the same window reuses the same ID.

| Kind | Format |
|---|---|
| Scheduled core banking | `core_<start>_<end>` |
| Manual reload | `manual_core_<start>_<end>` |
| Exchange rates | `fx_<start>_<end>` |

Times use the format `YYYYMMDDTHHMMSS`.

A batch moves through `started`, `extracted`, and then `loaded` or `failed`. dbt reads only `loaded` batches.

## Data-quality codes

Every check has a code, which appears in `dq_issues`, in test names and in error messages.

| Prefix | Area |
|---|---|
| `A` | Transactions |
| `B` | Customers and accounts |
| `C` | Exchange rates |
| `D` | Batch and pipeline |
| `E` | Gold and publishing |

Severity is **warning** (dbt `warn`) or **critical** (dbt `error`). The full list is in the README.

## Code

- Python is linted with ruff, using the rules in [ruff.toml](../ruff.toml).
- Python tasks run in their own environment, `/opt/pipeline-venv`, so their libraries never clash with Airflow's.
- SQL keywords are lowercase in dbt models, and each model is built from named steps with `with`.
- Business rules and thresholds are dbt variables, not values written into SQL.
- Secrets come from the environment and are never committed.

## Commits

Commit messages follow `type(scope): summary`, for example `feat(dbt): add gold star schema`. Each commit covers one logical step.
