# Banking Lakehouse

An end-to-end data engineering portfolio project for analysing customer transactions across accounts and reporting daily totals in Malaysian ringgit (MYR).

A Python producer simulates customers, accounts and transaction events in PostgreSQL. Airflow loads those records and public **Bank Negara Malaysia (BNM)** exchange rates into Bronze as Parquet. dbt and DuckDB build and test the Silver models and Gold star schema, then Airflow publishes them as Iceberg tables on SeaweedFS. The Gold mart provides one row per customer per day.

Run the demo with **Docker Compose** or try the **Helm deployment on minikube**. Both use local services and fetch exchange rates from BNM without an API key.

**Contents** · [Quick start](#quick-start) · [Architecture](#architecture) · [Data model and ERD](#data-model-and-erd) · [Data quality](#data-quality) · [Orchestration](#orchestration-and-operations) · [Kubernetes](#kubernetes-deployment) · [Tests](#tests) · [Design notes](#design-notes) · [100x volume](#how-the-design-changes-at-100x-volume)

Further reading: [docs/runbook.md](docs/runbook.md) (operating and troubleshooting), [docs/conventions.md](docs/conventions.md) (naming rules), [docs/example_queries.sql](docs/example_queries.sql) (analyst queries).

---

## Quick start

Use Docker with Compose v2 and an internet connection for the image build and BNM exchange rates. Run the commands from the repository root in Bash on Linux, macOS, or WSL. With Git Bash on Windows, first run `export MSYS_NO_PATHCONV=1` to preserve container paths such as `/opt/pipeline-venv`.

### 1. Start the platform

```bash
docker compose up -d --build
docker compose ps    # wait until the long-running services are healthy or running

# The prefix for the commands in steps 2 and 3
RUN="docker compose exec airflow-scheduler"
```

`platform-init` and `airflow-init` exit once setup is done. Compose uses local demo settings by default. Copy `.env.example` to `.env` to override them. To use minikube, follow the [Kubernetes deployment](#kubernetes-deployment), then return to step 2.

If a host port is already in use, set its port variable in `.env` before starting the stack. For example, set `SOURCE_DB_HOST_PORT=15434` if port 5434 is occupied.

| Service | Address | Login |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| dbt docs (catalog and lineage) | http://localhost:8081 | none |

### 2. Run the pipeline

DAGs start paused, so you operate the pipeline yourself. **Load FX rates first**, because every transaction needs a rate to get an MYR amount. A trigger only queues a run: check that it reached `success` in the Airflow UI (DAG runs) before the next step. The `unpause` command may still print `is_paused=True`; the UI shows the real state. The dbt docs page fills in after the first `transform_dbt` run.

In the Airflow UI, or with these commands:

```bash
# 1. Load BNM exchange rates, and wait for the run to succeed
$RUN airflow dags unpause ingest_bnm_fx
$RUN airflow dags trigger ingest_bnm_fx

# 2. Load core banking data, and wait for the run to succeed
$RUN airflow dags unpause ingest_core_banking
$RUN airflow dags trigger ingest_core_banking

# 3. Build silver and gold, and wait for the run to succeed before step 3 below. From now on
#    this DAG runs whenever new bronze data arrives
$RUN airflow dags unpause transform_dbt
$RUN airflow dags trigger transform_dbt

# 4. Turn on daily housekeeping
$RUN airflow dags unpause maintain_lakehouse
```

### 3. Query daily totals

```bash
$RUN /opt/pipeline-venv/bin/python -m bank_pipeline.query \
  "SELECT transaction_date, sum(transaction_count) AS transactions, sum(settled_net_myr) AS settled_net_myr,
          sum(reversal_net_myr) AS reversals_myr, sum(booked_net_myr) AS booked_net_myr
   FROM mart_customer_daily_totals GROUP BY 1 ORDER BY 1 DESC LIMIT 7"

# Four worked analyst questions
$RUN /opt/pipeline-venv/bin/python -m bank_pipeline.query --file /opt/airflow/docs/example_queries.sql
```

These queries use the analyst's read-only login, which can reach gold only. Local files are switched off in the query session, so it cannot open the DuckDB build file either.

### 4. Stop

```bash
# Keep the volumes for your next run
docker compose down
```

Use `docker compose down -v` when you want to delete the demo's local data.

---

## Architecture

```mermaid
flowchart LR
    subgraph sources[Sources]
        P[Producer service] --> S[(Core banking<br/>Postgres)]
        B[BNM OpenAPI]
    end

    subgraph airflow[Airflow]
        I1[ingest_core_banking]
        I2[ingest_bnm_fx]
        T[transform_dbt]
        M[maintain_lakehouse]
    end

    subgraph lake[Lakehouse on SeaweedFS S3]
        BR[Bronze<br/>raw Parquet]
        SI[Silver<br/>Iceberg]
        GO[Gold<br/>Iceberg]
    end

    S --> I1 --> BR
    B --> I2 --> BR
    BR --> T
    T -- dbt-duckdb builds bronze → silver → gold, PyIceberg publishes --> SI
    T --> GO
    GO --> A[Analysts<br/>read-only, gold only]
    C[(Postgres<br/>batch_log, Iceberg catalog)] -.-> I1
    C -.-> T
```

### Flow

1. **Source.** A producer service writes to a core-banking Postgres database all the time, independently of the pipeline. It starts with 7 days of history, then adds about 500 transactions a day.
2. **Extract.** Each run reads everything since the last loaded batch inside one database snapshot and writes Parquet plus a manifest of expected row counts and amount totals.
3. **Load.** The files are checked against the manifest. Only then is the batch marked `loaded` in `batch_log`.
4. **Transform.** dbt reads only `loaded` batches, builds silver and gold, and runs its tests.
5. **Publish.** Changed rows are written to Iceberg, and the published tables are compared with the build.

### Storage decisions

| Layer | Format | Contents | Why |
|---|---|---|---|
| **Bronze** | Parquet, every column as text | Data exactly as received, partitioned by `batch_date` and `batch_id` | A bad value in a column is kept as text instead of failing the load, so it can be inspected. The load's own checks, such as the amount total, still stop a batch that does not match its manifest |
| **Silver** | Apache Iceberg | Typed, checked and deduplicated data with full history | Atomic commits and schema evolution on cheap file storage |
| **Gold** | Apache Iceberg | Star schema and the daily MYR mart | The same, and any engine can read it |
| **Control** | Postgres | `batch_log`, `publish_log`, Iceberg catalog | These need real transactions |

| Choice | Reason | Trade-off |
|---|---|---|
| **Files with Iceberg instead of a warehouse database** | Storage is cheap and separate from compute, and this is how a modern lakehouse runs | More parts than a single Postgres database |
| **dbt-duckdb as the engine** | Runs SQL on Parquet with no cluster to operate | One writer at a time on one machine |
| **PyIceberg publish step** | dbt-duckdb builds tables in a DuckDB file, and PyIceberg upserts only the changed rows to Iceberg, and deletes keys that left the build | Two copies of silver and gold, so a verify step compares them row for row |
| **SeaweedFS** | S3-compatible and actively maintained, while MinIO's open-source repository was archived in April 2026 | Less widely known. Production would use real S3. That changes the endpoint and the DuckDB S3 settings, which are set for a local HTTP, path-style store ([storage.py](src/bank_pipeline/storage.py)) |
| **`batch_log` as the commit point** | Object storage has no multi-file transaction, so a batch only becomes visible once it is verified | One more table to maintain |

Everything is in Malaysia time (MYT). Timestamps are stored with their time zone.

---

## Data model and ERD

### Source system

Customers and accounts are updated in place, with `modified_dt` recording each change. Transactions are append-only, so every status change is a new row.

```mermaid
erDiagram
    customers ||--o{ accounts : owns
    accounts ||--o{ transactions : records

    customers {
        text customer_id PK
        text full_name
        text email
        text phone
        date birth_date
        text state
        text segment
        timestamptz created_dt
        timestamptz modified_dt
    }
    accounts {
        text account_id PK
        text customer_id FK
        text account_type
        text currency
        text account_status
        timestamptz created_dt
        timestamptz modified_dt
    }
    transactions {
        text event_id PK
        text transaction_id
        text account_id FK
        timestamptz transaction_dt
        text status
        text transaction_type
        text channel
        numeric amount
        text currency
        numeric original_amount
        text original_currency
        timestamptz created_dt
    }
```

A transaction moves through `OPEN → APPROVED → SETTLED` or `FAILED`. About 2% of settled transactions are later `REVERSED`, for example a refunded card spend.

`amount` and `currency` are what the account was charged or credited. `original_amount` and `original_currency` are filled only when the customer paid in another currency. About 10% of card spends on MYR accounts are made in USD, SGD or JPY.

### Gold star schema

```mermaid
erDiagram
    dim_customer ||--o{ fact_transaction : "customer_key"
    dim_account ||--o{ fact_transaction : "account_key"
    dim_date ||--o{ fact_transaction : "date_key"
    dim_date |o--o{ fact_transaction : "reversal_date_key"
    dim_date ||--o{ mart_customer_daily_totals : "date_key"
    dim_customer ||--o{ dim_account : "customer_id"
    dim_customer ||--o{ mart_customer_daily_totals : "customer_id"

    dim_customer {
        text customer_key PK "one per version"
        text customer_id "business ID"
        text name_masked "initials only"
        text email_masked
        text phone_masked
        int birth_year
        text state
        text segment
        timestamptz valid_from_dt
        timestamptz valid_to_dt
        boolean is_current
    }
    dim_account {
        text account_key PK "one per version"
        text account_id "business ID"
        text customer_id "owner"
        text account_type
        text account_currency
        text account_status
        timestamptz account_opened_dt
        timestamptz valid_from_dt
        timestamptz valid_to_dt
        boolean is_current
    }
    dim_date {
        int date_key PK "YYYYMMDD"
        date calendar_date
        int year_number
        int quarter_number
        int month_number
        text month_name
        int day_of_month
        text day_name
        boolean is_weekend
    }
    fact_transaction {
        text transaction_id PK
        text customer_key FK
        text account_key FK
        int date_key FK
        int reversal_date_key FK "only when reversed"
        date reversal_date
        text current_status
        boolean is_settled
        boolean is_reversed
        text transaction_type
        text channel
        text currency
        decimal amount
        text original_currency
        decimal original_amount
        boolean is_cross_currency
        decimal fx_rate
        text fx_rate_status
        date fx_source_rate_date
        decimal amount_myr
        decimal signed_amount_myr
        timestamptz opened_dt
        timestamptz approved_dt
        timestamptz completed_dt
        timestamptz settled_dt
        timestamptz reversed_dt
    }
    mart_customer_daily_totals {
        text customer_day_key PK
        text customer_id
        date transaction_date
        int date_key FK
        bigint transaction_count
        bigint settled_count
        bigint in_flight_count
        bigint failed_count
        bigint accounts_used
        decimal settled_credit_myr
        decimal settled_debit_myr
        decimal settled_net_myr
        decimal settled_gross_myr
        decimal in_flight_myr
        decimal failed_myr
        bigint reversed_count
        decimal reversed_myr
        decimal reversal_net_myr
        decimal booked_net_myr
        boolean has_provisional_fx
    }
```

The dimensions keep every version of a customer or account. Join the fact on `customer_key` and `account_key`. When joining on a business ID such as `customer_id`, also filter on `is_current`, or a customer with two versions is counted twice.

### Tables and grain

| Table | Grain | Purpose |
|---|---|---|
| `silver_transaction_events` | One row per status event | Every event received, with its data-quality result. Bad rows stay here |
| `silver_transactions` | One row per transaction | Latest status and MYR value |
| `silver_customers_history` | One row per customer version | SCD Type 2 history |
| `silver_accounts_history` | One row per account version | SCD Type 2 history |
| `silver_fx_rates_daily` | One row per currency per day | A usable rate for every calendar day |
| `silver_dq_batch_summary` | One row per batch | Data-quality scorecard |
| `dim_customer`, `dim_account` | One row per version | Dimensions, with email and phone masked |
| `dim_date` | One row per day | Calendar |
| `fact_transaction` | One row per transaction | Accumulating snapshot, updated as the status changes |
| `mart_customer_daily_totals` | One row per customer per day with transactions or reversals | **Daily activity and MYR totals for each customer** |

### Relationships

- A customer owns one or more accounts, and an account has one owner.
- An account has many transactions, and each transaction has many status events.
- The fact links to the **customer and account versions that were true when the transaction happened**, so a later profile change never rewrites history.
- `dim_account` to `dim_customer` and the mart to `dim_customer` join on the business `customer_id`. A surrogate key would tie them to a single version.

### Assumptions

1. **Daily totals count SETTLED money only.** OPEN and APPROVED appear as in flight. FAILED appears as activity and never as money moved.
2. **A reversal is booked on the day it happened.** The original day keeps its settlement, so a later refund does not change a day already reported. The reversal day carries the opposite amount in `reversal_net_myr`, and `booked_net_myr` adds both. A day can therefore have reversals and no transactions. Only a settled transaction can be reversed: a REVERSED that follows a failure is flagged A9 and moves no money, even when the transaction had settled before it failed. A repeated REVERSED with no settlement in between is flagged A10 and keeps the original reversal day. When a reversal is undone and the transaction is reversed again, the newest reversal counts. If a reversal is later undone, or a correction moves a transaction to another day, account or owner, every day it touched is recalculated whole, for every customer, and republished, so a former owner keeps no old total. A day left with no activity keeps a row of zeros until the next full refresh, which also removes it from Iceberg.
3. **A reversal uses the original transaction's FX rate,** so a transaction and its reversal net to zero in MYR.
4. **The reporting day is the MYT date of `transaction_dt`**, which is when the transaction happened, not when the row was created or when it settled. The mart is therefore transaction-date activity, updated as settlements arrive, with reversals on the day they were booked. It is not a posting-date ledger: a debit made at 23:59 on Monday that settles at 00:05 on Tuesday counts on Monday. Tying out to the bank's daily postings would need a second view grouped by settlement date (`settled_dt`, which the fact keeps).
5. **The latest status is the event with the newest `created_dt`, then the newest `ingestion_ts`.** No status outranks another by rule. A sequence that looks wrong is flagged for review.
6. **MYR conversion uses BNM's 17:00 closing middle rate** for the transaction date, or the average of buying and selling when the middle rate is missing. JPY is quoted per 100, so rates are divided by BNM's `unit`.
7. **BNM publishes nothing at weekends or on public holidays,** so those days carry the last published rate forward. A weekday with no rate, followed by a later rate, is treated as a holiday. The pipeline cannot tell a holiday from a rate BNM left out, so it does not check a holiday calendar.
8. **A rate is `provisional` while a later BNM rate is still expected, and `final` once one exists.** A transaction dated today uses the last published rate. When the real rate arrives, the next run recalculates it, marks it `final` and records the day the rate came from, even when the rate is the same. `final` is a label, not a lock: if BNM later publishes or corrects a rate, every transaction using it is recalculated, so a day can be restated more than once.
9. **Debits are money out and credits are money in.** `amount` is always positive, and `signed_amount_myr` carries the sign.
10. **Each account has one owner and one currency,** and `amount` is in that currency. The supported currencies are MYR, USD, SGD and JPY. When an event's currency label disagrees with its account (A7), the source contract decides: the amount is in the account's currency, so it is converted at the account currency's rate, and `currency` in silver and gold is the account's currency. The label as received is kept in `silver_transactions.reported_currency`, and the transaction is flagged for review.
11. **MYR totals use what the account was charged, not what the customer paid abroad.** For a foreign card spend on an MYR account, the card scheme has already converted it, so `amount_myr` is the MYR charged. BNM rates are not applied to `original_amount`, which is kept for analysis only.

---

## Data quality

All row-level checks run once, between bronze and silver, so gold never needs to clean or deduplicate. Bad rows are never deleted. They stay in silver with a reason code in `dq_issues`.

| Action | Meaning |
|---|---|
| **reject** | Kept in silver and never sent to gold |
| **flag** | Kept, sent to gold and counted |
| **fail** | Stops the run and raises an alert. Used when a rule that clean data can never break has been broken |
| **alert / count** | Reported without stopping the run |

### Transactions

| Code | Check | Severity | Action |
|---|---|---|---|
| A1 | `transaction_id` is null | critical | reject |
| A2 | `account_id` is null | critical | reject |
| A3 | `account_id` does not exist in accounts | critical | fail |
| A4 | `amount` is null | critical | reject |
| A5 | `amount` or `original_amount` is zero or negative | critical | reject |
| A6 | Unknown `currency` or `original_currency` | critical | reject |
| A7 | Transaction currency differs from its account's currency | warning | flag, and convert with the account's currency, because the amount is always in the account's currency |
| A8 | Unknown status | critical | reject |
| A9 | Invalid status sequence, including a reversal that does not follow a settlement | warning | flag |
| A10 | Same status repeated for a transaction | warning | flag, and the copy is counted as a duplicate |
| A11 | `transaction_dt` is in the future | critical | reject |
| A12 | `created_dt` is earlier than `transaction_dt` | warning | flag |
| A13 | Transaction on an account that was closed at the time | warning | flag |
| A14 | Number or timestamp cannot be read | critical | reject |
| A15 | Only one of `original_amount` and `original_currency` is present | critical | reject |
| A16 | `transaction_type` is missing or not DEBIT or CREDIT | critical | reject |

A7, A9, A10 and A13 judge the whole transaction, so their codes appear in `silver_transactions.dq_issues`. The batch scorecard's issue breakdown lists the checks on single events, and counts A10 copies separately.

### Customers and accounts

| Code | Check | Severity | Action |
|---|---|---|---|
| B1 | `customer_id` or `account_id` is null | critical | reject |
| B2 | Email is missing or malformed | warning | flag |
| B3 | Birth date is missing, in the future, or the age is outside 18 to 120 | warning | flag |
| B4 | Account's customer does not exist | critical | fail |
| B5 | Invalid account type, status or currency | critical | reject |
| B6 | Same version received twice with different values | warning | flag, and the latest copy is kept |
| B7 | Validity periods of one customer or account overlap | critical | fail |
| B8 | Not exactly one current version | critical | fail |

### Exchange rates

| Code | Check | Severity | Action |
|---|---|---|---|
| C1 | Middle rate is missing | warning | flag, and the buying and selling average is used |
| C2 | Rate is zero or negative, or its date or unit cannot be read | critical | skip: the rate stays in bronze, and the day carries the last good rate forward until C3 |
| C3 | Rate carried forward for more than 7 days | critical | fail |
| C4 | Rate moved more than 5% from the last published rate, including across a weekend or holiday | warning | flag |
| C5 | Rate still provisional after 4 days | warning | alert |

### Batch, pipeline and gold

| Code | Check | Severity | Action |
|---|---|---|---|
| D1 | Row count in the files differs from the source | critical | fail, and the batch is never loaded |
| D2 | File columns differ from the expected schema | critical | fail, and the batch is never loaded |
| D3 | Rows received do not reconcile to valid, flagged, rejected and duplicate rows | critical | fail |
| D4 | Source freshness: no new bronze data | warning, then critical | alert |
| D5 | Newest source event is more than 48 hours old | warning | alert |
| D6 | Batch is empty | warning | count |
| D7 | Batch size is more than 50% away from the average of the previous 7 batches | warning | count |
| D8 | Overlap copies read twice | information | count |
| D9 | Amount total in the files differs from the source | critical | fail, and the batch is never loaded |
| D10 | Daily re-count of recent source rows against bronze finds late rows | warning | alert |
| E1 | Gold differs from silver: a transaction missing or with another MYR amount or money flag, or a customer day where any count or MYR total (credit, debit, net, gross, in flight, failed, reversals, booked net) differs from a full recalculation from the fact | critical | fail |
| E2 | Published Iceberg tables differ from the build, compared row for row on every column | critical | fail |

Thresholds are dbt variables in [dbt/dbt_project.yml](dbt/dbt_project.yml). The producer deliberately injects about 1% bad rows (`MESSY_RATE`) so these checks have real work to do. Results by batch are in `silver_dq_batch_summary`.

---

## Orchestration and operations

| DAG | Schedule | Tasks |
|---|---|---|
| `ingest_core_banking` | `BATCH_INTERVAL`, daily by default | `extract` → `load_bronze` |
| `ingest_bnm_fx` | Weekdays 17:30 and 18:30, and daily at 08:00 MYT | `extract` → `load_bronze` |
| `transform_dbt` | Whenever new bronze data is verified | `source_freshness` → `dbt_silver` → `dbt_gold` → `publish_iceberg` → `verify_publish` → `dbt_docs` |
| `maintain_lakehouse` | Daily at 03:00 MYT | `late_row_check` → `expire_snapshots` → `clean_logs` |

### Reruns and failures

- **No catch-up is needed.** Each run starts where the last loaded batch ended, minus a 5-minute overlap for late commits. If runs are missed, the next run covers the whole gap in one batch.
- **A retry of the same run is safe.** A core banking batch ID comes from its time window, so a retry overwrites its own files. An FX batch starts at the newest rate already held, so a retry after an earlier attempt wrote rates to bronze gets a new batch ID. It fetches the overlapping rates again in that new batch, and silver keeps one rate per currency and day. Overlap copies are ignored by `event_id`, and Iceberg writes are upserts by key, with keys that left the build deleted in the same commit. A manual reload of a window that was already loaded reuses that batch: its files are replaced and loaded again, so if it fails partway, that batch is missing until the reload is rerun.
- **Past periods can be reloaded.** Trigger `ingest_core_banking` with `from_ts` and `to_ts`.
- **Failures retry automatically.** Each task retries twice with exponential backoff, then raises a structured alert in the task log. Set `ALERT_WEBHOOK_URL` to also post it to a Slack-compatible webhook.
- **A failed build is never published.** A failing dbt test stops the run before publish, so analysts keep the last good data. A failure inside publish itself is different: see the limitation on tables becoming visible one at a time.

Step-by-step troubleshooting is in [docs/runbook.md](docs/runbook.md).

### Data catalog and observability

| Tool | Problem it solves | Why this one |
|---|---|---|
| **dbt docs** (data catalog) | Analysts need to know what each table and column means, and where it came from | Generated from the models on every run, so it cannot drift from the code |
| **`silver_dq_batch_summary` and dbt freshness** (data observability) | Engineers need to see what arrived, what was rejected and why, batch by batch | Uses tools already in the stack, where a separate platform would be too heavy at this size |

---

## Kubernetes deployment

The Helm deployment targets a local single-node minikube cluster. It uses the same images, code and setup files as Docker Compose. Install Docker, minikube, Helm and kubectl. The script allocates 4 CPUs and 8 GB of memory by default. Set `MINIKUBE_CPUS` and `MINIKUBE_MEMORY` to override those values.

```bash
bash deploy/k8s/deploy.sh
```

Run each port-forward in its own terminal. If a port is taken, change the first number and open that port in the browser.

```bash
kubectl -n banking-lakehouse port-forward svc/airflow-api-server 8080:8080
kubectl -n banking-lakehouse port-forward svc/dbt-docs 8081:8081
```

In your working terminal, use the following prefix and continue with [step 2](#2-run-the-pipeline) of the quick start.

```bash
RUN="kubectl -n banking-lakehouse exec airflow-scheduler-0 -c scheduler --"
```

Stop the port-forwards with Ctrl+C. Use `minikube -p banking-lakehouse stop` to keep the data or `minikube -p banking-lakehouse delete` to delete the cluster and its data.

| Part | How it runs |
|---|---|
| Airflow | The official Apache Airflow chart 1.22.0 on this project's image, with LocalExecutor ([deploy/helm/airflow-values.yaml](deploy/helm/airflow-values.yaml)) |
| Databases, SeaweedFS, producer, setup job, dbt docs | This project's chart ([deploy/helm/banking-platform](deploy/helm/banking-platform)), with the same service names, settings and setup files as Compose |
| Images | Built inside the cluster with `minikube image build`, so no registry is needed. Each build is tagged with the git commit, so a new commit restarts the pods on the new code. A rebuild of the same clean commit keeps its tag, and the pods keep running |
| Credentials | Kubernetes Secrets, holding the same local demo values as `docker-compose.yml` |

What a production cluster would change:

- **Storage.** The DuckDB build file is on a ReadWriteOnce volume, so the scheduler and dbt docs must share one node. Several nodes need ReadWriteMany storage.
- **Credentials.** They would come from a secrets manager, for example through External Secrets, and not from chart values.
- **Images.** Versioned images would be pushed to a registry by CI.
- **Executor.** LocalExecutor runs tasks inside the scheduler pod. The [100x section](#how-the-design-changes-at-100x-volume) explains the move to KubernetesExecutor.

Kubernetes commands for operating and troubleshooting are in [docs/runbook.md](docs/runbook.md#kubernetes).

---

## Tests

```bash
# Python unit tests: producer, time windows, bronze files, BNM client, alerts, publish logic, connections
docker compose exec airflow-scheduler /opt/pipeline-venv/bin/pytest

# Airflow DAG structure
docker compose exec airflow-scheduler python tests/dag/check_dags.py

# dbt models, data tests and unit tests, offline. Everything goes to /tmp/dbt-ci, so the live
# warehouse is never touched
docker compose exec airflow-scheduler bash -c '
  export DBT_TARGET=ci CI_BUILD_DIR=/tmp/dbt-ci BRONZE_ROOT=/tmp/dbt-ci/bronze
  export CI_DUCKDB_PATH=/tmp/dbt-ci/ci.duckdb CI_CONTROL_PATH=/tmp/dbt-ci/control.duckdb
  export DBT_TARGET_PATH=/tmp/dbt-ci/target DBT_LOG_PATH=/tmp/dbt-ci/logs
  /opt/pipeline-venv/bin/python dbt/ci/make_fixtures.py && cd dbt && /opt/pipeline-venv/bin/dbt build'
```

GitHub Actions runs lint, the unit tests and the same offline dbt build on every push to `main` and on every pull request, with no services or secrets ([.github/workflows/ci.yml](.github/workflows/ci.yml)).

The offline build runs on empty fixture files. It proves that every model compiles and runs against the real column types, and the dbt unit tests check the logic with their own rows. The data tests find nothing to check offline. They run on the real data in every `transform_dbt` run, and publish waits for them.

| Layer | What is covered |
|---|---|
| **Python** | 83 unit tests, five of them on a real local Iceberg table |
| **dbt** | 93 build steps: 11 models, 64 data tests and 18 unit tests |
| **DAGs** | Import, task IDs, safety settings, and that a manual reload window must be a timestamp and never reaches the shell command as text |

### End-to-end failure scenarios

| Scenario | Result |
|---|---|
| Rerun a window that is already loaded | Row counts and MYR totals unchanged |
| Corrupt a bronze file, then load it | Load refused with D1 and D9 errors. A rerun repaired the batch |
| Publish dies partway, with fact rows pending | Verify failed on the row count (3475 against 3476). A rerun published the rows and all 11 tables matched |
| BNM unavailable | 5 attempts, batch marked failed, existing data untouched |
| A task keeps failing | 3 attempts, run marked failed, alert logged |
| Incremental build compared with a full rebuild | Identical rows in events, transactions, fact and mart |
| Analyst key tries to go beyond gold | Reading silver or bronze and any write were denied |
| Release new columns onto a running lakehouse | Without a rebuild, the incremental model stopped with dbt's "out of sync" error (checked on a copy). The producer added the source columns on restart. After the runbook's rebuild, publish added them to Iceberg and all 11 tables matched. The next scheduled run succeeded incrementally |

---

## Design notes

### Pipeline design

- **Medallion layers** give each stage one job: bronze keeps the evidence, silver decides what is true, and gold serves analysts.
- **A database source with a live producer** makes the pipeline deal with real problems: late rows, updates and status changes over time.
- **Three linked DAGs** let ingestion and transformation fail and recover separately. An FX outage does not stop core banking data from landing.
- **A Kimball star schema** gives analysts simple joins, and **SCD Type 2** keeps reports true to the past.
- **Checks in one place** avoid deduplicating twice. If gold were wrong, the fix would belong upstream.

### Decisions and trade-offs

| Decision | Benefit | Cost |
|---|---|---|
| Append-only transaction events | Complete history, and extraction by `created_dt` is simple | One more step to find each transaction's latest state |
| Continue from the last loaded batch | No manual watermark and no catch-up | A very long gap becomes one large batch |
| 5-minute extract overlap | Catches rows committed late | Rows are read twice and must be deduplicated |
| Provisional FX with later restatement | Figures are available the same day | A day's MYR totals can change once. `has_provisional_fx` shows which days |
| Bronze stored as text | A bad value can never block a load | Every column must be cast in silver |
| Keep rejected rows in silver | Every rejection can be investigated | Silver holds rows that reports never use |
| Incremental models for large tables | Runs stay fast as history grows | More logic, so a full rebuild was compared against incremental output |
| Small tables rebuilt every run | Simple, and always correct | Their rows are republished each run |
| dbt contracts on `fact_transaction` and the mart | Analysts' column names and types cannot change by accident. A money column that stops being an exact decimal fails the build | Every column is listed with its type in `gold.yml`, and must be updated with the model |
| Incremental models stop on a column change | Old rows never stay half-filled. A release rebuilds them deliberately | A schema change needs the runbook's release steps |

### Challenges

- **BNM's API has gaps.** The default session returns no middle rate, weekends and holidays have no data, and JPY is quoted per 100. The client always requests session 1700 and divides by the published unit.
- **BNM's Cloudflare refuses some HTTP clients.** On 5 Dec 2026 every request from Python's `requests` got a 403 "Just a moment..." bot check, even with curl's headers, while curl from the same pod got the data. The client now fetches through curl with the same retry rules. On 26 Dec 2026 curl was blocked as well when it used HTTP/2, and HTTP/1.1 still worked, so the client asks for HTTP/1.1. Its tests use a stand-in for curl, so they need no network.
- **Object storage has no multi-file transaction.** `batch_log` became the commit point, so a partial batch is never read.
- **A failure test can pass for the wrong reason.** The first publish-failure test had no pending fact rows, so it proved nothing. The final version confirms new events exist before simulating the failure.
- **Adding a column broke the publish.** PyIceberg 0.12.0's upsert reads existing rows with the columns of the last snapshot, so the first publish after a new column failed. Publish now deletes and re-appends changed keys in one commit, and a test on a real Iceberg table covers the case.
- **Kubernetes injects its own settings.** A Service named `platform-db` makes Kubernetes add `PLATFORM_DB_PORT=tcp://…` to every pod, which clashed with the pipeline's setting of the same name. The pods turn service links off, and the ports are set explicitly.

### Limitations

- **A reversal always returns the full amount.** Partial refunds and chargebacks are not modelled.
- **Customer and account history is only as fine as the extract.** Each batch reads the current source rows, so two changes to one customer inside one batch window (a day by default) keep only the later one. Change data capture from the source's log would keep every version.
- **Foreign card spends use a fixed simulated card rate,** because the source system, not the bank's FX feed, decides what the account is charged.
- **The Kubernetes deployment is a single-node local cluster.** The differences from a production cluster are listed in its [section](#kubernetes-deployment).
- **The pipeline has not been load-tested.** The 100x section is reasoned from the design and not measured.
- **The live change from a provisional to a final rate was not observed.** It is covered by a dbt unit test.
- **Webhook delivery is covered by unit tests only.** The logged alert was observed live.
- **Iceberg file compaction is not implemented,** so small files build up over time. Old snapshots are expired after 30 days, and rollback to one is not scripted.
- **DuckDB allows one writer,** so `transform_dbt` runs one at a time on one machine.
- **Published tables become visible one at a time.** Iceberg commits each table on its own, so during a publish an analyst can see a new fact next to the previous mart. If publish or verify fails partway, that mix stays visible until publish is rerun ([runbook](docs/runbook.md#a-publish-stopped-partway)). Publishing all tables at once would need a catalog with multi-table commits, such as Nessie, or a single release pointer that analysts read through.
- **A manual reload can reuse a loaded batch.** Two manual windows with the same end and start times less than a second apart get the same batch ID, and a reload of an already loaded window replaces its files. A failure partway leaves that batch out until the reload is rerun.
- **One unreadable bronze file stops dbt,** even when its batch was never marked `loaded`, because DuckDB reads the folder before the batch filter applies. The fix is to clear that batch's `extract` task, which rewrites its files, as the runbook describes for a failed batch.
- **History seen first as already changed is extended backwards.** If an account is already CLOSED when it is first extracted, its first version starts at the opening date, so earlier transactions on it are flagged A13.
- **Changing a database password in Helm needs a manual step.** The password in the Kubernetes Secret only applies when the database volume is first created. Rotating it on an existing volume means running `ALTER ROLE` first.
- **Compose and Kubernetes differ in how code arrives.** Compose mounts the working folder, so a code change applies at once. Kubernetes runs the code baked into the image, so a change needs a rebuild with `deploy.sh`.
- **Late source rows beyond the 5-minute overlap can be missed.** Check D10 compares the source's transaction events with bronze for the last two days and alerts the next day, and the period is re-extracted by hand. D10 does not cover customer or account changes, older days, or a corrected event that keeps its `event_id`.
- **No role can read unmasked personal data except the pipeline itself.** Gold keeps only initials of the name, masked email and phone, and the birth year, and the masking cannot be reversed. The real values stay in silver, which only the pipeline's credentials can read. Production would add a separate PII-reader role, granted on approval, time-limited and audited, or use the query engine's column masking.
- **The synthetic data is debit-heavy.** About 65% of generated transactions are debits, drawn from the same amount range as credits, so net MYR is negative on every day.
- **Credentials are local demo defaults.** A shared environment must replace them and use a secrets manager.
- **The analyst query tool runs inside the scheduler container,** which also holds the pipeline's credentials. The analyst login and the locked query session limit what the tool can reach, but a shell in that container can reach everything. Production would serve analysts from a separate query service that holds only the analyst's credentials.

### Recovery

| Situation | What to do |
|---|---|
| A task failed | Fix the cause, then clear the task in Airflow |
| Runs were missed | Nothing. The next run covers the gap |
| Data for a past period looks wrong | Trigger `ingest_core_banking` with `from_ts` and `to_ts` |
| A publish stopped partway | Clear `publish_iceberg`. It resumes, and `verify_publish` confirms the result |
| The DuckDB build file is lost | Rebuild from bronze, as described in the runbook |
| A model change adds or removes columns | The run stops on purpose. Rebuild the changed models, as described in the runbook |

Commands and details are in [docs/runbook.md](docs/runbook.md).

### Future work

1. Add Iceberg compaction and a scripted snapshot rollback.
2. Load-test at 100x and tune from measurements.
3. Read only new bronze files on each run, instead of filtering all of them.
4. Move Kubernetes credentials to a secrets manager, and deploy versioned images from CI.
5. Model partial refunds and chargebacks.

---

## How the design changes at 100x volume

100x means about 50,000 transactions and 150,000 status events a day, from 20,000 customers. This has not been load-tested, so the order below is my expectation of what would strain first.

| Area | Today | At 100x |
|---|---|---|
| **Bronze reads** | Each run scans all bronze files and filters by batch | Read only the partitions of new batches. This is the first change I would make |
| **DQ summary** | Rebuilt from all events on each run | Make it incremental by batch |
| **Extraction** | Polling queries on the source database | Read from a replica, then move to change data capture (Debezium and Kafka) so the source carries no query load |
| **Batch interval** | Daily | Hourly or shorter. It is already a setting, and no code changes |
| **Checks** | `verify_publish` compares every published row with the build, and the fact compares every row with the dimensions to find transactions to re-key | Compare only the partitions a run changed, and find transactions to re-key from the changed dimension versions only |
| **Iceberg files** | No compaction | Scheduled compaction, because frequent small commits slow reads |
| **Compute** | DuckDB on one machine | Keep DuckDB while it fits. Move silver and gold to Spark or Trino when one machine is not enough. Iceberg means the data stays where it is |
| **Orchestration** | Airflow LocalExecutor, on Compose or one Kubernetes pod | KubernetesExecutor, with each task in its own container. The Helm chart already supports it |
| **Storage** | SeaweedFS in one container | Real object storage such as Amazon S3, with partitions reviewed against actual query patterns |
| **Serving** | DuckDB queries on Iceberg | Trino or Athena for many concurrent analysts |
| **Operations** | Logs and webhook alerts | Central metrics, dashboards and on-call alert routing |

The design choices that carry over unchanged are the batch commit point, idempotent reruns, one place for data-quality rules, and open table formats.

---

## Repository layout

```text
dags/                  Airflow DAGs
src/bank_pipeline/     Extract, load, publish, verify, alerts and the source producer
dbt/models/silver/     Cleaned, checked history
dbt/models/gold/       Star schema and daily MYR mart
dbt/tests/             Custom data tests
docker/                Images and service setup
deploy/                Kubernetes deployment: Helm charts and the minikube deploy script
tests/                 Python unit tests and DAG checks
docs/                  Runbook, conventions and example queries
```

---

Exchange rates come from the [Bank Negara Malaysia OpenAPI](https://apikijangportal.bnm.gov.my/openapi).
