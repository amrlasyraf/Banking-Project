# Runbook

How to operate, troubleshoot and recover the pipeline. Commands run from the repository root.

The commands are for bash (see the README's [Quick start](../README.md#quick-start) for Git Bash on Windows). To shorten them, set these in your shell:

```bash
AF="docker compose exec airflow-scheduler"
PY="/opt/pipeline-venv/bin/python"
```

## Daily health check

| Question | Where to look |
|---|---|
| Did the DAGs succeed? | Airflow UI at http://localhost:8080 |
| Which batches loaded? | The `batch_log` query below |
| What was rejected, and why? | The `silver_dq_batch_summary` query below |
| What does a table or column mean? | dbt docs at http://localhost:8081 |

```bash
# Latest batches
docker compose exec platform-db psql -U platform -d pipeline -c \
  "SELECT batch_id, source, status, is_manual, row_counts, left(error, 120) AS error
   FROM batch_log ORDER BY started_ts DESC LIMIT 10;"

# Data-quality scorecard by batch
$AF $PY -c "
import duckdb
con = duckdb.connect('/opt/airflow/state/warehouse.duckdb', read_only=True)
for row in con.execute('''
    SELECT batch_id, bronze_rows, new_events, overlap_copies, valid_events, flagged_events,
           rejected_events, duplicate_status_events, issue_breakdown
    FROM silver.silver_dq_batch_summary ORDER BY window_end DESC LIMIT 10
''').fetchall():
    print(row)
"
```

The DuckDB file allows one writer. If `transform_dbt` is running, the scorecard query can fail with a lock error, so wait for the run to finish.

## Where the logs are

| What | Where |
|---|---|
| Task logs | Airflow UI: open the run, then the task, then **Logs** |
| Service logs | `docker compose logs -f airflow-scheduler` (or any service name) |
| Alerts | Task logs, as JSON with `"alert": "pipeline_task_failed"` |
| dbt | The `dbt_silver` and `dbt_gold` task logs, and `/opt/airflow/state/dbt-logs` |

To send alerts to a Slack-compatible webhook, set `ALERT_WEBHOOK_URL` in `.env` and run `docker compose up -d`.

## Troubleshooting

| Symptom | Likely cause | What to do |
|---|---|---|
| A service keeps restarting | Port in use, or not enough memory | Run `docker compose logs <service>`. Change the port in `.env`, or give Docker more memory |
| No DAGs in the UI | The DAG processor is still starting, or a DAG has an import error | Wait a minute, then run `$AF airflow dags list-import-errors` |
| `extract` shows **skipped** | Nothing new since the last batch | Normal. The next scheduled run continues |
| `extract` fails in `ingest_bnm_fx` | BNM API unavailable | It retries automatically, and the next scheduled run fetches the missing dates. See [BNM outage](#bnm-outage) |
| `extract` fails in `ingest_bnm_fx` with `BNM returned HTTP 403` | BNM's Cloudflare refused the request. On 5 Dec 2026 it refused Python's HTTP client while allowing curl, and on 26 Dec 2026 it refused curl over HTTP/2 while allowing HTTP/1.1, which is why the client calls curl with `--http1.1` | Test from the container: `$AF curl -sS --http1.1 -o /dev/null -w '%{http_code}\n' -H 'Accept: application/vnd.BNM.API.v1+json' 'https://api.bnm.gov.my/public/exchange-rate/USD/year/2026/month/11?session=1700&quote=rm'`. `200` means the block has passed, so clear `extract`. `403` means BNM is refusing this network: existing data is untouched, and a later run fetches the missing dates |
| `load_bronze` fails with D1, D2 or D9 | Files do not match what the source reported | Clear the `extract` task, which rewrites the batch. See [A batch failed verification](#a-batch-failed-verification) |
| `dbt_silver` fails on `assert_no_null_amount_myr` | Core data was loaded before any FX rates | Run `ingest_bnm_fx`, then clear `dbt_silver` |
| `dbt_silver` or `dbt_gold` fails on a test | A critical rule was broken | See [A dbt test failed](#a-dbt-test-failed) |
| `dbt_gold` fails on `assert_gold_reconciles_to_silver` (E1) | Gold no longer matches silver, for example after a transaction's date changed in a later event | Rebuild gold from silver, as in [A dbt test failed](#a-dbt-test-failed) step 4 with `--select path:models/gold` |
| `source_freshness` fails | No new bronze data for too long | Check the ingest DAGs and the `source-producer` logs. The transform still runs on the data that did arrive |
| `verify_publish` fails with E2 | Iceberg differs from the build | Clear `publish_iceberg`, then `verify_publish` |
| `IO Error: Could not set lock` from DuckDB | A dbt run is using the build file | Wait for the run to finish |

## Recovery

### A task failed

Fix the cause, then in Airflow open the failed task and choose **Clear**. Tasks after it run again automatically. All tasks are safe to rerun.

### Runs were missed

Nothing to do. The next run starts from the end of the last loaded batch and covers the whole gap.

### A batch failed verification

The batch stays `failed`, so dbt never reads it. Clear the `extract` task of that run. The batch ID comes from the time window, so the extract overwrites its own files and the load checks them again.

### Reload a past period

Trigger the DAG with a window, in MYT:

```bash
$AF airflow dags trigger ingest_core_banking \
  --conf '{"from_ts":"2026-11-18T10:00:00+08:00","to_ts":"2026-11-18T12:00:00+08:00"}'
```

A manual reload never moves the scheduled pointer. Events that were already loaded are ignored by `event_id`, and any that were missing are added.

### BNM outage

Rates are retried five times per run, and later runs fetch the missing dates. Meanwhile transactions use the last published rate and are marked `provisional`. They are recalculated when the rate arrives. If no rate arrives for more than 7 days, check C3 stops the build on purpose, because the figures can no longer be trusted.

### A dbt test failed

1. Open the failed task log and find the test name.
2. Run that test alone:

   ```bash
   $AF bash -c "cd dbt && /opt/pipeline-venv/bin/dbt test --select <test_name>"
   ```

3. Read the compiled query in `/opt/airflow/state/dbt-target/compiled/` and run it to see the failing rows.
4. Fix the cause, then clear the failed task.

   Clearing is enough when the fix is in the data, for example missing FX rates that have now arrived. When the bad rows are already in an incremental model (`silver_transaction_events`, `silver_transactions`, `fact_transaction` or `mart_customer_daily_totals`), a rerun only processes new rows, so the bad rows stay. Rebuild that model and everything after it instead:

   ```bash
   # Pause transform_dbt first, as in the release steps below
   $AF bash -c "cd dbt && /opt/pipeline-venv/bin/dbt build --full-refresh --select <model>+"
   $AF $PY -m bank_pipeline.publish
   $AF $PY -m bank_pipeline.verify_publish
   ```

   Publish also deletes published rows the rebuild no longer has, such as a day left with no activity. Then unpause `transform_dbt`.

Gold is not published while a test is failing, so analysts keep the last good version.

### A publish stopped partway

Clear `publish_iceberg`. Each table records how far it has been published, so finished tables report no changes and the rest continue. `verify_publish` then compares all 11 tables with the build.

### The DuckDB build file is lost or corrupted

Silver and gold can be rebuilt from bronze. Pause `transform_dbt` first, then:

```bash
$AF rm -f /opt/airflow/state/warehouse.duckdb
$AF bash -c "cd dbt && /opt/pipeline-venv/bin/dbt build --full-refresh"
$AF $PY -m bank_pipeline.publish
$AF $PY -m bank_pipeline.verify_publish
```

Unpause `transform_dbt` afterwards.

### Releasing a model change that adds or removes columns

For `fact_transaction` and `mart_customer_daily_totals`, first add or change the column in the model's contract in `dbt/models/gold/gold.yml`. Otherwise the build stops with `This model has an enforced contract that failed`.

An incremental model stops with `The source and target schemas on this incremental model are out of sync!` when its columns change (`on_schema_change: fail` in `dbt/dbt_project.yml`). Without this stop, rows built before the change would keep an empty value in the new column.

1. Pause `transform_dbt`, check that `airflow dags list` shows it paused, and let any running task finish. A paused DAG's retries wait until it is unpaused.
2. Deploy the new code. When the change reads a new source column, let one `ingest_core_banking` run finish, so bronze holds at least one file with that column.
3. Rebuild the changed model, and every model that depends on it, from bronze:

   ```bash
   $AF bash -c "cd dbt && /opt/pipeline-venv/bin/dbt build --full-refresh --select <model>+"
   ```

4. Publish and verify. Every rebuilt row has a new `updated_ts`, so publish sends all of them and adds the new columns to the Iceberg tables.

   ```bash
   $AF $PY -m bank_pipeline.publish
   $AF $PY -m bank_pipeline.verify_publish
   ```

5. Unpause `transform_dbt`.

Publish refuses to remove a published column, because analysts' queries would break. To rename a column, add the new one first, and remove the old one in a later release agreed with its users.

A column that must go at once, for example personal data that should never have been published, is removed by dropping the published table and publishing it again from the build. Dropping with purge also deletes the old snapshots, so the data cannot be read through time travel. With `transform_dbt` paused and the build already rebuilt:

```bash
$AF $PY -c "
from bank_pipeline.config import get_settings
from bank_pipeline.storage import iceberg_catalog, postgres_connection
s = get_settings()
iceberg_catalog(s).purge_table('gold.dim_customer')
with postgres_connection(s.platform_dsn('pipeline')) as c, c.cursor() as cur:
    cur.execute(\"DELETE FROM publish_log WHERE table_name = 'gold.dim_customer'\")
"
$AF $PY -m bank_pipeline.publish
$AF $PY -m bank_pipeline.verify_publish
```

### Start again from nothing

```bash
docker compose down -v
docker compose up -d --build
```

This deletes all data, including the simulated source. Follow the Quick start in the README again.

## Scenarios to try

Each one shows a behaviour of the pipeline.

**1. A rerun changes nothing.** Trigger the reload above for a window that is already loaded. Row counts and MYR totals stay the same.

**2. A profile change keeps history.** Change a customer in the source, then run the pipeline:

```bash
docker compose exec source-db psql -U core_banking -d core_banking -c \
  "UPDATE customers SET segment = 'PRIVATE', modified_dt = now()
   WHERE customer_id = (SELECT customer_id FROM customers ORDER BY customer_id LIMIT 1);"
$AF airflow dags trigger ingest_core_banking
```

When `transform_dbt` finishes, `dim_customer` holds two versions of that customer, and only the newest has `is_current = true`:

```bash
$AF $PY -m bank_pipeline.query \
  "SELECT customer_id, segment, valid_from_dt, valid_to_dt, is_current FROM dim_customer
   WHERE customer_id = (SELECT min(customer_id) FROM dim_customer) ORDER BY valid_from_dt"
```

**3. A BNM outage leaves data untouched.**

```bash
$AF bash -c "BNM_BASE_URL=http://127.0.0.1:9/public $PY -m bank_pipeline.extract_fx --scheduled $(date +%Y-%m-%dT%H:%M:%S+08:00)"
```

The command fails after five attempts, and the batch is marked `failed` in `batch_log`.

**4. A reversal is booked on its own day.** The producer reverses about 2% of settled transactions. Each one stays settled on its transaction date, and the mart books the opposite amount on its reversal date:

```bash
$AF $PY -m bank_pipeline.query \
  "SELECT f.transaction_id, f.transaction_date, f.reversal_date, f.signed_amount_myr,
          m.settled_net_myr, m.reversal_net_myr, m.booked_net_myr
   FROM fact_transaction f
   JOIN mart_customer_daily_totals m ON m.customer_id = f.customer_id AND m.transaction_date = f.reversal_date
   WHERE f.is_reversed ORDER BY f.reversal_date DESC LIMIT 5"
```

## Kubernetes

The same operations work on the minikube deployment from the README. Set these first:

```bash
K="kubectl -n banking-lakehouse"
AF="$K exec airflow-scheduler-0 -c scheduler --"
PY="/opt/pipeline-venv/bin/python"
```

Every `$AF` command above then runs unchanged. Database commands run in their own pods, for example `$K exec platform-db-0 -- psql -U platform -d pipeline`.

| Need | Command |
|---|---|
| Pod status | `$K get pods` |
| Why a pod is not ready | `$K describe pod <pod>`, then `$K logs <pod> --all-containers` |
| Producer log | `$K logs deploy/source-producer` |
| Deploy a code change | `bash deploy/k8s/deploy.sh`. It builds images tagged with the commit and upgrades both charts, so the pods restart on the new code |
| Redeploy without rebuilding images | `SKIP_IMAGE_BUILD=true bash deploy/k8s/deploy.sh`. It uses the images already built for the current commit |
| Roll back to an earlier build | `SKIP_IMAGE_BUILD=true IMAGE_TAG=<commit> bash deploy/k8s/deploy.sh`, from a checkout of that commit. Not across a release that changed published columns: publish refuses to remove them |
| Stop the cluster and keep the data | `minikube stop -p banking-lakehouse` |
| Delete everything | `minikube delete -p banking-lakehouse` |

**A Helm release is stuck in `pending-install` or `pending-upgrade`.** This happens when `helm` is stopped partway. Check with `helm -n banking-lakehouse status <release>`, then remove the release and deploy again. The data is kept: the state volume is marked `keep`, and Helm never deletes the volumes that the database and SeaweedFS StatefulSets create:

```bash
helm -n banking-lakehouse uninstall <release> --wait
bash deploy/k8s/deploy.sh
```

## Settings

The common settings are in [.env.example](../.env.example), and [docker-compose.yml](../docker-compose.yml) holds the defaults for the rest. The most useful are:

| Setting | Default | Effect |
|---|---|---|
| `BATCH_INTERVAL` | `@daily` | How often core banking data is extracted |
| `TXNS_PER_DAY` | `500` | Live transaction volume |
| `N_CUSTOMERS` | `200` | Number of customers created at first start |
| `HISTORY_DAYS` | `7` | Days of history created at first start |
| `MESSY_RATE` | `0.01` | Share of deliberately bad rows |
| `EXTRACT_OVERLAP_MINUTES` | `5` | How much of the previous window is read again |
| `ALERT_WEBHOOK_URL` | empty | Where failure alerts are posted |

`N_CUSTOMERS`, `HISTORY_DAYS` and the seed apply only when the source database is first created.
