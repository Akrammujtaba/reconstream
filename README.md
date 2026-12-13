# ReconStream

**Real-time payment reconciliation for a booking marketplace.** ReconStream matches every booking against the money that actually moved, and flags double charges, missing payments, wrong amounts, and unpaid refunds within about 40 seconds (median) of when they become detectable, instead of at month-end close.

![CI](https://github.com/Akrammujtaba/reconstream/actions/workflows/ci.yml/badge.svg)

![ReconStream overview](docs/images/overview.png)

**Stack:** Postgres CDC (Debezium) · Kafka · Spark Structured Streaming · Apache Iceberg · Trino · Airflow · dbt · Great Expectations · Prometheus/Grafana · Terraform (AWS) · Docker

---

## The problem

A marketplace has two systems that are supposed to agree: the **booking database** says what a guest owes, and the **payment provider** says what was actually charged or refunded. They drift apart in ways that cost real money:

- a guest is **charged twice** after a client retry
- a booking is **confirmed but never paid**
- a cancelled booking is **refunded only partly**, or not at all
- money is captured for a **booking that doesn't exist**

Many teams only find these at month-end, when finance reconciles the books. By then the guest has already complained and the money is hard to recover.

The data makes this harder than it looks. Payment providers deliver webhooks **more than once** and **out of order** (Stripe, for example, documents both). A naive pipeline either misses real problems or raises false alarms on every redelivery.

## What it detects

| Exception | Meaning | When it fires |
|---|---|---|
| `DUPLICATE_CHARGE` | Two or more distinct captures for one booking | As soon as the second capture arrives |
| `AMOUNT_MISMATCH` | Captured amount ≠ booking total | When the capture arrives |
| `CURRENCY_MISMATCH` | Captured in a different currency | When the capture arrives |
| `MISSING_PAYMENT` | Confirmed booking, no capture | After the SLA passes (event time) |
| `REFUND_MISMATCH` | Cancelled booking not fully refunded | After the SLA passes (event time) |
| `ORPHAN_PAYMENT` | Capture for a booking that doesn't exist | After the SLA passes (event time) |

Exceptions have a lifecycle. If a late payment arrives, the matching `MISSING_PAYMENT` **resolves itself**. If the problem comes back, the exception **re-opens** and alerts again (unless it already alerted within `RECON_REALERT_COOLDOWN_MINUTES`, default 0, so a flapping exception doesn't page on every flip).

## Architecture

```mermaid
flowchart LR
    PG[("Postgres<br/>bookings")] -- "logical replication" --> DBZ["Debezium"]
    PSP["Payment provider"] -- "HMAC-signed webhooks" --> WH["FastAPI webhook<br/>contract check"]
    WH -- "invalid payloads" --> DLQ[["payments.dlq"]]
    DBZ --> K[["Kafka"]]
    WH --> K
    K --> SS["Spark Structured Streaming<br/>micro-batch every 15s"]
    SS --> BR[("bronze<br/>raw events")]
    SS --> SV[("silver<br/>bookings, payments")]
    SS --> GD[("gold<br/>recon_exceptions")]
    SS -- "new exceptions" --> AL[["recon.alerts"]]
    SS -- "metrics" --> PROM["Pushgateway, Prometheus, Grafana"]
    AF["Airflow (nightly)"] --> BATCH["Batch reconcile"] --> GD
    AF --> GX["Great Expectations"]
    AF --> DBT["dbt finance marts"]
    SV --> TR["Trino"]
    GD --> TR
    DBT --> TR
```

All tables are **Apache Iceberg** on S3 (SeaweedFS, an S3-compatible store, locally), with the catalog in Postgres, queryable from both Spark and Trino.

## How it works

1. **Capture.** Booking changes stream out of Postgres through Debezium (logical replication, ordered by LSN). Payment webhooks hit a FastAPI service that checks the HMAC signature and validates a strict contract. Bad payloads go to a dead-letter topic with the reason, and Kafka outages return `503` so the provider retries. `services/webhook/replay_dlq.py` re-posts dead letters that only failed on a known formatting slip (dry run by default).
2. **Land.** Every 15 seconds Spark writes raw records to **bronze**, then MERGEs into **silver**. Bookings are upserted by key, and an older LSN never overwrites a newer one. Payments are insert-only on `event_id`, so redeliveries disappear.
3. **Reconcile.** Spark re-checks only the bookings whose answer can have changed: ones that got new events in this batch, and ones whose SLA deadline just passed. Work per batch tracks batch size, not table size. Deadlines are judged on an **event-time watermark** (newest event seen minus 30s allowed lateness), not on when Spark happened to run. When traffic is quiet, the webhook writes a heartbeat into every `payments.raw` partition every 10 seconds (`HEARTBEAT_SECONDS`), so the watermark keeps moving and a missing payment is still flagged on time. It only moves as far as Debezium's heartbeat table shows the bookings topic has reached too, so a stalled Debezium can't cause timeouts on stale bookings.
4. **Track.** Results are diffed against stored exceptions and MERGEd into **gold** as new, still-open, resolved, or re-opened. Only new and re-opened exceptions alert (Kafka topic, plus Slack if configured). Each alert carries a `severity` (`critical` for a double charge, `high` for most, `medium` for an orphan payment) so a consumer can route it without a lookup.
5. **Backstop.** A nightly Airflow DAG re-runs the **same rule code** over the whole day with a wall-clock "now", catching anything the stream couldn't judge. It then runs Great Expectations on silver and builds dbt marts for finance.
6. **Maintain.** After each batch the stream reads the Iceberg snapshot summaries and logs how many data and delete files its MERGEs added. When any table has 20 open delete files (`COMPACT_DELETE_FILE_THRESHOLD`), or after 40 batches as a fallback, it compacts them and expires old snapshots, so reads stay fast; a nightly DAG does a fuller pass.

The design reasoning (why `foreachBatch` instead of a stream-stream join, why event time, how idempotency works) is in [docs/design-decisions.md](docs/design-decisions.md).

## Results

The traffic generator injects known faults at known rates, plus realistic noise: duplicate deliveries, out-of-order delivery, failed payment attempts, malformed payloads, and payments that arrive after the SLA but are valid. Because every injected fault is recorded, detection can be measured rather than claimed.

![Measured results](docs/images/results.png)

Measured on a laptop (Docker Desktop, single-node Spark in local mode) after 30 minutes of generated traffic. Exact output is in the evaluator's `results.md`.

| Metric | Full run | Steady state (last 15 min) |
|---|---|---|
| Injected faults detected (recall) | **321 / 321 (100%)** | **116 / 116 (100%)** |
| Open exceptions that were real faults (precision) | **100%, 0 false positives** | **100%, 0 false positives** |
| Late-but-valid payments auto-resolved | 30 / 30 | 13 / 13 |
| Detection latency p50 | 45s | **40s** |
| Detection latency p95 | 313s* | **79s** |
| Payment events processed | 4,777 | — |

\* The full-run p95 includes the first 15 minutes, before two performance fixes and a restart catch-up (see [design decisions](docs/design-decisions.md)). The steady-state column is the current version.

Per type (steady state), p50 / p95: duplicate charge 29s / 53s, amount mismatch 26s / 48s, currency mismatch 29s / 34s, orphan payment 50s / 67s, missing payment 53s / 97s, refund mismatch 63s / 102s. Deadline-based types take longer because they wait out the 30-second allowed lateness before judging.

To reproduce: run `docker compose run --rm evaluator` after the stack has generated traffic for 20+ minutes. Set `EVAL_SINCE_MINUTES=15` to score only the most recent window.
Set `EVAL_CSV=/out/history.csv` to also append the numbers to `evaluation/history.csv` (one row per fault type plus an `ALL` row, raw values), so runs before and after a change can be compared in one file.
Then `python evaluation/evaluate.py --compare evaluation/history.csv` prints the change in recall and p50/p95 per type between the last two runs (`--before`/`--after` pick others). It warns when the two runs scored different windows, and marks a p95 that rests on fewer than 20 detections.

In unit tests, a 15-minute simulated run with every fault type, pushed through the parsing and reconciliation code, finds **exactly** the injected faults: no misses, no false positives, and every late payment resolved (`tests/test_generator_end_to_end.py`).

## Run it locally

**Needs:** Docker Desktop (Windows, macOS, or Linux) with at least **12 GB of memory** assigned. On Windows, use the WSL 2 backend.

```bash
git clone https://github.com/Akrammujtaba/reconstream.git
cd reconstream
docker compose up -d --build        # first build takes ~10 minutes
docker compose ps                   # wait until services are healthy / exited 0
```

The generator starts automatically at 2 bookings per second. To change the rate: `GEN_RATE=5 docker compose up -d generator`.

To demo one scenario at a time, stop the generator and run it with `--only` (noise like duplicate deliveries stays on, so you can see the one fault caught and the noise ignored):

```bash
docker compose stop generator
docker compose run --rm generator --only DUPLICATE_CHARGE --fault-scale 5
```

| What | Where |
|---|---|
| Grafana dashboard | http://localhost:3000 (opens on the ReconStream dashboard) |
| Airflow | http://localhost:8081 (admin / admin) |
| Spark UI | http://localhost:4040 |
| Trino | http://localhost:8080 |
| Object storage browser (SeaweedFS filer) | http://localhost:8888 |
| Kafka (from host) | localhost:29092 |

**Query the lakehouse:**

```bash
docker compose exec trino trino --catalog lake
```
```sql
SELECT exception_type, status, count(*) AS n, sum(amount_at_risk_cents) / 100.0 AS at_risk
FROM gold.recon_exceptions GROUP BY 1, 2 ORDER BY 1, 2;
```

More questions finance would ask (open exposure by currency, slowest-to-resolve types, the ops queue, detection speed, duplicate-charge refunds) are in [docs/queries.md](docs/queries.md).

**Watch alerts as they fire:**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic recon.alerts
```

Every message has the same 13 fields, nulls included. The contract is [docs/alert.schema.json](docs/alert.schema.json), and CI validates real alerts against it.

**Run the nightly pipeline now:** in Airflow, trigger `reconstream_nightly` with config `{"full": true}`. This runs batch reconciliation, Great Expectations, and dbt. After it finishes, `lake.marts.fct_daily_reconciliation` holds the finance view, and `lake.marts.fct_open_exception_aging` shows open exposure by type and age (0-1h, 1-24h, 1-7d, 7d+).

**Measure it:** `docker compose run --rm evaluator`

**Stop:** `docker compose down` (keeps data) or `docker compose down -v` (deletes everything and starts fresh next time).

## Testing

```bash
pip install -r requirements-dev.txt     # needs Java 17 for local Spark
pytest                                  # 208 tests (10 need dbt-duckdb)
cd dbt && dbt seed --target ci --profiles-dir . && dbt build --target ci --profiles-dir .
```

- **Rules:** each of the six exception types, plus the cases that must *not* fire: duplicate delivery vs. real double charge, pending and deleted bookings, refunds after partial charges
- **Stream processor:** a multi-batch scenario where a missing payment is flagged on event time and then auto-resolved by a late payment; wall-clock lag that must not create false timeouts; restart recovery of the watermark; heartbeats flagging a missing payment with no other traffic, but only once every partition has caught up, and a quiet or stalled Debezium (or a capped batch) holding them back
- **Generator to rules, end to end:** a simulated run's detections compared against the ground truth
- **Webhook:** signature check, every contract violation going to the DLQ, Kafka outage returning `503`
- **DLQ replay:** records the webhook dead-lettered are fixed only when every error matches a known fixer, then re-posted through the webhook; real errors and future-dated events stay put
- **dbt:** 23 data tests on DuckDB fixtures, including SCD2 integrity and no booking left open as both `DUPLICATE_CHARGE` and `MISSING_PAYMENT`, plus a dbt unit test pinning the aging buckets in `fct_open_exception_aging` at their exact edges
- **Alert contract:** alerts for all six exception types, built by the real reconcile path, are validated against `docs/alert.schema.json`, so a renamed or dropped field fails CI instead of a pager or Slack consumer
- **Alert rules:** every metric, label and label value in `infra/prometheus/alerts.yml` must show up in what the stream and the webhook actually expose, so a rename can't leave a page that never fires
- **Finance queries:** every query in `docs/queries.md` runs unchanged on the DuckDB fixtures and is checked against hand-computed answers, so the docs break the build instead of breaking for finance
- **Schema contract:** the dbt CI fixtures must have exactly the columns of the Iceberg tables in `reconstream/tables.py` (parsed by Spark), with every non-string column declared as the same type, and every Great Expectations check must name a real column, so dbt can't pass CI on a table shape Spark no longer writes
- **dbt incremental:** `fct_recon_exceptions` is rebuilt from changed rows only; a pytest runs dbt twice on DuckDB and checks that resolves, new exceptions, and late-committing writes all land
- **CI** (GitHub Actions): lint, unit tests, dbt build, Airflow DAG import, Docker build, Terraform validate

## Repository layout

```
reconstream/          Spark code: parsing, rules, stream processor, Iceberg writes
  jobs/               spark-submit entry points: streaming, batch, quality, maintenance
services/webhook/     FastAPI payment webhook receiver
generator/            traffic simulator with fault injection and ground truth
airflow/dags/         nightly reconciliation and maintenance DAGs
dbt/                  staging, finance marts, snapshot, tests, CI fixtures
evaluation/           scores the live pipeline against injected faults
infra/                Postgres, Debezium, Spark, Airflow, Trino, Prometheus, Grafana, Terraform
tests/                208 unit and scenario tests
```

## What's next

Planned improvements are tracked in [ROADMAP.md](ROADMAP.md).

## Taking it to production

- **AWS:** `infra/terraform` provisions the S3 lake bucket, Glue catalog databases, an EMR Serverless Spark application, and least-privilege IAM. Kafka would move to MSK and Airflow to MWAA.
- **Scale:** partition `silver.payments` by `bucket(booking_id)` so the per-batch semi-joins prune files, and move compaction to a separate job so it never pauses the stream.
- **Idle watermark:** in a quiet period heartbeats move the watermark only as far as both sources have shown: the webhook's heartbeats for `payments.raw`, and Debezium's one-row `public.debezium_heartbeat` table for bookings (its change events come through the WAL behind every earlier bookings commit). A stalled Debezium therefore holds timeouts back instead of judging bookings on stale state. When real payment traffic moves the watermark, the bookings side is still not checked; the nightly run is the backstop there.
- **Rules:** SLAs can already differ per currency (`RECON_SLA_MINUTES_BY_CURRENCY`, e.g. `INR=5`), and refund rounding can be absorbed with `RECON_REFUND_TOLERANCE_CENTS` (default 0, exact match); per-market refund policies, multi-currency FX tolerance, and per-merchant SLAs would come from a config table rather than code constants.

## License

MIT
