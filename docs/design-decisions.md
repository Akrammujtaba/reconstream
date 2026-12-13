# Design decisions

Why ReconStream is built the way it is, written as the questions a reviewer or interviewer would ask.

---

### Why `foreachBatch` + MERGE instead of a Spark stream-stream join?

A stream-stream join emits each match once, in append mode. Reconciliation needs results that **change later**: a `MISSING_PAYMENT` must resolve when a late payment arrives, and a resolved exception must re-open if something breaks again. That is state that gets updated, not appended.

So each micro-batch first lands data in Iceberg, then re-evaluates the affected bookings against the full silver tables and MERGEs the outcome into `gold.recon_exceptions`. The stored table becomes the state, which also makes it queryable and survives restarts, unlike in-memory streaming state.

### Why judge deadlines on event time and not wall-clock time?

If Spark falls behind by 10 minutes, wall-clock "now" would make every booking confirmed in that window look unpaid, which is a flood of false alarms caused by our own lag. The watermark is the **newest event time seen minus 30 seconds of allowed lateness**. A booking is flagged only when the data itself shows the SLA has passed. `test_wall_clock_alone_does_not_trigger_timeouts` covers this.

The trade-off: with no traffic the watermark stops, so timeouts wait for the next event. Heartbeats fix that (next question), and the nightly batch is still the backstop.

### How do heartbeats keep the watermark moving without breaking event time?

Every 10 seconds the webhook writes `{"type": "heartbeat", "emitted_at": ..., "partitions": 3}` into each partition of `payments.raw`. Kafka keeps order per partition, so once the stream reads a heartbeat stamped T from a partition, everything the webhook wrote there before T has been read too. That makes T a safe event time for that partition, even with no payments.

- **Only per partition.** One partition can lag another (Spark splits `maxOffsetsPerTrigger` across partitions), so the stream takes the **oldest** of the newest heartbeats, and ignores heartbeats until every partition has sent one. A fast partition can't push the watermark past events still waiting in a slow one.
- **Same lateness.** The heartbeat time goes through the same "minus 30 seconds" as real events. That also covers a request stamped just before a heartbeat but written just after it.
- **Never ahead of us.** The heartbeat time is capped at the stream's own clock. A webhook clock running fast would otherwise make every open booking look overdue, which is why future-dated events are rejected too.
- **Not data.** Heartbeats skip bronze and silver and don't count as input rows, so they don't trigger compaction. A heartbeat-only batch runs reconciliation only when the watermark actually moved, and then checks just the bookings whose deadline it crossed.
- **Still event time.** If Spark falls behind, it reads old heartbeats with old timestamps, so lag still cannot create false timeouts.

Those heartbeats only prove the payments topic is caught up. The bookings side is covered by Debezium's heartbeat table (two questions down): heartbeats move the watermark only as far as **both** sides have shown.

### How does the bookings side prove it is caught up?

Debezium upserts the one row in `public.debezium_heartbeat` every 10 seconds, stamped with the database's `now()`, and the stream reads that table's change topic, `pg.public.debezium_heartbeat`. The write goes through the WAL like any bookings commit, and Debezium reads the WAL in commit order, so a change event with `beat_at` = T means every bookings change committed before T has already been sent to Kafka. The heartbeat watermark is then the older of the payments time and the bookings time.

- **Why not `__debezium-heartbeat.pg`?** Its `ts_ms` is the connector's clock when it emitted the heartbeat, not the commit time of anything it has read from the WAL. It shows the connector is alive, not that it has caught up, which matters most when Debezium is behind. That topic is still not subscribed.
- **A stalled Debezium blocks heartbeat timeouts.** With no new `beat_at`, payments heartbeats alone can't move the watermark, so a booking change Debezium hasn't delivered can't be judged on stale state. Real events still move it as before.
- **Different topics, no ordering.** Kafka orders within a partition only. Spark's `maxOffsetsPerTrigger` can read the tiny heartbeat topic in full while leaving a bookings backlog half read, so a bookings heartbeat in a batch that hit the cap is skipped; the next one comes 10 seconds later. Under the cap, Spark read everything that existed when the batch was planned. The Connect producer finishing sends to two topics out of order is a millisecond window, which the 30 seconds of allowed lateness covers.
- **Same rules as the payments side.** Capped at our own clock (the database clock could run fast), not data (no bronze, no input rows), and not restored after a restart: a new one arrives within 10 seconds.
- **Can be turned off.** `BOOKINGS_HEARTBEAT_TOPIC=""` goes back to payments heartbeats alone, for a source that has no heartbeat table.

The limit that's left: when real payment traffic moves the watermark, the bookings side still isn't checked, same as before. A booking change that arrives late then resolves the exception, and the nightly batch is the backstop.

### Why does Debezium write to a heartbeat table?

WAL is shared by the whole Postgres server, but a replication slot only moves forward when Debezium confirms a change from its own database. The same server also hosts the Iceberg catalog and Airflow metadata, which write all the time. If bookings go quiet, the slot keeps pointing at the last booking change and Postgres has to keep every WAL segment written since, until the disk fills.

`heartbeat.interval.ms` alone doesn't fix that: it makes Debezium emit heartbeat records, but there is still no change from `bookings` to confirm. So every 10 seconds Debezium also runs `heartbeat.action.query`, an upsert of the single row in `public.debezium_heartbeat`. That table is in the publication and the connector's include list, because with `pgoutput` a write to an unpublished table sends Debezium nothing.

- **One row.** The query is `INSERT ... ON CONFLICT (id) DO UPDATE`, so the table never grows.
- **Never data.** Debezium writes to `__debezium-heartbeat.pg` and `pg.public.debezium_heartbeat`. The stream subscribes to the second one only for its timestamps (previous question). Data processing is filtered to the bookings and payments topics, so neither heartbeat topic can count as input, land in bronze, or be parsed as a booking.
- **Tested without a stack.** `tests/test_debezium_connector.py` checks that every captured table is created and published, that the action query hits the heartbeat table, and that the heartbeat table's topic is the only heartbeat topic subscribed.
- **Existing volumes.** `01-init.sql` only runs on a fresh `pgdata` volume. On an old one, create the table and run `ALTER PUBLICATION reconstream_pub ADD TABLE public.debezium_heartbeat`, or `docker compose down -v`.

### How is a duplicate *delivery* different from a duplicate *charge*?

- **Duplicate delivery:** the provider sends the same event twice. Same `event_id`, so it is the same money. It is collapsed by `event_id` when parsed and again by the insert-only MERGE into silver. It is counted in metrics, never flagged.
- **Duplicate charge:** two different `payment_id`s captured for one booking. That is two charges and a real `DUPLICATE_CHARGE`.

Captures are also de-duplicated on `payment_id`, in case a provider ever emits two events for one capture.

### Why allow a refund tolerance, and why is it off by default?

Providers round partial refunds (FX conversion, fee splits), so an exact `refunded != captured` check can raise a `REFUND_MISMATCH` for a single cent that nobody in finance will chase. `RECON_REFUND_TOLERANCE_CENTS` lets a difference of up to N cents, short or over, count as a full refund. The default is 0, so behaviour only changes when someone opts in, and a missing refund is still flagged in full. Because it is a plain threshold in `reconcile()`, raising it on a running system resolves the 1-cent exceptions already open the next time their booking is evaluated: the first batch after a restart re-checks the full horizon, and the nightly batch re-checks everything. A bad value (negative, not a whole number) fails at startup, like the SLA overrides.

The same goes for every numeric setting in `Settings.from_env`. Each one is read through `env_int` with a lowest legal value, and anything below it, or anything that is not a whole number, stops the job at startup with the variable's name in the error. The reason is that the dangerous values don't crash anything. `RECON_SLA_MINUTES=0` makes every confirmed booking a `MISSING_PAYMENT` on the next batch, and a negative `RECON_ALLOWED_LATENESS_SECONDS` puts the watermark ahead of the data, so timeouts fire before late events land. Both would just produce wrong alerts. The bounds: SLA, horizon, trigger interval and max offsets must be at least 1; lateness, `STREAM_COMPACT_EVERY_BATCHES` and `COMPACT_DELETE_FILE_THRESHOLD` can be 0 (no grace, or that compaction trigger turned off).

### Why is alert severity copied into Python instead of read from the dbt seed?

The dbt seed `exception_types.csv` owns severity and owner per type, but the Spark image ships only the `reconstream` package, and reading a CSV from another project at runtime is a hidden deploy dependency. So `EXCEPTION_SEVERITY` in `reconcile.py` is a copy, and `tests/test_store.py` reads the seed and fails if the two differ or a type has no severity. Severity is added as a CASE expression, not a join, because it is six fixed rows. A type with no mapping alerts as `unknown` instead of being dropped.

### Why publish a JSON Schema for `recon.alerts`?

The topic has consumers this repo doesn't own (a pager, a Slack router), so the message shape is an API. `docs/alert.schema.json` pins it: all 13 fields required, no extra fields, amounts as integers, severity from a fixed list. `tests/test_alert_schema.py` builds one alert per exception type through the real reconcile, plan and `alert_messages` path and validates each one, so renaming `severity` or dropping `due_at` breaks CI.

Writing the schema surfaced a real gap. Spark's `to_json` drops null fields by default, so a `MISSING_PAYMENT` alert arrived with no `payment_currency` key and an `ORPHAN_PAYMENT` with no `booking_currency`. A consumer reading `msg["payment_currency"]` would crash on exactly those alerts. `alert_messages` now passes `ignoreNullFields=false`, so every message has the same keys and "doesn't apply" is an explicit null. `exception_type` is left as an open string rather than an enum, for the same reason a type with no severity alerts as `unknown`: a new type should reach consumers, not be rejected by them.

### Why count opened and resolved exceptions per type?

The total opened-vs-resolved panel hides which type is piling up. Lots of `MISSING_PAYMENT` that open and then resolve is normal late-payment noise; `DUPLICATE_CHARGE` opening with nothing resolving is money a human has to chase. So each batch counts its plan rows by type and change, and the stream pushes `reconstream_exception_changes_total{exception_type, change}`. "Opened" means new or re-opened, the same rows that alert; an exception that is simply still open is not counted. The dashboard panel plots opened above zero and resolved below it, per 15 minutes. Like `reconstream_events_total`, it is a running total held in a Gauge, because the Pushgateway keeps the last pushed value and `increase()` handles the reset after a restart. `tests/test_observability.py` also fails if a dashboard query names a metric the code no longer emits, since that would leave a panel empty without any error.

### How does a flapping exception stop paging on every flip?

An exception that resolves and re-opens again and again (a booking amount edited back and forth, say) used to alert on every re-open. Each page is the same problem, so after the first one they are noise. Now gold stores `last_alerted_at`, and `plan_exception_changes` splits "opened" from "alert". A re-open always counts as opened: `reopen_count` goes up, and it shows in `new_exceptions` and `reconstream_exception_changes_total`. It only pages if the last alert is at least `RECON_REALERT_COOLDOWN_MINUTES` old. Re-opens held back this way are counted as `reconstream_events_total{kind="suppressed_realerts"}`, so the flapping stays visible on the dashboard even when nobody gets paged. A brand-new exception always alerts.

The cooldown is measured on the wall clock the stream stamps as `evaluated_at`, not on event time, because it is about how often a human gets paged, not about when the money moved. The default is 0, which alerts on every re-open like before, so the measured detection results don't change unless someone turns it on. Rows written before the column existed have no alert time and are treated as never alerted, so the first re-open after an upgrade still pages. `ensure_tables` adds the column to an existing gold table with `ALTER TABLE ... ADD COLUMN` (a metadata-only change in Iceberg), since `CREATE TABLE IF NOT EXISTS` leaves an old table as it was.

### Why test the Prometheus alert rules against the code?

A dashboard panel on a dead metric is at least visibly empty. An alert rule on one just returns no series and never fires, and nothing complains. So `tests/test_observability.py` reads each rule in `infra/prometheus/alerts.yml` and checks every `reconstream_*` and `webhook_*` selector against what would really be scraped: the stream's Pushgateway snapshot, and the webhook's own `/metrics` after the test posts one good and one bad delivery. The metric name and each label must exist, and an exact label value must be one the code emits (`outcome="rejected"`) or, for `exception_type`, one of the six types in the dbt seed, since the stream only exposes types it has seen. Regex matchers are only checked by label name. A second test feeds it a renamed metric and a wrong outcome to prove the parsing catches them. When it was added, all four existing rules passed.

### Why check the dbt fixtures against the Spark DDL?

dbt in CI never sees the real tables. It builds on DuckDB from CSV copies of silver and gold in `dbt/seeds/ci_fixtures`, which is what makes it fast and runnable without a stack. The catch is that those CSVs are a second copy of the schema. Rename `occurred_at` in `reconstream/tables.py` and forget the CSV, and every dbt test stays green while the nightly run fails on the real table. A type can drift the same way: a column DuckDB reads as text because its fixture rows are empty still passes, but tests a different thing.

`tests/test_schema_contract.py` closes that loop. For every table dbt reads with `source()`, it has Spark parse the column list from the DDL, then checks that the fixture has exactly those columns and that every non-string column is declared in `_fixtures.yml` with the matching DuckDB type (`BIGINT` to `bigint`, `INT` to `integer`, and so on). Strings may be left out, since DuckDB reads CSV text as `varchar` anyway. Because dbt already fails if a model names a column the fixture lacks, fixture = DDL means models = DDL too. The same file checks that every Great Expectations check names a column the silver table really has; the GX unit tests build their own small DataFrames, so they would not notice. A negative test feeds it a renamed column, a narrowed type and a missing declaration to prove it fails on each. All three tables matched when it was added.

### What makes every write idempotent?

Spark can replay a micro-batch after a crash, so every write must be safe to repeat:

| Table | Key | Rule |
|---|---|---|
| silver.bookings | `booking_id` | update only if the incoming Postgres **LSN** is newer |
| silver.payments | `event_id` | insert-only |
| gold.recon_exceptions | `sha256(booking_id, type)` | deterministic id, upsert |
| bronze | — | append-only, at-least-once by design |

Bookings are ordered by **LSN** rather than `updated_at` because LSNs strictly increase, while application timestamps can tie or go backwards with clock drift.

Bronze is deliberately at-least-once. It is a replay log, and making it exactly-once would mean a MERGE over a growing table every few seconds. Nothing reads bronze without de-duplicating.

### How does per-batch work stay flat as the tables grow?

The first version re-checked every booking from the last 6 hours on every micro-batch. On a real run, batch time climbed from 7s to 50s within minutes, because the work grew with the table rather than with the batch.

An exception can only change for two reasons: new data arrived for that booking, or its deadline passed. So each batch evaluates exactly those bookings:

- **touched:** booking ids in this batch's CDC changes or payment events
- **newly due:** bookings whose `confirmed_at`, `cancelled_at`, or first capture plus the SLA falls between the previous watermark and the new one

Those windows are contiguous, so no deadline is skipped. After a restart, the first batch catches up over the full horizon.

The SLA can differ per currency (`RECON_SLA_MINUTES_BY_CURRENCY=INR=5`), because slower payment rails would otherwise raise false `MISSING_PAYMENT` alerts. That makes the deadline `ts + CASE currency ...`, which Iceberg cannot prune on, so the scan first filters the raw timestamp with the shortest and longest SLA (prunable), then applies the exact per-currency deadline. `test_per_currency_sla_is_honoured_by_the_deadline_scope` covers a booking that is due only through this scan.

### What was the hardest bug?

After making batches faster, detection silently dropped to zero while every unit test still passed. The cause was in how Spark and Iceberg cache tables:

- `foreachBatch` runs each micro-batch in a **cloned Spark session** with its own catalog instance.
- The MERGEs ran in that cloned session, but the reconciliation read the tables through the **main** session.
- The main session's Iceberg catalog was caching the tables from startup, when they were empty. That cache only expires after 30 seconds without access.
- While batches took 40+ seconds the cache kept expiring, so reads happened to be fresh. Once batches dropped to about 10 seconds the cache never expired, and every reconciliation read empty tables.

The fix is `cache-enabled=false` on the catalog, so every read loads the current snapshot. The lesson: a performance fix can change correctness when caches have time-based expiry, so a live end-to-end measurement (the evaluator) is needed on top of unit tests.

### Why merge-on-read Iceberg tables, and what does it cost?

Copy-on-write would rewrite whole data files on every MERGE. Merge-on-read writes small delete files instead, so streaming writes are cheap. The cost is read amplification: every batch adds files and delete files, and every read has to open them. So the stream itself runs `rewrite_data_files`, `rewrite_position_delete_files`, and `expire_snapshots`, and `reconstream_maintenance` does a fuller pass (including `rewrite_manifests`) nightly.

In-stream compaction is triggered by the cost it removes, not by a timer. After each batch the processor reads the newest snapshot summary of each table it MERGEs into (one metadata query, no manifest scan) and logs `added_data_files`, `added_delete_files`, and `open_delete_files`. When any table reaches `COMPACT_DELETE_FILE_THRESHOLD` open delete files (default 20, a starting point, not a tuned value) it compacts. `STREAM_COMPACT_EVERY_BATCHES` (40) stays as a fallback, since bronze and insert-only payments grow data files without ever getting deletes. Compaction snapshots (`replace`) are not counted as growth, and a failed compaction falls back to the batch count instead of retrying every batch. Whether this lowers batch time has not been measured yet; that needs a live run.

`write.merge.isolation-level = snapshot` reduces commit conflicts between the streaming job and the nightly batch, which both write to gold. Conflicts that still happen are retried by Airflow.

### Why does a streaming system need a nightly batch job?

The stream only re-checks bookings inside its 6-hour horizon, and only when events arrive. The nightly job runs the **same `reconcile()` function** with a wall-clock "now" over the full day. That catches quiet periods, very late data, and anything missed during an outage. Because the code is shared, the two paths cannot disagree about what counts as an exception.

### Why reject bad webhooks to a DLQ, and why return 503 on Kafka errors?

- **Contract failures** (bad currency, negative amount, missing field, unknown type) are not retryable, so they get a `400` and go to `payments.dlq` with the reason for someone to inspect, instead of disappearing.
- **Kafka failures** are temporary, so the webhook returns `503`. The provider retries, and because the event keeps its `event_id`, the retry is harmless.
- **The `202` is only sent after the broker acknowledges** (`acks=all`, idempotent producer), so an accepted event is never lost.
- **Replaying dead letters** (`services/webhook/replay_dlq.py`): some rejects are a provider formatting slip, like `"currency": "usd"`. Leaving them out would later surface as a false `MISSING_PAYMENT`. The tool fixes a record only when *every* error on it belongs to one known fixer, checks the result against the same contract, and re-posts it **through the webhook** with a fresh signature rather than writing to Kafka. That way the replay gets the same validation and future-date check as live traffic. Re-running is safe because silver merges payments on `event_id`. Treating naive timestamps as UTC is a fixer too, but it is opt-in (`--fix naive_utc_timestamp`): a wrong zone guess would move event time by hours, so someone has to confirm it with the provider first.

### Why is `fct_recon_exceptions` incremental, and why the lookback?

`gold.recon_exceptions` never deletes rows; resolved exceptions stay for history. A full rebuild re-reads and rewrites all of it every night to pick up one day of changes, and that cost keeps growing. So the mart is a dbt incremental model keyed on `exception_id` (`delete+insert`, which both dbt-trino and dbt-duckdb support).

The filter is `last_evaluated_at`, because the gold MERGE sets it on every insert, update, and resolve. It can't be a strict "newer than the max already loaded", though. `evaluated_at` is stamped when a writer *starts* its batch, not when the MERGE commits, so a stream batch can stamp 10:00 and commit after the nightly batch already wrote 10:02. Those stream rows would be skipped forever. The model re-reads the last `recon_exceptions_lookback_minutes` (default 60) behind the max; reading a row twice is harmless since it replaces by key.

The cost: rows outside the window are not re-joined to the seeds. After editing `exception_types.csv` or `fx_rates.csv`, or the first time this model runs on a table built by the old full-rebuild version (it lacks `last_evaluated_at`), run `dbt build --full-refresh -s fct_recon_exceptions`. `tests/test_dbt_incremental.py` runs dbt twice on DuckDB to check the change, the late commit, and that out-of-window rows really aren't re-read.

### How old is an open exception, and why not use `seconds_open` for that?

`fct_open_exception_aging` groups open exceptions by type and age bucket (0-1h, 1-24h, 1-7d, 7d+) with USD exposure, like an accounts-receivable aging report. Money stuck for a week needs a different conversation than money stuck for ten minutes.

`seconds_open` can't drive it. For an open exception it runs up to that row's own `last_evaluated_at`, and the stream only re-evaluates bookings that got new events or just hit a deadline. An untouched open exception keeps an old `last_evaluated_at` until the nightly batch re-checks everything, so its `seconds_open` stops growing and the oldest problems would look the youngest. The mart instead ages every row to one shared point: the newest `last_evaluated_at` in the whole table, which is how far the data is known to be current. Not `current_timestamp`, so a rebuild with no new data gives the same answer, and a stalled pipeline doesn't age exceptions it may already have resolved without telling us.

The bucket edges are lower-inclusive (exactly one hour is `1-24h`). A dbt unit test pins each edge with fixed rows, including an open row with a stale `last_evaluated_at` and a resolved row that sets the "as of" but isn't counted. The nightly DAG skips unit tests (`--exclude-resource-type unit_test`); they run in CI, where they belong.

### Why a JDBC catalog in Postgres instead of Hive Metastore or a REST catalog?

Spark and Trino both support Iceberg's JDBC catalog, and it reuses the Postgres that is already running. That means no extra service to operate locally. In AWS the same tables would use the Glue catalog, which `infra/terraform` provisions. One limitation: the JDBC catalog has no views, so dbt staging models are ephemeral (inlined as CTEs).

### How is "it works" measured rather than claimed?

The generator writes every injected fault to `audit.injected_faults`, with the time it became detectable. The evaluator compares that to `gold.recon_exceptions` and reports recall, precision, and detection latency per type. Noise that must **not** alert (redeliveries, out-of-order events, failed attempts before success, late-but-valid payments) is mixed in, so precision is measured too.

### Why does the run comparison print warnings and not just deltas?

The open roadmap items (bucket partitioning, compaction in its own DAG) are "measure before and after" changes, so `evaluate.py --compare` reads two runs from `history.csv` and prints recall and p50/p95 change per type. A bare delta can mislead in two common ways, so it says so instead of leaving it to the reader:

- **Different windows.** A full run includes start-up and restart catch-up, a steady-state window (`EVAL_SINCE_MINUTES`) doesn't. In the results table, the same run gives a 313s p95 over the full 30 minutes and 79s over the last 15, partly because the window starts after start-up. Comparing a full run with a later steady-state run would credit a change with some of that gap. Windows that differ by more than a minute get a "not like-for-like" line.
- **Small samples.** With fewer than 20 detections a p95 is about the slowest single case, so one slow booking moves it a lot. Those cells get a `*`.

It runs on the CSV only, so it works on a laptop without Postgres or Trino.

### What would change at real scale?

- Partition `silver.payments` by `bucket(N, booking_id)` so the semi-joins on scope ids prune files.
- Run compaction as its own scheduled job instead of inside the stream, so it never pauses detection.
- Run on EMR Serverless or Kubernetes with checkpoints in S3 instead of local mode.
- Move SLAs (already configurable per currency through an env var) and refund policy into a config table so they can differ per market or merchant.
