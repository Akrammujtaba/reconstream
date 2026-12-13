# Roadmap

Planned improvements, roughly smallest first. Each one is a self-contained change with a test.

## Small (under an hour)

- [x] **Compact when delete files pile up, not on a fixed batch count.** After each MERGE, log how many data files and delete files it added (from the Iceberg snapshot summary). Trigger in-stream compaction when open position-delete files on a table cross a threshold (`COMPACT_DELETE_FILE_THRESHOLD`), keeping `compact_every_batches` as a fallback. Unit-test the trigger on both sides of the threshold. Suggested by a reader on LinkedIn: keep compaction cheap for the writer and watch file growth per MERGE. Measuring the effect on batch time needs a live run, so record that separately and don't claim a speedup from unit tests.
- [x] **Configurable SLA per currency.** Read SLA minutes from a small dict (e.g. INR bookings get 5 minutes) instead of one global value. Add a test in `tests/test_reconcile.py`.
- [x] **Partial-refund tolerance.** Let `REFUND_MISMATCH` ignore differences under a configurable amount (e.g. 1 cent from rounding). Test both sides of the threshold.
- [x] **Alert severity in Kafka messages.** Add `severity` (from the dbt `exception_types` seed) to the alert JSON in `store.publish_alerts`.
- [x] **Generator CLI flag for a single fault type.** `--only DUPLICATE_CHARGE` to demo one scenario at a time.
- [x] **Grafana panel: exceptions resolved vs. opened, by type.** Edit `infra/grafana/dashboards/reconstream.json`.
- [x] **dbt test: no booking has both DUPLICATE_CHARGE and MISSING_PAYMENT open.** Singular test in `dbt/tests/`.
- [x] **Webhook: reject events dated in the future** (more than 5 minutes ahead of server time). Add a test case.
- [x] **Evaluator: CSV output option** alongside the markdown table.

## Medium (a few sessions)

- [x] **Heartbeat events so the watermark advances when traffic is quiet.** Today timeouts wait for the next real event. Emit a heartbeat per Kafka partition and ignore it in parsing. [SubwayPulse](https://github.com/Akrammujtaba/subwaypulse) already does this; port the same approach.
- [ ] **Bucket-partition `silver.payments` by `booking_id`** and measure the effect on batch duration with the evaluator.
- [ ] **Move in-stream compaction to its own Airflow DAG** running every 15 minutes, and compare p95 latency before and after.
- [x] **Dead-letter replay tool.** Read `payments.dlq`, fix a known class of error, and re-post to the webhook.
- [x] **dbt incremental model** for `fct_recon_exceptions` instead of a full rebuild.
- [x] **Trino queries for finance:** a `docs/queries.md` with five useful questions (open exposure by currency, slowest-to-resolve types, and so on).

## Larger

- [ ] **Deploy the Spark jobs to EMR Serverless** using `infra/terraform`, with the Glue catalog instead of the JDBC catalog.
- [ ] **Load test at 20 bookings/sec** and document where the bottleneck moves.
- [ ] **Replace polling in the evaluator with a scheduled Airflow DAG** that writes results to an Iceberg table and a Grafana panel.

## Next (added once the local items above were done)

- [x] **Aging report for open exceptions.** A dbt mart with open exposure by type and age bucket (0-1h, 1-24h, 1-7d, 7d+), aged to one shared "as of" so rows the stream hasn't re-checked lately don't look younger than they are. Pin the bucket edges with a dbt unit test.
- [x] **Fail fast on bad numeric settings.** `RECON_SLA_MINUTES=0` would flag every confirmed booking at once, and a negative `RECON_ALLOWED_LATENESS_SECONDS` would put the watermark ahead of the data. Validate every numeric env var at startup like the SLA overrides already are, with a test per setting.
- [x] **Publish a JSON Schema for `recon.alerts`.** Consumers (pager, Slack router) need a contract. Add `docs/alert.schema.json` and a test that every message from `alert_messages` validates against it, so a renamed field breaks CI, not a consumer.

## Next, round 2

- [x] **Compare two evaluator runs.** `evaluate.py --compare evaluation/history.csv` prints recall and p50/p95 change per fault type between two runs, with no database needed. It warns when the runs were scored over different windows (full run vs steady state) and marks p95s that rest on fewer than 20 detections. Needed before the "measure the effect" items above can be reported honestly.
- [x] **Check Prometheus alert rules against emitted metrics.** `tests/test_observability.py` already fails if a dashboard panel names a metric the code no longer emits. Do the same for `infra/prometheus/alerts.yml`, because a renamed metric there means a page that never fires, which is worse than an empty panel.
- [x] **Debezium heartbeat on the bookings connector.** Set `heartbeat.interval.ms` and a `heartbeat.action.query` in `infra/debezium/bookings-connector.json` so a quiet bookings table doesn't make the replication slot hold WAL, and make sure the stream ignores the heartbeat topic. Test the connector config and the parsing side with unit tests.

## Next, round 3

- [x] **Check the dbt CI fixtures and GX suites against the Iceberg DDL.** dbt in CI builds on CSV copies of silver and gold, so a column renamed in `reconstream/tables.py` but not in the CSV leaves CI green and breaks the nightly run. Parse the DDL with Spark and fail if a fixture's columns or declared types differ, or if a Great Expectations check names a column that doesn't exist.
- [x] **Move the watermark with Debezium's heartbeat too.** Payments heartbeats prove `payments.raw` is caught up, but not the bookings topic. Read `__debezium-heartbeat.pg`, keep the newest heartbeat time per source, and let the watermark advance only as far as both sides have shown. Unit-test a quiet bookings side holding the watermark back and a stalled Debezium blocking timeouts. Done with the heartbeat table's change topic (`pg.public.debezium_heartbeat`) instead of `__debezium-heartbeat.pg`, whose `ts_ms` is the connector's clock at emit time, not a point in the WAL; see docs/design-decisions.md.
- [x] **Stop a flapping exception from paging every time.** An exception that resolves and re-opens again and again (say, a booking amount edited back and forth) alerts on each re-open today. Alert on re-open only if the last alert for that exception is older than a configurable cooldown (`RECON_REALERT_COOLDOWN_MINUTES`), still counting every re-open in `reopen_count` and the metrics. Test both sides of the cooldown in the stream processor tests.
