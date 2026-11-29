"""Storage boundary for the stream processor.

`IcebergStore` is what runs in production. Tests use an in-memory store with
the same interface, so the processor's logic is tested without Iceberg.
"""

from __future__ import annotations

from datetime import datetime

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from reconstream import lakehouse
from reconstream.config import (
    BRONZE_EVENTS,
    GOLD_EXCEPTIONS,
    SILVER_BOOKINGS,
    SILVER_PAYMENTS,
)
from reconstream.reconcile import EXCEPTION_COLUMNS, EXCEPTION_SEVERITY

ALERT_COLUMNS = EXCEPTION_COLUMNS + ["severity", "evaluated_at", "detected_by"]

# Never expected (every type is in EXCEPTION_SEVERITY), but a new type added to
# reconcile without a severity should still alert rather than vanish or crash.
UNKNOWN_SEVERITY = "unknown"


def severity_column(exception_type: Column) -> Column:
    """Map an exception type to its severity as a CASE expression.

    A handful of fixed entries, so a CASE beats joining a lookup DataFrame:
    no extra shuffle and the mapping is visible in `explain()`.
    """
    items = iter(EXCEPTION_SEVERITY.items())
    etype, severity = next(items)
    expr = F.when(exception_type == etype, F.lit(severity))
    for etype, severity in items:
        expr = expr.when(exception_type == etype, F.lit(severity))
    return expr.otherwise(F.lit(UNKNOWN_SEVERITY))


def alert_messages(alerts: DataFrame) -> DataFrame:
    """Shape alert rows into Kafka key/value pairs.

    Keyed by booking_id so every alert for one booking lands on the same partition,
    in order. Severity rides along in the payload so a consumer (pager, Slack
    router) can decide who to wake without reading the dbt seed itself.

    `to_json` drops null fields by default, so a MISSING_PAYMENT alert would arrive
    without `payment_currency` and an ORPHAN_PAYMENT without `booking_currency`.
    Keeping nulls gives every message the same keys, which is what
    docs/alert.schema.json promises consumers.
    """
    return alerts.withColumn("severity", severity_column(F.col("exception_type"))).select(
        F.col("booking_id").alias("key"),
        F.to_json(F.struct(*ALERT_COLUMNS), {"ignoreNullFields": "false"}).alias("value"),
    )


class IcebergStore:
    def __init__(self, spark: SparkSession, catalog: str, kafka_bootstrap: str | None = None,
                 alerts_topic: str | None = None):
        self.spark = spark
        self.catalog = catalog
        self.kafka_bootstrap = kafka_bootstrap
        self.alerts_topic = alerts_topic

    def _t(self, name: str) -> str:
        return f"{self.catalog}.{name}"

    def bookings(self) -> DataFrame:
        return self.spark.table(self._t(SILVER_BOOKINGS))

    def payments(self) -> DataFrame:
        return self.spark.table(self._t(SILVER_PAYMENTS))

    def exceptions(self) -> DataFrame:
        return self.spark.table(self._t(GOLD_EXCEPTIONS))

    def append_bronze(self, raw: DataFrame, batch_id: int) -> None:
        lakehouse.append_bronze(raw, self._t(BRONZE_EVENTS), batch_id)

    def merge_bookings(self, latest: DataFrame, created_range: tuple | None = None) -> None:
        lakehouse.merge_bookings(latest, self._t(SILVER_BOOKINGS), created_range)

    def merge_payments(self, events: DataFrame, occurred_range: tuple | None = None) -> None:
        lakehouse.merge_payments(events, self._t(SILVER_PAYMENTS), occurred_range)

    def merge_exceptions(self, changes: DataFrame) -> None:
        lakehouse.merge_exceptions(changes, self._t(GOLD_EXCEPTIONS))

    def file_stats(self) -> dict[str, dict]:
        """Newest snapshot's file counts for each table the stream MERGEs into.

        Bronze is append-only and never gets delete files, so it is left out.
        """
        tables = (SILVER_BOOKINGS, SILVER_PAYMENTS, GOLD_EXCEPTIONS)
        return lakehouse.latest_file_stats(self.spark, {t: self._t(t) for t in tables})

    def maintain(self, older_than: datetime) -> None:
        """Compact small data files, fold in delete files, and drop old snapshots.

        Streaming MERGEs commit every few seconds; without this, file counts and
        table metadata grow every batch and reads keep getting slower.
        """
        cutoff = older_than.strftime("%Y-%m-%d %H:%M:%S")
        for table in (SILVER_BOOKINGS, SILVER_PAYMENTS, GOLD_EXCEPTIONS, BRONZE_EVENTS):
            self.spark.sql(
                f"CALL {self.catalog}.system.rewrite_data_files(table => '{table}', "
                "options => map('min-input-files', '2', 'delete-file-threshold', '1'))"
            ).collect()
            self.spark.sql(
                f"CALL {self.catalog}.system.rewrite_position_delete_files(table => '{table}')"
            ).collect()
            self.spark.sql(
                f"CALL {self.catalog}.system.expire_snapshots(table => '{table}', "
                f"older_than => TIMESTAMP '{cutoff}', retain_last => 10)"
            ).collect()

    def publish_alerts(self, alerts: DataFrame) -> None:
        if not (self.kafka_bootstrap and self.alerts_topic):
            return
        (
            alert_messages(alerts)
            .write.format("kafka")
            .option("kafka.bootstrap.servers", self.kafka_bootstrap)
            .option("topic", self.alerts_topic)
            .save()
        )
