"""Turn raw Kafka records into typed, de-duplicated rows.

Every function here takes and returns plain DataFrames so it can be unit tested
without Kafka or Iceberg.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from reconstream.schemas import DEBEZIUM_BOOKING_ENVELOPE, PAYMENT_EVENT

PAYMENT_TYPES = ("payment.captured", "payment.failed", "refund.succeeded")


def parse_booking_changes(raw: DataFrame) -> DataFrame:
    """Debezium envelope -> one row per change.

    Deletes keep the `before` image and are flagged with is_deleted, so the
    silver table can soft-delete instead of losing history.
    """
    env = F.from_json(F.col("value").cast("string"), DEBEZIUM_BOOKING_ENVELOPE)
    parsed = raw.select(env.alias("e"), F.col("timestamp").alias("kafka_ts"))
    row = F.coalesce(F.col("e.after"), F.col("e.before"))

    def ts(field: str):
        return F.to_timestamp(row.getField(field))

    return parsed.where(F.col("e").isNotNull() & row.isNotNull()).select(
        row.getField("booking_id").alias("booking_id"),
        row.getField("guest_id").alias("guest_id"),
        row.getField("listing_id").alias("listing_id"),
        row.getField("status").alias("status"),
        row.getField("amount_cents").alias("amount_cents"),
        row.getField("currency").alias("currency"),
        ts("created_at").alias("created_at"),
        ts("confirmed_at").alias("confirmed_at"),
        ts("cancelled_at").alias("cancelled_at"),
        ts("updated_at").alias("updated_at"),
        (F.col("e.op") == F.lit("d")).alias("is_deleted"),
        F.col("e.source.lsn").alias("source_lsn"),
        F.col("e.op").alias("cdc_op"),
        F.col("kafka_ts"),
    )


def latest_booking_per_key(changes: DataFrame) -> DataFrame:
    """Keep only the newest change per booking within a micro-batch.

    Ordering uses the Postgres LSN, which is strictly increasing, rather than
    updated_at, which can tie or go backwards if application clocks drift.
    """
    w = Window.partitionBy("booking_id").orderBy(
        F.col("source_lsn").desc_nulls_last(), F.col("kafka_ts").desc()
    )
    return changes.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def parse_payment_events(raw: DataFrame) -> DataFrame:
    """Webhook JSON -> typed payment events, de-duplicated on event_id.

    The payment provider can deliver the same event more than once. Duplicates
    share an event_id, so they collapse here and again on MERGE into silver.
    """
    evt = F.from_json(F.col("value").cast("string"), PAYMENT_EVENT)
    parsed = raw.select(evt.alias("p"), F.col("timestamp").alias("kafka_ts")).select(
        F.col("p.event_id").alias("event_id"),
        F.col("p.type").alias("event_type"),
        F.col("p.payment_id").alias("payment_id"),
        F.col("p.booking_id").alias("booking_id"),
        F.col("p.amount_cents").alias("amount_cents"),
        F.col("p.currency").alias("currency"),
        F.to_timestamp("p.occurred_at").alias("occurred_at"),
        F.to_timestamp("p.received_at").alias("received_at"),
        F.col("kafka_ts"),
    )
    valid = (
        F.col("event_id").isNotNull()
        & F.col("payment_id").isNotNull()
        & F.col("booking_id").isNotNull()
        & F.col("occurred_at").isNotNull()
        & F.col("event_type").isin(*PAYMENT_TYPES)
    )
    w = Window.partitionBy("event_id").orderBy(F.col("kafka_ts").asc())
    return (
        parsed.where(valid)
        .withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .drop("_rn")
    )


# Heartbeats: {"type": "heartbeat", "emitted_at": ..., "partition": p, "partitions": n}.
# The webhook writes one into every partition of the payments topic every few
# seconds, so the event-time watermark keeps moving when there is no real traffic.
HEARTBEAT = "heartbeat"


def is_heartbeat():
    """True for heartbeat records. Real payment events and Debezium envelopes have
    no top-level "type" of "heartbeat", so they are never matched."""
    kind = F.get_json_object(F.col("value").cast("string"), "$.type")
    return F.coalesce(kind == F.lit(HEARTBEAT), F.lit(False))


def parse_heartbeats(raw: DataFrame) -> DataFrame:
    """Newest heartbeat per (topic, partition) in this batch.

    Kafka keeps order within a partition, so reading a heartbeat stamped T from
    partition p means every event written to p before T has been read too. That
    is only true per partition, which is why the partition comes from Kafka
    metadata (where the record actually landed), not from the payload.
    """
    body = F.col("value").cast("string")
    return (
        raw.where(is_heartbeat())
        .select(
            "topic",
            "partition",
            F.to_timestamp(F.get_json_object(body, "$.emitted_at")).alias("emitted_at"),
            F.get_json_object(body, "$.partitions").cast("int").alias("partitions"),
        )
        .where(F.col("emitted_at").isNotNull())
        .groupBy("topic", "partition")
        .agg(F.max("emitted_at").alias("emitted_at"), F.max("partitions").alias("partitions"))
    )


def parse_bookings_heartbeat(raw: DataFrame) -> DataFrame:
    """Newest `beat_at` from change events of Debezium's heartbeat table.

    Debezium runs `heartbeat.action.query` every 10 seconds, an upsert of the one
    row in `public.debezium_heartbeat` stamped with the database's `now()`. That
    write goes through the WAL like any bookings commit, and Debezium reads the
    WAL in commit order. So when its change event shows up with beat_at = T,
    every bookings change committed before T has already been handed to Kafka.

    Why not `__debezium-heartbeat.<prefix>`: that record's `ts_ms` is the
    connector's clock when it emitted the heartbeat, not the commit time of
    anything it has read from the WAL. It shows Debezium is alive, not that it
    has caught up.
    """
    beat_at = F.to_timestamp(
        F.get_json_object(F.col("value").cast("string"), "$.after.beat_at")
    )
    return raw.select(beat_at.alias("beat_at")).agg(F.max("beat_at").alias("beat_at"))
