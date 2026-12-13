"""Runtime settings, read from environment variables so every job and container shares one source."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def env_int(name: str, default: str, *, minimum: int) -> int:
    """Read a whole-number env var and fail at startup if it is malformed or below `minimum`.

    A bare int() lets dangerous values through: RECON_SLA_MINUTES=0 makes every
    confirmed booking a MISSING_PAYMENT on the next batch, and a negative
    RECON_ALLOWED_LATENESS_SECONDS moves the watermark ahead of the data, so
    timeouts fire before late events can land. Neither crashes; both just
    produce wrong exceptions. Refusing to start is cheaper than a page storm,
    and the message names the variable so the fix is obvious.
    """
    raw = _env(name, default).strip()
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"bad {name}={raw!r}: expected a whole number") from None
    if value < minimum:
        raise ValueError(f"bad {name}={raw!r}: must be >= {minimum}")
    return value


def parse_sla_overrides(raw: str) -> dict[str, int]:
    """Parse per-currency SLA overrides such as "INR=5,EUR=3" into {"INR": 5, "EUR": 3}.

    Payment rails settle at different speeds (UPI/INR flows can lag card captures),
    so one global SLA either flags slow-but-healthy markets or waits too long on fast
    ones. A malformed value raises at startup instead of silently falling back to the
    default, because a typo here would quietly change what counts as an exception.
    """
    overrides: dict[str, int] = {}
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        currency, sep, minutes = part.partition("=")
        currency = currency.strip().upper()
        if not sep or len(currency) != 3 or not currency.isalpha():
            raise ValueError(f"bad SLA override {part!r}: expected CCY=MINUTES, e.g. INR=5")
        try:
            value = int(minutes)
        except ValueError:
            raise ValueError(f"bad SLA override {part!r}: minutes must be an integer") from None
        if value <= 0:
            raise ValueError(f"bad SLA override {part!r}: minutes must be positive")
        overrides[currency] = value
    return overrides


def parse_refund_tolerance(raw: str) -> int:
    """Parse RECON_REFUND_TOLERANCE_CENTS: a non-negative whole number of minor units.

    Like the SLA overrides, a bad value fails at startup. A negative tolerance would
    make every exact refund look like a mismatch, which is worse than no tolerance.
    """
    try:
        value = int(raw.strip() or "0")
    except ValueError:
        raise ValueError(f"bad refund tolerance {raw!r}: expected whole cents, e.g. 1") from None
    if value < 0:
        raise ValueError(f"bad refund tolerance {raw!r}: must be >= 0")
    return value


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str
    bookings_topic: str
    payments_topic: str
    alerts_topic: str
    catalog: str
    checkpoint_dir: str
    sla_minutes: int
    allowed_lateness_seconds: int
    horizon_minutes: int
    trigger_seconds: int
    max_offsets_per_trigger: int
    compact_every_batches: int
    pushgateway: str | None
    slack_webhook_url: str | None
    # Currency -> SLA minutes. Currencies not listed use `sla_minutes`.
    sla_minutes_by_currency: Mapping[str, int] = field(default_factory=dict)
    # Compact as soon as any table has this many open delete files (0 disables).
    compact_delete_file_threshold: int = 0
    # Refund vs. capture differences up to this many cents are not a REFUND_MISMATCH.
    refund_tolerance_cents: int = 0
    # Change topic of Debezium's heartbeat table. When set, heartbeats move the
    # watermark only as far as both this and the payments heartbeats have shown.
    # Empty means payments heartbeats alone (the default for Settings built in code).
    bookings_heartbeat_topic: str = ""
    # A re-opened exception alerts again only if its last alert is at least this
    # many minutes old. 0 alerts on every re-open (the behaviour before this setting).
    realert_cooldown_minutes: int = 0

    def sla_for(self, currency: str | None) -> int:
        """SLA minutes for a currency, falling back to the global default."""
        return self.sla_minutes_by_currency.get((currency or "").upper(), self.sla_minutes)

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            kafka_bootstrap=_env("KAFKA_BOOTSTRAP", "kafka:9092"),
            bookings_topic=_env("BOOKINGS_TOPIC", "pg.public.bookings"),
            payments_topic=_env("PAYMENTS_TOPIC", "payments.raw"),
            alerts_topic=_env("ALERTS_TOPIC", "recon.alerts"),
            catalog=_env("ICEBERG_CATALOG", "lake"),
            checkpoint_dir=_env("CHECKPOINT_DIR", "/checkpoints/reconstream"),
            sla_minutes=env_int("RECON_SLA_MINUTES", "2", minimum=1),
            # 0 is allowed (no grace for late events); negative would run ahead of the data.
            allowed_lateness_seconds=env_int("RECON_ALLOWED_LATENESS_SECONDS", "30", minimum=0),
            # 0 would mean a restarted stream re-checks no deadlines at all.
            horizon_minutes=env_int("RECON_HORIZON_MINUTES", "360", minimum=1),
            # 0 would run batches back to back, each one an Iceberg commit full of tiny files.
            trigger_seconds=env_int("STREAM_TRIGGER_SECONDS", "15", minimum=1),
            max_offsets_per_trigger=env_int("STREAM_MAX_OFFSETS_PER_TRIGGER", "20000", minimum=1),
            # Compact silver/gold every N non-empty batches (0 disables; nightly job still runs).
            compact_every_batches=env_int("STREAM_COMPACT_EVERY_BATCHES", "40", minimum=0),
            pushgateway=os.environ.get("PUSHGATEWAY_URL") or None,
            slack_webhook_url=os.environ.get("SLACK_WEBHOOK_URL") or None,
            sla_minutes_by_currency=parse_sla_overrides(_env("RECON_SLA_MINUTES_BY_CURRENCY", "")),
            # Every merge-on-read MERGE that updates rows adds a delete file, and every read
            # has to open all of them, so delete files are what actually slows the stream.
            # 20 is a starting point, not a tuned value; the batch count above stays as a
            # fallback for tables that only grow data files (bronze, insert-only payments).
            compact_delete_file_threshold=env_int("COMPACT_DELETE_FILE_THRESHOLD", "20", minimum=0),
            # Default 0 keeps the exact-match rule; set to 1 to absorb rounding on partial refunds.
            refund_tolerance_cents=parse_refund_tolerance(_env("RECON_REFUND_TOLERANCE_CENTS", "0")),
            # Debezium upserts public.debezium_heartbeat every 10s; its change events
            # travel through the WAL behind every earlier bookings commit. Set to ""
            # to go back to payments heartbeats only (e.g. a source without that table).
            bookings_heartbeat_topic=_env("BOOKINGS_HEARTBEAT_TOPIC",
                                          "pg.public.debezium_heartbeat").strip(),
            # An amount edited back and forth re-opens the same exception every few
            # batches; this stops each flip from paging. Default 0 keeps every re-open
            # alerting, so measured results don't change unless someone opts in.
            realert_cooldown_minutes=env_int("RECON_REALERT_COOLDOWN_MINUTES", "0", minimum=0),
        )


# Fully qualified table names, relative to the Iceberg catalog.
BRONZE_EVENTS = "bronze.kafka_events"
SILVER_BOOKINGS = "silver.bookings"
SILVER_PAYMENTS = "silver.payments"
GOLD_EXCEPTIONS = "gold.recon_exceptions"


def fq(settings: Settings, table: str) -> str:
    return f"{settings.catalog}.{table}"
