"""recon.alerts messages must match the published contract in docs/alert.schema.json.

The alerts are built by the real reconcile -> plan -> alert_messages path, one booking
per exception type, so the nulls each type produces (no payment currency on a missing
payment, no booking currency on an orphan) are part of what gets validated.
"""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, ValidationError
from pyspark.sql import functions as F

from reconstream import reconcile as R
from reconstream.reconcile import EXCEPTION_SEVERITY, EXCEPTION_TYPES
from reconstream.store import ALERT_COLUMNS, UNKNOWN_SEVERITY, alert_messages

SCHEMA = json.loads(
    (Path(__file__).resolve().parents[1] / "docs/alert.schema.json").read_text()
)
VALIDATOR = Draft202012Validator(SCHEMA)

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
AS_OF = T0 + timedelta(minutes=10)
SLA = 2  # minutes

BOOKINGS = "booking_id string, status string, amount_cents long, currency string, " \
    "confirmed_at timestamp, cancelled_at timestamp, is_deleted boolean"
PAYMENTS = "event_id string, event_type string, payment_id string, booking_id string, " \
    "amount_cents long, currency string, occurred_at timestamp, received_at timestamp"


def _cap(n, bid, pid, amount=10000, ccy="USD"):
    at = T0 + timedelta(seconds=10 + n)
    return (f"e{n}", R.CAPTURED, pid, bid, amount, ccy, at, at)


@pytest.fixture(scope="module")
def messages(spark):
    """One alert per exception type, as the stream would publish them."""
    bookings = spark.createDataFrame([
        ("b_missing", "CONFIRMED", 10000, "USD", T0, None, False),
        ("b_dup", "CONFIRMED", 10000, "USD", T0, None, False),
        ("b_ccy", "CONFIRMED", 10000, "USD", T0, None, False),
        ("b_amt", "CONFIRMED", 10000, "USD", T0, None, False),
        ("b_refund", "CANCELLED", 10000, "USD", T0, T0, False),
    ], BOOKINGS)
    payments = spark.createDataFrame([
        _cap(1, "b_dup", "pay_a"),
        _cap(2, "b_dup", "pay_b"),
        _cap(3, "b_ccy", "pay_c", ccy="EUR"),
        _cap(4, "b_amt", "pay_d", amount=9000),
        _cap(5, "b_refund", "pay_e"),
        _cap(6, "b_ghost", "pay_f"),
    ], PAYMENTS)
    current = R.reconcile(bookings, payments, bookings.select("booking_id"), AS_OF, SLA)
    existing = current.limit(0).withColumn("status", F.lit(None).cast("string"))
    plan = R.plan_exception_changes(
        current, existing, bookings.select("booking_id"), AS_OF, detected_by="stream"
    )
    rows = alert_messages(plan.where(F.col("alert"))).collect()
    return {json.loads(r.value)["exception_type"]: json.loads(r.value) for r in rows}


def test_schema_is_valid_and_lists_exactly_the_alert_columns():
    Draft202012Validator.check_schema(SCHEMA)
    assert list(SCHEMA["properties"]) == ALERT_COLUMNS
    assert SCHEMA["required"] == ALERT_COLUMNS
    assert SCHEMA["additionalProperties"] is False


def test_severity_enum_matches_the_code():
    expected = set(EXCEPTION_SEVERITY.values()) | {UNKNOWN_SEVERITY}
    assert set(SCHEMA["properties"]["severity"]["enum"]) == expected


def test_every_exception_type_produces_a_valid_alert(messages):
    assert set(messages) == set(EXCEPTION_TYPES), "fixture should cover every type"
    for etype, msg in messages.items():
        errors = [e.message for e in VALIDATOR.iter_errors(msg)]
        assert not errors, f"{etype}: {errors}"


def test_fields_that_do_not_apply_are_null_not_missing(messages):
    # Spark's to_json drops null fields unless told not to; consumers doing
    # msg["payment_currency"] would get a KeyError on every missing payment.
    assert "payment_currency" in messages["MISSING_PAYMENT"]
    assert messages["MISSING_PAYMENT"]["payment_currency"] is None
    assert messages["MISSING_PAYMENT"]["payment_ids"] == ""
    assert messages["ORPHAN_PAYMENT"]["booking_currency"] is None


def test_a_renamed_or_dropped_field_fails_validation(messages):
    msg = dict(messages["DUPLICATE_CHARGE"])
    renamed = {("sev" if k == "severity" else k): v for k, v in msg.items()}
    with pytest.raises(ValidationError):
        VALIDATOR.validate(renamed)
    dropped = {k: v for k, v in msg.items() if k != "due_at"}
    with pytest.raises(ValidationError):
        VALIDATOR.validate(dropped)


def test_a_wrong_type_fails_validation(messages):
    msg = dict(messages["AMOUNT_MISMATCH"], amount_at_risk_cents="1000")
    with pytest.raises(ValidationError):
        VALIDATOR.validate(msg)


def test_a_new_unmapped_type_still_fits_the_contract(messages):
    # A type added to reconcile before the seed gets a severity still alerts as
    # unknown (see store.UNKNOWN_SEVERITY); the schema must not reject it.
    msg = dict(messages["ORPHAN_PAYMENT"], exception_type="SOMETHING_NEW",
               severity=UNKNOWN_SEVERITY)
    VALIDATOR.validate(msg)
