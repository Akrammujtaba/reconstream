"""Metrics snapshot, and the Grafana dashboard and Prometheus alerts that read it."""

from __future__ import annotations

import csv
import json
import os
import re
import sys
from pathlib import Path

import yaml
from fastapi.testclient import TestClient
from prometheus_client import generate_latest
from prometheus_client.parser import text_string_to_metric_families

from reconstream.observability import StreamMetrics
from reconstream.stream_processor import changes_by_type

ROOT = Path(__file__).resolve().parents[1]
DASHBOARD = ROOT / "infra/grafana/dashboards/reconstream.json"
ALERTS = ROOT / "infra/prometheus/alerts.yml"
EXCEPTION_TYPES = ROOT / "dbt/seeds/reference/exception_types.csv"


def row(change, opened, etype, count, alert=None):
    # `alert` defaults to `opened`: only a re-open inside the cooldown differs.
    return {"change": change, "opened": opened, "alert": opened if alert is None else alert,
            "exception_type": etype, "count": count}


def test_changes_by_type_counts_only_opens_and_resolves():
    stats = [
        row("UPSERT", True, "MISSING_PAYMENT", 3),    # new or re-opened
        row("UPSERT", False, "MISSING_PAYMENT", 7),   # still open: not a change
        row("RESOLVE", False, "MISSING_PAYMENT", 2),
        row("UPSERT", True, "DUPLICATE_CHARGE", 1),
        # Re-opened inside the re-alert cooldown: no page, but still an open.
        row("UPSERT", True, "DUPLICATE_CHARGE", 2, alert=False),
    ]
    assert changes_by_type(stats) == {
        ("MISSING_PAYMENT", "opened"): 3,
        ("MISSING_PAYMENT", "resolved"): 2,
        ("DUPLICATE_CHARGE", "opened"): 3,
    }
    assert changes_by_type([]) == {}


def test_per_type_changes_accumulate_across_batches():
    m = StreamMetrics(None)
    m.push({}, {}, {("MISSING_PAYMENT", "opened"): 2})
    m.push({}, {}, {("MISSING_PAYMENT", "opened"): 1, ("MISSING_PAYMENT", "resolved"): 3})
    m.push({}, {})  # a batch with no reconciliation passes nothing

    reg = m.registry({}, {})
    value = lambda change: reg.get_sample_value(  # noqa: E731
        "reconstream_exception_changes_total",
        {"exception_type": "MISSING_PAYMENT", "change": change},
    )
    assert value("opened") == 3
    assert value("resolved") == 3


def test_every_metric_on_the_dashboard_is_emitted():
    """A renamed or misspelled metric would leave a panel silently empty."""
    m = StreamMetrics(None)
    m.push({}, {"MISSING_PAYMENT": (1, 100)}, {("MISSING_PAYMENT", "opened"): 1})
    emitted = {fam.name for fam in m.registry({}, {"MISSING_PAYMENT": (1, 100)}).collect()}
    # prometheus_client strips the _total suffix from family names; samples keep it.
    emitted |= {f"{name}_total" for name in emitted}

    dashboard = json.loads(DASHBOARD.read_text())
    used = {
        name
        for panel in dashboard["panels"]
        for target in panel["targets"]
        for name in re.findall(r"\breconstream_\w+", target["expr"])
    }
    assert used, "dashboard should query reconstream metrics"
    assert used <= emitted, f"not emitted: {sorted(used - emitted)}"


def test_dashboard_panels_have_unique_ids_and_do_not_overlap():
    panels = json.loads(DASHBOARD.read_text())["panels"]
    ids = [p["id"] for p in panels]
    assert len(ids) == len(set(ids))

    cells = set()
    for p in panels:
        g = p["gridPos"]
        assert g["x"] + g["w"] <= 24, f"panel {p['id']} is wider than the 24-column grid"
        for x in range(g["x"], g["x"] + g["w"]):
            for y in range(g["y"], g["y"] + g["h"]):
                assert (x, y) not in cells, f"panel {p['id']} overlaps another panel"
                cells.add((x, y))


# --- Prometheus alert rules -------------------------------------------------
#
# A dashboard panel that names a dead metric is visibly empty. An alert rule that
# names one is worse: PromQL returns no series, the rule never fires, and nothing
# says so. These tests read the metrics as Prometheus would scrape them and fail
# if a rule asks for a metric, label or label value that the code never emits.

# Only our own metrics; PromQL functions like time(), sum() and rate() don't match.
SELECTOR = re.compile(r"\b((?:reconstream|webhook)_\w+)\s*(?:\{([^}]*)\})?")
MATCHER = re.compile(r'(\w+)\s*(=~|!=|!~|=)\s*"([^"]*)"')


def scraped(text: str) -> dict[str, dict[str, set[str]]]:
    """Exposition text -> {sample name: {label: values seen}}, as Prometheus would store it."""
    out: dict[str, dict[str, set[str]]] = {}
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            labels = out.setdefault(sample.name, {})
            for key, value in sample.labels.items():
                labels.setdefault(key, set()).add(value)
    return out


def emitted_series() -> dict[str, dict[str, set[str]]]:
    """Everything both scrape targets expose: the stream (via Pushgateway) and the webhook."""
    m = StreamMetrics(None)
    open_by_type = {"DUPLICATE_CHARGE": (1, 100)}
    m.push({}, open_by_type, {("DUPLICATE_CHARGE", "opened"): 1})
    series = scraped(generate_latest(m.registry({}, open_by_type)).decode())

    # Drive the real webhook through the paths that count deliveries, then read
    # /metrics, so label values come from the code and not from this test.
    webhook_dir = os.path.join(ROOT, "services", "webhook")
    if webhook_dir not in sys.path:
        sys.path.insert(0, webhook_dir)
    from app import create_app, sign

    class NullProducer:
        def send(self, topic, key, value):
            pass

    client = TestClient(create_app(NullProducer(), "s"))
    good = json.dumps({
        "event_id": "evt_1", "type": "payment.captured", "payment_id": "pay_1",
        "booking_id": "bk_1", "amount_cents": 100, "currency": "USD",
        "occurred_at": "2026-01-01T12:00:00Z",
    }).encode()
    for body in (good, b"not json"):
        client.post("/webhooks/payments", content=body, headers={"X-Signature": sign("s", body)})
    series.update(scraped(client.get("/metrics/").text))
    return series


def alert_rules() -> list[dict]:
    return [rule for group in yaml.safe_load(ALERTS.read_text())["groups"]
            for rule in group["rules"]]


def test_alert_rules_are_well_formed():
    rules = alert_rules()
    assert rules, "alerts.yml should define rules"
    names = [r["alert"] for r in rules]
    assert len(names) == len(set(names)), "duplicate alert names"
    for r in rules:
        assert r["labels"]["severity"] in {"page", "warn"}, r["alert"]
        assert r["annotations"]["summary"], r["alert"]
        assert re.fullmatch(r"\d+[smh]", r["for"]), f"{r['alert']}: bad for: {r['for']}"


def test_every_alert_rule_reads_metrics_that_are_emitted():
    """A rule on a renamed metric, label or label value would never fire."""
    series = emitted_series()
    with EXCEPTION_TYPES.open() as f:
        exception_types = {row["exception_type"] for row in csv.DictReader(f)}

    problems = []
    for rule in alert_rules():
        selectors = SELECTOR.findall(rule["expr"])
        if not selectors:
            problems.append(f"{rule['alert']}: reads no reconstream or webhook metric")
        for name, matchers in selectors:
            if name not in series:
                problems.append(f"{rule['alert']}: {name} is not emitted")
                continue
            for label, op, value in MATCHER.findall(matchers):
                if label not in series[name]:
                    problems.append(f"{rule['alert']}: {name} has no label {label}")
                elif op != "=":
                    continue  # regex and negative matchers can't be checked by value
                elif label == "exception_type":
                    # The stream only emits types it has seen, so check the catalog.
                    if value not in exception_types:
                        problems.append(f"{rule['alert']}: unknown exception_type {value}")
                elif value not in series[name][label]:
                    problems.append(f"{rule['alert']}: {name} never has {label}={value!r}")
    assert not problems, "\n".join(problems)


def test_alert_check_catches_a_renamed_metric_and_a_wrong_label_value():
    """Guard the guard: the selector parsing must actually see these mistakes."""
    series = emitted_series()
    assert "reconstream_watermark_lag_seconds" in series
    assert SELECTOR.findall("reconstream_watermark_lag_secs > 300") == [
        ("reconstream_watermark_lag_secs", "")
    ]
    assert "reconstream_watermark_lag_secs" not in series

    [(name, matchers)] = SELECTOR.findall('rate(webhook_events_total{outcome="reject"}[5m])')
    assert name == "webhook_events_total"
    assert MATCHER.findall(matchers) == [("outcome", "=", "reject")]
    assert "rejected" in series[name]["outcome"]
    assert "reject" not in series[name]["outcome"]
