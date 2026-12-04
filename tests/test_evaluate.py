import csv
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "evaluation"))
import pytest  # noqa: E402
from evaluate import (  # noqa: E402
    CSV_FIELDS,
    Found,
    Truth,
    append_csv,
    compare_main,
    compare_runs,
    comparison_to_markdown,
    compute_report,
    load_history,
    percentile,
    to_csv_rows,
    to_markdown,
)

NOW = datetime(2026, 1, 1, 13, 0, tzinfo=timezone.utc)
T = NOW - timedelta(minutes=30)


def test_percentile():
    assert percentile([], 95) is None
    assert percentile([10.0], 95) == 10.0
    assert percentile([0, 10, 20, 30, 40], 50) == 20


def test_report_scores_recall_precision_latency_and_late_payments():
    truth = [
        Truth("b1", "DUPLICATE_CHARGE", "DUPLICATE_CHARGE", False, T),
        Truth("b2", "MISSING_PAYMENT", "MISSING_PAYMENT", False, T),
        Truth("b3", "LATE_PAYMENT", "MISSING_PAYMENT", True, T),
        # Too recent to score yet:
        Truth("b4", "AMOUNT_MISMATCH", "AMOUNT_MISMATCH", False, NOW - timedelta(minutes=1)),
    ]
    found = [
        Found("b1", "DUPLICATE_CHARGE", "OPEN", T + timedelta(seconds=40), T),
        Found("b3", "MISSING_PAYMENT", "RESOLVED", T + timedelta(seconds=50), T),
        Found("bX", "AMOUNT_MISMATCH", "OPEN", T, T),  # false positive
    ]
    r = compute_report(truth, found, NOW)
    assert (r["injected"], r["detected"]) == (2, 1)
    assert r["recall"] == 0.5
    assert r["false_positives"] == 1
    assert r["precision"] == 0.5
    assert r["late_payments_auto_resolved"] == (1, 1)
    assert r["latency_p50_s"] == 40
    md = to_markdown(r)
    assert "| Recall | 50.0% |" in md


def test_since_window_excludes_older_faults():
    truth = [
        Truth("old", "DUPLICATE_CHARGE", "DUPLICATE_CHARGE", False, T - timedelta(hours=1)),
        Truth("new", "DUPLICATE_CHARGE", "DUPLICATE_CHARGE", False, T),
    ]
    found = [Found("new", "DUPLICATE_CHARGE", "OPEN", T + timedelta(seconds=20), T)]
    r = compute_report(truth, found, NOW, since=T - timedelta(minutes=5))
    assert (r["injected"], r["detected"], r["latency_p50_s"]) == (1, 1, 20)


def _report():
    truth = [
        Truth("b1", "DUPLICATE_CHARGE", "DUPLICATE_CHARGE", False, T),
        Truth("b2", "MISSING_PAYMENT", "MISSING_PAYMENT", False, T),
    ]
    found = [
        Found("b1", "DUPLICATE_CHARGE", "OPEN", T + timedelta(seconds=40), T),
        Found("bX", "AMOUNT_MISMATCH", "OPEN", T, T),  # false positive
    ]
    return compute_report(truth, found, NOW)


def test_csv_rows_have_overall_row_then_one_per_type_with_raw_numbers():
    rows = to_csv_rows(_report())
    assert [r["fault_type"] for r in rows] == ["ALL", "DUPLICATE_CHARGE", "MISSING_PAYMENT"]
    overall, dup, missing = rows
    assert overall["recall"] == 0.5 and overall["precision"] == 0.5
    assert overall["false_positives"] == 1
    assert overall["evaluated_at"] == NOW.isoformat() and overall["since"] == ""
    assert (dup["detected"], dup["latency_p50_s"]) == (1, 40)
    # Precision is not defined per type, and an undetected type has no latency.
    assert dup["precision"] == "" and dup["false_positives"] == ""
    assert (missing["recall"], missing["latency_p50_s"]) == (0.0, "")


def test_append_csv_writes_header_once_and_keeps_history(tmp_path):
    path = tmp_path / "history.csv"
    append_csv(_report(), str(path))
    append_csv(_report(), str(path))
    with open(path, newline="") as f:
        lines = f.read().splitlines()
    assert lines[0] == ",".join(CSV_FIELDS)
    assert sum(line == lines[0] for line in lines) == 1
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 6  # 3 rows per run, two runs
    assert rows[0]["fault_type"] == "ALL" and float(rows[0]["recall"]) == 0.5


def _run(now, detections, latency_s, since_minutes=None, false_positives=0):
    """A report with `detections` duplicate charges, each found `latency_s` late,
    plus one MISSING_PAYMENT that is never found."""
    t = now - timedelta(minutes=10)
    truth = [Truth(f"d{i}", "DUPLICATE_CHARGE", "DUPLICATE_CHARGE", False, t)
             for i in range(detections)]
    truth.append(Truth("m0", "MISSING_PAYMENT", "MISSING_PAYMENT", False, t))
    found = [Found(f"d{i}", "DUPLICATE_CHARGE", "OPEN", t + timedelta(seconds=latency_s), t)
             for i in range(detections)]
    found += [Found(f"fp{i}", "AMOUNT_MISMATCH", "OPEN", t, t) for i in range(false_positives)]
    since = now - timedelta(minutes=since_minutes) if since_minutes else None
    return compute_report(truth, found, now, since=since)


def test_load_history_groups_rows_by_run_and_parses_numbers(tmp_path):
    path = str(tmp_path / "history.csv")
    append_csv(_run(NOW, 25, 60), path)
    append_csv(_run(NOW + timedelta(hours=1), 25, 45), path)
    runs = load_history(path)
    assert [r["evaluated_at"] for r in runs] == [NOW.isoformat(),
                                                  (NOW + timedelta(hours=1)).isoformat()]
    dup = runs[1]["rows"]["DUPLICATE_CHARGE"]
    assert (dup["injected"], dup["detected"], dup["latency_p50_s"]) == (25, 25, 45)
    # Precision is only on the ALL row; empty cells come back as None, not "".
    assert dup["precision"] is None
    assert runs[0]["rows"]["ALL"]["recall"] == 25 / 26
    assert runs[0]["rows"]["MISSING_PAYMENT"]["latency_p50_s"] is None


def test_compare_reports_latency_and_recall_change_per_type(tmp_path):
    path = str(tmp_path / "history.csv")
    append_csv(_run(NOW, 25, 60, since_minutes=15), path)
    append_csv(_run(NOW + timedelta(hours=1), 25, 45, since_minutes=15), path)
    before, after = load_history(path)
    c = compare_runs(before, after)
    by_type = {r["fault_type"]: r for r in c["rows"]}
    assert [r["fault_type"] for r in c["rows"]][0] == "ALL"
    dup = by_type["DUPLICATE_CHARGE"]
    assert dup["p50_s"] == (60, 45) and dup["p50_delta_s"] == -15
    assert dup["recall_delta"] == 0
    assert not dup["few_detections"]
    # A type with no detections has no latency to compare, and says so.
    missing = by_type["MISSING_PAYMENT"]
    assert missing["p50_delta_s"] is None and missing["few_detections"]
    md = comparison_to_markdown(c)
    assert "| DUPLICATE_CHARGE | 25 → 25 | 100.0% → 100.0% (+0.0 pp) | 60s → 45s (-15s) |" in md
    assert "Not like-for-like" not in md


def test_compare_warns_when_windows_differ_or_samples_are_small(tmp_path):
    path = str(tmp_path / "history.csv")
    append_csv(_run(NOW, 5, 60), path)                                         # full run
    append_csv(_run(NOW + timedelta(hours=1), 5, 30, since_minutes=15), path)  # last 15 min
    md = comparison_to_markdown(compare_runs(*load_history(path)))
    assert "before scored the full run, after scored the last 15 min" in md
    assert "fewer than 20 detections" in md
    assert "| 60s → 30s (-30s)* |" in md


def test_compare_shows_precision_and_false_positive_change(tmp_path):
    path = str(tmp_path / "history.csv")
    append_csv(_run(NOW, 25, 60), path)
    append_csv(_run(NOW + timedelta(hours=1), 25, 60, false_positives=1), path)
    c = compare_runs(*load_history(path))
    assert c["false_positives"] == (0, 1)
    assert "False positives: 0 → 1." in comparison_to_markdown(c)


def test_compare_main_picks_runs_by_index_and_needs_two(tmp_path):
    path = str(tmp_path / "history.csv")
    append_csv(_run(NOW, 25, 60), path)
    with pytest.raises(SystemExit, match="need at least 2"):
        compare_main(path, -2, -1)
    append_csv(_run(NOW + timedelta(hours=1), 25, 50), path)
    append_csv(_run(NOW + timedelta(hours=2), 25, 40), path)
    # Default is the last two runs; --before 0 compares the newest to the first.
    assert "50s → 40s (-10s)" in compare_main(path, -2, -1)
    assert "60s → 40s (-20s)" in compare_main(path, 0, -1)
    with pytest.raises(SystemExit, match="must be in"):
        compare_main(path, 5, -1)
