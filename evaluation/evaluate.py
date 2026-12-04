"""Measure the live pipeline against the generator's ground truth.

Compares audit.injected_faults (what was broken on purpose) with
gold.recon_exceptions (what the pipeline found) and reports, per fault type:
  recall      share of injected faults that were detected
  precision   share of open exceptions that correspond to a real fault
  latency     first_detected_at - detectable_at (p50 / p95)

    python evaluation/evaluate.py            # prints a table, writes evaluation/results.md
    python evaluation/evaluate.py --csv evaluation/history.csv   # also appends CSV rows
    python evaluation/evaluate.py --compare evaluation/history.csv  # last run vs the one before
"""

from __future__ import annotations

import argparse
import csv
import os
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


@dataclass
class Truth:
    booking_id: str
    fault_type: str
    expected_exception: str
    expect_resolved: bool
    detectable_at: datetime


@dataclass
class Found:
    booking_id: str
    exception_type: str
    status: str
    first_detected_at: datetime
    due_at: datetime | None


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    k = (len(ordered) - 1) * pct / 100
    lo, hi = int(k), min(int(k) + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def compute_report(truth: list[Truth], found: list[Found], now: datetime,
                   grace: timedelta = timedelta(minutes=3),
                   since: datetime | None = None) -> dict:
    """Only faults that became detectable at least `grace` ago are scored.

    `since` limits scoring to faults (and false positives) that became due after
    that time, to measure a steady-state window after a deploy or restart.
    """
    cutoff = now - grace
    found_by_key = {(f.booking_id, f.exception_type): f for f in found}
    scored = [t for t in truth if t.detectable_at <= cutoff
              and (since is None or t.detectable_at >= since)]

    per_type: dict[str, dict] = defaultdict(lambda: {"injected": 0, "detected": 0, "latencies": []})
    late_ok = late_total = 0
    for t in scored:
        f = found_by_key.get((t.booking_id, t.expected_exception))
        if t.expect_resolved:
            late_total += 1
            if f is None or f.status == "RESOLVED":
                late_ok += 1
            continue
        row = per_type[t.fault_type]
        row["injected"] += 1
        if f is not None:
            row["detected"] += 1
            row["latencies"].append((f.first_detected_at - t.detectable_at).total_seconds())

    # False positives: open exceptions with no matching injected fault.
    expected_keys = {(t.booking_id, t.expected_exception) for t in truth}
    open_scored = [f for f in found if f.status == "OPEN"
                   and (f.due_at is None or f.due_at <= cutoff)
                   and (since is None or f.due_at is None or f.due_at >= since)]
    false_pos = [f for f in open_scored if (f.booking_id, f.exception_type) not in expected_keys]

    all_lat = [x for r in per_type.values() for x in r["latencies"]]
    injected = sum(r["injected"] for r in per_type.values())
    detected = sum(r["detected"] for r in per_type.values())
    return {
        "now": now,
        "since": since,
        "injected": injected,
        "detected": detected,
        "recall": detected / injected if injected else None,
        "precision": (len(open_scored) - len(false_pos)) / len(open_scored) if open_scored else None,
        "false_positives": len(false_pos),
        "late_payments_auto_resolved": (late_ok, late_total),
        "latency_p50_s": percentile(all_lat, 50),
        "latency_p95_s": percentile(all_lat, 95),
        "per_type": {
            k: {
                "injected": v["injected"],
                "detected": v["detected"],
                "recall": v["detected"] / v["injected"] if v["injected"] else None,
                "p50_s": percentile(v["latencies"], 50),
                "p95_s": percentile(v["latencies"], 95),
            }
            for k, v in sorted(per_type.items())
        },
    }


def _fmt(x, pct=False, secs=False):
    if x is None:
        return "–"
    if pct:
        return f"{x * 100:.1f}%"
    if secs:
        return f"{x:.0f}s"
    return str(x)


def to_markdown(r: dict, throughput: str | None = None) -> str:
    late_ok, late_total = r["late_payments_auto_resolved"]
    lines = [
        f"# ReconStream evaluation ({r['now']:%Y-%m-%d %H:%M} UTC)",
        *([f"_Scoring faults due since {r['since']:%H:%M} UTC._", ""] if r.get("since") else []),
        "",
        "| Metric | Value |",
        "|---|---|",
        f"| Injected faults scored | {r['injected']} |",
        f"| Detected | {r['detected']} |",
        f"| Recall | {_fmt(r['recall'], pct=True)} |",
        f"| Precision (open exceptions) | {_fmt(r['precision'], pct=True)} |",
        f"| False positives | {r['false_positives']} |",
        f"| Detection latency p50 | {_fmt(r['latency_p50_s'], secs=True)} |",
        f"| Detection latency p95 | {_fmt(r['latency_p95_s'], secs=True)} |",
        f"| Late payments auto-resolved | {late_ok}/{late_total} |",
    ]
    if throughput:
        lines.append(f"| Throughput | {throughput} |")
    lines += ["", "| Fault type | Injected | Detected | Recall | p50 | p95 |", "|---|---|---|---|---|---|"]
    for k, v in r["per_type"].items():
        lines.append(
            f"| {k} | {v['injected']} | {v['detected']} | {_fmt(v['recall'], pct=True)} "
            f"| {_fmt(v['p50_s'], secs=True)} | {_fmt(v['p95_s'], secs=True)} |"
        )
    lines += ["", "Latency = time from when a fault became detectable (payment arrived, or "
              "SLA deadline passed) to when the pipeline first recorded it."]
    return "\n".join(lines) + "\n"


CSV_FIELDS = ["evaluated_at", "since", "fault_type", "injected", "detected", "recall",
              "precision", "false_positives", "latency_p50_s", "latency_p95_s"]


def to_csv_rows(r: dict) -> list[dict]:
    """One row per fault type plus an ``ALL`` row with the overall numbers.

    Values are raw numbers (ratios 0-1, seconds), not the rounded strings in
    the markdown, so runs can be charted or diffed in a spreadsheet. Missing
    values are left empty. Precision and false positives are only defined
    across all types (a false positive has no injected fault type), so they
    are empty on per-type rows.
    """
    evaluated_at = r["now"].isoformat()
    since = r["since"].isoformat() if r.get("since") else ""
    rows = [{
        "evaluated_at": evaluated_at, "since": since, "fault_type": "ALL",
        "injected": r["injected"], "detected": r["detected"], "recall": r["recall"],
        "precision": r["precision"], "false_positives": r["false_positives"],
        "latency_p50_s": r["latency_p50_s"], "latency_p95_s": r["latency_p95_s"],
    }]
    for k, v in r["per_type"].items():
        rows.append({
            "evaluated_at": evaluated_at, "since": since, "fault_type": k,
            "injected": v["injected"], "detected": v["detected"], "recall": v["recall"],
            "precision": None, "false_positives": None,
            "latency_p50_s": v["p50_s"], "latency_p95_s": v["p95_s"],
        })
    return [{f: ("" if row[f] is None else row[f]) for f in CSV_FIELDS} for row in rows]


def append_csv(r: dict, path: str) -> None:
    """Append this run's rows to `path`, writing the header only for a new file.

    Appending (rather than overwriting like results.md) keeps a history, so a
    change such as a new partitioning scheme can be compared against earlier
    runs from the same file.
    """
    new_file = not os.path.exists(path) or os.path.getsize(path) == 0
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        if new_file:
            w.writeheader()
        w.writerows(to_csv_rows(r))


# --- Comparing two runs from history.csv -----------------------------------

# Below this many detections a p95 is close to "the slowest one", so a change
# in it says little. 20 is where p95 stops being the single maximum.
MIN_DETECTIONS_FOR_P95 = 20


def _num(value: str) -> float | None:
    return None if value == "" else float(value)


def load_history(path: str) -> list[dict]:
    """Read a history CSV written by `append_csv` into a list of runs, oldest first.

    Each run is ``{"evaluated_at", "since", "rows": {fault_type: row}}`` with
    numbers parsed back from strings (empty cells become None). Runs are grouped
    by ``evaluated_at``, which every row of one run shares.
    """
    runs: dict[str, dict] = {}
    with open(path, newline="") as f:
        for raw in csv.DictReader(f):
            run = runs.setdefault(raw["evaluated_at"], {
                "evaluated_at": raw["evaluated_at"], "since": raw["since"], "rows": {}})
            run["rows"][raw["fault_type"]] = {
                k: _num(raw[k]) for k in CSV_FIELDS if k not in ("evaluated_at", "since", "fault_type")
            }
    return list(runs.values())


def window_minutes(run: dict) -> float | None:
    """Length of the scored window, or None for a run scored from the start."""
    if not run["since"]:
        return None
    end = datetime.fromisoformat(run["evaluated_at"])
    return (end - datetime.fromisoformat(run["since"])).total_seconds() / 60


def _field(row: dict | None, key: str) -> float | None:
    return None if row is None else row[key]


def _window_label(minutes: float | None) -> str:
    return "the full run" if minutes is None else f"the last {minutes:.0f} min"


def _delta(before: float | None, after: float | None) -> float | None:
    return None if before is None or after is None else after - before


def compare_runs(before: dict, after: dict) -> dict:
    """Per-type changes between two runs, plus warnings about comparing them at all.

    The point is a before/after for one change (a new partitioning scheme,
    compaction moved to Airflow). The numbers alone can mislead, so the result
    also says when the two runs were scored over different windows (a full run
    includes start-up, a steady-state window doesn't) and which latency changes
    rest on too few detections to mean much.
    """
    types = ["ALL"] + sorted((set(before["rows"]) | set(after["rows"])) - {"ALL"})
    rows = []
    for t in types:
        b, a = before["rows"].get(t), after["rows"].get(t)
        detected = [_field(r, "detected") for r in (b, a)]
        rows.append({
            "fault_type": t,
            "injected": (_field(b, "injected"), _field(a, "injected")),
            "recall": (_field(b, "recall"), _field(a, "recall")),
            "recall_delta": _delta(_field(b, "recall"), _field(a, "recall")),
            "p50_s": (_field(b, "latency_p50_s"), _field(a, "latency_p50_s")),
            "p50_delta_s": _delta(_field(b, "latency_p50_s"), _field(a, "latency_p50_s")),
            "p95_s": (_field(b, "latency_p95_s"), _field(a, "latency_p95_s")),
            "p95_delta_s": _delta(_field(b, "latency_p95_s"), _field(a, "latency_p95_s")),
            "few_detections": any(d is None or d < MIN_DETECTIONS_FOR_P95 for d in detected),
        })

    warnings = []
    wb, wa = window_minutes(before), window_minutes(after)
    if (wb is None) != (wa is None) or (wb is not None and abs(wb - wa) > 1):
        warnings.append(f"Not like-for-like: before scored {_window_label(wb)}, "
                        f"after scored {_window_label(wa)}. "
                        "A full run includes start-up, so its latency is higher.")
    if any(r["few_detections"] for r in rows):
        warnings.append(f"* fewer than {MIN_DETECTIONS_FOR_P95} detections in a run, "
                        "so its p95 is roughly the slowest single case.")
    overall_b, overall_a = before["rows"].get("ALL", {}), after["rows"].get("ALL", {})
    return {
        "before": before["evaluated_at"],
        "after": after["evaluated_at"],
        "rows": rows,
        "precision": (overall_b.get("precision"), overall_a.get("precision")),
        "false_positives": (overall_b.get("false_positives"), overall_a.get("false_positives")),
        "warnings": warnings,
    }


def _pair(pair, pct=False, secs=False, delta=None, delta_unit=""):
    text = f"{_fmt(pair[0], pct, secs)} → {_fmt(pair[1], pct, secs)}"
    if delta is not None:
        text += f" ({delta:+.1f}{delta_unit})" if pct else f" ({delta:+.0f}{delta_unit})"
    return text


def _count(x):
    return None if x is None else int(x)


def comparison_to_markdown(c: dict) -> str:
    lines = [
        "# ReconStream run comparison",
        "",
        f"Before: {c['before']}  ",
        f"After: {c['after']}",
        "",
        "| Fault type | Injected | Recall | Latency p50 | Latency p95 |",
        "|---|---|---|---|---|",
    ]
    for r in c["rows"]:
        recall_pp = None if r["recall_delta"] is None else r["recall_delta"] * 100
        mark = "*" if r["few_detections"] else ""
        lines.append(
            f"| {r['fault_type']} "
            f"| {_pair(tuple(_count(x) for x in r['injected']))} "
            f"| {_pair(r['recall'], pct=True, delta=recall_pp, delta_unit=' pp')} "
            f"| {_pair(r['p50_s'], secs=True, delta=r['p50_delta_s'], delta_unit='s')} "
            f"| {_pair(r['p95_s'], secs=True, delta=r['p95_delta_s'], delta_unit='s')}{mark} |"
        )
    lines += [
        "",
        f"Precision (open exceptions): {_pair(c['precision'], pct=True)}. "
        f"False positives: {_pair(tuple(_count(x) for x in c['false_positives']))}.",
    ]
    if c["warnings"]:
        lines += [""] + [f"- {w}" for w in c["warnings"]]
    return "\n".join(lines) + "\n"


def compare_main(path: str, before_idx: int, after_idx: int) -> str:
    runs = load_history(path)
    if len(runs) < 2:
        raise SystemExit(f"{path} has {len(runs)} run(s); need at least 2 to compare")
    try:
        before, after = runs[before_idx], runs[after_idx]
    except IndexError:
        raise SystemExit(f"{path} has {len(runs)} runs; --before/--after must be in "
                         f"-{len(runs)}..{len(runs) - 1}") from None
    return comparison_to_markdown(compare_runs(before, after))


def _aware(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--pg", default=os.environ.get(
        "BOOKINGS_DSN", "postgresql://recon:recon@localhost:5432/bookings"))
    p.add_argument("--trino-host", default=os.environ.get("TRINO_HOST", "localhost"))
    p.add_argument("--trino-port", type=int, default=int(os.environ.get("TRINO_PORT", "8080")))
    p.add_argument("--grace-minutes", type=float, default=3)
    p.add_argument("--since-minutes", type=float,
                   default=float(os.environ.get("EVAL_SINCE_MINUTES", "0")) or None,
                   help="only score the last N minutes (steady state after a restart)")
    p.add_argument("--out", default=os.path.join(os.path.dirname(__file__), "results.md"))
    p.add_argument("--csv", default=os.environ.get("EVAL_CSV") or None,
                   help="also append per-type results to this CSV file (kept across runs)")
    p.add_argument("--compare", metavar="HISTORY_CSV",
                   help="compare two runs from a history CSV and exit (no database needed)")
    p.add_argument("--before", type=int, default=-2,
                   help="run to compare from, as a Python index into the file's runs (default -2)")
    p.add_argument("--after", type=int, default=-1,
                   help="run to compare to (default -1, the newest)")
    args = p.parse_args()

    if args.compare:
        print(compare_main(args.compare, args.before, args.after))
        return

    # Imported here so --compare works on a laptop without the database drivers.
    import psycopg2
    import trino

    with psycopg2.connect(args.pg) as conn, conn.cursor() as cur:
        cur.execute("""SELECT booking_id, fault_type, expected_exception, expect_resolved,
                              detectable_at FROM audit.injected_faults""")
        truth = [Truth(r[0], r[1], r[2], r[3], _aware(r[4])) for r in cur.fetchall()]

    tconn = trino.dbapi.connect(host=args.trino_host, port=args.trino_port, user="evaluator",
                                catalog="lake", schema="gold")
    tcur = tconn.cursor()
    tcur.execute("""SELECT booking_id, exception_type, status, first_detected_at, due_at
                    FROM recon_exceptions""")
    found = [Found(r[0], r[1], r[2], _aware(r[3]), _aware(r[4])) for r in tcur.fetchall()]

    tcur.execute("""SELECT count(*), min(occurred_at), max(occurred_at) FROM silver.payments""")
    n, lo, hi = tcur.fetchone()
    throughput = None
    if n and lo and hi and hi > lo:
        throughput = f"{n / (hi - lo).total_seconds():.1f} payment events/sec sustained ({n:,} total)"

    now = datetime.now(timezone.utc)
    since = now - timedelta(minutes=args.since_minutes) if args.since_minutes else None
    report = compute_report(truth, found, now, timedelta(minutes=args.grace_minutes), since)
    md = to_markdown(report, throughput)
    print(md)
    with open(args.out, "w") as f:
        f.write(md)
    if args.csv:
        append_csv(report, args.csv)


if __name__ == "__main__":
    main()
