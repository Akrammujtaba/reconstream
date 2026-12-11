"""The dbt CI fixtures and the Great Expectations suites must match the Iceberg DDL.

dbt in CI builds against CSV copies of silver and gold (dbt/seeds/ci_fixtures),
not against the tables Spark creates. If a column is renamed in
reconstream/tables.py but not in the fixture, every dbt test stays green and
the nightly run breaks on the real tables. A column typed TIMESTAMP in Iceberg
but read from the CSV as text also passes CI while testing something else.
The same goes for a GX expectation on a column that no longer exists.

This checks all three against the DDL itself, parsed by Spark, so the CSVs
and expectation lists can't drift from what Spark actually writes.
"""

from __future__ import annotations

import csv
import re
from pathlib import Path

import pytest
import yaml

from reconstream.quality import booking_expectations, payment_expectations
from reconstream.tables import DDL

ROOT = Path(__file__).resolve().parents[1]
SOURCES = ROOT / "dbt/models/staging/_sources.yml"
FIXTURES = ROOT / "dbt/seeds/ci_fixtures"

# How each Spark type should be declared in the fixture's column_types, so
# DuckDB loads it as the same kind of value Iceberg stores.
DUCKDB_TYPE = {
    "string": "varchar",
    "bigint": "bigint",
    "int": "integer",
    "timestamp": "timestamp",
    "boolean": "boolean",
}


def ddl_columns(spark, table: str) -> dict[str, str]:
    """Column name -> Spark simpleString type, parsed by Spark from tables.DDL."""
    body = re.search(r"\((.*?)\)\s*USING", DDL[table], re.S)
    assert body, f"can't find the column list in the DDL for {table}"
    schema = spark.createDataFrame([], body.group(1)).schema
    return {f.name: f.dataType.simpleString() for f in schema.fields}


def fixture_header(table: str) -> list[str]:
    with open(FIXTURES / f"{table}.csv", newline="") as f:
        return next(csv.reader(f))


def fixture_types() -> dict[str, dict[str, str]]:
    """Seed name -> the column_types declared for it in _fixtures.yml."""
    spec = yaml.safe_load((FIXTURES / "_fixtures.yml").read_text())
    return {s["name"]: s.get("config", {}).get("column_types", {}) for s in spec["seeds"]}


def contract_problems(ddl: dict[str, str], header: list[str], declared: dict[str, str]) -> list[str]:
    """Everything that makes a fixture differ from the table it stands in for.

    STRING columns may be left undeclared, because DuckDB reads CSV text as
    varchar anyway. Every other type must be declared, and declared the same:
    left alone, DuckDB guesses from the sample rows, so an all-empty timestamp
    column or an amount that fits in 32 bits would load as the wrong type.
    """
    problems = []
    missing = [c for c in ddl if c not in header]
    extra = [c for c in header if c not in ddl]
    if missing:
        problems.append(f"missing from fixture: {missing}")
    if extra:
        problems.append(f"in fixture but not in DDL: {extra}")
    for col, spark_type in ddl.items():
        want = DUCKDB_TYPE.get(spark_type)
        if want is None:
            problems.append(f"{col}: no DuckDB mapping for Spark type {spark_type!r}")
            continue
        got = declared.get(col, "").lower() or None
        if got is None and want != "varchar":
            problems.append(f"{col}: {spark_type} in DDL but no column_types entry")
        elif got is not None and got != want:
            problems.append(f"{col}: {spark_type} in DDL, declared {got} (want {want})")
    for col in declared:
        if col not in ddl:
            problems.append(f"column_types names {col!r}, which is not in the DDL")
    return problems


def dbt_source_tables() -> list[str]:
    """Every table dbt reads with source(), as 'schema.table'."""
    spec = yaml.safe_load(SOURCES.read_text())
    return [f"{s['schema']}.{t['name']}" for s in spec["sources"] for t in s["tables"]]


@pytest.mark.parametrize("table", dbt_source_tables())
def test_ci_fixture_matches_iceberg_ddl(spark, table):
    assert table in DDL, f"dbt reads {table}, but reconstream/tables.py doesn't create it"
    assert (FIXTURES / f"{table.replace('.', '/')}.csv").exists(), f"no CI fixture for {table}"
    name = table.split(".")[1]
    problems = contract_problems(
        ddl_columns(spark, table),
        fixture_header(table.replace(".", "/")),
        fixture_types().get(name, {}),
    )
    assert not problems, f"{table}: " + "; ".join(problems)


def test_contract_check_catches_rename_and_type_drift(spark):
    """Prove the check fails on the drifts it exists for, not just passes today."""
    ddl = ddl_columns(spark, "silver.payments")
    header = fixture_header("silver/payments")
    declared = dict(fixture_types()["payments"])

    renamed = ["captured_at" if c == "occurred_at" else c for c in header]
    problems = contract_problems(ddl, renamed, declared)
    assert "missing from fixture: ['occurred_at']" in problems
    assert "in fixture but not in DDL: ['captured_at']" in problems

    declared["amount_cents"] = "integer"
    assert any(p.startswith("amount_cents: bigint in DDL, declared integer")
               for p in contract_problems(ddl, header, declared))

    del declared["received_at"]
    assert "received_at: timestamp in DDL but no column_types entry" in contract_problems(
        ddl, header, declared)


@pytest.mark.parametrize(
    ("table", "expectations"),
    [("silver.payments", payment_expectations), ("silver.bookings", booking_expectations)],
)
def test_quality_expectations_name_real_columns(spark, table, expectations):
    columns = ddl_columns(spark, table)
    named = {e.column for e in expectations()}
    assert named, f"no expectations for {table}"
    assert named <= columns.keys(), f"{table}: GX checks columns not in the DDL: {named - columns.keys()}"
