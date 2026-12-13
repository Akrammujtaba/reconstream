"""ensure_tables must upgrade a gold table created before a column was added."""

from reconstream.config import GOLD_EXCEPTIONS
from reconstream.tables import ADDED_COLUMNS, DDL, ensure_tables


class FakeSpark:
    """Records SQL and reports a fixed column list for every table."""

    def __init__(self, columns):
        self.columns = columns
        self.statements = []

    def sql(self, statement):
        self.statements.append(" ".join(statement.split()))

    def table(self, name):
        return type("T", (), {"columns": self.columns})()


def _alters(spark):
    return [s for s in spark.statements if s.startswith("ALTER TABLE")]


def test_old_gold_table_gets_last_alerted_at_added():
    # Column list of gold.recon_exceptions before the re-alert cooldown existed.
    old = ["exception_id", "status", "reopen_count"]
    spark = FakeSpark(old)
    ensure_tables(spark, "lake")
    assert _alters(spark) == [
        f"ALTER TABLE lake.{GOLD_EXCEPTIONS} ADD COLUMN last_alerted_at TIMESTAMP"
    ]


def test_current_table_is_left_alone():
    spark = FakeSpark(["exception_id", "LAST_ALERTED_AT"])
    ensure_tables(spark, "lake")
    assert _alters(spark) == []


def test_added_columns_are_also_in_the_create_ddl():
    # A fresh install must not depend on the ALTER path.
    for table, columns in ADDED_COLUMNS.items():
        for name, sql_type in columns:
            assert f"{name} {sql_type}" in DDL[table]
