import pytest

from reconstream.config import Settings, parse_refund_tolerance, parse_sla_overrides


def test_parse_sla_overrides_normalises_currency_and_ignores_blanks():
    assert parse_sla_overrides(" inr=5, EUR = 3 ,,") == {"INR": 5, "EUR": 3}
    assert parse_sla_overrides("") == {}


@pytest.mark.parametrize("raw", ["INR", "INR=", "INR=five", "INR=0", "INR=-1", "RUPEE=5", "1NR=5"])
def test_parse_sla_overrides_rejects_malformed_values(raw):
    # A typo must fail at startup, not silently fall back to the global SLA.
    with pytest.raises(ValueError, match="bad SLA override"):
        parse_sla_overrides(raw)


def test_settings_from_env_reads_overrides_and_falls_back_to_default(monkeypatch):
    monkeypatch.setenv("RECON_SLA_MINUTES", "2")
    monkeypatch.setenv("RECON_SLA_MINUTES_BY_CURRENCY", "INR=5")
    s = Settings.from_env()
    assert s.sla_for("INR") == 5
    assert s.sla_for("inr") == 5
    assert s.sla_for("USD") == 2
    assert s.sla_for(None) == 2


def test_settings_without_overrides_behave_as_before(monkeypatch):
    monkeypatch.delenv("RECON_SLA_MINUTES_BY_CURRENCY", raising=False)
    s = Settings.from_env()
    assert s.sla_minutes_by_currency == {}
    assert s.sla_for("INR") == s.sla_minutes


def test_parse_refund_tolerance_defaults_to_exact_match():
    assert parse_refund_tolerance("") == 0
    assert parse_refund_tolerance(" 1 ") == 1


@pytest.mark.parametrize("raw", ["-1", "0.5", "one"])
def test_parse_refund_tolerance_rejects_bad_values(raw):
    with pytest.raises(ValueError, match="bad refund tolerance"):
        parse_refund_tolerance(raw)


def test_settings_from_env_reads_refund_tolerance(monkeypatch):
    monkeypatch.setenv("RECON_REFUND_TOLERANCE_CENTS", "1")
    assert Settings.from_env().refund_tolerance_cents == 1
    monkeypatch.delenv("RECON_REFUND_TOLERANCE_CENTS")
    assert Settings.from_env().refund_tolerance_cents == 0


# (env var, lowest allowed value). One row per numeric setting, so adding a setting
# without a bound shows up as a missing row in review.
NUMERIC_SETTINGS = [
    ("RECON_SLA_MINUTES", 1),
    ("RECON_ALLOWED_LATENESS_SECONDS", 0),
    ("RECON_HORIZON_MINUTES", 1),
    ("STREAM_TRIGGER_SECONDS", 1),
    ("STREAM_MAX_OFFSETS_PER_TRIGGER", 1),
    ("STREAM_COMPACT_EVERY_BATCHES", 0),
    ("COMPACT_DELETE_FILE_THRESHOLD", 0),
    ("RECON_REALERT_COOLDOWN_MINUTES", 0),
]


@pytest.mark.parametrize(("name", "minimum"), NUMERIC_SETTINGS)
def test_numeric_setting_below_minimum_fails_at_startup(monkeypatch, name, minimum):
    monkeypatch.setenv(name, str(minimum - 1))
    with pytest.raises(ValueError, match=rf"bad {name}=.*must be >= {minimum}"):
        Settings.from_env()


@pytest.mark.parametrize(("name", "minimum"), NUMERIC_SETTINGS)
def test_numeric_setting_at_minimum_is_accepted(monkeypatch, name, minimum):
    monkeypatch.setenv(name, str(minimum))
    Settings.from_env()  # the boundary itself is a legal value (e.g. 0 disables compaction)


@pytest.mark.parametrize(("name", "minimum"), NUMERIC_SETTINGS)
@pytest.mark.parametrize("raw", ["", "2.5", "ten"])
def test_numeric_setting_that_is_not_a_whole_number_fails(monkeypatch, name, minimum, raw):
    monkeypatch.setenv(name, raw)
    with pytest.raises(ValueError, match=rf"bad {name}=.*whole number"):
        Settings.from_env()


def test_defaults_pass_validation(monkeypatch):
    for name, _ in NUMERIC_SETTINGS:
        monkeypatch.delenv(name, raising=False)
    s = Settings.from_env()
    assert (s.sla_minutes, s.allowed_lateness_seconds, s.horizon_minutes) == (2, 30, 360)
    assert s.compact_every_batches == 40 and s.compact_delete_file_threshold == 20


def test_whitespace_around_a_numeric_setting_is_tolerated(monkeypatch):
    monkeypatch.setenv("RECON_SLA_MINUTES", " 5 ")
    assert Settings.from_env().sla_minutes == 5
