"""The gate that keeps cargo-deny advisory exceptions exact and time-boxed."""

from __future__ import annotations

import importlib.util
import tomllib
from datetime import date, timedelta
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parent.parent
TODAY = date(2026, 12, 1)
REASON = (
    "unmaintained, required by arrow; owner: maintainers; "
    "review-by: 2027-01-15; tracking: https://example.com/issues/1"
)


def _load() -> ModuleType:
    path = ROOT / "scripts" / "check_advisory_exceptions.py"
    spec = importlib.util.spec_from_file_location("check_advisory_exceptions", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


gate = _load()


def _config(*entries: object) -> dict[str, object]:
    return {"advisories": {"ignore": list(entries)}}


def test_no_exceptions_is_valid():
    assert gate.check({}, TODAY) == []
    assert gate.check(_config(), TODAY) == []


def test_exact_time_boxed_exception_is_valid():
    assert gate.check(_config({"id": "RUSTSEC-2026-0001", "reason": REASON}), TODAY) == []


@pytest.mark.parametrize(
    "entry",
    [
        "RUSTSEC-2026-0001",
        {"crate": "chrono", "reason": REASON},
        {"id": "RUSTSEC-2026-0001"},
        {"id": "RUSTSEC-2026-0001", "crate": "chrono", "reason": REASON},
    ],
)
def test_only_exact_ids_with_a_reason_are_accepted(entry):
    (error,) = gate.check(_config(entry), TODAY)
    assert "exactly `id` and `reason`" in error


def test_id_must_be_an_advisory_id():
    (error,) = gate.check(_config({"id": "chrono", "reason": REASON}), TODAY)
    assert "advisory id" in error


@pytest.mark.parametrize("field", ["owner", "review-by", "tracking"])
def test_each_reason_field_is_required(field):
    reason = "; ".join(part for part in REASON.split("; ") if not part.startswith(f"{field}:"))
    (error,) = gate.check(_config({"id": "RUSTSEC-2026-0001", "reason": reason}), TODAY)
    assert f"`{field}:" in error


def test_review_date_boundaries():
    def errors(review_by: date) -> list[str]:
        reason = REASON.replace("2027-01-15", review_by.isoformat())
        return gate.check(_config({"id": "RUSTSEC-2026-0001", "reason": reason}), TODAY)

    limit = TODAY + timedelta(days=gate.MAX_REVIEW_DAYS)
    assert errors(TODAY) == []
    assert errors(limit) == []
    assert "has passed" in errors(TODAY - timedelta(days=1))[0]
    assert "days ahead" in errors(limit + timedelta(days=1))[0]


def test_invalid_review_date_is_reported():
    reason = REASON.replace("2027-01-15", "2027-02-30")
    (error,) = gate.check(_config({"id": "RUSTSEC-2026-0001", "reason": reason}), TODAY)
    assert "not a valid date" in error


def test_duplicate_exception_is_reported():
    entry = {"id": "RUSTSEC-2026-0001", "reason": REASON}
    (error,) = gate.check(_config(entry, dict(entry)), TODAY)
    assert "duplicate" in error


def test_repository_exceptions_are_well_formed():
    """Shape only: expiry is enforced by the script in CI, not by the test suite."""
    with (ROOT / "deny.toml").open("rb") as handle:
        config = tomllib.load(handle)
    for entry in config["advisories"]["ignore"]:
        review_by = date.fromisoformat(
            entry["reason"].split("review-by: ")[1].split(";")[0].strip()
        )
        assert gate.check(_config(entry), review_by) == []


def test_command_line_reports_and_fails(tmp_path, capsys):
    config = tmp_path / "deny.toml"
    config.write_text(
        '[advisories]\nignore = [{ crate = "chrono", reason = "x" }]\n', encoding="utf-8"
    )
    assert gate.main(["--config", str(config), "--today", "2026-12-01"]) == 1
    assert "not allowed" in capsys.readouterr().err

    config.write_text("[advisories]\nignore = []\n", encoding="utf-8")
    assert gate.main(["--config", str(config), "--today", "2026-12-01"]) == 0
