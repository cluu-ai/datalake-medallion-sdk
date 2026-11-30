"""Gate for the advisory exceptions in deny.toml.

cargo-deny has no expiry for ignored advisories, so an exception could outlive
its reason unnoticed. This check keeps every exception exact and time-boxed:

- one entry per advisory id, never per crate, so a new advisory still fails;
- the reason carries ``owner:``, ``review-by: YYYY-MM-DD`` and ``tracking: <url>``;
- the review date is in the future and at most ``MAX_REVIEW_DAYS`` ahead.

Standard library only. Usage: ``python scripts/check_advisory_exceptions.py``.
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from datetime import date, timedelta
from pathlib import Path
from typing import Any

MAX_REVIEW_DAYS = 90

_ID = re.compile(r"RUSTSEC-\d{4}-\d{4}")
_OWNER = re.compile(r"(?:^|;\s*)owner:\s*[^;\s][^;]*")
_REVIEW = re.compile(r"(?:^|;\s*)review-by:\s*(\d{4}-\d{2}-\d{2})\s*(?:;|$)")
_TRACKING = re.compile(r"(?:^|;\s*)tracking:\s*https://\S+")


def check(config: dict[str, Any], today: date) -> list[str]:
    """Returns one message per problem; an empty list means every exception is valid."""
    entries = config.get("advisories", {}).get("ignore", [])
    errors: list[str] = []
    seen: set[str] = set()
    for index, entry in enumerate(entries):
        where = f"advisories.ignore[{index}]"
        if not isinstance(entry, dict) or set(entry) != {"id", "reason"}:
            errors.append(
                f"{where}: must be a table with exactly `id` and `reason` "
                "(exceptions by crate or as bare strings are not allowed)"
            )
            continue
        advisory, reason = entry["id"], entry["reason"]
        if not isinstance(advisory, str) or not _ID.fullmatch(advisory):
            errors.append(f"{where}: `id` must be an advisory id such as RUSTSEC-2026-0001")
            continue
        where = f"{where} ({advisory})"
        if advisory in seen:
            errors.append(f"{where}: duplicate exception")
        seen.add(advisory)
        if not isinstance(reason, str):
            errors.append(f"{where}: `reason` must be a string")
            continue
        if not _OWNER.search(reason):
            errors.append(f"{where}: the reason needs `owner: <who reviews it>`")
        if not _TRACKING.search(reason):
            errors.append(f"{where}: the reason needs `tracking: https://...`")
        review = _REVIEW.search(reason)
        if review is None:
            errors.append(f"{where}: the reason needs `review-by: YYYY-MM-DD`")
            continue
        try:
            review_by = date.fromisoformat(review.group(1))
        except ValueError:
            errors.append(f"{where}: `review-by: {review.group(1)}` is not a valid date")
            continue
        if review_by < today:
            errors.append(
                f"{where}: the review date {review_by} has passed; "
                "re-evaluate the advisory, then remove the exception or renew it"
            )
        elif review_by > today + timedelta(days=MAX_REVIEW_DAYS):
            errors.append(
                f"{where}: the review date {review_by} is more than {MAX_REVIEW_DAYS} days ahead"
            )
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", type=Path, default=Path("deny.toml"))
    parser.add_argument("--today", type=date.fromisoformat, default=None)
    args = parser.parse_args(argv)

    with args.config.open("rb") as handle:
        config = tomllib.load(handle)
    errors = check(config, args.today or date.today())
    for message in errors:
        print(f"error: {args.config}: {message}", file=sys.stderr)
    if not errors:
        count = len(config.get("advisories", {}).get("ignore", []))
        print(f"{args.config}: {count} advisory exception(s), all exact and time-boxed")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
