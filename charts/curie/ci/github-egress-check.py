#!/usr/bin/env python3
"""The chart's built-in GitHub egress must cover the checked-in meta snapshot.

The snapshot is a checked-in copy of https://api.github.com/meta with the date
it was captured. A GitHub code host with no explicit egress renders this
built-in set, so every git, web and api range in the snapshot must be present,
and the built-in set may not carry any other range.
"""

from __future__ import annotations

import datetime
import ipaddress
import json
import sys
from pathlib import Path

import yaml


def fail(message: str) -> None:
    sys.stderr.write(f"FAIL: {message}\n")
    raise SystemExit(1)


def cidr_set(values: object, label: str) -> set[str]:
    if not isinstance(values, list) or not values:
        fail(f"{label} must be a non-empty list of CIDRs")
    result: set[str] = set()
    for value in values:
        if not isinstance(value, str):
            fail(f"{label} contains a non-string CIDR {value!r}")
        try:
            ipaddress.ip_network(value, strict=True)
        except ValueError as error:
            fail(f"{label} contains an invalid CIDR {value!r}: {error}")
        result.add(value)
    return result


def main() -> None:
    if len(sys.argv) != 3:
        fail("usage: github-egress-check.py <builtin-egress.yaml> <github-meta.json>")
    builtin_path, meta_path = Path(sys.argv[1]), Path(sys.argv[2])
    if not meta_path.is_file():
        fail(f"checked-in GitHub meta snapshot is missing: {meta_path}")
    snapshot = json.loads(meta_path.read_text(encoding="utf-8"))
    if not isinstance(snapshot, dict):
        fail("GitHub meta snapshot must be a JSON object")
    captured = snapshot.get("captured_on")
    if not isinstance(captured, str):
        fail("GitHub meta snapshot must record captured_on as an ISO date")
    try:
        captured_date = datetime.date.fromisoformat(captured)
    except ValueError as error:
        fail(f"GitHub meta snapshot captured_on is not a real date: {captured!r}: {error}")
    if captured_date.isoformat() != captured:
        fail(f"GitHub meta snapshot captured_on must use YYYY-MM-DD: {captured!r}")
    if snapshot.get("source") != "https://api.github.com/meta":
        fail("GitHub meta snapshot source must be https://api.github.com/meta")
    response = snapshot.get("response")
    if not isinstance(response, dict):
        fail("GitHub meta snapshot must carry the API response object")
    expected: set[str] = set()
    for section in ("git", "web", "api"):
        expected |= cidr_set(response.get(section), f"GitHub meta response.{section}")

    builtin = yaml.safe_load(builtin_path.read_text(encoding="utf-8"))
    if not isinstance(builtin, dict) or builtin.get("port") != 443:
        fail("built-in GitHub egress fixture must declare port 443")
    actual = cidr_set(builtin.get("cidrs"), "built-in GitHub egress cidrs")

    missing = sorted(expected - actual)
    extra = sorted(actual - expected)
    if missing or extra:
        fail(
            "built-in GitHub egress does not match the checked-in GitHub meta "
            f"snapshot captured {captured}: missing {missing}, unexpected {extra}"
        )
    print(
        "  ok: built-in GitHub egress covers all "
        f"{len(expected)} git, web and api ranges captured {captured}"
    )


if __name__ == "__main__":
    main()
