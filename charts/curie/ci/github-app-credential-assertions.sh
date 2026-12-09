#!/usr/bin/env bash
#
# Render-assertion test for the GitHub App credential (ADR-0092).
#
# Two properties, both learned the hard way on a live cluster:
#
#   (a) The App ID must reach the API as the DIGITS. helm's `--set` parses a
#       bare number and a --reuse-values round trip turns it into a float64, so
#       app id 1234567 renders as "1.234567e+06", the JWT's `iss` claim is wrong,
#       and every GitHub call answers 401. The chart must validate the ID and
#       quote its decimal digits, and the CLI must use --set-string.
#   (b) A BYO `githubAppExistingSecret` must make the chart REFERENCE a Secret
#       rather than carry the key, so the PEM never enters helm's stored values.
#       Without it the key is copied into every retained release revision (10 by
#       default) and `helm get values` can print it.
#
# Accepted App ID forms, invalid inputs, and Secret references are asserted.
set -euo pipefail

CHART="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

python3 - "$CHART" <<'PY'
import os
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import yaml

CHART = sys.argv[1]
WORKERS = min(8, os.cpu_count() or 4)
REJECTION_MESSAGE = "empty string or a positive integer of 1 to 18 decimal digits"


def fail(case_name: str, message: str) -> None:
    print(f"FAIL [{case_name}] {message}", file=sys.stderr)
    sys.exit(1)


def render(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "helm",
            "template",
            "credential-check",
            CHART,
            *args,
            "-s",
            "templates/api.yaml",
            "-s",
            "templates/secrets.yaml",
        ],
        capture_output=True,
        text=True,
        check=False,
    )


def check_reference(rendered: str, expected_name: str, expected_key: str) -> None:
    docs = [d for d in yaml.safe_load_all(rendered) if d]
    try:
        deployments = [
            d
            for d in docs
            if d["kind"] == "Deployment"
            and d["metadata"]["labels"].get("app.kubernetes.io/component") == "api"
        ]
        assert len(deployments) == 1, "expected one API Deployment"
        container = next(
            c for c in deployments[0]["spec"]["template"]["spec"]["containers"] if c["name"] == "api"
        )
        entries = [e for e in container["env"] if e["name"] == "GITHUB_APP_PRIVATE_KEY"]
        assert len(entries) == 1, "expected exactly one GITHUB_APP_PRIVATE_KEY env"
        entry = entries[0]
        assert "value" not in entry, "private key must reference a Secret"
        reference = entry["valueFrom"]["secretKeyRef"]
        name = expected_name
        if name == "managed":
            secrets = [
                d
                for d in docs
                if d["kind"] == "Secret" and "githubAppPrivateKey" in d.get("stringData", {})
            ]
            assert len(secrets) == 1, "expected one rendered managed credential Secret"
            name = secrets[0]["metadata"]["name"]
        assert reference["name"] == name, f"Secret name {reference['name']!r} != {name!r}"
        assert reference["key"] == expected_key, (
            f"Secret key {reference['key']!r} != {expected_key!r}"
        )
    except (AssertionError, KeyError, StopIteration, TypeError) as exc:
        fail("credential reference", str(exc))


def check_app_id(case_name: str, expected: str, result: subprocess.CompletedProcess[str]) -> None:
    if result.returncode != 0:
        fail(case_name, "valid App ID failed to render")
    try:
        deployments = [
            d
            for d in yaml.safe_load_all(result.stdout)
            if d
            and d.get("kind") == "Deployment"
            and d["metadata"]["labels"].get("app.kubernetes.io/component") == "api"
        ]
        assert len(deployments) == 1, "expected one API Deployment"
        container = next(
            c for c in deployments[0]["spec"]["template"]["spec"]["containers"] if c["name"] == "api"
        )
        entries = [e for e in container["env"] if e["name"] == "GITHUB_APP_ID"]
        assert len(entries) == 1, "expected exactly one GITHUB_APP_ID env"
        value = entries[0].get("value")
        assert isinstance(value, str), f"App ID must be a quoted string, got {value!r}"
        assert value == expected, f"GITHUB_APP_ID rendered as {value!r}, expected {expected!r}"
    except (AssertionError, KeyError, StopIteration, TypeError) as exc:
        fail(case_name, str(exc))


def check_rejected(case_name: str, result: subprocess.CompletedProcess[str]) -> None:
    if result.returncode == 0:
        fail(case_name, "invalid api.githubAppId rendered successfully")
    error = result.stdout + result.stderr
    if "api.githubAppId" not in error:
        fail(case_name, "rejection must name api.githubAppId")
    if REJECTION_MESSAGE not in error:
        fail(case_name, "rejection must describe the accepted App ID forms")


# Phase 1: check Secret references first so credential-wiring regressions fail fast.
reference_cases: list[tuple[list[str], str, str]] = [
    # (d) Default path references the managed Secret rendered in the same release.
    (["--set", "api.githubAppPrivateKey=X"], "managed", "githubAppPrivateKey"),
    # (e) BYO name and key must belong to GITHUB_APP_PRIVATE_KEY, not another env.
    (["--set", "api.githubAppExistingSecret=example-app-key"], "example-app-key", "privateKey"),
    (
        [
            "--set",
            "api.githubAppExistingSecret=example-app-key",
            "--set",
            "api.githubAppExistingSecretKey=customPemKey",
        ],
        "example-app-key",
        "customPemKey",
    ),
    # (f) BYO wins even with a stale inline key; retain the custom key selection.
    (
        [
            "--set",
            "api.githubAppExistingSecret=example-app-key",
            "--set",
            "api.githubAppExistingSecretKey=customPemKey",
            "--set",
            "api.githubAppPrivateKey=STALE",
        ],
        "example-app-key",
        "customPemKey",
    ),
]

with ThreadPoolExecutor(max_workers=WORKERS) as pool:
    ref_results = list(pool.map(lambda item: render(item[0]), reference_cases))
    for (_, expected_name, expected_key), result in zip(reference_cases, ref_results, strict=True):
        if result.returncode != 0:
            fail("credential reference", result.stderr.strip() or "helm template failed")
        check_reference(result.stdout, expected_name, expected_key)

    # Phase 2: validate all accepted and rejected App ID forms in parallel.
    with tempfile.TemporaryDirectory(prefix="curie-github-app-values-") as tmpdir:
        tmp = Path(tmpdir)

        def values_file(case_name: str, raw_value: str) -> list[str]:
            path = tmp / f"{case_name}.yaml"
            path.write_text(f"api:\n  githubAppId: {raw_value}\n")
            return ["-f", str(path)]

        valid_cases: list[tuple[str, str, list[str]]] = [
            # The default and an explicitly empty string remain the exact empty string.
            ("default-empty", "", []),
            ("explicit-empty", "", ["--set-string", "api.githubAppId="]),
            # Canonical strings preserve every decimal digit, including the upper bound.
            (
                "string-id",
                "1234567",
                ["--set-string", "api.githubAppId=1234567", "--set", "api.githubAppPrivateKey=X"],
            ),
            ("string-minimum", "1", ["--set-string", "api.githubAppId=1"]),
            (
                "string-precise-large",
                "123456789012345678",
                ["--set-string", "api.githubAppId=123456789012345678"],
            ),
            (
                "string-maximum",
                "999999999999999999",
                ["--set-string", "api.githubAppId=999999999999999999"],
            ),
            # Integer inputs and retained float64 values render with decimal int64 digits.
            ("numeric-id", "1234567", ["--set", "api.githubAppId=1234567"]),
            ("numeric-minimum", "1", ["--set", "api.githubAppId=1"]),
            (
                "numeric-maximum",
                "999999999999999999",
                ["--set", "api.githubAppId=999999999999999999"],
            ),
            ("unquoted-values-id", "4475970", values_file("unquoted-values-id", "4475970")),
            ("retained-float-id", "1234567", values_file("retained-float-id", "1234567.0")),
            (
                "retained-scientific-id",
                "1234567",
                values_file("retained-scientific-id", "1.234567e+06"),
            ),
            (
                "float-below-maximum",
                "999999999999999872",
                values_file("float-below-maximum", "999999999999999872.0"),
            ),
        ]

        rejected_cases: list[tuple[str, list[str]]] = [
            # Noncanonical strings must fail before a credential can reach the API.
            ("alphabetic-string", ["--set-string", "api.githubAppId=abc"]),
            ("leading-zero-string", ["--set-string", "api.githubAppId=01234567"]),
            ("scientific-string", ["--set-string", "api.githubAppId=1.234567e+06"]),
            ("whitespace-string", ["--set-string", "api.githubAppId= 123 "]),
            ("zero-string", ["--set-string", "api.githubAppId=0"]),
            ("negative-string", ["--set-string", "api.githubAppId=-1"]),
            ("fractional-string", ["--set-string", "api.githubAppId=1.5"]),
            ("plus-prefixed-string", ["--set-string", "api.githubAppId=+123"]),
            ("string-above-maximum", ["--set-string", "api.githubAppId=1000000000000000000"]),
            ("nineteen-digit-string", ["--set-string", "api.githubAppId=1234567890123456789"]),
            # Only positive whole numeric values inside the decimal bound are accepted.
            ("numeric-zero", ["--set", "api.githubAppId=0"]),
            ("numeric-negative", ["--set", "api.githubAppId=-5"]),
            ("numeric-above-maximum", ["--set", "api.githubAppId=1000000000000000000"]),
            ("twenty-digit-bare-value", ["--set", "api.githubAppId=12345678901234567890"]),
            *[
                (case_name, values_file(case_name, raw_value))
                for case_name, raw_value in (
                    ("numeric-fraction", "1.5"),
                    ("float-zero", "0.0"),
                    ("float-negative", "-1.0"),
                    ("float-rounded-maximum", "999999999999999999.0"),
                    ("float-above-maximum", "1.0e+18"),
                    ("boolean-true", "true"),
                    ("boolean-false", "false"),
                    ("list", "[1234567]"),
                    ("empty-list", "[]"),
                    ("map", "{id: 1234567}"),
                    ("empty-map", "{}"),
                )
            ],
        ]

        valid_futures = [pool.submit(render, args) for _, _, args in valid_cases]
        rejected_futures = [pool.submit(render, args) for _, args in rejected_cases]

        for (case_name, expected, _), future in zip(valid_cases, valid_futures, strict=True):
            check_app_id(case_name, expected, future.result())
        for (case_name, _), future in zip(rejected_cases, rejected_futures, strict=True):
            check_rejected(case_name, future.result())

print("github-app-credential-assertions: all assertions passed")
PY
