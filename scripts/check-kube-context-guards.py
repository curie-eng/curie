#!/usr/bin/env python3
"""Offline entry-point probes for the cluster kube-context guards."""

from __future__ import annotations

import os
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TOOLS = ("kubectl", "helm", "kind", "curie", "docker", "uv")


def _stub(bin_dir: Path, name: str, body: str | None = None) -> None:
    path = bin_dir / name
    path.write_text(
        body
        or '#!/bin/sh\nprintf "%s %s\\n" "$0" "$*" >> "$CLUSTER_COMMAND_LOG"\nexit 97\n'
    )
    path.chmod(0o755)


def _run(
    script: str,
    args: list[str],
    *,
    bin_dir: Path,
    command_log: Path,
    extra_env: dict[str, str] | None = None,
) -> tuple[subprocess.CompletedProcess[str], str]:
    if command_log.exists():
        command_log.unlink()
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "CURIE_BIN": str(bin_dir / "curie"),
        "CURIE_E2E_NAMESPACE": "test-owned-run",
        "CURIE_E2E_RELEASE": "test-owned-run",
        "KUBECONFIG": str(command_log.parent / "isolated-kubeconfig"),
        "CLUSTER_COMMAND_LOG": str(command_log),
    }
    for key in ("CURIE_E2E_KUBE_CONTEXT", "CONNECTOR_READINESS_CONTEXT", "CURIE_2428_CONTEXT"):
        env.pop(key, None)
    env.update(extra_env or {})
    result = subprocess.run(
        ["bash", str(ROOT / script), *args],
        env=env,
        text=True,
        capture_output=True,
        timeout=60,
        check=False,
    )
    log = command_log.read_text() if command_log.exists() else ""
    return result, log


def _forbidden_probes(bin_dir: Path, command_log: Path) -> None:
    critical = "k" + "8"
    for forbidden in (critical, critical + "scratch"):
        for script, args in (
            ("scripts/chart-runtime-e2e.sh", []),
            ("cli/scripts/recovery-drill.sh", ["--surface", "cluster"]),
            (
                "charts/curie/ci/runtime/connector-readiness-runtime.sh",
                ["--namespace", "test-guard"],
            ),
        ):
            result, log = _run(
                script,
                [*args, "--context", forbidden, "--force"],
                bin_dir=bin_dir,
                command_log=command_log,
            )
            assert result.returncode != 0, (script, result.stdout, result.stderr)
            assert "refusing forbidden kube context" in result.stderr, (
                script,
                result.stdout,
                result.stderr,
            )
            assert log == "", (script, forbidden, log)


def _permitted_probes(bin_dir: Path, command_log: Path) -> None:
    scratch = "run" + "-scratch"
    result, log = _run(
        "scripts/chart-runtime-e2e.sh",
        ["--context", scratch],
        bin_dir=bin_dir,
        command_log=command_log,
    )
    assert "forbidden kube context" not in result.stderr, result.stderr
    lines = log.splitlines()
    assert lines and lines[0].split()[0].endswith("kubectl"), lines
    assert f"--context {scratch}" in lines[0], lines

    result, log = _run(
        "cli/scripts/recovery-drill.sh",
        ["--surface", "cluster", "--context", "scratch-cluster", "--force"],
        bin_dir=bin_dir,
        command_log=command_log,
    )
    assert result.returncode != 0, (result.stdout, result.stderr)
    assert "cluster surface is wired to refuse soak ownership" in result.stderr, result.stderr
    assert log == "", log

    connector = "charts/curie/ci/runtime/connector-readiness-runtime.sh"
    for context, namespace, expected in (
        ("xProdCurietechAi", "test-guard", "refusing context"),
        ("xStagingCurietechAi", "test-guard", "refusing context"),
        ("kind-ci-fixture", "curie", "refusing namespace"),
    ):
        result, log = _run(
            connector,
            ["--context", context, "--namespace", namespace, "--force"],
            bin_dir=bin_dir,
            command_log=command_log,
        )
        assert result.returncode != 0 and expected in result.stderr, (
            context,
            result.stdout,
            result.stderr,
        )
        assert log == "", (context, log)
    result, log = _run(
        connector,
        ["--context", "kind-ci-fixture", "--namespace", "test-guard", "--force"],
        bin_dir=bin_dir,
        command_log=command_log,
    )
    assert "refusing" not in result.stderr, result.stderr
    assert "--context kind-ci-fixture" in log, log


def _metrics_probes(bin_dir: Path, command_log: Path) -> None:
    script = "charts/curie/ci/runtime/metrics-alerts-runtime.sh"
    result, log = _run(script, [], bin_dir=bin_dir, command_log=command_log)
    assert result.returncode != 0, (result.stdout, result.stderr)
    assert "context flag or CURIE_2428_CONTEXT is required" in result.stderr, result.stderr
    assert log == "", log
    result, log = _run(
        script,
        ["--context", "scratch-cluster"],
        bin_dir=bin_dir,
        command_log=command_log,
    )
    assert result.returncode != 0, (result.stdout, result.stderr)
    assert "--context scratch-cluster" in log, log


def main() -> int:
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        bin_dir = tmp / "bin"
        bin_dir.mkdir()
        for tool in TOOLS:
            _stub(bin_dir, tool)
        command_log = tmp / "cluster-commands"
        _forbidden_probes(bin_dir, command_log)
        _permitted_probes(bin_dir, command_log)
        _metrics_probes(bin_dir, command_log)
    print("kube-context entry-point probes passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
