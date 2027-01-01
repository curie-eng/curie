"""Runtime kube-context guards for the cluster entry-point scripts.

These checks exercise the scripts' real entry points with isolated command
stubs so a regression in the allowed-context policy or the forbidden-context
refusal fails before any cluster command can run.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
SCRIPTS = (
    ("scripts/chart-runtime-e2e.sh", []),
    ("cli/scripts/recovery-drill.sh", ["--surface", "cluster"]),
    ("charts/curie/ci/runtime/connector-readiness-runtime.sh", ["--namespace", "test-guard"]),
)
STUB_TOOLS = ("kubectl", "helm", "kind", "curie", "docker", "uv")


def _write_stubs(bin_dir: Path) -> None:
    for tool in STUB_TOOLS:
        path = bin_dir / tool
        path.write_text(
            '#!/bin/sh\nprintf "%s %s\\n" "$0" "$*" >> "$CLUSTER_COMMAND_LOG"\nexit 97\n'
        )
        path.chmod(0o755)


def test_cluster_entrypoints_run_their_context_guard_self_tests() -> None:
    for relative_path, _ in SCRIPTS:
        result = subprocess.run(
            ["bash", str(ROOT / relative_path), "--self-test"],
            cwd=ROOT,
            text=True,
            capture_output=True,
            timeout=60,
            check=False,
        )
        output = result.stdout + result.stderr
        assert result.returncode == 0, f"{relative_path}: {output}"
        assert "guard self-test passed" in output, f"{relative_path}: {output}"


def test_cluster_entrypoints_refuse_forbidden_contexts_before_cluster_commands(
    tmp_path: Path,
) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    command_log = tmp_path / "cluster-commands"
    _write_stubs(bin_dir)
    critical = "k" + "8"
    forbidden_contexts = (critical, critical + "scratch")
    for relative_path, args in SCRIPTS:
        for forbidden in forbidden_contexts:
            if command_log.exists():
                command_log.unlink()
            env = {
                **os.environ,
                "PATH": f"{bin_dir}:{os.environ['PATH']}",
                "CURIE_BIN": str(bin_dir / "curie"),
                "CURIE_E2E_NAMESPACE": "test-owned-run",
                "CURIE_E2E_RELEASE": "test-owned-run",
                "KUBECONFIG": str(tmp_path / "isolated-kubeconfig"),
                "CLUSTER_COMMAND_LOG": str(command_log),
            }
            for key in (
                "CURIE_E2E_KUBE_CONTEXT",
                "CONNECTOR_READINESS_CONTEXT",
                "CURIE_2428_CONTEXT",
            ):
                env.pop(key, None)
            result = subprocess.run(
                [
                    "bash",
                    str(ROOT / relative_path),
                    *args,
                    "--context",
                    forbidden,
                    "--force",
                ],
                env=env,
                text=True,
                capture_output=True,
                timeout=60,
                check=False,
            )
            assert result.returncode != 0, result.stdout + result.stderr
            assert "refusing forbidden kube context" in result.stderr, (
                result.stdout + result.stderr
            )
            assert not command_log.exists(), (
                command_log.read_text() if command_log.exists() else ""
            )


def test_recovery_drill_self_test_json_stdout_is_one_object() -> None:
    result = subprocess.run(
        ["bash", str(ROOT / "cli/scripts/recovery-drill.sh"), "--self-test", "--json"],
        cwd=ROOT,
        text=True,
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    parsed = json.loads(result.stdout)
    assert isinstance(parsed, dict) and parsed["status"] == "self-test", result.stdout
    assert "guard self-test passed" in result.stderr, result.stderr
