"""A failed chart install must leave redacted evidence an Actions artifact can upload.

The admitted agent session and the scripted kind install it reuses both run
``helm install``. When that command fails, the private diagnostics database
keeps the redacted capture and ``target/factory-e2e`` gains a digest the
admitted agent job already uploads.
"""

from __future__ import annotations

import json
import os
import sqlite3
import stat
import textwrap
from pathlib import Path
from typing import Any

import pytest
import scripted_kind as sk
from c4_admitted_kind import AdmittedKind

SECRET = "install-evidence-secret-9f3c2a"
JWT = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxIn0.signaturevalue"
PEM = "-----BEGIN PRIVATE KEY-----\nMIIBogIBAAJB\n-----END PRIVATE KEY-----"
TIMEOUT = "Error: timed out waiting for the condition"
STATUS_WAIT = "status waited on curie-schema-migrate"
HISTORY_WAIT = "history waited on curie-schema-migrate"
LOG_MARKER = "migrate waited for the database"
HOOK_JOB = "curie-schema-migrate"
HOOK_POD = "curie-schema-migrate-pod"
WAITING_REASON = "ImagePullBackOff"
EVENT_REASON = "FailedScheduling"
NODE_REASON = "KubeletNotReady"
SUCCEEDED_HOOK = "curie-preflight-avx"


def _write_executable(path: Path, source: str) -> None:
    path.write_text(source)
    path.chmod(path.stat().st_mode | stat.S_IEXEC)


def _fake_tools(
    directory: Path, *, diagnostics_fail: bool, install_extra: str = "", logs_extra: str = ""
) -> None:
    directory.mkdir()
    payload = {
        "secret": SECRET,
        "jwt": JWT,
        "pem": PEM,
        "timeout": TIMEOUT,
        "status_wait": STATUS_WAIT,
        "history_wait": HISTORY_WAIT,
        "log_marker": LOG_MARKER,
        "hook_job": HOOK_JOB,
        "hook_pod": HOOK_POD,
        "waiting_reason": WAITING_REASON,
        "event_reason": EVENT_REASON,
        "node_reason": NODE_REASON,
        "succeeded_hook": SUCCEEDED_HOOK,
        "diagnostics_fail": diagnostics_fail,
        "install_extra": install_extra,
        "logs_extra": logs_extra,
    }
    script = textwrap.dedent(
        """\
        #!/usr/bin/env python3
        import json
        import sys

        payload = json.loads(sys.argv[1])
        argv = sys.argv[2:]
        tool = __import__("os").environ["INSTALL_EVIDENCE_TOOL"]
        leak = payload["secret"] + " " + payload["jwt"] + "\\n" + payload["pem"]

        def emit(document):
            json.dump(document, sys.stdout)
            sys.exit(0)

        if tool == "helm" and "install" in argv:
            sys.stderr.write(payload["timeout"] + "\\n" + leak + payload["install_extra"])
            sys.exit(1)
        if payload["diagnostics_fail"]:
            sys.stderr.write("diagnostic failed\\n" + leak)
            sys.exit(2)
        if tool == "helm" and "status" in argv:
            emit({
                "name": "curie",
                "namespace": "curie",
                "version": 1,
                "info": {
                    "status": "pending-install",
                    "description": payload["status_wait"],
                },
                "config": {"sealing": {"privateKey": payload["secret"]}},
                "manifest": "kind: Secret\\nstringData:\\n  token: " + payload["secret"],
            })
        if tool == "helm" and "history" in argv:
            emit([{
                "revision": 1,
                "status": "pending-install",
                "description": payload["history_wait"],
                "chart": "curie-0.0.0",
            }])
        if tool == "kubectl" and "logs" in argv:
            sys.stdout.write(payload["log_marker"] + "\\n" + leak + payload["logs_extra"])
            sys.exit(0)
        if tool == "kubectl" and "events" in argv:
            emit({"items": [{
                "type": "Warning",
                "reason": payload["event_reason"],
                "message": "pod stayed pending " + leak,
                "count": 4,
                "involvedObject": {"kind": "Pod", "name": payload["hook_pod"]},
            }]})
        if tool == "kubectl" and "nodes" in argv:
            emit({"items": [{
                "metadata": {"name": "kind-worker"},
                "status": {
                    "addresses": [{"type": "InternalIP", "address": "10.0.0.8"}],
                    "conditions": [{
                        "type": "Ready",
                        "status": "False",
                        "reason": payload["node_reason"],
                        "message": "node not ready " + payload["secret"],
                    }],
                },
            }]})
        if tool == "kubectl" and "jobs" in argv:
            emit({"items": [
                {
                    "metadata": {
                        "name": payload["hook_job"],
                        "annotations": {
                            "helm.sh/hook": "post-install",
                            "helm.sh/hook-delete-policy": "before-hook-creation",
                        },
                    },
                    "spec": {"template": {"spec": {"containers": [{
                        "name": "migrate",
                        "env": [{"name": "TOKEN", "value": payload["secret"]}],
                    }]}}},
                    "status": {
                        "failed": 1,
                        "conditions": [{
                            "type": "Failed",
                            "status": "True",
                            "reason": "BackoffLimitExceeded",
                            "message": payload["secret"],
                        }],
                    },
                },
                {
                    "metadata": {
                        "name": payload["succeeded_hook"],
                        "annotations": {"helm.sh/hook": "pre-install"},
                    },
                    "status": {"succeeded": 1},
                },
            ]})
        if tool == "kubectl" and "pods" in argv:
            emit({"items": [
                {
                    "metadata": {
                        "name": payload["hook_pod"],
                        "ownerReferences": [{
                            "kind": "Job",
                            "name": payload["hook_job"],
                        }],
                    },
                    "spec": {"containers": [{
                        "name": "migrate",
                        "env": [{"name": "TOKEN", "value": payload["secret"]}],
                    }]},
                    "status": {
                        "phase": "Pending",
                        "containerStatuses": [{
                            "name": "migrate",
                            "state": {"waiting": {
                                "reason": payload["waiting_reason"],
                                "message": "pull failed " + payload["secret"],
                            }},
                        }],
                    },
                },
                {
                    "metadata": {"name": "curie-api"},
                    "status": {"phase": "Running"},
                },
            ]})
        sys.exit(0)
        """
    )
    encoded = json.dumps(payload)
    for name in ("helm", "kubectl"):
        _write_executable(
            directory / name,
            "#!/usr/bin/env python3\n"
            "import os, runpy, sys\n"
            f"os.environ['INSTALL_EVIDENCE_TOOL'] = {name!r}\n"
            f"sys.argv = [sys.argv[0], {encoded!r}, *sys.argv[1:]]\n"
            "runpy.run_path(os.environ['INSTALL_EVIDENCE_FAKE'], run_name='__main__')\n",
        )
    fake = directory / "install-evidence-fake.py"
    fake.write_text(script)


def _prepare(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    diagnostics_fail: bool,
    install_extra: str = "",
    logs_extra: str = "",
) -> sk.ScriptedRun:
    tools = tmp_path / "fakes"
    _fake_tools(
        tools,
        diagnostics_fail=diagnostics_fail,
        install_extra=install_extra,
        logs_extra=logs_extra,
    )
    monkeypatch.setenv("INSTALL_EVIDENCE_FAKE", str(tools / "install-evidence-fake.py"))
    monkeypatch.setattr(sk, "REPO_ROOT", tmp_path)
    run = sk.ScriptedRun(sk.fe.parse_args(["scripted", "--scenario", "publication"]))
    run.env["PATH"] = os.pathsep.join((str(tools), run.env.get("PATH", "")))
    run.env["INSTALL_EVIDENCE_FAKE"] = str(tools / "install-evidence-fake.py")
    run.secrets.append(SECRET)
    return run


def _install(run: sk.ScriptedRun) -> None:
    run.command(
        "helm",
        "--kube-context",
        run.context,
        "install",
        "curie",
        "charts/curie",
        "-n",
        run.namespace,
        "--timeout",
        "15m",
        timeout=30,
    )


def _evidence(tmp_path: Path) -> dict[str, Any]:
    files = sorted((tmp_path / "target/factory-e2e").glob("admitted-install-failure-*.json"))
    assert len(files) == 1
    document = json.loads(files[0].read_text())
    raw = files[0].read_text()
    assert SECRET not in raw
    assert JWT not in raw
    assert "BEGIN PRIVATE KEY" not in raw
    assert "MIIBogIBAAJB" not in raw
    assert "10.0.0.8" not in raw
    return document


def test_scripted_install_failure_writes_redacted_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = _prepare(tmp_path, monkeypatch, diagnostics_fail=False)
    with pytest.raises(sk.ScriptedScenarioError, match="helm"):
        _install(run)
    document = _evidence(tmp_path)
    assert document["operation"] == "helm install"
    assert document["release"] == "curie"
    assert document["namespace"] == run.namespace
    assert document["context"] == run.context
    assert document["install_exit"] == 1
    assert TIMEOUT in document["install_output"]
    assert document["helm_status"]["status"] == "pending-install"
    assert document["helm_status"]["description"] == STATUS_WAIT
    assert "config" not in document["helm_status"]
    assert "manifest" not in document["helm_status"]
    assert document["helm_history"] == [
        {
            "revision": 1,
            "status": "pending-install",
            "description": HISTORY_WAIT,
            "chart": "curie-0.0.0",
        }
    ]
    (hook,) = document["hook_jobs"]
    assert hook["name"] == HOOK_JOB
    assert hook["hook"] == "post-install"
    assert hook["failed"] == 1
    assert SUCCEEDED_HOOK not in json.dumps(document["hook_jobs"])
    (pod,) = hook["pods"]
    assert pod["name"] == HOOK_POD
    assert pod["phase"] == "Pending"
    assert pod["waiting"] == [
        {"container": "migrate", "reason": WAITING_REASON, "message": "pull failed [REDACTED]"}
    ]
    assert LOG_MARKER in pod["logs"]
    assert "[REDACTED:jwt]" in pod["logs"]
    assert "[REDACTED:pem_private_key]" in pod["logs"]
    assert pod["events"][0]["reason"] == EVENT_REASON
    phases = {item["name"]: item["phase"] for item in document["pods"]}
    assert phases[HOOK_POD] == "Pending"
    assert phases["curie-api"] == "Running"
    assert document["pods"][0]["waiting"][0]["reason"] == WAITING_REASON
    (node,) = document["nodes"]
    assert node["name"] == "kind-worker"
    assert node["conditions"] == [
        {
            "type": "Ready",
            "status": "False",
            "reason": NODE_REASON,
            "message": "node not ready [REDACTED]",
        }
    ]
    assert "addresses" not in node
    assert run.evidence["install_failure"] == document


def test_admitted_install_failure_keeps_the_same_evidence_privately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = _prepare(tmp_path, monkeypatch, diagnostics_fail=False)
    admitted = AdmittedKind(tmp_path, tmp_path / "curie")
    admitted.env = run.env
    admitted.secrets.append(SECRET)
    admitted.context = run.context
    admitted.namespace = run.namespace
    admitted.run_id = run.run_id
    admitted.workdir = tmp_path / "work"
    admitted.workdir.mkdir()
    admitted.diagnostic_path = tmp_path / "diagnostics.sqlite3"
    monkeypatch.setattr(sk, "REPO_ROOT", tmp_path)
    with pytest.raises(RuntimeError, match="candidate infrastructure command helm"):
        _install(admitted)
    document = _evidence(tmp_path)
    assert document["helm_status"]["description"] == STATUS_WAIT
    assert document["hook_jobs"][0]["pods"][0]["waiting"][0]["reason"] == WAITING_REASON
    with sqlite3.connect(admitted.diagnostic_path) as database:
        stored = database.execute("SELECT evidence FROM install_failures").fetchall()
        details = database.execute("SELECT detail FROM failures").fetchall()
    assert stored
    private = "\n".join(row[0] for row in stored)
    assert SECRET not in private
    assert JWT not in private
    assert "MIIBogIBAAJB" not in private
    assert STATUS_WAIT in private
    assert WAITING_REASON in private
    assert NODE_REASON in private
    assert details
    assert SECRET not in "\n".join(row[0] for row in details)


def test_diagnostic_collection_failure_still_records_the_install(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = _prepare(tmp_path, monkeypatch, diagnostics_fail=True)
    with pytest.raises(sk.ScriptedScenarioError, match="timed out waiting for the condition"):
        _install(run)
    document = _evidence(tmp_path)
    assert document["install_exit"] == 1
    assert TIMEOUT in document["install_output"]
    assert SECRET not in document["install_output"]
    assert document["helm_status"]["unavailable"].startswith("exit ")
    assert document["hook_jobs"] == []
    assert document["pods"] == []
    assert document["nodes"] == []


def test_admitted_job_uploads_the_install_failure_digest() -> None:
    text = Path(".github/workflows/ci.yaml").read_text()
    start = text.index("  factory-admitted-agent:\n")
    end = text.index("\n  forge-instance-regression:\n", start)
    job = text[start:end]
    assert "name: Upload the admitted agent failure digests" in job
    assert "target/factory-e2e/admitted-install-failure-*.json" in job


# A database URL whose userinfo prefix sits just before the last 2000
# characters of the install output: truncating before redaction would cut the
# "postgresql://admin:" prefix off and leave the password behind.
DSN_PASSWORD = "dsnpassword7d1e"
DSN_TAIL = DSN_PASSWORD + "@db.internal:5432/curie\n"
STRADDLING_DSN = "\npostgresql://admin:" + DSN_TAIL + "x" * (2000 - len(DSN_TAIL))
# A hook log cut off inside a private key, so the key's END line never arrives.
TRUNCATED_KEY_BODY = "fake-key-body-cut-before-its-end-line"
TRUNCATED_PEM = "\n-----BEGIN PRIVATE KEY-----\n" + TRUNCATED_KEY_BODY


def test_install_output_is_redacted_before_it_is_bounded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = _prepare(tmp_path, monkeypatch, diagnostics_fail=False, install_extra=STRADDLING_DSN)
    with pytest.raises(sk.ScriptedScenarioError) as failure:
        _install(run)
    assert DSN_PASSWORD not in str(failure.value)
    files = sorted((tmp_path / "target/factory-e2e").glob("admitted-install-failure-*.json"))
    assert len(files) == 1
    assert DSN_PASSWORD not in files[0].read_text()


def test_a_hook_log_cut_inside_a_private_key_keeps_the_key_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = _prepare(tmp_path, monkeypatch, diagnostics_fail=False, logs_extra=TRUNCATED_PEM)
    with pytest.raises(sk.ScriptedScenarioError):
        _install(run)
    document = _evidence(tmp_path)
    assert LOG_MARKER in document["hook_jobs"][0]["pods"][0]["logs"]
    assert TRUNCATED_KEY_BODY not in json.dumps(document)


def test_no_digest_is_written_when_redaction_is_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = _prepare(tmp_path, monkeypatch, diagnostics_fail=False)

    def unavailable(value: str) -> str:
        raise ImportError("curie_telemetry.redact")

    monkeypatch.setattr(sk, "_redact_text", unavailable)
    with pytest.raises(sk.ScriptedScenarioError, match="helm") as failure:
        _install(run)
    assert SECRET not in str(failure.value)
    assert not list((tmp_path / "target/factory-e2e").glob("admitted-install-failure-*.json"))
    assert "install_failure" not in run.evidence
