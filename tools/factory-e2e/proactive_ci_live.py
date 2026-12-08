"""Owned live resources for the scheduled fixture driver."""

from __future__ import annotations

import json
import os
import re
import secrets
import shutil
import sqlite3
import subprocess
import uuid
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import asdict, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import factory_e2e as fe
from proactive_ci_admission import GENUINE_TRIGGER, SUBSTITUTED_TRIGGER
from proactive_ci_budget import BudgetRefusal, RelayRoute, reserve_session
from proactive_ci_observation import FixtureTarget, Unverified, read_object, write_observation
from proactive_ci_relay_live import (
    Rehearsal,
    SessionRelay,
    probe_model,
    relay_source,
    running_relay,
    running_scripted_model,
)

ROOT = Path(__file__).resolve().parents[2]

_GIT_PATH = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_REGISTRY_OWNER = "curie.dev/candidate-observation"
_RELAY_POD = "repair-model-relay"
_RELAY_PORT = 8080
# The body marker scheduled intake writes on every tracking issue it opens.
_SCHEDULED_MARKER = "<!-- curie-scheduled-item:"
ADMISSION_PASSES = 3
LEG_2_INSTALL = "leg-2-install"
SERVICE_INSTALL = "service"
_ISSUE_PAGES = 10


class Candidate(fe.Preflight):
    docker_context: str

    def delete_namespaces(self) -> dict[str, Any]:
        crds = json.loads(self.kubectl("get", "crd", "-l", fe.OWNER_LABEL, "-o", "json"))
        self.created_crds = [
            row["metadata"]["name"]
            for row in crds["items"]
            if (row["metadata"].get("annotations") or {}).get(fe.RUN_ANNOTATION) == self.run_id
        ]
        return super().delete_namespaces()

    def _buildx(self, argv: list[str], name: str) -> None:
        argv = [
            argv[0],
            f"--context={self.docker_context}",
            *argv[1:-1],
            "--label",
            f"org.opencontainers.image.revision={self.candidate}",
            argv[-1],
        ]
        super()._buildx(argv, name)


def _priority_names(config: dict[str, Any]) -> list[str]:
    names = config["install"]["priority_classes"]
    if (
        not isinstance(names, list)
        or len(names) != 2
        or any(
            not isinstance(name, str) or not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?", name)
            for name in names
        )
        or names[0] == names[1]
        or set(names) & {"curie-platform", "curie-sandbox"}
    ):
        raise Unverified("invalid_candidate_priority_classes")
    return names


def _priority_values(values: dict[str, Any]) -> dict[str, Any]:
    for key in ("platform", "sandbox"):
        values["priorityClasses"][key]["create"] = True
    return values


def _priority_objects(candidate: Candidate, names: list[str]) -> list[dict[str, Any]]:
    rows = []
    for name in names:
        output = candidate.kubectl(
            "get",
            "priorityclass",
            name,
            "--ignore-not-found",
            "-o",
            "json",
        )
        if output.strip():
            rows.append(json.loads(output)["metadata"])
    return rows


def _delete_priorities(candidate: Candidate, names: list[str]) -> dict[str, Any]:
    for metadata in _priority_objects(candidate, names):
        helm = metadata.get("annotations") or {}
        if (
            helm.get("meta.helm.sh/release-name") != candidate.release
            or helm.get("meta.helm.sh/release-namespace") != candidate.namespace
        ):
            raise Unverified("candidate_priority_class_owner_mismatch")
        candidate.kubectl(
            "delete",
            "priorityclass",
            metadata["name"],
            "--ignore-not-found",
            "--wait=true",
        )
    if _priority_objects(candidate, names):
        raise Unverified("candidate_priority_classes_remain")
    return {"priority_classes_absent": True}


def _candidate(
    config: dict[str, Any], target: FixtureTarget, sha: str, evidence: Path
) -> Candidate:
    install = config["install"]
    github = config["github"]
    namespace = install["namespace"]
    if not re.fullmatch(r"test-[a-z0-9]+(?:-[a-z0-9]+)*", namespace) or len(namespace) > 44:
        raise Unverified("invalid_candidate_namespace")
    port = install["registry_port"]
    if type(port) is not int or not 1024 <= port <= 65535:
        raise Unverified("invalid_candidate_registry")
    priorities = _priority_names(config)
    settings = {
        "CURIE_FACTORY_APP_DIR": github["app_dir"],
        "CURIE_FACTORY_REPO": target.repository,
        "CURIE_FACTORY_ACTOR_TOKEN": Path(github["engineer_token_ref"]).read_text().strip(),
        "CURIE_FACTORY_OPERATOR_LOGIN": github["admin_login"],
        "CURIE_FACTORY_LAYER_REGISTRY": f"localhost:{port}",
        "CURIE_FACTORY_PRIORITY_CLASSES": ",".join(priorities),
        "CURIE_FACTORY_LABEL": "acme-acceptance-hold",
        "CURIE_BIN": install["curie"],
    }
    try:
        factory = fe.load_config(settings, context=install["context"])
    except fe.ConfigError:
        raise Unverified("candidate_install_configuration_invalid") from None
    candidate = Candidate(
        factory,
        repo_root=ROOT,
        candidate=sha,
        namespace=namespace,
        evidence_path=evidence / "candidate-install.json",
        admission_timeout=60,
        candidate_images="build",
    )
    candidate.docker_context = install["docker_context"]
    return candidate


def _app_token(candidate: Candidate, target: FixtureTarget) -> str:
    """An installation token of the factory App for the fixture repository only."""

    status, grant = candidate.as_app(
        "POST",
        f"/app/installations/{candidate.config.installation_id}/access_tokens",
        {"repository_ids": [target.repository_id]},
    )
    token = grant.get("token") if status == 201 and isinstance(grant, dict) else None
    if not isinstance(token, str) or not token:
        raise Unverified("fixture_app_installation_unavailable")
    return token


def _checks(candidate: Candidate, config: dict[str, Any], target: FixtureTarget) -> dict[str, Any]:
    try:
        candidate.check_app()
        _, account = candidate.as_actor("GET", "/user")
        if not isinstance(account, dict) or account.get("id") != config["github"]["engineer_id"]:
            raise Unverified("fixture_engineer_identity_mismatch")
        token = _app_token(candidate, target)
        status, repositories = candidate.github(
            "GET",
            "/installation/repositories",
            token=token,
        )
        entries = repositories.get("repositories", []) if isinstance(repositories, dict) else []
        if status != 200 or not any(
            entry.get("id") == target.repository_id
            and entry.get("full_name", "").casefold() == target.repository.casefold()
            for entry in entries
        ):
            raise Unverified("fixture_app_repository_unavailable")
    except (fe.ConfigError, fe.PreflightFailed):
        raise Unverified("fixture_identity_unverified") from None

    ledger = Path(config["ledger"]).resolve().as_uri() + "?mode=ro"
    try:
        with closing(sqlite3.connect(ledger, uri=True)) as db:
            db.execute("SELECT slot, purpose, candidate, token_limit FROM reservation LIMIT 0")
    except sqlite3.Error:
        raise Unverified("session_ledger_unavailable") from None
    try:
        classes_ready = not _priority_objects(candidate, _priority_names(config))
    except fe.PreflightFailed:
        raise Unverified("candidate_priority_class_read_unavailable") from None
    return {
        "app_identity": "pass",
        "engineer_identity": "pass",
        "session_ledger": "pass",
        "priority_classes": "pass" if classes_ready else "already_exists",
    }


def live_preflight(
    config: dict[str, Any],
    target: FixtureTarget,
    sha: str,
    evidence: Path,
) -> dict[str, Any]:
    candidate = _candidate(config, target, sha, evidence)
    try:
        checks = _checks(candidate, config, target)
        ok = all(value == "pass" for value in checks.values())
        return {"status": "pass" if ok else "fail", "observations": checks}
    finally:
        shutil.rmtree(candidate.workdir)


def _docker(config: dict[str, Any], *args: str, check: bool = True) -> str:
    cmd = ["docker", "--context", config["install"]["docker_context"], *args]
    completed = subprocess.run(cmd, capture_output=True, text=True, timeout=180, check=False)
    if check and completed.returncode:
        raise Unverified("candidate_registry_operation_failed")
    return completed.stdout.strip()


def _registry_owner(config: dict[str, Any], name: str) -> str | None:
    return (
        _docker(
            config,
            "ps",
            "-a",
            "--filter",
            f"name=^/{name}$",
            "--format",
            '{{.Label "' + _REGISTRY_OWNER + '"}}',
        )
        or None
    )


def _delete_registry(config: dict[str, Any], name: str, owner: str) -> dict[str, Any]:
    found = _registry_owner(config, name)
    if found is not None:
        if found != owner:
            raise Unverified("candidate_registry_owner_mismatch")
        _docker(config, "rm", "-fv", name)
    if _docker(config, "ps", "-a", "--filter", f"name=^/{name}$", "--format", "{{.ID}}"):
        raise Unverified("candidate_registry_not_removed")
    return {"registry_absent": True}


def _remove_image(config: dict[str, Any], reference: str) -> dict[str, Any]:
    command = ["docker", "--context", config["install"]["docker_context"]]

    # Docker distinguishes a missing local image from a daemon or API failure.
    def absent() -> bool:
        result = subprocess.run(
            [*command, "image", "inspect", reference],
            text=True,
            capture_output=True,
            timeout=30,
            check=False,
        )
        return result.returncode != 0 and "No such image" in result.stderr

    if not absent():
        _docker(config, "image", "rm", reference)
    if not absent():
        raise Unverified("candidate_image_remains")
    return {"image_absent": True}


def _run_in_api(
    candidate: Candidate,
    program: str,
    payload: dict[str, Any],
    *,
    unavailable: str,
    timeout: int = 180,
) -> tuple[dict[str, Any], list[str]]:
    """Run one harness program from the candidate commit inside the API pod."""

    source = subprocess.check_output(
        ["git", "show", f"{candidate.candidate}:tools/factory-e2e/{program}"],
        cwd=ROOT,
        text=True,
        stderr=subprocess.DEVNULL,
    )
    command = [
        "kubectl",
        "--context",
        candidate.config.kube_context,
        "-n",
        candidate.namespace,
        "exec",
        "-i",
        f"deployment/{candidate.release}-api",
        "-c",
        "api",
        "--",
        "python",
        "-c",
        source,
    ]
    completed = subprocess.run(
        command,
        text=True,
        input=json.dumps(payload),
        capture_output=True,
        timeout=timeout,
    )
    try:
        result = json.loads(completed.stdout)
    except ValueError:
        raise Unverified(unavailable) from None
    if not isinstance(result, dict) or (completed.returncode == 0) != (
        result.get("status") == "pass"
    ):
        raise Unverified(unavailable)
    return result, command[:-1] + [f"<installed {program}>"]


def _observe(
    candidate: Candidate,
    target: FixtureTarget,
) -> tuple[dict[str, Any], list[str]]:
    return _run_in_api(
        candidate,
        "proactive_ci_observation.py",
        asdict(target),
        unavailable="candidate_observation_unavailable",
    )


def live_smoke(
    config: dict[str, Any],
    target: FixtureTarget,
    sha: str,
    evidence: Path,
) -> dict[str, Any]:
    def observe(candidate: Candidate) -> dict[str, Any]:
        candidate.install(egress_cidrs=(), extra_values=_priority_values)
        result, command = _observe(candidate, target)
        return {
            **result,
            "external_command": command,
            "actor_role": "factory_app",
            "scope": "installed_scheduled_observation",
            "run_ids": {
                "wrapper": target.wrapper_run_id,
                "child": result.get("child_id"),
            },
        }

    return _run_candidate(config, target, sha, evidence, observe)


def _run_candidate(
    config: dict[str, Any],
    target: FixtureTarget,
    sha: str,
    evidence: Path,
    run_case: Callable[[Candidate], dict[str, Any]],
) -> dict[str, Any]:
    """Create the candidate's owned resources, run ``run_case``, then tear down.

    ``run_case`` installs the candidate itself; its Helm values must keep the
    release-owned PriorityClasses that ``_priority_values`` sets. The report
    is ``run_case``'s, or a failure, plus the verified cleanup steps.
    """

    candidate = _candidate(config, target, sha, evidence)
    registry = candidate.namespace + "-registry"
    journal_path = evidence / "candidate-resources.json"
    priorities = _priority_names(config)
    journal = {
        "candidate": sha,
        "namespace": candidate.namespace,
        "run_id": candidate.run_id,
        "registry": registry,
        "context": candidate.config.kube_context,
        "priority_classes": priorities,
    }
    prior = read_object(journal_path) if journal_path.exists() else {}
    if prior and prior.get("cleanup_verified") is not True:
        shutil.rmtree(candidate.workdir)
        raise Unverified("candidate_cleanup_required")
    try:
        if _checks(candidate, config, target)["priority_classes"] != "pass":
            raise Unverified("candidate_priority_class_already_exists")
        if _docker(config, "ps", "-a", "--filter", f"name=^/{registry}$", "--format", "{{.ID}}"):
            raise Unverified("candidate_registry_already_exists")
        write_observation(journal_path, journal)
        candidate.teardown.push(
            "registry",
            lambda: _delete_registry(config, registry, candidate.run_id),
        )
        endpoint = f"127.0.0.1:{config['install']['registry_port']}:5000"
        _docker(
            config,
            "run",
            "-d",
            "--name",
            registry,
            "--publish",
            endpoint,
            "--label",
            f"{_REGISTRY_OWNER}={candidate.run_id}",
            "registry:2.8.3",
        )
        os.environ["BUILDX_BUILDER"] = config["install"]["builder"]
        candidate.check_build_tools()
        candidate.build_candidate_images()
        if candidate.candidate_images is None:
            raise Unverified("candidate_images_missing")
        for image in candidate.candidate_images.values():
            reference = image.pinned
            candidate.teardown.push(
                "candidate image",
                lambda ref=reference: _remove_image(config, ref),
            )
            journal.setdefault("image_refs", []).append(reference)
            write_observation(journal_path, journal)
            _docker(config, "pull", reference)
            revision = _docker(
                config,
                "image",
                "inspect",
                reference,
                "--format",
                '{{index .Config.Labels "org.opencontainers.image.revision"}}',
            )
            if revision != sha:
                raise Unverified("candidate_image_revision_mismatch")
        candidate.teardown.push(
            "priority classes",
            lambda: _delete_priorities(candidate, priorities),
        )
        candidate.create_namespace()
        report = run_case(candidate)
    except Unverified as error:
        report = {"status": "fail", "reason": str(error)}
    except (fe.ConfigError, fe.PreflightFailed, OSError, subprocess.SubprocessError, ValueError):
        report = {"status": "fail", "reason": "candidate_install_or_observation_failed"}
    finally:
        try:
            write_observation(
                evidence / "candidate-install.json",
                {
                    "candidate_install": candidate.evidence,
                    "observation": locals().get("report"),
                },
            )
        finally:
            cleanup = candidate.teardown.run()
            if (
                journal_path.exists()
                and read_object(journal_path).get("run_id") == candidate.run_id
            ):
                journal["cleanup_verified"] = all(step["ok"] for step in cleanup)
                write_observation(journal_path, journal)
            shutil.rmtree(candidate.workdir)
    if not all(step["ok"] for step in cleanup):
        report.update(status="fail", reason="candidate_cleanup_unverified")
    return {
        **report,
        "candidate_cleanup": [{key: row[key] for key in ("step", "ok")} for row in cleanup],
    }


def _relay_pod(candidate: Candidate) -> str:
    assert candidate.candidate_images is not None
    image = candidate.candidate_images["curie-api"]
    spec = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": _RELAY_POD, "namespace": candidate.namespace},
        "spec": {
            "restartPolicy": "Never",
            "automountServiceAccountToken": False,
            "activeDeadlineSeconds": 1800,
            "containers": [
                {
                    "name": "relay",
                    "image": image.pinned,
                    "command": ["python", "-c", "import time; time.sleep(1800)"],
                    "securityContext": {
                        "allowPrivilegeEscalation": False,
                        "runAsNonRoot": True,
                        "capabilities": {"drop": ["ALL"]},
                        "seccompProfile": {"type": "RuntimeDefault"},
                    },
                }
            ],
        },
    }
    prefix = ["kubectl", "--context", candidate.config.kube_context, "-n", candidate.namespace]
    fe.run([*prefix, "create", "-f", "-"], input_text=json.dumps(spec))
    candidate.kubectl(
        "-n",
        candidate.namespace,
        "wait",
        "--for=condition=Ready",
        f"pod/{_RELAY_POD}",
        "--timeout=120s",
    )
    pod = json.loads(
        candidate.kubectl("-n", candidate.namespace, "get", "pod", _RELAY_POD, "-o", "json")
    )
    health = pod["status"]["containerStatuses"][0]
    if fe.digest_of(health["imageID"]) not in image.digests or health["restartCount"] != 0:
        raise Unverified("relay_image_or_process_mismatch")
    ip = pod["status"].get("podIP")
    if not isinstance(ip, str) or not re.fullmatch(r"[0-9.]+", ip):
        raise Unverified("relay_pod_address_unavailable")
    return ip


def _repair_values(values: dict[str, Any], max_tokens: int) -> dict[str, Any]:
    _priority_values(values)
    runner = values["agentSandbox"]["runner"]
    runner.setdefault("extraEnv", []).extend(
        [
            {"name": "CLAUDE_CODE_MAX_OUTPUT_TOKENS", "value": str(max_tokens)},
            {"name": "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "value": "1"},
            {"name": "CLAUDE_CODE_DISABLE_AUTO_MEMORY", "value": "1"},
        ]
    )
    values["security"]["networkPolicy"]["enabled"] = True
    values["factory"]["intake"] = "webhook"
    values["worker"]["extraEnv"].append({"name": "CURIE_MAX_ATTEMPTS", "value": "1"})
    return values


def _workers(candidate: Candidate, replicas: int) -> None:
    ns = candidate.namespace
    deploy = f"deployment/{candidate.release}-worker"
    candidate.kubectl("-n", ns, "scale", deploy, f"--replicas={replicas}")
    if replicas:
        candidate.kubectl("-n", ns, "rollout", "status", deploy, "--timeout=120s")
        return
    selector = f"app.kubernetes.io/instance={candidate.release},app.kubernetes.io/component=worker"

    def stopped() -> bool:
        pods = candidate.kubectl("-n", ns, "get", "pods", "-l", selector, "-o", "name")
        return not pods.strip()

    fe._wait("rehearsal worker hold", 120, stopped, 1)


def _admit_repair(
    candidate: Candidate, target: FixtureTarget, rehearsal: Rehearsal
) -> tuple[str, str]:
    issue = rehearsal.issue_number
    status, ticket = candidate.as_actor("GET", f"/repos/{target.repository}/issues/{issue}")
    actor_status, actor = candidate.as_actor("GET", "/user")
    if (
        status != 200
        or actor_status != 200
        or ticket.get("number") != issue
        or ticket.get("state") != "open"
        or "pull_request" in ticket
        or ticket.get("user", {}).get("id") != actor.get("id")
        or candidate.default_branch_head() != target.head_sha
    ):
        raise Unverified("rehearsal_issue_or_head_unverified")
    request_id = str(uuid.uuid4())
    agent = candidate.evidence["agent_id"]
    status, body = candidate.api(
        "POST",
        "/v1/internal/work-items/admissions",
        headers={"X-Curie-Worker-Token": candidate.worker_token},
        body={
            "agent_id": agent,
            "kind": "github",
            "address": target.repository,
            "reply_conversation_id": f"issue-{issue}",
            "tracker": {
                "kind": "github",
                "host": "github.com",
                "scope_id": str(target.repository_id),
                "issue_id": str(issue),
            },
            "repository": {
                "code_host_kind": "github",
                "host": "github.com",
                "project_id": str(target.repository_id),
                "path": target.repository,
            },
            "code_host_installation_id": int(candidate.config.installation_id),
            "objective": (
                f"https://github.com/{target.repository}/issues/{issue}\n"
                "Apply the smallest repair for the fixture issue and run its verification. "
                "Request publication approval for the verified change through the platform."
            ),
            "requester": f"github:{actor['id']}:{actor['login']}",
            "request_id": request_id,
        },
    )
    if status != 200 or not isinstance(body, dict) or body.get("replayed") is not False:
        raise Unverified("fixture_repair_not_admitted")
    request, item = body["request"], body["work_item"]
    if (
        request["id"] != request_id
        or request["status"] != "waiting"
        or request["work_item_id"] != item["id"]
        or item["agent_id"] != agent
    ):
        raise Unverified("fixture_repair_not_waiting")
    return request_id, item["id"]


def _run_repair_turn(candidate: Candidate, item_id: str) -> dict[str, Any]:
    def observe() -> dict[str, Any] | None:
        item = candidate.work_item_detail(item_id)
        if item is None:
            return None
        requests = item.get("requests")
        if (
            item.get("id") != item_id
            or not isinstance(requests, list)
            or len(requests) != 1
            or not isinstance(requests[0], dict)
            or requests[0].get("sequence") != 1
            or "retry_of_request_id" not in requests[0]
            or requests[0]["retry_of_request_id"] is not None
        ):
            raise Unverified("rehearsal_request_history_unverified")
        status = requests[0]["status"]
        publication = item.get("publication")
        pending = (
            status == "running"
            and item.get("state") == "awaiting_approval"
            and isinstance(publication, dict)
            and publication.get("approval_status") == "pending"
            and "pr" in item
            and item["pr"] is None
        )
        if pending or status in {"completed", "failed", "expired", "cancelled"} or item.get("pr"):
            return {"request_status": status, "publication_approval_pending": pending}
        return None

    try:
        _workers(candidate, 1)
        fe._wait("fixture publication approval or terminal request", 600, observe, 2)
    finally:
        _workers(candidate, 0)
    result = observe()
    if result is None:
        raise Unverified("rehearsal_outcome_unverified_after_worker_hold")
    return result


def live_repair(
    config: dict[str, Any], target: FixtureTarget, sha: str, evidence: Path
) -> dict[str, Any]:
    rehearsal = Rehearsal.from_config(config, sha)
    source = relay_source()

    def repair(candidate: Candidate) -> dict[str, Any]:
        pod_ip = _relay_pod(candidate)
        candidate.config = replace(
            candidate.config,
            model=rehearsal.route.model,
            model_base_url=f"http://{pod_ip}:{_RELAY_PORT}",
            model_api_key=rehearsal.route.access_token,
            bundle_dir=ROOT / "examples" / "coder",
        )
        candidate.install(
            egress_cidrs=(),
            extra_values=lambda values: _repair_values(values, rehearsal.route.max_tokens),
        )
        candidate.port_forward()
        candidate.bind_agent(github_token=False)
        _workers(candidate, 0)
        agent_id = candidate.evidence["agent_id"]
        status, agent = candidate.api(
            "PATCH",
            f"/agents/{agent_id}",
            headers={"X-API-Key": candidate.api_key},
            body={"publication_policy": "approve", "thinking": "disabled"},
        )
        if status != 200 or agent.get("publication_policy") != "approve":
            raise Unverified("rehearsal_publication_policy_unverified")
        request_id, item_id = _admit_repair(candidate, target, rehearsal)
        candidate.evidence["repair"] = {"request_id": request_id, "work_item_id": item_id}
        relay_python = [
            "kubectl",
            "--context",
            candidate.config.kube_context,
            "-n",
            candidate.namespace,
            "exec",
            "-i",
            _RELAY_POD,
            "--",
            "python",
        ]

        probe_model(rehearsal.route, relay_python)
        try:
            reservation = reserve_session(
                Path(config["ledger"]),
                sha,
                "fixture repair rehearsal",
                rehearsal.token_limit,
                expected_slot=rehearsal.slot,
            )
        except BudgetRefusal as error:
            raise Unverified(str(error)) from None
        try:
            with running_relay(
                [*relay_python, "-c", source],
                rehearsal,
                reservation,
                evidence,
                host="0.0.0.0",
                port=_RELAY_PORT,
            ) as (_, usage):
                try:
                    turn = _run_repair_turn(candidate, item_id)
                except Unverified as error:
                    turn = {"reason": str(error)}
                except fe.PreflightFailed:
                    turn = {"reason": "rehearsal_worker_or_outcome_unverified"}
        except BudgetRefusal as error:
            raise Unverified(str(error)) from None
        finally:
            candidate.kubectl(
                "-n", candidate.namespace, "delete", "pod", _RELAY_POD, "--timeout=120s"
            )
        report = {
            "status": "fail",
            "scope": "live_repair_rehearsal",
            "actor_role": "factory_app",
            "work_item_id": item_id,
            "execution_request_id": request_id,
            "slot": reservation.slot,
            "relay_usage": usage,
            **turn,
        }
        if (
            turn.get("publication_approval_pending") is True
            and usage.get("overrun") is False
            and usage.get("in_flight_output_allowance") == 0
            and type(usage.get("charged_output_allowance")) is int
            and usage["charged_output_allowance"] <= rehearsal.token_limit
            and type(usage.get("observed_output_tokens")) is int
            and 0 < usage["observed_output_tokens"] <= rehearsal.token_limit
            and type(usage.get("observed_tool_uses")) is int
            and usage["observed_tool_uses"] >= 2
        ):
            report["status"] = "pass"
        elif "reason" not in report:
            report["reason"] = "fixture_publication_or_usage_unverified"
        return report

    return _run_candidate(config, target, sha, evidence, repair)


def _scheduled_values(
    target: FixtureTarget,
) -> Callable[[dict[str, Any]], dict[str, Any]]:
    """Release values naming the fixture as the API's one scheduled source."""

    source = {
        "repository": target.repository,
        "repository_id": target.repository_id,
        "wrapper_workflow_id": target.wrapper_workflow_id,
        "cron": target.cron,
        "target_ref": target.ref,
        "child_workflow_id": target.child_workflow_id,
        "job": target.job,
        "test_step": target.test_step,
    }

    from proactive_ci_settings import settings_values

    # The deployment binding the fixture repository, for enrollment to accept it.
    bound = settings_values(target)

    def values(release: dict[str, Any]) -> dict[str, Any]:
        release = bound(release)
        release.setdefault("api", {}).setdefault("extraEnv", []).append(
            {"name": "FACTORY_SCHEDULED_SOURCES", "value": json.dumps([source])}
        )
        # No timer poll pass: only the harness runs the scheduled step, so the
        # substituted run and a genuine run are each admitted by a known pass.
        release["factory"]["intake"] = "webhook"
        return release

    return values


def _enroll(candidate: Candidate, target: FixtureTarget) -> dict[str, Any]:
    """Enroll the fixture's wrapper workflow in the bound agent's autonomy
    policy, the explicit administrative call scheduled intake waits for, and
    return the workflow's readback."""

    agent_id = candidate.evidence.get("agent_id")
    headers = {"X-API-Key": candidate.api_key}
    status, _ = candidate.api(
        "POST",
        f"/agents/{agent_id}/factory-autonomy/workflows",
        headers=headers,
        body={
            "repository": {
                "kind": "github",
                "host": "github.com",
                "project_id": str(target.repository_id),
                "path": target.repository,
            },
            "workflow_id": target.wrapper_workflow_id,
        },
    )
    if status != 201:
        raise Unverified(f"candidate_enrollment_http_{status}")
    status, policy = candidate.api("GET", f"/agents/{agent_id}/factory-autonomy", headers=headers)
    workflows = policy.get("workflows") if status == 200 and isinstance(policy, dict) else None
    enrolled = [
        workflow
        for workflow in workflows or ()
        if isinstance(workflow, dict) and workflow.get("workflow_id") == target.wrapper_workflow_id
    ]
    if len(enrolled) != 1:
        raise Unverified("candidate_enrollment_unread")
    return enrolled[0]


def harness_comment(
    target: FixtureTarget, trigger: dict[str, Any], wrapper_run_id: int | None = None
) -> str:
    """The note a leg 2 tracking issue gets before the harness closes it.
    ``wrapper_run_id`` names the run that admitted it, leg 2's by default."""

    basis = trigger.get("trigger")
    event = trigger.get("original_event")
    cron = trigger.get("original_cron")
    facts = f"original event `{event or 'none'}`, original cron `{cron or 'none'}`"
    if basis == SUBSTITUTED_TRIGGER:
        how = f'with "{SUBSTITUTED_TRIGGER}" ({facts})'
        scope = "not a production schedule admission"
    elif basis == GENUINE_TRIGGER:
        how = f'from a "{GENUINE_TRIGGER}" ({facts})'
        scope = "a real schedule event on the fixture"
    else:
        how = "with a trigger the harness did not record"
        scope = "not a production schedule admission"
    return (
        "The scheduled CI acceptance harness admitted this issue from fixture wrapper run "
        f"{wrapper_run_id or target.wrapper_run_id} {how}. It is test evidence on a "
        f"dedicated fixture, {scope}, and the harness closes it now."
    )


def _genuine_fields(target: FixtureTarget) -> dict[str, Any]:
    return {"trigger": GENUINE_TRIGGER, "original_event": "schedule", "original_cron": target.cron}


def _opened_by_bot_since(issue: dict[str, Any], since: str) -> bool:
    """Whether a bot (the candidate's App) opened ``issue`` at or after ``since``."""

    user = issue.get("user")
    created = issue.get("created_at")
    return (
        isinstance(user, dict)
        and user.get("type") == "Bot"
        and isinstance(created, str)
        # Both are GitHub's fixed-width UTC form, so they order as strings.
        and created >= since
    )


def _close_tracking_issues(
    candidate: Candidate,
    target: FixtureTarget,
    since: str,
    known: list[int],
    trigger: dict[str, Any],
    outcome: dict[str, Any],
    genuine: dict[int, int] | None = None,
) -> dict[str, Any]:
    """Label and close every scheduled tracking issue this run opened on the fixture.

    Only issues on the dedicated fixture whose body carries the scheduled item
    marker are touched: those the candidate reported, and any a bot opened
    after the leg started (an admission the candidate never reported). Each
    open one first gets `harness_comment` (``trigger`` is filled once the
    candidate answers); an issue only the genuine pass reported (``genuine``
    maps its number to that run) gets the genuine run's note. The comment ids
    land in ``outcome``.
    """

    token = _app_token(candidate, target)
    repo = f"/repos/{target.repository}"
    numbers: set[int] = set()
    for page in range(1, _ISSUE_PAGES + 1):
        status, listing = candidate.github(
            "GET",
            f"{repo}/issues?state=open&since={quote(since)}&per_page=100&page={page}",
            token=token,
        )
        if status != 200 or not isinstance(listing, list):
            raise Unverified("fixture_issue_listing_unavailable")
        numbers.update(
            issue["number"]
            for issue in listing
            if isinstance(issue, dict)
            and "pull_request" not in issue
            and type(issue.get("number")) is int
            and _SCHEDULED_MARKER in (issue.get("body") or "")
            and _opened_by_bot_since(issue, since)
        )
        if len(listing) < 100:
            break
    else:
        raise Unverified("fixture_issue_listing_too_long")
    numbers.update(number for number in known if type(number) is int and number > 0)
    genuine = {
        number: run
        for number, run in (genuine or {}).items()
        if number not in known and type(number) is int and number > 0
    }
    numbers.update(genuine)
    closed: list[int] = []
    comments = outcome.setdefault("tracking_issue_comments", [])
    for number in sorted(numbers):
        status, issue = candidate.github("GET", f"{repo}/issues/{number}", token=token)
        if status != 200 or not isinstance(issue, dict):
            raise Unverified("fixture_issue_unreadable")
        if _SCHEDULED_MARKER not in (issue.get("body") or ""):
            continue
        if issue.get("state") != "closed":
            status, comment = candidate.github(
                "POST",
                f"{repo}/issues/{number}/comments",
                token=token,
                body={
                    "body": (
                        harness_comment(target, _genuine_fields(target), genuine[number])
                        if number in genuine
                        else harness_comment(target, trigger)
                    )
                },
            )
            comment_id = comment.get("id") if isinstance(comment, dict) else None
            if status != 201 or type(comment_id) is not int:
                raise Unverified("fixture_issue_comment_failed")
            comments.append({"issue": number, "comment_id": comment_id})
            status, _ = candidate.github(
                "PATCH", f"{repo}/issues/{number}", token=token, body={"state": "closed"}
            )
            if status != 200:
                raise Unverified("fixture_issue_close_failed")
            status, issue = candidate.github("GET", f"{repo}/issues/{number}", token=token)
            if status != 200 or not isinstance(issue, dict) or issue.get("state") != "closed":
                raise Unverified("fixture_issue_close_unverified")
        closed.append(number)
    outcome["closed_issues"] = closed
    return {"closed_issues": closed}


def _fixture_branches(candidate: Candidate, target: FixtureTarget) -> set[str]:
    token = _app_token(candidate, target)
    names: set[str] = set()
    for page in range(1, _ISSUE_PAGES + 1):
        status, listing = candidate.github(
            "GET", f"/repos/{target.repository}/branches?per_page=100&page={page}", token=token
        )
        if status != 200 or not isinstance(listing, list):
            raise Unverified("fixture_branch_listing_unavailable")
        names.update(b["name"] for b in listing if isinstance(b, dict) and "name" in b)
        if len(listing) < 100:
            return names
    raise Unverified("fixture_branch_listing_too_long")


def _delete_new_branches(
    candidate: Candidate, target: FixtureTarget, before: set[str], outcome: dict[str, Any]
) -> dict[str, Any]:
    """Delete every factory branch (``curie/``) that appeared on the fixture
    during the leg; other new branches are reported, never touched."""

    token = _app_token(candidate, target)
    new = sorted(_fixture_branches(candidate, target) - before)
    deleted = []
    for name in new:
        if not name.startswith("curie/"):
            continue
        status, _ = candidate.github(
            "DELETE",
            f"/repos/{target.repository}/git/refs/heads/{quote(name, safe='/')}",
            token=token,
        )
        if status != 204:
            raise Unverified("fixture_branch_delete_failed")
        deleted.append(name)
    outcome["deleted_branches"] = deleted
    outcome["new_branches"] = new
    return {"deleted_branches": deleted, "new_branches": new}


def live_substituted_admission(
    config: dict[str, Any],
    target: FixtureTarget,
    sha: str,
    evidence: Path,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Leg 2 live: the candidate's own scheduled intake admits a manual
    fixture run with its event and cron substituted, judged here.

    Returns the leg report and the pod's raw output (None when it never ran).
    """

    from proactive_ci_legs import leg_2_report, leg_2_trigger_fields

    # Every write this leg makes lands on the dedicated fixture only.
    _fixture_owned(config)
    passes = config.get("admission_passes", ADMISSION_PASSES)
    if type(passes) is not int or not 1 <= passes <= 20:
        raise Unverified("admission_passes_invalid")
    if config.get("genuine_wrapper_run_id") == target.wrapper_run_id:
        # The genuine pass would read leg 2's own admission row.
        raise Unverified("genuine_run_is_leg_2_run")
    outputs: dict[str, Any] = {}
    trigger: dict[str, Any] = {}
    issue_outcome: dict[str, Any] = {}

    def work(candidate: Candidate) -> dict[str, Any]:
        if candidate.config.model_api_key:
            raise Unverified("candidate_model_key_present")
        candidate.install(egress_cidrs=(), extra_values=_scheduled_values(target))
        since = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        known: list[int] = []
        genuine_issues: dict[int, int] = {}
        # Pushed after the namespace step, so it runs before the namespace goes.
        candidate.teardown.push(
            "close tracking issues",
            lambda: _close_tracking_issues(
                candidate, target, since, known, trigger, issue_outcome, genuine_issues
            ),
        )
        candidate.port_forward()
        # Scheduled intake reads only the agent's GitHub binding. No execution
        # starts (an admitted WorkItem waits, and no branch is pushed), so no
        # bundle is deployed.
        candidate.bind_agent(github_token=False, bundle=False)
        enrollment = _enroll(candidate, target)
        _workers(candidate, 0)
        branches_before = _fixture_branches(candidate, target)
        candidate.teardown.push(
            "delete candidate branches",
            lambda: _delete_new_branches(candidate, target, branches_before, issue_outcome),
        )
        output, command = _run_in_api(
            candidate,
            "proactive_ci_admission.py",
            {**asdict(target), "passes": passes},
            unavailable="candidate_admission_unavailable",
            timeout=900,
        )
        outputs["output"] = output
        trigger.update(leg_2_trigger_fields(target, output))
        for issue in output.get("issues") or ():
            if isinstance(issue, dict) and type(issue.get("number")) is int:
                known.append(issue["number"])
        report = {
            **leg_2_report(target, output),
            "enrollment": enrollment,
            "external_command": command,
            "actor_role": "factory_app",
            "scope": "installed_substituted_admission",
        }
        genuine = config.get("genuine_wrapper_run_id")
        if genuine is not None:
            # A bonus, never a gate: the unpatched production step on a genuine
            # schedule run of the fixture, reported apart from the substituted leg.
            bonus, _ = _run_in_api(
                candidate,
                "proactive_ci_admission.py",
                {
                    **asdict(target),
                    "wrapper_run_id": genuine,
                    "passes": passes,
                    "mode": "production",
                },
                unavailable="candidate_admission_unavailable",
                timeout=900,
            )
            for issue in bonus.get("issues") or ():
                if isinstance(issue, dict) and type(issue.get("number")) is int:
                    genuine_issues[issue["number"]] = genuine
            report["genuine_admission"] = bonus
        return report

    # Its own directory: the settings case installs a candidate too and would
    # otherwise overwrite this install's evidence and resource journal.
    install = evidence / LEG_2_INSTALL
    install.mkdir(parents=True, exist_ok=True)
    report = _run_candidate(config, target, sha, install, work)
    report["install_evidence"] = LEG_2_INSTALL
    output = outputs.get("output")
    # A failure before the pod answered still reports the trigger fields (as None).
    report = {**leg_2_trigger_fields(target, output or {}), **report}
    report["tracking_issue_comments"] = issue_outcome.get("tracking_issue_comments", [])
    report["closed_issues"] = issue_outcome.get("closed_issues", [])
    report["deleted_branches"] = issue_outcome.get("deleted_branches", [])
    return report, output


def _admin(method: str, path: str) -> Any:
    cmd = ["gh", "api", "--method", method, path]
    completed = subprocess.run(cmd, capture_output=True, text=True, timeout=30, check=False)
    if completed.returncode:
        if method == "GET" and "(HTTP 404)" in completed.stderr:
            return None
        raise Unverified("fixture_restore_request_failed")
    return json.loads(completed.stdout) if completed.stdout else None


def _fixture_owned(config: dict[str, Any]) -> tuple[dict[str, Any], str, str]:
    """The read-only ownership checks: the cleanup manifest names this fixture
    and records creating it, and the fixture administrator owns it."""

    manifest = read_object(Path(config["fixture_cleanup_manifest"]))
    fixture = config["fixture"]
    path = fixture["repository"]
    if (
        not isinstance(path, str)
        or not _GIT_PATH.fullmatch(path)
        or set(path.split("/")) & {".", ".."}
        or path != manifest.get("repository")
        or fixture["repository_id"] != manifest.get("repository_id")
        or not manifest.get("created")
    ):
        raise Unverified("fixture_ownership_unverified")
    viewer = _admin("GET", "/user")
    repo = f"/repos/{path}"
    info = _admin("GET", repo)
    if (
        not info
        or info.get("id") != fixture["repository_id"]
        or not info.get("permissions", {}).get("admin")
        or viewer.get("id") != info.get("owner", {}).get("id")
        or viewer.get("login") != config["github"]["admin_login"]
    ):
        raise Unverified("fixture_administrator_unverified")
    wrapper = f"{repo}/actions/workflows/{int(fixture['wrapper_workflow_id'])}"
    if (_admin("GET", wrapper) or {}).get("path") != manifest["plan"]["workflow"]:
        raise Unverified("fixture_workflow_ownership_unverified")
    return manifest, repo, wrapper


def _restore_fixture(config: dict[str, Any]) -> None:
    manifest, repo, wrapper = _fixture_owned(config)
    fixture = config["fixture"]
    variable = f"{repo}/actions/variables/{quote(manifest['plan']['window_variable'], safe='')}"
    _admin("PUT", wrapper + "/disable")
    if _admin("GET", variable) is not None:
        _admin("DELETE", variable)
    if (_admin("GET", wrapper) or {}).get("state") != "disabled_manually":
        raise Unverified("fixture_schedule_restore_unverified")
    if _admin("GET", variable) is not None:
        raise Unverified("fixture_window_restore_unverified")
    for workflow in (fixture["wrapper_workflow_id"], fixture["child_workflow_id"]):
        for state in ("requested", "waiting", "pending", "queued", "in_progress"):
            listing = _admin(
                "GET", f"{repo}/actions/workflows/{int(workflow)}/runs?status={state}&per_page=1"
            )
            count = listing.get("total_count") if isinstance(listing, dict) else None
            if type(count) is not int or count < 0:
                raise Unverified("fixture_runs_unresolved")
            if count:
                raise Unverified("fixture_runs_pending")
            if listing.get("workflow_runs") != []:
                raise Unverified("fixture_runs_unresolved")
    branch = quote(manifest["default_branch"], safe="")
    branch_head = _admin("GET", f"{repo}/git/ref/heads/{branch}")
    if not branch_head or branch_head.get("object", {}).get("sha") != manifest["seed_head"]:
        raise Unverified("fixture_baseline_head_changed")


def _clean_journal(config: dict[str, Any], sha: str, directory: Path) -> None:
    """Tear down what one candidate install's resource journal records."""

    candidate = _candidate(config, FixtureTarget(**config["fixture"]), sha, directory)
    journal_path = directory / "candidate-resources.json"
    try:
        journal = read_object(journal_path)
        if (
            journal.get("namespace") != candidate.namespace
            or journal.get("context") != candidate.config.kube_context
            or journal.get("registry") != candidate.namespace + "-registry"
            or journal.get("priority_classes") != _priority_names(config)
        ):
            raise Unverified("candidate_cleanup_target_mismatch")
        candidate.run_id = journal["run_id"]
        references = journal.get("image_refs", [])
        for reference in references:
            if not reference.startswith(f"localhost:{config['install']['registry_port']}/"):
                raise Unverified("candidate_image_ownership_unverified")
        candidate.teardown.push(
            "registry", lambda: _delete_registry(config, journal["registry"], candidate.run_id)
        )
        for reference in references:
            candidate.teardown.push(
                "candidate image", lambda ref=reference: _remove_image(config, ref)
            )
        candidate.teardown.push(
            "priority classes",
            lambda: _delete_priorities(candidate, journal["priority_classes"]),
        )
        if not journal.get("cleanup_verified"):
            candidate.teardown.push("delete namespaces", candidate.delete_namespaces)
        if not all(step["ok"] for step in candidate.teardown.run()):
            raise Unverified("candidate_cluster_cleanup_unverified")
    except (fe.ConfigError, fe.PreflightFailed):
        raise Unverified("candidate_cleanup_unverified") from None
    finally:
        shutil.rmtree(candidate.workdir)
    journal["cleanup_verified"] = True
    write_observation(journal_path, journal)


def _clean_candidate(config: dict[str, Any], sha: str, evidence: Path) -> None:
    """Recover every candidate install the evidence directory journals: the
    root one (settings, smoke) and leg 2's own, then verify the cluster holds
    none of the owned namespaces or PriorityClasses."""

    directories = [
        directory
        for directory in (evidence, evidence / LEG_2_INSTALL, evidence / SERVICE_INSTALL)
        if (directory / "candidate-resources.json").exists()
    ]
    # Unfinished installs first: two installs share the registry name, and a
    # finished install's ownership check refuses the registry another run
    # still holds until that run's own journal removes it. Every journal is
    # tried before the first failure is raised.
    directories.sort(
        key=lambda d: read_object(d / "candidate-resources.json").get("cleanup_verified") is True
    )
    failure: Unverified | None = None
    for directory in directories:
        try:
            _clean_journal(config, sha, directory)
        except Unverified as error:
            failure = failure or error
    if failure is not None:
        raise failure
    candidate = _candidate(config, FixtureTarget(**config["fixture"]), sha, evidence)
    try:
        if _priority_objects(candidate, _priority_names(config)):
            raise Unverified("candidate_priority_classes_remain")
        if not all(
            candidate._namespace_absent(ns)
            for ns in (
                candidate.namespace,
                candidate.publication_namespace(),
            )
        ):
            raise Unverified("candidate_namespace_remains")
    except (fe.ConfigError, fe.PreflightFailed):
        raise Unverified("candidate_cleanup_unverified") from None
    finally:
        shutil.rmtree(candidate.workdir)


def clean_fixture(config: dict[str, Any], sha: str, evidence: Path) -> dict[str, Any]:
    try:
        _restore_fixture(config)
    finally:
        _clean_candidate(config, sha, evidence)
    return {
        "status": "pass",
        "actor_role": "fixture_administrator",
        "schedule_restored": True,
        "window_variable_absent": True,
        "fixture_baseline_verified": True,
        "candidate_cleanup_verified": True,
    }


def _scheduled_session(config: dict[str, Any], target: FixtureTarget, sha: str) -> SessionRelay:
    spec = config["scheduled_repair"]
    slot, limit = spec["slot"], spec["token_limit"]
    route = RelayRoute.from_config(spec["route"], secrets.token_urlsafe(32))
    if (
        type(slot) is not int
        or slot < 1
        or type(limit) is not int
        or not 1 <= route.max_tokens <= limit <= 8192
        or not route.stream_only
        or not route.upstream_headers
    ):
        raise Unverified("invalid_scheduled_relay_limits")
    grant = read_object(Path(spec["authorization_ref"]))
    if grant != {
        "candidate": sha,
        "repository_id": target.repository_id,
        "namespace": config["install"]["namespace"],
        "wrapper_run_id": target.wrapper_run_id,
        "fixture_head_sha": target.head_sha,
        "slot": slot,
        "model": route.model,
        "base_url": route.base_url,
        "max_tokens": route.max_tokens,
        "token_limit": limit,
    }:
        raise Unverified("scheduled_slot_authorization_mismatch")
    return SessionRelay(route, limit, slot)


@contextmanager
def _scheduled_model(
    config: dict[str, Any],
    candidate: Candidate,
    spec: SessionRelay | None,
    evidence: Path,
    *,
    continuation: bool = False,
) -> Iterator[dict[str, Any]]:
    command = [
        "kubectl",
        "--context",
        candidate.config.kube_context,
        "-n",
        candidate.namespace,
        "exec",
        "-i",
        _RELAY_POD,
        "--",
        "python",
    ]
    if spec is None:
        source = (ROOT / "tools/model-script/model_script.py").read_text()
        key = "resume_transcript" if continuation else "transcript"
        transcript = read_object(Path(config["scheduled_repair"][key]))
        with running_scripted_model(command, source, transcript, _RELAY_PORT) as usage:
            yield usage
        if type(usage.get("served")) is not int or usage["served"] <= 0:
            raise Unverified("scripted_model_transcript_unverified")
        return
    probe_model(spec.route, command)
    reservation = reserve_session(
        Path(config["ledger"]),
        candidate.candidate,
        "scheduled fixture continuation" if continuation else "scheduled fixture repair",
        spec.token_limit,
        expected_slot=spec.slot,
    )
    with running_relay(
        [*command, "-c", relay_source()],
        spec,
        reservation,
        evidence,
        host="0.0.0.0",
        port=_RELAY_PORT,
    ) as (_, usage):
        yield usage
    if (
        usage.get("overrun") is not False
        or usage.get("in_flight_output_allowance") != 0
        or type(usage.get("observed_output_tokens")) is not int
        or not 0 < usage["observed_output_tokens"] <= spec.token_limit
    ):
        raise Unverified("scheduled_model_usage_unverified")


def _scheduled_policy(candidate: Candidate, target: FixtureTarget) -> None:
    policy = f"/agents/{candidate.evidence['agent_id']}/factory-autonomy"
    headers = {"X-API-Key": candidate.api_key}
    status, body = candidate.api("GET", policy, headers=headers)
    if status != 200 or not isinstance(body, dict) or type(body.get("version")) is not int:
        raise Unverified("scheduled_policy_readback_unavailable")
    status, updated = candidate.api(
        "PUT",
        policy + "/workflow",
        headers=headers,
        body={
            "repository": {
                "kind": "github",
                "host": "github.com",
                "project_id": str(target.repository_id),
            },
            "workflow_id": target.wrapper_workflow_id,
            "override": 3,
            "expected_version": body["version"],
        },
    )
    if status != 200 or not any(
        row.get("workflow_id") == target.wrapper_workflow_id
        and row.get("effective") == {"level": 3, "source": "override"}
        for row in updated.get("workflows", ())
    ):
        raise Unverified("scheduled_policy_trusted_unverified")


def _scheduled_verdict(
    candidate: Candidate,
    target: FixtureTarget,
    admission: dict[str, Any],
    *,
    continued: bool = False,
) -> dict[str, Any]:
    item_id = admission["admission"]["work_item_id"]
    repo = f"/repos/{target.repository}"
    token = _app_token(candidate, target)

    def read() -> dict[str, Any] | None:
        item = candidate.work_item_detail(item_id)
        if not item:
            return None
        if not continued and item.get("decision") is not None:
            raise Unverified("scheduled_service_asked_for_decision")
        requests = item.get("requests")
        expected_sequences = [1, 2] if continued else [1]
        if (
            not isinstance(requests, list)
            or [request.get("sequence") for request in requests] != expected_sequences
            or any(request.get("retry_of_request_id") is not None for request in requests)
        ):
            raise Unverified("scheduled_repair_execution_count")
        state = requests[-1].get("status")
        if state in {"failed", "cancelled", "expired"}:
            raise Unverified("scheduled_service_execution_failed")
        if state != "completed" or not item.get("pr"):
            return None
        number = item["pr"].get("number")
        if type(number) is not int or number <= 0:
            raise Unverified("scheduled_pull_identity_unverified")
        status, pull = candidate.github("GET", f"{repo}/pulls/{number}", token=token)
        if status != 200 or not isinstance(pull, dict):
            raise Unverified("scheduled_pull_unreadable")
        head = pull.get("head", {}).get("sha", "")
        if (
            not re.fullmatch(r"[a-f0-9]{40}", head)
            or head == target.head_sha
            or pull.get("base", {}).get("ref") != target.ref
            or pull.get("head", {}).get("repo", {}).get("id") != target.repository_id
            or pull.get("state") != "open"
            or pull.get("draft") is not False
        ):
            raise Unverified("scheduled_pull_head_unverified")
        status, comments = candidate.github(
            "GET",
            f"{repo}/issues/{number}/comments?per_page=100",
            token=token,
        )
        if status != 200 or not isinstance(comments, list):
            raise Unverified("scheduled_pull_verdict_unreadable")
        marker = f"<!-- curie-scheduled-verification:{head} -->"
        verdicts = [
            comment["body"]
            for comment in comments
            if marker in (comment.get("body") or "")
            and str((comment.get("performed_via_github_app") or {}).get("id"))
            == candidate.config.app_id
        ]
        if not verdicts:
            return None
        if len(verdicts) != 1 or f"Verified scheduled repair at `{head}`." not in verdicts[0]:
            raise Unverified("scheduled_pull_verdict_not_verified")
        match = re.search(r"Full nightly run ([1-9][0-9]*), attempt ([1-9][0-9]*)\.", verdicts[0])
        if match is None:
            raise Unverified("scheduled_repair_nightly_missing")
        run_id, attempt = (int(value) for value in match.groups())
        status, run = candidate.github("GET", f"{repo}/actions/runs/{run_id}", token=token)
        if (
            status != 200
            or not isinstance(run, dict)
            or run.get("id") != run_id
            or run.get("run_attempt") != attempt
            or run.get("event") != "workflow_dispatch"
            or run.get("workflow_id") != target.child_workflow_id
            or run.get("head_sha") != head
            or run.get("status") != "completed"
            or run.get("conclusion") != "success"
        ):
            raise Unverified("scheduled_nightly_exact_head_unverified")
        status, current = candidate.github("GET", f"{repo}/pulls/{number}", token=token)
        if status != 200 or current.get("head", {}).get("sha") != head:
            raise Unverified("scheduled_pull_moved_during_verdict_read")
        return {"repair_head_sha": head, "pull_number": number, "nightly_run_id": run_id}

    return fe._wait("the scheduled repair's exact-head verdict", 1800, read, 5)


def _scheduled_wait_for_turn(
    candidate: Candidate, admission: dict[str, Any], *, needs_decision: bool
) -> dict[str, Any]:
    item_id = admission["admission"]["work_item_id"]

    def read() -> dict[str, Any] | None:
        item = candidate.work_item_detail(item_id)
        if item is None:
            return None
        requests = item.get("requests")
        if not requests:
            return None
        decision = item.get("decision")
        if needs_decision:
            if item.get("pr"):
                raise Unverified("scheduled_repair_published_before_decision")
            if (
                len(requests) == 1
                and isinstance(decision, dict)
                and decision.get("state") == "outstanding"
                and requests[0].get("terminal_at")
            ):
                return item
        elif decision is not None:
            raise Unverified("scheduled_service_asked_for_decision")
        elif item.get("pr"):
            return item
        if requests[-1].get("status") in {"cancelled", "expired", "failed"}:
            raise Unverified("scheduled_turn_failed")
        return None

    return fe._wait("scheduled model turn", 900, read, 3)


def _answer_github_once(
    candidate: Candidate, target: FixtureTarget, admission: dict[str, Any], item: dict[str, Any]
) -> int:
    decision = item["decision"]
    reference = decision.get("reference", "")
    if (
        not re.fullmatch(r"D-[a-f0-9]{8}v[1-9][0-9]*", reference)
        or decision.get("required_level") != 4
        or "once" not in decision.get("offered", ())
    ):
        raise Unverified("scheduled_github_offer_invalid")
    issue = admission["admission"]["issue_number"]
    path = f"/repos/{target.repository}/issues/{issue}/comments"
    token = _app_token(candidate, target)
    reply = f"allow once {reference} level 4"

    def offer() -> bool:
        status, comments = candidate.github("GET", path + "?per_page=100", token=token)
        if status != 200 or not isinstance(comments, list):
            raise Unverified("scheduled_github_comments_unavailable")
        return any(
            reply in (comment.get("body") or "")
            and str((comment.get("performed_via_github_app") or {}).get("id"))
            == candidate.config.app_id
            for comment in comments
        )

    fe._wait("the displayed GitHub offer", 180, offer, 3)
    status, posted = candidate.as_actor("POST", path, body={"body": reply})
    if status != 201 or not isinstance(posted, dict) or type(posted.get("id")) is not int:
        raise Unverified("scheduled_github_answer_unverified")

    def resolved() -> bool:
        current = candidate.work_item_detail(item["id"])
        if not current or current.get("decision") is None:
            return False
        decision = current["decision"]
        outcome = decision.get("outcome") or {}
        return (
            decision.get("id") == item["decision"]["id"]
            and decision.get("state") == "allowed_once"
            and outcome.get("surface") == "github"
            and len(current.get("requests") or ()) == 2
        )

    fe._wait("one GitHub decision continuation", 180, resolved, 3)
    return posted["id"]


def live_scheduled_service(
    config: dict[str, Any], target: FixtureTarget, sha: str, evidence: Path
) -> dict[str, Any]:
    """Drive a scheduled fixture through execution and exact-head verification."""
    from proactive_ci_fixture import SEEDS
    from proactive_ci_legs import leg_2_report, leg_2_trigger_fields

    _fixture_owned(config)
    seed = config["scheduled_repair"].get("seed", "service")
    if seed not in ("service", "github-once") or target.assertion != SEEDS[seed].assertion:
        raise Unverified("scheduled_repair_seed_mismatch")
    needs_decision = seed == "github-once"
    model = config["scheduled_repair"]["model_mode"]
    if model not in ("live", "scripted"):
        raise Unverified("scheduled_repair_model_mode_invalid")
    session = _scheduled_session(config, target, sha) if model == "live" else None
    resume = None
    if session is not None and needs_decision:
        resumed = _scheduled_session(
            {**config, "scheduled_repair": config["scheduled_repair"]["resume"]},
            target,
            sha,
        )
        if (
            resumed.slot != session.slot + 1
            or replace(resumed.route, access_token=session.route.access_token) != session.route
        ):
            raise Unverified("scheduled_resume_relay_mismatch")
        resume = replace(resumed, route=session.route)

    def run(candidate: Candidate) -> dict[str, Any]:
        if candidate.default_branch_head() != target.head_sha:
            raise Unverified("scheduled_service_base_mismatch")
        address = _relay_pod(candidate)
        candidate.config = replace(
            candidate.config,
            model=session.route.model if session else fe.DEFAULT_MODEL,
            model_base_url=f"http://{address}:{_RELAY_PORT}",
            model_api_key=session.route.access_token if session else secrets.token_urlsafe(32),
            bundle_dir=ROOT / "examples" / "coder",
        )
        limit = session.route.max_tokens if session else 8192

        def values(release: dict[str, Any]) -> dict[str, Any]:
            release = _repair_values(_scheduled_values(target)(release), limit)
            if needs_decision:
                release["factory"]["intake"] = "poll"
            return release

        candidate.install(egress_cidrs=(), extra_values=values)
        candidate.port_forward()
        candidate.bind_agent(github_token=False)
        _enroll(candidate, target)
        _scheduled_policy(candidate, target)
        since = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        known: list[int] = []
        trigger: dict[str, Any] = {}
        cleanup: dict[str, Any] = {}
        branches = _fixture_branches(candidate, target)
        candidate.teardown.push(
            "delete scheduled repair branches",
            lambda: _delete_new_branches(candidate, target, branches, cleanup),
        )
        candidate.teardown.push(
            "close scheduled repair issues",
            lambda: _close_tracking_issues(candidate, target, since, known, trigger, cleanup),
        )
        _workers(candidate, 0)
        try:
            with _scheduled_model(config, candidate, session, evidence) as usage:
                try:
                    _workers(candidate, 1)
                    output, command = _run_in_api(
                        candidate,
                        "proactive_ci_admission.py",
                        {**asdict(target), "passes": ADMISSION_PASSES},
                        unavailable="candidate_admission_unavailable",
                        timeout=900,
                    )
                    trigger.update(leg_2_trigger_fields(target, output))
                    admission = leg_2_report(target, output)
                    write_observation(evidence / "scheduled-admission.json", admission)
                    if admission["status"] != "pass":
                        raise Unverified(admission["reason"])
                    observed = admission["admission"]
                    known.append(observed["issue_number"])
                    if observed.get("other_items") != []:
                        raise Unverified("scheduled_service_admitted_multiple_items")
                    stopped = _scheduled_wait_for_turn(
                        candidate, admission, needs_decision=needs_decision
                    )
                finally:
                    _workers(candidate, 0)
            reply_id = None
            continuation_usage = None
            if needs_decision:
                reply_id = _answer_github_once(candidate, target, admission, stopped)
                with _scheduled_model(
                    config, candidate, resume, evidence, continuation=True
                ) as continuation_usage:
                    try:
                        _workers(candidate, 1)
                        fe._wait(
                            "the GitHub continuation publication",
                            900,
                            lambda: (
                                candidate.work_item_detail(observed["work_item_id"]) or {}
                            ).get("pr"),
                            3,
                        )
                    finally:
                        _workers(candidate, 0)
        except BudgetRefusal as error:
            raise Unverified(str(error)) from None
        verdict = _scheduled_verdict(candidate, target, admission, continued=needs_decision)
        return {
            "status": "pass",
            "actor_role": "github_collaborator" if needs_decision else "factory_app",
            "answer_id": reply_id,
            "model_mode": model,
            "run_ids": [
                target.wrapper_run_id,
                admission["resolution"]["child_id"],
                verdict["nightly_run_id"],
            ],
            "external_command": command,
            "fixture_head_sha": target.head_sha,
            "model_slot": session.slot if session else None,
            "continuation_slot": resume.slot if resume else None,
            "relay_usage": usage,
            "continuation_usage": continuation_usage,
            "leg_2": admission,
            "outcome": "verified",
            **verdict,
        }

    evidence.mkdir(mode=0o700, parents=True, exist_ok=True)
    return _run_candidate(config, target, sha, evidence, run)
