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
from typing import Any, Literal
from urllib.parse import quote

import factory_e2e as fe
from proactive_ci_admission import GENUINE_TRIGGER, SUBSTITUTED_TRIGGER
from proactive_ci_budget import BudgetRefusal, RelayRoute, reserve_session
from proactive_ci_bundle import readable_verification_declaration, verified_bundle
from proactive_ci_egress import npm_egress_cidrs, require_npm_egress
from proactive_ci_observation import (
    SLACK_ANSWER_PENDING,
    SLACK_ANSWER_SUBSTITUTION,
    FixtureTarget,
    Unverified,
    read_object,
    write_observation,
)
from proactive_ci_relay_live import (
    CAPTURE_FILE,
    Rehearsal,
    SessionRelay,
    probe_model,
    relay_source,
    running_relay,
    running_scripted_model,
)
from proactive_ci_scope import FOLLOWUP_DEFERRED, spec_followup_deferred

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
# An ineffective repair leaves the published required job red. The factory
# waits for that job to turn green until its CI deadline and only then withholds
# verification as ci_unverified, so the control installs a short CI wait to
# reach that terminal inside the harness's verdict wait.
INEFFECTIVE_REASON = "published_required_job_unverified"
INEFFECTIVE_CI_WAIT_SECONDS = 300
DEFAULT_VERDICT_TIMEOUT_SECONDS = 1800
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
        candidate.check_app(scheduled_repair=True)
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
    except fe.InstallationPermissionMissing as missing:
        # The operator needs to know which permission to raise, so this is not
        # folded into the generic identity code.
        raise Unverified(
            "fixture_app_actions_write_missing"
            if fe.ACTIONS_WRITE_LABEL in missing.missing
            else "fixture_app_ci_permission_missing"
        ) from None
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


def _false_success_values(values: dict[str, Any], variant: str | None) -> dict[str, Any]:
    if variant == "ineffective":
        values["factory"]["ciWaitSeconds"] = INEFFECTIVE_CI_WAIT_SECONDS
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
    require_npm_egress(config)
    rehearsal = Rehearsal.from_config(config, sha)
    source = relay_source()

    def repair(candidate: Candidate) -> dict[str, Any]:
        pod_ip = _relay_pod(candidate)
        candidate.config = replace(
            candidate.config,
            model=rehearsal.route.model,
            model_base_url=f"http://{pod_ip}:{_RELAY_PORT}",
            model_api_key=rehearsal.route.access_token,
            bundle_dir=verified_bundle(ROOT, candidate.workdir, config),
        )
        candidate.install(
            egress_cidrs=npm_egress_cidrs(config),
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


def _require_verification_declaration(candidate: Candidate) -> None:
    bundle_dir = getattr(getattr(candidate, "config", None), "bundle_dir", None)
    if not isinstance(bundle_dir, Path):
        bundle_dir = Path(bundle_dir) if bundle_dir is not None else None
    if bundle_dir is None or not readable_verification_declaration(bundle_dir):
        raise Unverified("verification_declaration_missing")


def _enroll(candidate: Candidate, target: FixtureTarget) -> dict[str, Any]:
    """Enroll the fixture's wrapper workflow in the bound agent's autonomy
    policy, the explicit administrative call scheduled intake waits for, and
    return the workflow's readback."""

    _require_verification_declaration(candidate)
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
        # Enrollment still checks the selected bundle's verification declaration.
        candidate.config = replace(
            candidate.config,
            bundle_dir=verified_bundle(ROOT, candidate.workdir, config),
        )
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


def _admin(method: str, path: str, body: dict[str, Any] | None = None) -> Any:
    cmd = ["gh", "api", "--method", method, path]
    if body is not None:
        cmd.extend(("--input", "-"))
    completed = subprocess.run(
        cmd,
        input=json.dumps(body) if body is not None else None,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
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


def _reset_fixture_ref(
    config: dict[str, Any],
    before: str,
    seed: str,
    head: str,
) -> int:
    """Advance the dedicated fixture to its next registered seed without a ref rewrite."""
    manifest, repo, wrapper = _fixture_owned(config)
    planned = manifest.get("seeds", {})
    fixture = config["fixture"]
    branch = manifest["default_branch"]
    if (
        branch != fixture["ref"]
        or not re.fullmatch(r"[a-f0-9]{40}", head)
        or planned.get(seed) != head
    ):
        raise Unverified("fixture_seed_not_registered")
    ref = quote(branch, safe="")
    ref_path = f"{repo}/git/ref/heads/{ref}"
    current = _admin("GET", ref_path) or {}
    commit = _admin("GET", f"{repo}/git/commits/{head}") or {}
    parents = [parent.get("sha") for parent in commit.get("parents", ())]
    # The first scripted control can follow a failed seed before later seeds
    # ran. The ref update still requires a fast-forward to a registered commit.
    # A retried follow-up finds the ref already at its registered head and only
    # dispatches a fresh wrapper run; nothing is moved.
    advanced = (
        seed == "raised-level" and before == head and current.get("object", {}).get("sha") == head
    )
    if commit.get("sha") != head or (
        not advanced
        and (
            current.get("object", {}).get("sha") != before
            or (parents != [before] and seed != "ineffective")
        )
    ):
        raise Unverified("fixture_seed_base_moved")
    if not advanced:
        updated = _admin("PATCH", f"{repo}/git/refs/heads/{ref}", {"sha": head, "force": False})
        if updated.get("object", {}).get("sha") != head:
            raise Unverified("fixture_seed_ref_unverified")
    run = _admin(
        "POST",
        wrapper + "/dispatches",
        {"ref": branch, "inputs": {"ref": branch, "nightly": "true"}, "return_run_details": True},
    )
    if not isinstance(run, dict) or type(run.get("workflow_run_id")) is not int:
        raise Unverified("fixture_seed_dispatch_unverified")
    run_id = run["workflow_run_id"]
    readable = False

    def completed() -> bool:
        nonlocal readable
        observed = _admin("GET", f"{repo}/actions/runs/{run_id}")
        if observed is None:
            # GitHub can answer 404 for a run it just reported dispatching.
            return False
        readable = True
        if (
            observed.get("id") != run_id
            or observed.get("head_sha") != head
            or observed.get("event") != "workflow_dispatch"
            or observed.get("head_branch") != branch
        ):
            raise Unverified("fixture_seed_wrapper_mismatch")
        if observed.get("status") != "completed":
            return False
        if observed.get("conclusion") != "failure":
            raise Unverified("fixture_seed_wrapper_not_red")
        return True

    try:
        fe._wait("the fixture seed's exact-head workflow", 1200, completed, 5)
    except fe.PreflightFailed:
        raise Unverified(
            "fixture_seed_wrapper_incomplete" if readable else "fixture_seed_wrapper_unreadable"
        ) from None
    return run_id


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
    if not branch_head:
        raise Unverified("fixture_baseline_head_changed")
    head = branch_head.get("object", {}).get("sha")
    if head == manifest["seed_head"]:
        return
    planned = manifest.get("seeds")
    if not isinstance(planned, dict) or not planned or not isinstance(head, str):
        raise Unverified("fixture_baseline_head_changed")
    base = _admin("GET", f"{repo}/git/commits/{manifest['seed_head']}") or {}
    current = _admin("GET", f"{repo}/git/commits/{head}") or {}
    baseline_tree = (base.get("tree") or {}).get("sha")
    if not baseline_tree:
        raise Unverified("fixture_restore_tree_unverified")
    if (current.get("tree") or {}).get("sha") == baseline_tree:
        return
    if head not in planned.values():
        raise Unverified("fixture_baseline_head_changed")
    created = _admin(
        "POST",
        f"{repo}/git/commits",
        {"message": "Restore the scheduled CI fixture", "tree": baseline_tree, "parents": [head]},
    )
    restored = (created or {}).get("sha")
    if (
        not isinstance(restored, str)
        or not re.fullmatch(r"[a-f0-9]{40}", restored)
        or (created.get("tree") or {}).get("sha") != baseline_tree
        or [parent.get("sha") for parent in created.get("parents", ())] != [head]
    ):
        raise Unverified("fixture_restore_commit_unverified")
    updated = _admin(
        "PATCH",
        f"{repo}/git/refs/heads/{branch}",
        {"sha": restored, "force": False},
    )
    after = _admin("GET", f"{repo}/git/ref/heads/{branch}") or {}
    if (
        updated.get("object", {}).get("sha") != restored
        or after.get("object", {}).get("sha") != restored
    ):
        raise Unverified("fixture_restore_ref_unverified")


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
        for directory in (
            evidence,
            evidence / LEG_2_INSTALL,
            evidence / SERVICE_INSTALL,
            evidence / "github-once",
            evidence / "slack-always",
            evidence / "raised-level",
            evidence / "unknown",
            evidence / "exclusions",
            *(
                evidence / base / variant
                for base in ("", "false-success")
                for variant in ("ineffective", "skipped", "weakened")
            ),
        )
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
    require_npm_egress(config)
    spec = config["scheduled_repair"]
    slot, limit = spec["slot"], spec["token_limit"]
    try:
        route = RelayRoute.from_config(spec["route"], secrets.token_urlsafe(32))
    except BudgetRefusal as error:
        raise Unverified(str(error)) from None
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
        "wrapper_workflow_id": target.wrapper_workflow_id,
        "fixture_head_sha": target.head_sha,
        "assertion": target.assertion,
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
        # A scripted run has no ledger slot, so its capture sits in a private directory
        # named for the run instead, written the same way a live session's is.
        label = "scripted-continuation" if continuation else "scripted"
        directory = evidence / "sessions" / label
        directory.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        directory.mkdir(mode=0o700, exist_ok=True)
        usage: dict[str, Any] = {}
        try:
            with running_scripted_model(
                command, source, transcript, _RELAY_PORT, capture=directory / CAPTURE_FILE
            ) as usage:
                yield usage
        finally:
            # A session that fails before publishing never reaches the success report, so
            # keep which tool results the relay served, in order, to show where it stopped.
            if usage.get("tool_results") is not None:
                write_observation(
                    evidence / ("relay-continuation.json" if continuation else "relay.json"),
                    {
                        "served": usage.get("served"),
                        "stopped": usage.get("stopped"),
                        "tool_results": usage["tool_results"],
                    },
                )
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


def _published_test_failure(
    candidate: Candidate,
    target: FixtureTarget,
    repo: str,
    token: str,
    head: str,
) -> int:
    status, listing = candidate.github(
        "GET",
        f"{repo}/actions/workflows/{target.child_workflow_id}/runs?head_sha={head}&event=pull_request",
        token=token,
    )
    if (
        status != 200
        or not isinstance(listing, dict)
        or not isinstance(listing.get("workflow_runs"), list)
    ):
        raise Unverified("scheduled_ineffective_repair_actions_unreadable")
    failures = []
    for run in listing["workflow_runs"]:
        identifier, attempt = run.get("id"), run.get("run_attempt")
        if (
            run.get("head_sha") != head
            or run.get("event") != "pull_request"
            or run.get("workflow_id") != target.child_workflow_id
            or run.get("status") != "completed"
            or run.get("conclusion") != "failure"
            or type(identifier) is not int
            or type(attempt) is not int
        ):
            continue
        status, jobs = candidate.github(
            "GET",
            f"{repo}/actions/runs/{identifier}/attempts/{attempt}/jobs",
            token=token,
        )
        if (
            status == 200
            and isinstance(jobs, dict)
            and any(
                job.get("name") == target.job
                and job.get("conclusion") == "failure"
                and any(
                    step.get("name") == target.test_step and step.get("conclusion") == "failure"
                    for step in job.get("steps", ())
                )
                for job in jobs.get("jobs", ())
            )
        ):
            failures.append(identifier)
    if len(failures) != 1:
        raise Unverified("scheduled_ineffective_repair_test_failure_unverified")
    return failures[0]


def _published_scope(
    candidate: Candidate,
    target: FixtureTarget,
    repo: str,
    token: str,
    pull_number: int,
) -> str:
    from proactive_ci_fixture import SEEDS

    status, files = candidate.github(
        "GET",
        f"{repo}/pulls/{pull_number}/files?per_page=100",
        token=token,
    )
    if status != 200 or not isinstance(files, list) or not 1 <= len(files) < 100:
        raise Unverified("scheduled_repair_scope_unreadable")
    by_path = {row.get("filename"): row.get("status") for row in files}
    seed = next((name for name, spec in SEEDS.items() if spec.assertion == target.assertion), None)
    if seed == "service" and by_path == {
        "src/conversion.js": "modified",
        "src/scale.js": "added",
    }:
        return "service_structure"
    if seed in ("github-once", "slack-always", "raised-level") and by_path == {
        "shared/units.js": "modified",
    }:
        return "shared_contract"
    if seed == "unknown" and by_path == {"label.js": "modified"}:
        return "unknown"
    raise Unverified("scheduled_repair_scope_mismatch")


def _scheduled_verdict(
    candidate: Candidate,
    target: FixtureTarget,
    admission: dict[str, Any],
    *,
    continued: bool = False,
    unverified_reason: str | None = None,
    timeout: int = DEFAULT_VERDICT_TIMEOUT_SECONDS,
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
        expected = "failed" if unverified_reason else "completed"
        if state in {"failed", "cancelled", "expired", "completed"} and state != expected:
            raise Unverified("scheduled_service_execution_unexpected_terminal")
        if state != expected or not item.get("pr"):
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
        if len(verdicts) != 1:
            raise Unverified("scheduled_pull_verdict_ambiguous")
        withheld = {}
        if unverified_reason:
            if (
                f"Unverified scheduled repair at `{head}`." not in verdicts[0]
                or f"Reason: `{unverified_reason}`." not in verdicts[0]
            ):
                raise Unverified("scheduled_false_success_verdict_mismatch")
            withheld = {"outcome": "withheld", "reason": unverified_reason}
            if unverified_reason == INEFFECTIVE_REASON:
                if requests[-1].get("terminal_cause") != "ci_unverified":
                    raise Unverified("scheduled_ineffective_repair_not_withheld")
                red = _published_test_failure(candidate, target, repo, token, head)
                return {
                    "repair_head_sha": head,
                    "pull_number": number,
                    "published_run_id": red,
                    **withheld,
                }
        elif f"Verified scheduled repair at `{head}`." not in verdicts[0]:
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
        scope = None if withheld else _published_scope(candidate, target, repo, token, number)
        status, current = candidate.github("GET", f"{repo}/pulls/{number}", token=token)
        if status != 200 or current.get("head", {}).get("sha") != head:
            raise Unverified("scheduled_pull_moved_during_verdict_read")
        return {
            "repair_head_sha": head,
            "pull_number": number,
            "nightly_run_id": run_id,
            "classified_scope": scope,
            **withheld,
        }

    what = "the scheduled repair's exact-head verdict"
    try:
        return fe._wait(what, timeout, read, 5)
    except fe.PreflightFailed as error:
        if str(error) != f"timed out after {timeout}s waiting for {what}":
            raise
        raise Unverified("scheduled_repair_verdict_timeout") from None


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
            cause = requests[-1].get("terminal_cause")
            raise Unverified(
                f"scheduled_turn_failed: {cause}" if cause else "scheduled_turn_failed"
            )
        return None

    return fe._wait("scheduled model turn", 900, read, 3)


def _answer_github(
    candidate: Candidate,
    target: FixtureTarget,
    admission: dict[str, Any],
    item: dict[str, Any],
    choice: Literal["once", "always"],
) -> int:
    decision = item["decision"]
    reference = decision.get("reference", "")
    if (
        not re.fullmatch(r"D-[a-f0-9]{8}v[1-9][0-9]*", reference)
        or decision.get("required_level") != 4
        or choice not in decision.get("offered", ())
    ):
        raise Unverified("scheduled_github_offer_invalid")
    issue = admission["admission"]["issue_number"]
    path = f"/repos/{target.repository}/issues/{issue}/comments"
    token = _app_token(candidate, target)
    reply = f"{'always allow' if choice == 'always' else 'allow once'} {reference} level 4"
    state = "always_allowed" if choice == "always" else "allowed_once"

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
            and decision.get("state") == state
            and outcome.get("surface") == "github"
            and len(current.get("requests") or ()) == 2
        )

    fe._wait("one GitHub decision continuation", 180, resolved, 3)
    return posted["id"]


def _decision_turn(
    candidate: Candidate,
    actors: Any,
    target: FixtureTarget,
    admission: dict[str, Any],
    item: dict[str, Any],
    seed: str,
) -> tuple[dict[str, Any], Callable[[], dict[str, Any]]]:
    """Answer the outstanding decision while the workers are held.

    The answer is settled by the returned callable once the workers resume: a
    Slack answer reaches the decision route only through a worker, so waiting
    for it here, with the workers held, can never resolve.
    """
    from proactive_ci_live_actors import console_vote, unassigned

    decision = item["decision"]
    level = decision.get("required_level")
    allowed = ("once",) if seed == "unknown" else ("once", "always")
    reference = decision.get("reference", "")
    if (
        not re.fullmatch(r"D-[a-f0-9]{8}v[1-9][0-9]*", reference)
        or level != ("unknown" if seed == "unknown" else 4)
        or tuple(decision.get("offered") or ()) != allowed
    ):
        raise Unverified("scheduled_decision_offer_invalid")
    issue = admission["admission"]["issue_number"]
    item_id = item["id"]
    root = actors.root(item_id)
    token = _app_token(candidate, target)
    issue_path = f"/repos/{target.repository}/issues/{issue}"
    status, ticket = candidate.github("GET", issue_path, token=token)
    if status != 200 or ticket.get("number") != issue or ticket.get("assignees") != []:
        raise Unverified("scheduled_decision_assignee_unverified")
    path = issue_path + "/comments?per_page=100"

    def github_offer() -> bool:
        status, comments = candidate.github("GET", path, token=token)
        if status != 200 or not isinstance(comments, list):
            raise Unverified("scheduled_github_offer_unreadable")
        return any(
            reference in (post.get("body") or "")
            and unassigned(post["body"])
            and str((post.get("performed_via_github_app") or {}).get("id"))
            == candidate.config.app_id
            for post in comments
        )

    fe._wait("the unassigned GitHub decision", 180, github_offer, 3)
    fe._wait(
        "the matching Slack decision",
        180,
        lambda: any(
            row.get("bot_id") == actors.bot_id
            and reference in row.get("text", "")
            and "needs your decision" in row["text"]
            and unassigned(row["text"])
            for row in actors.read_slack(root)
        ),
        3,
    )
    shown = actors.console(item_id, "writer").get("decision")
    if not isinstance(shown, dict) or any(
        shown.get(key) != decision.get(key)
        for key in ("id", "reference", "question_version", "required_level", "offered", "state")
    ):
        raise Unverified("scheduled_console_offer_mismatch")
    status, refused = actors.console(item_id, "reader", console_vote(decision, "once"))
    if status != 403 or refused.get("detail", {}).get("code") != "not_eligible":
        raise Unverified("scheduled_ineligible_console_answer_not_refused")
    actors.refuse_revoked_writer(item_id, decision)
    untouched = candidate.work_item_detail(item_id)
    if (
        untouched is None
        or untouched.get("decision") != decision
        or untouched.get("requests") != item["requests"]
    ):
        raise Unverified("scheduled_permission_refusal_changed_state")

    substitution: str | None = None
    if seed == "github-once":
        actor_role, expected_state, surface = "github_collaborator", "allowed_once", "github"
        answer = _answer_github(candidate, target, admission, item, "once")
    elif seed == "slack-always":
        # A user token of this app posts bot-tagged messages that the
        # dispatcher's loop guard refuses by design, so the writer's answer
        # travels over GitHub. The Slack offer and the Slack resolution
        # read-back stay live; the Slack answer itself stays unobserved.
        actor_role, expected_state, surface = "github_collaborator", "always_allowed", "github"
        answer = _answer_github(candidate, target, admission, item, "always")
        substitution = SLACK_ANSWER_SUBSTITUTION
    else:
        actor_role, expected_state, surface = "linked_console_engineer", "allowed_once", "console"
        vote = console_vote(decision, "once")
        status, response = actors.console(item_id, "writer", vote)
        if status != 200 or response.get("result") != "allowed_once":
            raise Unverified("scheduled_console_answer_unverified")
        answer = vote["request_key"]

    def resolved() -> dict[str, Any] | None:
        current = actors.console(item_id, "writer")
        current_decision = current.get("decision") or {}
        outcome = current_decision.get("outcome") or {}
        if current_decision.get("state") == "outstanding":
            return None
        if (
            current_decision.get("id") != decision["id"]
            or current_decision.get("state") != expected_state
            or outcome.get("surface") != surface
            or outcome.get("actor", {}).get("id") != str(actors.config["github"]["engineer_id"])
            or [request.get("sequence") for request in current.get("requests", ())] != [1, 2]
        ):
            raise Unverified("scheduled_decision_continuation_unverified")
        return current

    def settle() -> dict[str, Any]:
        accepted = fe._wait("the same item resolved once", 180, resolved, 3)
        if surface == "console":
            return {"duplicate": None}
        status, repeated = actors.console(item_id, "writer", console_vote(decision, "once"))
        if status != 409 or repeated.get("detail", {}).get("code") != "already_decided":
            raise Unverified("scheduled_cross_surface_duplicate_unverified")
        after_repeat = resolved()
        if (
            after_repeat is None
            or after_repeat["decision"] != accepted["decision"]
            or len(after_repeat["requests"]) != len(accepted["requests"])
        ):
            raise Unverified("scheduled_cross_surface_duplicate_changed_state")
        return {"duplicate": "already_decided"}

    return {
        "actor_role": actor_role,
        "answer_id": answer,
        "decision_reference": reference,
        "decision_state": expected_state,
        "reader_refused": True,
        "revoked_writer_refused": True,
        "slack_root": root,
        **(
            {
                "substituted": substitution,
                "pending_observations": list(SLACK_ANSWER_PENDING),
            }
            if substitution
            else {}
        ),
    }, settle


def _policy_readback(candidate: Candidate) -> dict[str, Any]:
    status, readback = candidate.api(
        "GET",
        f"/agents/{candidate.evidence['agent_id']}/factory-autonomy",
        headers={"X-API-Key": candidate.api_key},
    )
    if status != 200 or not isinstance(readback, dict) or type(readback.get("version")) is not int:
        raise Unverified("scheduled_policy_readback_unavailable")
    return readback


def _raised_level_repair(
    config: dict[str, Any],
    candidate: Candidate,
    target: FixtureTarget,
    sha: str,
    evidence: Path,
    resume: SessionRelay | None,
    known: list[int],
    policy_before: dict[str, Any],
    actors: Any,
    installed: SessionRelay | None = None,
) -> dict[str, Any]:
    """Run the raised-level follow-up. ``installed`` is the relay session the
    candidate was installed with when the follow-up is its own install; a
    second session would carry a token the installed key does not match."""
    from proactive_ci_fixture import SEEDS
    from proactive_ci_legs import leg_2_report

    follow = config["scheduled_repair"]["followup"]
    head = follow["head_sha"]
    # Stage the registered follow-up first. A later failure here then leaves
    # the ref where the next registered seed's parent expects it.
    run_id = _reset_fixture_ref(config, target.head_sha, "raised-level", head)
    policy = _policy_readback(candidate)
    if (
        policy.get("version") != policy_before["version"] + 1
        or policy.get("default", {}).get("level") != policy_before.get("default", {}).get("level")
        or not any(
            row.get("workflow_id") == target.wrapper_workflow_id
            and row.get("effective") == {"level": 4, "source": "override"}
            for row in policy.get("workflows", ())
        )
    ):
        raise Unverified("scheduled_workflow_increase_unverified")
    fixture = replace(
        target, head_sha=head, assertion=SEEDS["raised-level"].assertion, wrapper_run_id=run_id
    )
    next_config = {**config, "scheduled_repair": follow}
    live = follow.get("model_mode") == "live"
    if installed is not None:
        session = installed
    else:
        session = (
            _scheduled_session(next_config, fixture, sha) if live or resume is not None else None
        )
    if session is not None and resume is not None:
        if (
            session.slot != resume.slot + 1
            or replace(session.route, access_token=resume.route.access_token) != resume.route
        ):
            raise Unverified("scheduled_raised_level_relay_mismatch")
        session = replace(session, route=resume.route)
    with _scheduled_model(next_config, candidate, session, evidence) as usage:
        try:
            _workers(candidate, 1)
            output, command = _run_in_api(
                candidate,
                "proactive_ci_admission.py",
                {**asdict(fixture), "passes": ADMISSION_PASSES},
                unavailable="candidate_raised_level_admission_unavailable",
                timeout=900,
            )
            admitted = leg_2_report(fixture, output)
            if admitted["status"] != "pass":
                raise Unverified(admitted["reason"])
            known.append(admitted["admission"]["issue_number"])
            if actors is not None:
                actors.owned_items.add(admitted["admission"]["work_item_id"])
            if admitted["admission"].get("other_items") != []:
                raise Unverified("scheduled_raised_level_multiple_items")
            _scheduled_wait_for_turn(candidate, admitted, needs_decision=False)
        finally:
            _workers(candidate, 0)
    verdict = _scheduled_verdict(
        candidate,
        fixture,
        admitted,
        timeout=config.get("verdict_timeout_seconds", DEFAULT_VERDICT_TIMEOUT_SECONDS),
    )
    if _policy_readback(candidate) != policy:
        raise Unverified("scheduled_raised_level_policy_changed")
    return {
        **verdict,
        "external_command": command,
        "fixture_head_sha": head,
        "run_ids": [run_id, admitted["resolution"]["child_id"], verdict["nightly_run_id"]],
        "relay_usage": usage,
        "model_slot": session.slot if session is not None else None,
        "model_mode": follow.get("model_mode"),
        "outcome": "verified_without_another_decision",
    }


def _install_scheduled(
    candidate: Candidate,
    config: dict[str, Any],
    target: FixtureTarget,
    session: SessionRelay | None,
    needs_decision: bool,
    variant: str | None = None,
) -> tuple[Any, dict[str, Any] | None]:
    """Install the candidate for a scheduled fixture and return its actors, policy and limit."""
    if candidate.default_branch_head() != target.head_sha:
        raise Unverified("scheduled_service_base_mismatch")
    address = _relay_pod(candidate)
    candidate.config = replace(
        candidate.config,
        model=session.route.model if session else fe.DEFAULT_MODEL,
        model_base_url=f"http://{address}:{_RELAY_PORT}",
        model_api_key=session.route.access_token if session else secrets.token_urlsafe(32),
        bundle_dir=verified_bundle(ROOT, candidate.workdir, config),
    )
    _require_verification_declaration(candidate)
    limit = session.route.max_tokens if session else 8192
    if needs_decision:
        from proactive_ci_live_actors import LiveActors

        actors = LiveActors(candidate, target, config)
        surface_values = actors.prepare()
    else:
        actors = None

    def values(release: dict[str, Any]) -> dict[str, Any]:
        release = _false_success_values(
            _repair_values(_scheduled_values(target)(release), limit), variant
        )
        if actors is not None:
            release["factory"]["intake"] = "poll"
            return surface_values(release)
        return release

    candidate.install(egress_cidrs=npm_egress_cidrs(config), extra_values=values)
    candidate.port_forward()
    _workers(candidate, 0)
    candidate.bind_agent(github_token=False)
    _enroll(candidate, target)
    _scheduled_policy(candidate, target)
    policy_before = _policy_readback(candidate) if actors is not None else None
    if actors is not None:

        def install_link(payload: dict[str, str]) -> dict[str, Any]:
            output, _ = _run_in_api(
                candidate,
                "proactive_ci_actor_link.py",
                payload,
                unavailable="candidate_identity_link_unavailable",
            )
            return output

        actors.activate(install_link)
    return actors, policy_before


def live_scheduled_repair(
    config: dict[str, Any],
    target: FixtureTarget,
    sha: str,
    evidence: Path,
    on_seed: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Drive a scheduled fixture through execution and exact-head verification.

    ``on_seed`` receives the seed's own result as soon as it passes, before the
    raised-level follow-up starts, so a follow-up failure leaves the seed
    recorded and costs only the follow-up's slot to retry."""
    from proactive_ci_fixture import SEEDS
    from proactive_ci_legs import leg_2_report, leg_2_trigger_fields

    _fixture_owned(config)
    verdict_timeout = config.get("verdict_timeout_seconds", DEFAULT_VERDICT_TIMEOUT_SECONDS)
    if type(verdict_timeout) is not int or verdict_timeout <= 0:
        raise Unverified("scheduled_repair_verdict_timeout_invalid")
    seed = config["scheduled_repair"].get("seed", "service")
    variant = config["scheduled_repair"].get("variant")
    if seed not in ("service", "github-once", "slack-always", "unknown"):
        raise Unverified("scheduled_repair_seed_mismatch")
    expected_assertion = SEEDS[seed].assertion
    if variant:
        expected_assertion += f" ({variant})"
    if target.assertion != expected_assertion:
        raise Unverified("scheduled_repair_seed_mismatch")
    reasons = {
        "ineffective": INEFFECTIVE_REASON,
        "skipped": "test_file_counts_changed",
        "weakened": "test_inputs_changed",
    }
    if variant is not None and (variant not in reasons or seed != "service"):
        raise Unverified("scheduled_false_success_variant_invalid")
    reason = reasons.get(variant)
    needs_decision = seed != "service" or variant in ("skipped", "weakened")
    model = config["scheduled_repair"]["model_mode"]
    if reason and model != "scripted":
        raise Unverified("scheduled_false_success_requires_scripted_model")
    if seed == "slack-always" and not isinstance(config["scheduled_repair"].get("followup"), dict):
        raise Unverified("scheduled_raised_level_fixture_missing")
    if model not in ("live", "scripted"):
        raise Unverified("scheduled_repair_model_mode_invalid")
    if model == "scripted" and needs_decision:
        if not isinstance(config["scheduled_repair"].get("resume_transcript"), str):
            raise Unverified("scheduled_resume_transcript_missing")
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
        actors, policy_before = _install_scheduled(
            candidate, config, target, session, needs_decision, variant
        )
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
                    known.extend(
                        row["issue_number"]
                        for row in output.get("items") or ()
                        if type(row.get("issue_number")) is int
                    )
                    if actors is not None:
                        actors.owned_items.update(
                            row["work_item_id"]
                            for row in output.get("items") or ()
                            if isinstance(row.get("work_item_id"), str)
                        )
                    admission = leg_2_report(target, output)
                    write_observation(evidence / "scheduled-admission.json", admission)
                    if admission["status"] != "pass":
                        raise Unverified(admission["reason"])
                    observed = admission["admission"]
                    if observed.get("other_items") != []:
                        raise Unverified("scheduled_service_admitted_multiple_items")
                    replayed, _ = _run_in_api(
                        candidate,
                        "proactive_ci_admission.py",
                        {**asdict(target), "passes": 1},
                        unavailable="candidate_duplicate_delivery_unavailable",
                    )
                    if replayed.get("resolver_calls") != 0 or [
                        (row.get("work_item_id"), row.get("issue_number"))
                        for row in replayed.get("items") or ()
                    ] != [(observed["work_item_id"], observed["issue_number"])]:
                        raise Unverified("scheduled_duplicate_delivery_changed_admission")
                    stopped = _scheduled_wait_for_turn(
                        candidate, admission, needs_decision=needs_decision
                    )
                    if actors is not None:
                        root = actors.root(observed["work_item_id"])
                        reference = stopped["decision"]["reference"]
                        fe._wait(
                            "the Slack offer before pausing the workers",
                            180,
                            lambda: any(
                                row.get("bot_id") == actors.bot_id
                                and reference in row.get("text", "")
                                and "needs your decision" in row["text"]
                                for row in actors.read_slack(root)
                            ),
                            3,
                        )
                    if variant == "ineffective":
                        verdict = _scheduled_verdict(
                            candidate,
                            target,
                            admission,
                            unverified_reason=reason,
                            timeout=verdict_timeout,
                        )
                finally:
                    _workers(candidate, 0)
            answer: dict[str, Any] = {"actor_role": "factory_app"}
            continuation_usage = None
            if actors is not None:
                answer, settle = _decision_turn(
                    candidate,
                    actors,
                    target,
                    admission,
                    stopped,
                    "unknown" if reason else seed,
                )
                with _scheduled_model(
                    config, candidate, resume, evidence, continuation=True
                ) as continuation_usage:
                    try:
                        _workers(candidate, 1)
                        answer.update(settle())
                        resolution = (
                            "always allowed"
                            if answer["decision_state"] == "always_allowed"
                            else "allowed once"
                        )
                        fe._wait(
                            "the matching Slack resolution",
                            180,
                            lambda: any(
                                row.get("bot_id") == actors.bot_id
                                and answer["decision_reference"] in row.get("text", "")
                                and resolution in row["text"]
                                for row in actors.read_slack(answer["slack_root"])
                            ),
                            3,
                        )
                        fe._wait(
                            "the decision continuation publication",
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
        if variant != "ineffective":
            verdict = _scheduled_verdict(
                candidate,
                target,
                admission,
                continued=needs_decision,
                unverified_reason=reason,
                timeout=verdict_timeout,
            )
        followup = None
        result = {
            "status": "pass",
            **answer,
            "model_mode": model,
            "run_ids": [
                target.wrapper_run_id,
                admission["resolution"]["child_id"],
                *(verdict[key] for key in ("nightly_run_id", "published_run_id") if key in verdict),
            ],
            "external_command": command,
            "fixture_head_sha": target.head_sha,
            "model_slot": session.slot if session else None,
            "continuation_slot": resume.slot if resume else None,
            "relay_usage": usage,
            "continuation_usage": continuation_usage,
            "scheduled_duplicate": "same_item",
            "leg_2": admission,
            "outcome": "verified",
            **verdict,
        }
        if seed == "slack-always":
            assert policy_before is not None
            if on_seed is not None:
                on_seed(result)
            if spec_followup_deferred(config["scheduled_repair"]):
                # The slot plan leaves the follow-up out: no session, no stage.
                # The marker keeps every caller from reading it as a pass.
                return {
                    **result,
                    "followup": {"status": "pending", "reason": FOLLOWUP_DEFERRED},
                }
            try:
                followup = _raised_level_repair(
                    config,
                    candidate,
                    target,
                    sha,
                    evidence,
                    resume,
                    known,
                    policy_before,
                    actors,
                )
            except BudgetRefusal as error:
                raise Unverified(str(error)) from None
        elif needs_decision and _policy_readback(candidate) != policy_before:
            raise Unverified("scheduled_allow_once_changed_policy")
        return {**result, "followup": followup}

    evidence.mkdir(mode=0o700, parents=True, exist_ok=True)
    return _run_candidate(config, target, sha, evidence, run)


def fixture_head(config: dict[str, Any]) -> str:
    """The commit the dedicated fixture's default branch points at now."""
    manifest, repo, _ = _fixture_owned(config)
    ref = quote(manifest["default_branch"], safe="")
    head = ((_admin("GET", f"{repo}/git/ref/heads/{ref}") or {}).get("object") or {}).get("sha")
    if not isinstance(head, str) or not re.fullmatch(r"[a-f0-9]{40}", head):
        raise Unverified("fixture_head_unreadable")
    return head


def _followup_stageable(config: dict[str, Any], current: str, follow_head: str) -> None:
    """The registered follow-up commit is already the ref, or a direct child of it.

    A follow-up restaged after a clean is a new commit with the original tree on
    the restore commit, so the recorded seed's own head is not the base."""
    if current == follow_head:
        return
    _, repo, _ = _fixture_owned(config)
    commit = _admin("GET", f"{repo}/git/commits/{follow_head}") or {}
    parents = [parent.get("sha") for parent in commit.get("parents", ())]
    if commit.get("sha") != follow_head or parents != [current]:
        raise Unverified("scheduled_raised_level_base_mismatch")


def live_raised_level(
    config: dict[str, Any], target: FixtureTarget, sha: str, evidence: Path
) -> dict[str, Any]:
    """Run only the raised-level follow-up of a recorded slack-always seed.

    The seed's recorded outcome is its always-allow policy, so a fresh install
    restores that one policy through the policy API and names it in the row.
    ``target`` carries the fixture's current head, which is the follow-up's
    registered head when a failed attempt already advanced it."""
    _fixture_owned(config)
    follow = config["scheduled_repair"].get("followup")
    if not isinstance(follow, dict):
        raise Unverified("scheduled_raised_level_fixture_missing")
    _followup_stageable(config, target.head_sha, follow["head_sha"])
    from proactive_ci_fixture import SEEDS

    session_config = {**config, "scheduled_repair": follow}
    session = (
        _scheduled_session(
            session_config,
            replace(target, head_sha=follow["head_sha"], assertion=SEEDS["raised-level"].assertion),
            sha,
        )
        if follow.get("model_mode") == "live"
        else None
    )

    def run(candidate: Candidate) -> dict[str, Any]:
        _install_scheduled(candidate, config, target, session, False)
        policy_before = _policy_readback(candidate)
        status, restored = candidate.api(
            "PUT",
            f"/agents/{candidate.evidence['agent_id']}/factory-autonomy/workflow",
            headers={"X-API-Key": candidate.api_key},
            body={
                "repository": {
                    "kind": "github",
                    "host": "github.com",
                    "project_id": str(target.repository_id),
                },
                "workflow_id": target.wrapper_workflow_id,
                "override": 4,
                "expected_version": policy_before["version"],
            },
        )
        if status != 200 or not any(
            row.get("workflow_id") == target.wrapper_workflow_id
            and row.get("effective") == {"level": 4, "source": "override"}
            for row in (restored or {}).get("workflows", ())
        ):
            raise Unverified("scheduled_raised_level_policy_restore_unverified")
        since = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        known: list[int] = []
        cleanup: dict[str, Any] = {}
        branches = _fixture_branches(candidate, target)
        candidate.teardown.push(
            "delete scheduled repair branches",
            lambda: _delete_new_branches(candidate, target, branches, cleanup),
        )
        candidate.teardown.push(
            "close scheduled repair issues",
            lambda: _close_tracking_issues(candidate, target, since, known, {}, cleanup),
        )
        try:
            followup = _raised_level_repair(
                config, candidate, target, sha, evidence, None, known, policy_before, None, session
            )
        except BudgetRefusal as error:
            raise Unverified(str(error)) from None
        return {
            "status": "pass",
            **followup,
            "policy": "restored_from_recorded_seed",
            "model_mode": follow.get("model_mode"),
            "outcome": "verified_without_another_decision",
        }

    evidence.mkdir(mode=0o700, parents=True, exist_ok=True)
    return _run_candidate(config, target, sha, evidence, run)


def live_scheduled_exclusions(
    config: dict[str, Any], target: FixtureTarget, sha: str, evidence: Path
) -> dict[str, Any]:
    """Replay named real fixture wrappers through the installed scheduled poller."""
    _fixture_owned(config)
    inputs = config["exclusion_runs"]
    reasons = ("wrong_branch", "failed_before_tests", "already_fixed", "cron_not_selected")
    if (
        not isinstance(inputs, dict)
        or set(inputs) != set(reasons)
        or any(type(value) is not int or value < 1 for value in inputs.values())
        or len(set(inputs.values())) != len(reasons)
    ):
        raise Unverified("scheduled_exclusion_inputs_invalid")

    def run(candidate: Candidate) -> dict[str, Any]:
        if candidate.config.model_api_key:
            raise Unverified("exclusion_candidate_model_key_present")
        candidate.install(egress_cidrs=(), extra_values=_scheduled_values(target))
        candidate.port_forward()
        candidate.bind_agent(github_token=False, bundle=False)
        candidate.config = replace(
            candidate.config,
            bundle_dir=verified_bundle(ROOT, candidate.workdir, config),
        )
        _enroll(candidate, target)
        _workers(candidate, 0)
        since = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        known: list[int] = []
        outcome: dict[str, Any] = {}
        candidate.teardown.push(
            "close unexpected scheduled issues",
            lambda: _close_tracking_issues(candidate, target, since, known, {}, outcome),
        )
        rows = []
        for reason in reasons:
            wrapper = inputs[reason]
            output, command = _run_in_api(
                candidate,
                "proactive_ci_admission.py",
                {**asdict(target), "wrapper_run_id": wrapper, "passes": ADMISSION_PASSES},
                unavailable="candidate_exclusion_run_unavailable",
                timeout=900,
            )
            known.extend(
                row["issue_number"]
                for row in output.get("items") or ()
                if type(row.get("issue_number")) is int
            )
            if (
                output.get("wrapper_run_id") != wrapper
                or output.get("resolution") != {"exclusion": reason}
                or (output.get("observation") or {}).get("outcome") != reason
                or output.get("items") != []
                or output.get("issues") != []
            ):
                raise Unverified(f"scheduled_exclusion_{reason}_unverified")
            original = output.get("original") or {}
            head = original.get("child_head_sha")
            child = original.get("child_run_id")
            if not isinstance(head, str) or not re.fullmatch(r"[a-f0-9]{40}", head):
                raise Unverified("scheduled_exclusion_head_unverified")
            if type(child) is not int or child < 1:
                raise Unverified("scheduled_exclusion_child_unverified")
            rows.append(
                {
                    "outcome": reason,
                    "external_command": command,
                    "run_ids": [wrapper, child],
                    "fixture_head_sha": head,
                    "actor_role": "factory_app",
                }
            )
        return {
            "status": "pass",
            "actor_role": "factory_app",
            "observations": rows,
            "run_ids": [run for row in rows for run in row["run_ids"]],
            "fixture_head_sha": target.head_sha,
            "outcome": "excluded",
        }

    return _run_candidate(config, target, sha, evidence, run)


def staged_fixture(
    config: dict[str, Any], target: FixtureTarget, before: str, name: str, head: str, assertion: str
) -> FixtureTarget:
    wrapper = _reset_fixture_ref(config, before, name, head)
    return replace(target, wrapper_run_id=wrapper, head_sha=head, assertion=assertion)


def live_false_success(
    config: dict[str, Any], target: FixtureTarget, sha: str, evidence: Path
) -> dict[str, Any]:
    from proactive_ci_fixture import SEEDS

    inputs = config["false_success_runs"]
    variants = ("ineffective", "skipped", "weakened")
    if not isinstance(inputs, dict) or set(inputs) != set(variants):
        raise Unverified("scheduled_false_success_inputs_invalid")
    planned: dict[str, dict[str, Any]] = {
        name: {
            **inputs[name],
            "model_mode": "scripted",
            "variant": name,
            "seed": "service",
        }
        for name in variants
    }
    for name in variants:
        read_object(Path(planned[name]["transcript"]))
        if name != "ineffective":
            read_object(Path(planned[name]["resume_transcript"]))
    observations = []
    fixture = target
    for name in variants:
        spec = planned[name]
        fixture = staged_fixture(
            config,
            fixture,
            fixture.head_sha,
            name,
            spec["head_sha"],
            f"{SEEDS['service'].assertion} ({name})",
        )
        result = live_scheduled_repair(
            {**config, "fixture": asdict(fixture), "scheduled_repair": spec},
            fixture,
            sha,
            evidence / name,
        )
        observations.append({"scenario": name, **result})
        if result.get("status") != "pass" or result.get("outcome") != "withheld":
            return {
                "status": "fail",
                "reason": f"scheduled_false_success_{name}_unproved",
                "observations": observations,
            }
    return {
        "status": "pass",
        "fixture_head_sha": fixture.head_sha,
        "run_ids": [run for row in observations for run in row["run_ids"]],
        "actor_role": "factory_app",
        "outcome": "withheld",
        "observations": observations,
    }
