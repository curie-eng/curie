"""Owned live resources for the scheduled fixture driver."""

from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import subprocess
from contextlib import closing
from dataclasses import asdict
from pathlib import Path
from typing import Any
from urllib.parse import quote

import factory_e2e as fe
from proactive_ci_observation import FixtureTarget, Unverified, read_object, write_observation

ROOT = Path(__file__).resolve().parents[2]

_GIT_PATH = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_REGISTRY_OWNER = "curie.dev/candidate-observation"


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


def _checks(candidate: Candidate, config: dict[str, Any], target: FixtureTarget) -> dict[str, Any]:
    try:
        candidate.check_app()
        _, account = candidate.as_actor("GET", "/user")
        if not isinstance(account, dict) or account.get("id") != config["github"]["engineer_id"]:
            raise Unverified("fixture_engineer_identity_mismatch")
        status, grant = candidate.as_app(
            "POST",
            f"/app/installations/{candidate.config.installation_id}/access_tokens",
            {"repository_ids": [target.repository_id]},
        )
        token = grant.get("token") if status == 201 and isinstance(grant, dict) else None
        if not token:
            raise Unverified("fixture_app_installation_unavailable")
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


def _observe(
    candidate: Candidate,
    target: FixtureTarget,
) -> tuple[dict[str, Any], list[str]]:
    source = subprocess.check_output(
        [
            "git", "show", f"{candidate.candidate}:tools/factory-e2e/proactive_ci_observation.py",
        ],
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
        input=json.dumps(asdict(target)),
        capture_output=True,
        timeout=180,
    )
    try:
        result = json.loads(completed.stdout)
    except ValueError:
        raise Unverified("candidate_observation_unavailable") from None
    if not isinstance(result, dict) or (completed.returncode == 0) != (
        result.get("status") == "pass"
    ):
        raise Unverified("candidate_observation_unavailable")
    return result, command[:-1] + ["<installed observation program>"]


def live_smoke(
    config: dict[str, Any],
    target: FixtureTarget,
    sha: str,
    evidence: Path,
) -> dict[str, Any]:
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
        candidate.install(egress_cidrs=(), extra_values=_priority_values)
        result, command = _observe(candidate, target)
        report = {
            **result,
            "external_command": command,
            "actor_role": "factory_app",
            "scope": "installed_scheduled_observation",
            "run_ids": {
                "wrapper": target.wrapper_run_id,
                "child": result.get("child_id"),
            },
        }
    except Unverified as error:
        report = {"status": "fail", "reason": str(error)}
    except (fe.ConfigError, fe.PreflightFailed, OSError, subprocess.SubprocessError):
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


def _admin(method: str, path: str) -> Any:
    cmd = ["gh", "api", "--method", method, path]
    completed = subprocess.run(cmd, capture_output=True, text=True, timeout=30, check=False)
    if completed.returncode:
        if method == "GET" and "(HTTP 404)" in completed.stderr:
            return None
        raise Unverified("fixture_restore_request_failed")
    return json.loads(completed.stdout) if completed.stdout else None


def _restore_fixture(config: dict[str, Any]) -> None:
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


def _clean_candidate(config: dict[str, Any], sha: str, evidence: Path) -> None:
    candidate = _candidate(config, FixtureTarget(**config["fixture"]), sha, evidence)
    journal_path = evidence / "candidate-resources.json"
    try:
        if journal_path.exists():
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
    if journal_path.exists():
        journal["cleanup_verified"] = True
        write_observation(journal_path, journal)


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
