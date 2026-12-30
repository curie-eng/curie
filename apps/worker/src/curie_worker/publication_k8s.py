"""Deterministic, secret-minimizing Kubernetes publication resources.

The patch is carried as ConfigMap ``binaryData`` and the short-lived push
credential lives only in a Secret volume.  Neither value appears in Job argv,
environment, labels, or logs.  Names are publication-id-derived so a worker
restart adopts the same resource set instead of starting a second push.

The Job only pushes (ADR 0197, "Two ports" item 6). It clones the origin the
API named, applies the approved patch as one marked commit, and pushes it with
a lease on the expected remote head. It calls no code host API: the worker asks
the API to check the stored pull request before the Job launches and to find
or open it after the push.
"""

from __future__ import annotations

import base64
import copy
import hashlib
import hmac
import json
import posixpath
import re
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlsplit

from kubernetes import client as k8s_client
from kubernetes import config as k8s_config

from .publication_spec import (
    _CA_BUNDLE_ENV,
    _CONFLICT_PREPARE_SCRIPT,
    _CONFLICT_PUBLISH_SCRIPT,
    _HEADER_FORM_ENV,
    _MARKER_LOG_LINE,
    _MAX_JOB_ERROR,
    _ORIGIN_ENV,
    _PUBLICATION_SCRIPT_PREDECESSORS,
    _PUBLISH_SCRIPT,
    HEADER_FORMS,
    MAX_PATCH_BYTES,
    HeaderForm,
    PublicationPayload,
    PublicationResourceError,
    PublicationResourceNames,
    PublicationScriptMismatch,
    PublicationTransport,
    _redact,
    _valid_publication_branch,
    clean_origin,
    marker_adopted_revision,
    publication_resource_names,
    valid_base_branch,
    valid_repository_path,
)

if TYPE_CHECKING:
    from .publication_loop import PublicationJobObservation

_CA_VOLUME = "code-host-trust"
# The per-publication ConfigMap key carrying the CA PEM. The Job lives in the
# publication namespace, so it must not reference the release namespace's
# codeHostTrust ConfigMap; the worker copies the PEM in instead.
_CA_CONFIG_MAP_KEY = "code-host-ca.pem"
# The apiserver's cap on a ConfigMap's data plus decoded binaryData.
_CONFIG_MAP_MAX_BYTES = 1_048_576


def _field(obj: Any, name: str, attr: str | None = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(name)
    return getattr(obj, attr or name, None)


@dataclass(frozen=True)
class PublicationJobSettings:
    namespace: str
    runner_image: str
    image_pull_policy: str
    image_pull_secrets: tuple[str, ...]
    priority_class_name: str
    service_account_name: str
    owner_name: str
    git_user_name: str
    git_user_email: str
    cpu_request: str
    cpu_limit: str
    memory_request: str
    memory_limit: str
    ephemeral_request: str
    ephemeral_limit: str
    owner_uid: str | None = None
    active_deadline_seconds: int = 300
    git_timeout_seconds: int = 60
    # The worker's own mounted copy of the operator's code host CA bundle
    # (codeHostTrust.caBundle.configMapRef). Its PEM is copied into the
    # per-publication ConfigMap and mounted read-only at the path the
    # credential's ``ca_bundle_ref`` names. Empty means none is configured.
    ca_bundle_path: str = ""


@dataclass(frozen=True)
class PublicationResources:
    names: PublicationResourceNames
    config_map: dict[str, Any]
    secret: dict[str, Any]
    job: dict[str, Any]
    owner_uid: str


def _owner_reference(settings: PublicationJobSettings, owner_uid: str) -> list[dict[str, Any]]:
    return [
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "name": settings.owner_name,
            "uid": owner_uid,
            "controller": False,
            "blockOwnerDeletion": False,
        }
    ]


def _check_transport(
    payload: PublicationPayload, settings: PublicationJobSettings
) -> tuple[str, str] | None:
    """Refuse a transport the Job cannot honor; the CA mount directory and file, or None."""

    transport = payload.transport
    if not clean_origin(transport.origin):
        raise PublicationResourceError("publication code host origin is not clean HTTPS")
    if transport.header_form not in HEADER_FORMS:
        raise PublicationResourceError("publication credential header form is unknown")
    if not valid_repository_path(payload.repo_full_name):
        raise PublicationResourceError("publication repository path is invalid")
    parsed_clone = urlsplit(payload.clean_clone_url)
    if (
        parsed_clone.username is not None
        or parsed_clone.password is not None
        or payload.clean_clone_url != f"{transport.origin}/{payload.repo_full_name}.git"
    ):
        raise PublicationResourceError(
            "publication clone URL does not match the requested repository"
        )
    ref = transport.ca_bundle_ref
    if ref is None:
        return None
    directory, filename = posixpath.split(posixpath.normpath(ref))
    if (
        not ref.startswith("/")
        or posixpath.normpath(ref) != ref
        or not filename
        or directory in {"", "/"}
        or directory.startswith(("/publication", "/credentials", "/work", "/tmp"))
    ):
        raise PublicationResourceError("publication CA bundle reference is not a mountable path")
    return directory, filename


def _read_ca_bundle(settings: PublicationJobSettings) -> str:
    """The PEM the worker mounted from codeHostTrust, for the Job's own ConfigMap.

    Errors name the path only; the bundle's content is never logged.
    """

    if not settings.ca_bundle_path:
        raise PublicationResourceError(
            "the credential names a code host CA bundle but the worker has no "
            "codeHostTrust bundle mounted to hand the publication Job"
        )
    try:
        with open(settings.ca_bundle_path, encoding="utf-8") as handle:
            pem = handle.read(_CONFIG_MAP_MAX_BYTES + 1)
    except (OSError, UnicodeDecodeError) as exc:
        raise PublicationResourceError(
            f"the worker's code host CA bundle at {settings.ca_bundle_path} is unreadable"
        ) from exc
    if "-----BEGIN CERTIFICATE-----" not in pem:
        raise PublicationResourceError(
            f"the worker's code host CA bundle at {settings.ca_bundle_path} holds no "
            "PEM certificate"
        )
    return pem


def build_publication_resources(
    payload: PublicationPayload,
    *,
    credential: str,
    settings: PublicationJobSettings,
    prepare_merge: bool = False,
) -> PublicationResources:
    if len(payload.patch) > MAX_PATCH_BYTES:
        raise PublicationResourceError(
            f"publication patch exceeds the {MAX_PATCH_BYTES} raw-byte limit"
        )
    if payload.publication_mode not in (None, "base_conflict_merge"):
        raise PublicationResourceError("publication mode is unknown")
    conflict = payload.publication_mode == "base_conflict_merge"
    script = _CONFLICT_PUBLISH_SCRIPT if conflict else _PUBLISH_SCRIPT
    if prepare_merge:
        if not conflict:
            raise PublicationResourceError("only a conflict merge can be prepared")
        script = _CONFLICT_PREPARE_SCRIPT
    if not payload.patch:
        # A metadata-only revision has nothing to push; the API applies it.
        raise PublicationResourceError("the publication Job only pushes a non-empty patch")
    if not _valid_publication_branch(payload):
        raise PublicationResourceError("publication branch is not a valid stored lineage branch")
    if not valid_base_branch(payload.base_branch):
        raise PublicationResourceError("publication base branch is not a valid short branch name")
    if re.fullmatch(r"[0-9a-f]{40,64}", payload.base_sha) is None:
        raise PublicationResourceError(
            "publication base SHA must be 40-64 lowercase hexadecimal characters"
        )
    if re.fullmatch(r"[0-9a-f]{40,64}", payload.expected_prior_head) is None:
        raise PublicationResourceError(
            "publication expected prior head must be 40-64 lowercase hexadecimal characters"
        )
    if conflict:
        if payload.adoptable_revision_ids:
            raise PublicationResourceError(
                "conflict publication cannot adopt predecessor revisions"
            )
        if (
            payload.expected_remote_head != payload.expected_prior_head
            or payload.base_sha == payload.expected_prior_head
            or payload.lineage_base_sha is None
            or re.fullmatch(r"[0-9a-f]{40,64}", payload.lineage_base_sha) is None
        ):
            raise PublicationResourceError("conflict publication has invalid merge parents or base")
        if any(line.startswith("Curie-Revision:") for line in payload.title.splitlines()):
            raise PublicationResourceError("publication title contains a revision marker")
    elif payload.base_sha != payload.expected_prior_head:
        raise PublicationResourceError("publication base SHA does not match expected prior head")
    if payload.expected_remote_head is not None and (
        re.fullmatch(r"[0-9a-f]{40,64}", payload.expected_remote_head) is None
        or payload.expected_remote_head != payload.expected_prior_head
    ):
        raise PublicationResourceError("publication expected remote head is invalid")
    if payload.revision_number <= 0:
        raise PublicationResourceError("publication revision number must be positive")
    if payload.revision_id in payload.adoptable_revision_ids or len(
        set(payload.adoptable_revision_ids)
    ) != len(payload.adoptable_revision_ids):
        raise PublicationResourceError("publication adoptable revisions are invalid")
    if conflict and not prepare_merge:
        if (
            payload.expected_merge_sha is None
            or re.fullmatch(r"[0-9a-f]{40,64}", payload.expected_merge_sha) is None
            or payload.expected_merge_sha in (payload.expected_prior_head, payload.base_sha)
        ):
            raise PublicationResourceError("the conflict push requires a recorded merge SHA")
    elif payload.expected_merge_sha is not None:
        raise PublicationResourceError("only the conflict push accepts a recorded merge SHA")
    ca_mount = _check_transport(payload, settings)
    ca_pem = _read_ca_bundle(settings) if ca_mount is not None else None
    config_map_bytes = len(payload.patch) + len(script.encode())
    if ca_pem is not None:
        config_map_bytes += len(ca_pem.encode())
    if config_map_bytes > _CONFIG_MAP_MAX_BYTES:
        raise PublicationResourceError(
            "publication patch and code host CA bundle exceed the ConfigMap size limit"
        )
    if not credential.strip():
        raise PublicationResourceError("publication credential is empty")
    if min(settings.active_deadline_seconds, settings.git_timeout_seconds) <= 0:
        raise PublicationResourceError("publication timeouts must be positive")
    names = publication_resource_names(payload.publication_id, prepare_merge=prepare_merge)
    owner_uid = settings.owner_uid or str(
        uuid.uuid5(uuid.NAMESPACE_URL, f"curie:{settings.namespace}:{settings.owner_name}")
    )
    labels = {
        "app.kubernetes.io/managed-by": "curie",
        "curietech.ai/component": "publication",
        "curietech.ai/publication-id": str(payload.publication_id),
    }
    contract = {
        "publication_id": str(payload.publication_id),
        "revision_id": str(payload.revision_id),
        "revision_number": payload.revision_number,
        "repo_full_name": payload.repo_full_name,
        "clean_clone_url": payload.clean_clone_url,
        "origin": payload.transport.origin,
        "header_form": payload.transport.header_form,
        "ca_bundle_ref": payload.transport.ca_bundle_ref,
        # The Job mounts the CA from its own ConfigMap. A Job without a CA keeps
        # exactly the hash input it had before the PEM moved there, so a worker
        # upgrade still adopts the Jobs it left running.
        "ca_bundle_config_map": names.config_map if ca_pem is not None else None,
        "ca_bundle_key": _CA_CONFIG_MAP_KEY if ca_pem is not None else None,
        "base_branch": payload.base_branch,
        "base_sha": payload.base_sha,
        "expected_prior_head": payload.expected_prior_head,
        "expected_remote_head": payload.expected_remote_head,
        "patch_sha256": hashlib.sha256(payload.patch).hexdigest(),
        "branch": payload.branch,
        "title": payload.title,
        "branch_prefix": payload.branch_prefix,
        "service_account_name": settings.service_account_name,
        "active_deadline_seconds": settings.active_deadline_seconds,
        "git_timeout_seconds": settings.git_timeout_seconds,
    }
    if payload.expected_merge_sha is not None:
        contract["expected_merge_sha"] = payload.expected_merge_sha
    if prepare_merge:
        contract["prepare_merge"] = True
    if conflict:
        contract["publication_mode"] = payload.publication_mode
        contract["lineage_base_sha"] = payload.lineage_base_sha
    if ca_pem is not None:
        contract["ca_bundle_sha256"] = hashlib.sha256(ca_pem.encode()).hexdigest()
    adoptable = " ".join(str(revision) for revision in payload.adoptable_revision_ids)
    if adoptable:
        # Absent for an ordinary publication, so its hash input is unchanged
        # and a worker upgrade still adopts the Jobs it left running.
        contract["adoptable_revision_ids"] = adoptable
    annotations = {
        "curietech.ai/publication-contract-sha256": hashlib.sha256(
            json.dumps(contract, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
    }
    metadata: dict[str, Any] = {
        "namespace": settings.namespace,
        "labels": labels,
        "annotations": annotations,
        "ownerReferences": _owner_reference(settings, owner_uid),
    }
    config_map: dict[str, Any] = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {**metadata, "name": names.config_map},
        "immutable": True,
        "binaryData": {
            "changes.patch": base64.b64encode(payload.patch).decode("ascii"),
        },
        "data": {"publish.sh": script},
    }
    if ca_pem is not None:
        config_map["data"][_CA_CONFIG_MAP_KEY] = ca_pem
    secret = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {**metadata, "name": names.secret},
        "immutable": True,
        "type": "Opaque",
        "stringData": {"credential": credential},
    }
    env = [
        {"name": "REPO_FULL_NAME", "value": payload.repo_full_name},
        {"name": "CLEAN_CLONE_URL", "value": payload.clean_clone_url},
        {"name": _ORIGIN_ENV, "value": payload.transport.origin},
        {"name": _HEADER_FORM_ENV, "value": payload.transport.header_form},
        {"name": "BASE_BRANCH", "value": payload.base_branch},
        {"name": "BASE_SHA", "value": payload.base_sha},
        {"name": "BRANCH", "value": payload.branch},
        {"name": "REVISION_ID", "value": str(payload.revision_id)},
        {"name": "REVISION_NUMBER", "value": str(payload.revision_number)},
        {"name": "EXPECTED_PRIOR_HEAD", "value": payload.expected_prior_head},
        {"name": "EXPECTED_REMOTE_HEAD", "value": payload.expected_remote_head or ""},
        {"name": "COMMIT_TITLE", "value": payload.title},
        {"name": "PUBLICATION_BRANCH_PREFIX", "value": payload.branch_prefix or ""},
        {"name": "GIT_USER_NAME", "value": settings.git_user_name},
        {"name": "GIT_USER_EMAIL", "value": settings.git_user_email},
        {"name": "GIT_TIMEOUT_SECONDS", "value": str(settings.git_timeout_seconds)},
    ]
    if payload.expected_merge_sha is not None:
        env.append({"name": "EXPECTED_MERGE_SHA", "value": payload.expected_merge_sha})
    if conflict:
        env.append({"name": "PUBLICATION_MODE", "value": "base_conflict_merge"})
        assert payload.lineage_base_sha is not None
        env.append({"name": "LINEAGE_BASE_SHA", "value": payload.lineage_base_sha})
    if adoptable:
        env.append({"name": "ADOPTABLE_REVISION_IDS", "value": adoptable})
    volume_mounts: list[dict[str, Any]] = [
        {"name": "publication", "mountPath": "/publication", "readOnly": True},
        {"name": "credentials", "mountPath": "/credentials", "readOnly": True},
        {"name": "work", "mountPath": "/work"},
        {"name": "tmp", "mountPath": "/tmp"},
    ]
    volumes: list[dict[str, Any]] = [
        {"name": "publication", "configMap": {"name": names.config_map}},
        {"name": "credentials", "secret": {"secretName": names.secret}},
        {"name": "work", "emptyDir": {"sizeLimit": "2Gi"}},
        {"name": "tmp", "emptyDir": {"sizeLimit": "16Mi"}},
    ]
    if ca_mount is not None:
        # One trust bundle for git and any HTTP client, at the path the
        # credential named (ADR 0197). Unset, nothing here changes.
        ca_directory, ca_file = ca_mount
        ca_path = posixpath.join(ca_directory, ca_file)
        env.extend(
            {"name": name, "value": ca_path}
            for name in (_CA_BUNDLE_ENV, "GIT_SSL_CAINFO", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")
        )
        volume_mounts.append({"name": _CA_VOLUME, "mountPath": ca_directory, "readOnly": True})
        volumes.append(
            {
                "name": _CA_VOLUME,
                "configMap": {
                    "name": names.config_map,
                    "items": [{"key": _CA_CONFIG_MAP_KEY, "path": ca_file}],
                },
            }
        )
    pod_spec: dict[str, Any] = {
        "serviceAccountName": settings.service_account_name,
        "automountServiceAccountToken": False,
        "restartPolicy": "Never",
        "priorityClassName": settings.priority_class_name,
        "securityContext": {
            "runAsNonRoot": True,
            "runAsUser": 1000,
            "runAsGroup": 1000,
            "fsGroup": 1000,
            "fsGroupChangePolicy": "OnRootMismatch",
            "seccompProfile": {"type": "RuntimeDefault"},
        },
        "imagePullSecrets": [{"name": name} for name in settings.image_pull_secrets],
        "containers": [
            {
                "name": "publish",
                "image": settings.runner_image,
                "imagePullPolicy": settings.image_pull_policy,
                "command": ["/bin/bash", "/publication/publish.sh"],
                "env": env,
                "securityContext": {
                    "allowPrivilegeEscalation": False,
                    "capabilities": {"drop": ["ALL"]},
                    "readOnlyRootFilesystem": True,
                },
                "resources": {
                    "requests": {
                        "cpu": settings.cpu_request,
                        "memory": settings.memory_request,
                        "ephemeral-storage": settings.ephemeral_request,
                    },
                    "limits": {
                        "cpu": settings.cpu_limit,
                        "memory": settings.memory_limit,
                        "ephemeral-storage": settings.ephemeral_limit,
                    },
                },
                "volumeMounts": volume_mounts,
            }
        ],
        "volumes": volumes,
    }
    job = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {**metadata, "name": names.job},
        "spec": {
            "backoffLimit": 0,
            "activeDeadlineSeconds": settings.active_deadline_seconds,
            "ttlSecondsAfterFinished": 3600,
            "template": {
                "metadata": {"labels": dict(labels)},
                "spec": pod_spec,
            },
        },
    }
    return PublicationResources(
        names=names,
        config_map=config_map,
        secret=secret,
        job=job,
        owner_uid=owner_uid,
    )


def _as_serialized_mapping(obj: Any) -> dict[str, Any]:
    if isinstance(obj, dict):
        return copy.deepcopy(obj)
    serialized = k8s_client.ApiClient().sanitize_for_serialization(obj)  # type: ignore[no-untyped-call]
    if not isinstance(serialized, dict):
        raise PublicationResourceError("Kubernetes returned a non-object publication resource")
    return serialized


def _expected_projection(observed: Any, expected: Any) -> Any:
    """Project API-defaulted state onto the immutable submitted contract.

    The apiserver omits empty strings, lists and maps (omitempty), so an
    absent observed field matches an exactly-empty expected one. Absent and
    empty are identical to the kubelet; ``0``/``False`` never qualify.
    """

    if observed is None and (
        (type(expected) is str and expected == "")
        or (type(expected) is list and len(expected) == 0)
        or (type(expected) is dict and len(expected) == 0)
    ):
        return expected

    if isinstance(expected, dict):
        if not isinstance(observed, dict):
            return observed
        return {
            key: _expected_projection(observed.get(key), value) for key, value in expected.items()
        }
    if isinstance(expected, list):
        if not isinstance(observed, list) or len(observed) != len(expected):
            return observed
        return [
            _expected_projection(observed_value, expected_value)
            for observed_value, expected_value in zip(observed, expected, strict=True)
        ]
    return observed


def _image_repository(image: str) -> str:
    repository = image.split("@", 1)[0]
    if repository.rfind(":") > repository.rfind("/"):
        repository = repository.rsplit(":", 1)[0]
    return repository


def validate_adopted_resource(
    kind: str,
    expected: dict[str, Any],
    observed: Any,
    *,
    compare_secret_value: bool = True,
) -> None:
    """Fail closed unless an exact-name object carries our immutable contract.

    Kubernetes defaults fields after creation, so Jobs compare the submitted
    spec projection plus explicit pod escape hatches. Secret credential bytes
    are compared without logging while a matching Job exists. If its Job no
    longer exists, ``apply`` uses only an exact-name metadata/key-shape GET
    (never a list), then UID-replaces the immutable Secret with the freshly
    redeemed credential before creating another Job.
    """

    actual = _as_serialized_mapping(observed)
    expected_metadata = expected["metadata"]
    metadata_contract = {
        key: expected_metadata[key]
        for key in ("name", "namespace", "labels", "annotations", "ownerReferences")
    }
    if _expected_projection(actual.get("metadata"), metadata_contract) != metadata_contract:
        raise PublicationResourceError(
            f"refusing to adopt {kind} {expected_metadata['name']!r}: metadata contract mismatch"
        )

    if kind == "ConfigMap":
        contract = {
            "immutable": expected["immutable"],
            "binaryData": expected["binaryData"],
            "data": expected["data"],
        }
        if _expected_projection(actual, contract) != contract:
            expected_data = contract["data"]
            actual_data = actual.get("data")
            expected_script = expected_data.get("publish.sh")
            observed_script = (
                actual_data.get("publish.sh") if isinstance(actual_data, dict) else None
            )
            predecessors = (
                _PUBLICATION_SCRIPT_PREDECESSORS.get(
                    hashlib.sha256(expected_script.encode()).hexdigest(), frozenset()
                )
                if isinstance(expected_script, str)
                else frozenset()
            )
            script_only = (
                actual.get("immutable") is expected["immutable"]
                and _expected_projection(actual.get("binaryData"), contract["binaryData"])
                == contract["binaryData"]
                and isinstance(actual_data, dict)
                and set(actual_data) == set(expected_data)
                and isinstance(observed_script, str)
                and hashlib.sha256(observed_script.encode()).hexdigest() in predecessors
                and all(
                    key == "publish.sh" or actual_data.get(key) == value
                    for key, value in expected_data.items()
                )
            )
            if script_only:
                raise PublicationScriptMismatch(
                    f"refusing to adopt ConfigMap {expected_metadata['name']!r}: payload mismatch"
                )
            raise PublicationResourceError(
                f"refusing to adopt ConfigMap {expected_metadata['name']!r}: payload mismatch"
            )
        return

    if kind == "Secret":
        actual_keys = set((actual.get("data") or actual.get("stringData") or {}).keys())
        if (
            actual.get("immutable") is not True
            or actual.get("type") != expected["type"]
            or actual_keys != {"credential"}
        ):
            raise PublicationResourceError(
                f"refusing to adopt Secret {expected_metadata['name']!r}: immutable shape mismatch"
            )
        if compare_secret_value:
            encoded = (actual.get("data") or {}).get("credential")
            if not isinstance(encoded, str) or not encoded:
                raise PublicationResourceError(
                    f"refusing to adopt Secret {expected_metadata['name']!r}: credential mismatch"
                )
            try:
                actual_credential = base64.b64decode(encoded, validate=True).decode()
            except (TypeError, ValueError, UnicodeError) as exc:
                raise PublicationResourceError(
                    f"refusing to adopt Secret {expected_metadata['name']!r}: credential mismatch"
                ) from exc
            expected_credential = str(expected["stringData"]["credential"])
            if not hmac.compare_digest(actual_credential, expected_credential):
                raise PublicationResourceError(
                    f"refusing to adopt Secret {expected_metadata['name']!r}: credential mismatch"
                )
        return

    if kind != "Job":
        raise PublicationResourceError(f"unknown publication resource kind {kind!r}")
    pod_spec = ((actual.get("spec") or {}).get("template") or {}).get("spec") or {}
    expected_containers = expected["spec"]["template"]["spec"]["containers"]
    for container in pod_spec.get("containers") or []:
        if container.get("name") != "publish":
            continue
        expected_image = next(
            item["image"] for item in expected_containers if item["name"] == "publish"
        )
        image = container.get("image")
        if isinstance(image, str) and _image_repository(image) == _image_repository(expected_image):
            container["image"] = expected_image
    if _expected_projection(actual.get("spec"), expected["spec"]) != expected["spec"]:
        raise PublicationResourceError(
            f"refusing to adopt Job {expected_metadata['name']!r}: spec mismatch"
        )
    for container in pod_spec.get("containers") or []:
        # The expected-shape projection ignores keys the expected side never
        # set, so an omitted literal env "value" tolerates any actual key on
        # that item -- including a planted valueFrom that redirects the
        # container to read an attacker-chosen Secret/ConfigMap value. Refuse
        # any env entry outside name/value, and any envFrom, explicitly.
        for env_item in container.get("env") or []:
            if set(env_item) - {"name", "value"}:
                raise PublicationResourceError(
                    f"refusing to adopt Job {expected_metadata['name']!r}: spec mismatch"
                )
        if container.get("envFrom"):
            raise PublicationResourceError(
                f"refusing to adopt Job {expected_metadata['name']!r}: spec mismatch"
            )
    forbidden = {
        "hostNetwork": pod_spec.get("hostNetwork"),
        "hostPID": pod_spec.get("hostPID"),
        "hostIPC": pod_spec.get("hostIPC"),
        "shareProcessNamespace": pod_spec.get("shareProcessNamespace"),
        "initContainers": pod_spec.get("initContainers"),
        "ephemeralContainers": pod_spec.get("ephemeralContainers"),
    }
    if any(value not in (None, False, []) for value in forbidden.values()):
        raise PublicationResourceError(
            f"refusing to adopt Job {expected_metadata['name']!r}: pod security mismatch"
        )


def job_transport(job: Any) -> PublicationTransport | None:
    """The transport facts an existing Job was built with, from its env.

    Adoption rebuilds the expected resources from these and validates the
    whole Job against them, so a Job whose facts were altered fails the same
    contract check as any other mismatch. None when the Job names none.
    """

    serialized = _as_serialized_mapping(job)
    pod_spec = (((serialized.get("spec") or {}).get("template") or {}).get("spec")) or {}
    containers = pod_spec.get("containers") or []
    if len(containers) != 1:
        return None
    env = {
        item.get("name"): item.get("value")
        for item in containers[0].get("env") or []
        if isinstance(item, dict)
    }
    origin, header_form = env.get(_ORIGIN_ENV), env.get(_HEADER_FORM_ENV)
    ca_bundle_ref = env.get(_CA_BUNDLE_ENV)
    if not isinstance(origin, str) or header_form not in HEADER_FORMS:
        return None
    return PublicationTransport(
        origin=origin,
        header_form=cast(HeaderForm, header_form),
        ca_bundle_ref=ca_bundle_ref if isinstance(ca_bundle_ref, str) else None,
    )


class KubernetesPublicationCluster:
    """Create-or-adopt the deterministic resource set on a real apiserver."""

    def __init__(self, namespace: str, *, kubeconfig: str | None = None) -> None:
        try:
            k8s_config.load_incluster_config()  # type: ignore[no-untyped-call]
        except k8s_config.ConfigException:
            k8s_config.load_kube_config(config_file=kubeconfig)  # type: ignore[no-untyped-call]
        self.namespace = namespace
        self._core = k8s_client.CoreV1Api()
        self._batch = k8s_client.BatchV1Api()

    def owner_uid(self, owner_name: str) -> str:
        owner = self._core.read_namespaced_config_map(owner_name, self.namespace)
        if isinstance(owner, dict):
            uid = (owner.get("metadata") or {}).get("uid")
        else:
            uid = getattr(getattr(owner, "metadata", None), "uid", None)
        if not uid:
            raise PublicationResourceError(f"publication owner ConfigMap {owner_name!r} has no UID")
        return str(uid)

    @staticmethod
    def _is_not_found(exc: k8s_client.ApiException) -> bool:
        return bool(exc.status == 404)

    def _read_existing(self, kind: str, obj: dict[str, Any]) -> Any | None:
        name = str(obj["metadata"]["name"])
        api = self._batch if kind == "Job" else self._core
        suffix = {"ConfigMap": "config_map", "Secret": "secret", "Job": "job"}[kind]
        try:
            return getattr(api, f"read_namespaced_{suffix}")(name, self.namespace)
        except k8s_client.ApiException as exc:
            if not self._is_not_found(exc):
                raise
            return None

    def _create(self, kind: str, obj: dict[str, Any]) -> None:
        api = self._batch if kind == "Job" else self._core
        suffix = {"ConfigMap": "config_map", "Secret": "secret", "Job": "job"}[kind]
        getattr(api, f"create_namespaced_{suffix}")(self.namespace, body=obj)

    def apply(self, resources: PublicationResources) -> None:
        # Replace the builder's deterministic test UID with the live owner UID
        # before anything reaches the apiserver. The owner object is Helm-owned,
        # so uninstall garbage-collects a worker crash's leftovers.
        owner_name = resources.config_map["metadata"]["ownerReferences"][0]["name"]
        live_uid = self.owner_uid(str(owner_name))
        objects = [
            copy.deepcopy(resources.config_map),
            copy.deepcopy(resources.secret),
            copy.deepcopy(resources.job),
        ]
        for obj in objects:
            obj["metadata"]["ownerReferences"][0]["uid"] = live_uid
        existing = {str(obj["kind"]): self._read_existing(str(obj["kind"]), obj) for obj in objects}
        # Validate every collision before making any mutation. This prevents a
        # matching label on a hostile or stale object from authorizing partial
        # adoption. Reads are exact-name GETs; publication RBAC needs no Secret
        # list permission.
        config_map_needs_replace = False
        for obj in objects:
            kind = str(obj["kind"])
            if existing[kind] is not None:
                try:
                    validate_adopted_resource(
                        kind,
                        obj,
                        existing[kind],
                        # A stale immutable Secret is replaced by UID below when
                        # no Job exists, so reading/comparing credential bytes is
                        # unnecessary in that recovery shape.
                        compare_secret_value=not (kind == "Secret" and existing["Job"] is None),
                    )
                except PublicationScriptMismatch:
                    if kind != "ConfigMap" or existing["Job"] is not None:
                        raise
                    config_map_needs_replace = True

        config_map, secret, job = objects
        if config_map_needs_replace:
            serialized_config_map = _as_serialized_mapping(existing["ConfigMap"])
            config_map_uid = (serialized_config_map.get("metadata") or {}).get("uid")
            if not config_map_uid:
                raise PublicationResourceError(
                    f"refusing to replace ConfigMap {resources.names.config_map!r} "
                    "without a stable UID"
                )
            self._core.delete_namespaced_config_map(
                resources.names.config_map,
                self.namespace,
                body=cast(
                    k8s_client.V1DeleteOptions,
                    {"preconditions": {"uid": config_map_uid}},
                ),
            )
            existing["ConfigMap"] = None
        if existing["ConfigMap"] is None:
            self._create("ConfigMap", config_map)

        if existing["Secret"] is not None and existing["Job"] is None:
            # A finished Job may be removed by its TTL while its immutable
            # credential Secret survives a worker crash. Replace by UID before
            # starting another Job; never silently reuse unknown credential
            # bytes with a newly redeemed installation token.
            serialized_secret = _as_serialized_mapping(existing["Secret"])
            secret_uid = (serialized_secret.get("metadata") or {}).get("uid")
            if not secret_uid:
                raise PublicationResourceError(
                    f"refusing to replace Secret {resources.names.secret!r} without a stable UID"
                )
            self._core.delete_namespaced_secret(
                resources.names.secret,
                self.namespace,
                body=cast(
                    k8s_client.V1DeleteOptions,
                    {"preconditions": {"uid": secret_uid}},
                ),
            )
            existing["Secret"] = None
        if existing["Secret"] is None:
            self._create("Secret", secret)
        if existing["Job"] is None:
            self._create("Job", job)

    def validate_existing(self, resources: PublicationResources) -> None:
        """Validate an in-flight deterministic resource set without mutation."""

        owner_name = resources.config_map["metadata"]["ownerReferences"][0]["name"]
        live_uid = self.owner_uid(str(owner_name))
        objects = [
            copy.deepcopy(resources.config_map),
            copy.deepcopy(resources.secret),
            copy.deepcopy(resources.job),
        ]
        for obj in objects:
            obj["metadata"]["ownerReferences"][0]["uid"] = live_uid
        for obj in objects:
            kind = str(obj["kind"])
            observed = self._read_existing(kind, obj)
            if observed is None:
                raise PublicationResourceError(
                    f"in-flight publication is missing deterministic {kind}"
                )
            validate_adopted_resource(
                kind,
                obj,
                observed,
                compare_secret_value=kind != "Secret",
            )

    def validate_existing_prepare(self, resources: PublicationResources) -> None:
        """Validate an existing prepare Job across an immutable publish.sh upgrade.

        Everything stays exact: owner and metadata contract, patch bytes,
        ConfigMap keys other than publish.sh, Secret shape and the whole Job
        spec. Only a ConfigMap carrying an older Curie publish.sh is allowed;
        an existing prepare Job already references that immutable ConfigMap,
        and the later push Job reconstructs the commit and checks the stored
        merge SHA before pushing.
        """

        owner_name = resources.config_map["metadata"]["ownerReferences"][0]["name"]
        live_uid = self.owner_uid(str(owner_name))
        objects = [
            copy.deepcopy(resources.config_map),
            copy.deepcopy(resources.secret),
            copy.deepcopy(resources.job),
        ]
        for obj in objects:
            obj["metadata"]["ownerReferences"][0]["uid"] = live_uid
        for obj in objects:
            kind = str(obj["kind"])
            observed = self._read_existing(kind, obj)
            if observed is None:
                raise PublicationResourceError(
                    f"in-flight publication is missing deterministic {kind}"
                )
            try:
                validate_adopted_resource(
                    kind,
                    obj,
                    observed,
                    compare_secret_value=kind != "Secret",
                )
            except PublicationScriptMismatch:
                if kind != "ConfigMap":
                    raise

    def observe(self, job_name: str) -> PublicationJobObservation:
        # Local import avoids a module import cycle: publication_loop owns the
        # neutral observation DTO while this module owns Kubernetes shapes.
        from .publication_loop import PublicationJobObservation

        try:
            job = self._batch.read_namespaced_job(job_name, self.namespace)
        except k8s_client.ApiException as exc:
            if self._is_not_found(exc):
                return PublicationJobObservation(
                    phase="pending",
                    commit_sha=None,
                    logs="",
                    error=None,
                    exists=False,
                )
            raise
        metadata = job.get("metadata") if isinstance(job, dict) else getattr(job, "metadata", None)
        job_uid = (
            metadata.get("uid") if isinstance(metadata, dict) else getattr(metadata, "uid", None)
        )
        if not job_uid:
            raise PublicationResourceError(f"publication Job {job_name!r} has no stable UID")
        status = job.get("status") if isinstance(job, dict) else getattr(job, "status", None)

        def status_value(name: str, default: Any = None) -> Any:
            if isinstance(status, dict):
                return status.get(name, default)
            return getattr(status, name, default)

        phase = "running"
        error: str | None = None
        if status_value("succeeded", 0):
            phase = "succeeded"
        elif status_value("failed", 0):
            phase = "failed"
            conditions = status_value("conditions", []) or []
            seen_condition_texts: set[str] = set()
            condition_text_parts = []
            for condition in conditions:
                if _field(condition, "status") != "True":
                    continue
                text = ": ".join(
                    part
                    for part in (
                        str(_field(condition, "reason") or ""),
                        str(_field(condition, "message") or ""),
                    )
                    if part
                )
                if text and text not in seen_condition_texts:
                    seen_condition_texts.add(text)
                    condition_text_parts.append(text)
            condition_text = "; ".join(condition_text_parts)

        logs = ""
        selected: Any = None
        logs_read = False
        try:
            pods = self._core.list_namespaced_pod(
                self.namespace, label_selector=f"job-name={job_name}"
            )
            items = (
                pods.get("items") if isinstance(pods, dict) else getattr(pods, "items", None)
            ) or []
            owned = []
            for pod in items:
                pod_metadata = (
                    pod.get("metadata") if isinstance(pod, dict) else getattr(pod, "metadata", None)
                )
                references = (
                    pod_metadata.get("ownerReferences", [])
                    if isinstance(pod_metadata, dict)
                    else getattr(pod_metadata, "owner_references", None) or []
                )
                if any(
                    (reference.get("kind") == "Job" and str(reference.get("uid")) == str(job_uid))
                    if isinstance(reference, dict)
                    else (
                        getattr(reference, "kind", None) == "Job"
                        and str(getattr(reference, "uid", None)) == str(job_uid)
                    )
                    for reference in references
                ):
                    owned.append(pod)
            if owned:
                owned.sort(
                    key=lambda pod: str(
                        (pod.get("metadata") or {}).get("name")
                        if isinstance(pod, dict)
                        else getattr(getattr(pod, "metadata", None), "name", "")
                    )
                )
                selected = owned[0]
                selected_metadata = (
                    selected.get("metadata")
                    if isinstance(selected, dict)
                    else getattr(selected, "metadata", None)
                )
                pod_name = str(
                    selected_metadata.get("name")
                    if isinstance(selected_metadata, dict)
                    else getattr(selected_metadata, "name", "")
                )
                if not pod_name:
                    raise PublicationResourceError(
                        f"publication Job {job_name!r} owns a pod without a name"
                    )
                raw_log = self._core.read_namespaced_pod_log(
                    pod_name,
                    self.namespace,
                    tail_lines=200,
                    limit_bytes=65_536,
                    _preload_content=False,
                )
                data = getattr(raw_log, "data", raw_log)
                logs = (
                    data.decode("utf-8", errors="replace") if isinstance(data, bytes) else str(data)
                )
                logs = _redact(logs)
                logs_read = True
        except k8s_client.ApiException as exc:
            if exc.status not in (400, 404):
                raise
        if phase == "failed":
            parts = [condition_text] if condition_text else []
            statuses = _field(_field(selected, "status"), "containerStatuses", "container_statuses")
            for container in statuses or []:
                terminated = _field(_field(container, "state"), "terminated")
                if terminated is None:
                    continue
                exit_code = _field(terminated, "exitCode", "exit_code")
                reason = _field(terminated, "reason")
                parts.append(
                    "container exited"
                    + (f" ({reason})" if reason else "")
                    + (f" with exit code {exit_code}" if exit_code is not None else "")
                )
            if logs_read:
                # Keep the tail: git and shell failures print their cause last.
                meaningful = [
                    line.strip()
                    for line in logs.splitlines()
                    if line.strip() and not _MARKER_LOG_LINE.match(line.strip())
                ]
                if meaningful:
                    parts.append("; ".join(meaningful[-5:]))
            else:
                parts.append("pod logs were unavailable")
            error = _redact("; ".join(parts) or "publication Job failed")
            if len(error) > _MAX_JOB_ERROR:
                # Truncate after redaction; keep the head (reason) and the log tail.
                head = _MAX_JOB_ERROR // 3
                tail = _MAX_JOB_ERROR - head - len(" ... ")
                error = error[:head] + " ... " + error[-tail:]
        commit_match = re.search(r"^CURIE_COMMIT_SHA=([0-9a-f]{40,64})$", logs, re.MULTILINE)
        return PublicationJobObservation(
            phase=phase,
            commit_sha=commit_match.group(1) if commit_match else None,
            adopted_revision_id=marker_adopted_revision(logs),
            logs=logs,
            error=error,
            transport=job_transport(job),
            job_uid=str(job_uid),
        )

    def rejected_job_quiescent(self, job_name: str, job_uid: str) -> bool:
        def terminal(job: Any) -> bool:
            return _field(_field(job, "metadata"), "uid") == job_uid and any(
                _field(condition, "type") in {"Complete", "Failed"}
                and _field(condition, "status") in ("True", True)
                for condition in _field(_field(job, "status"), "conditions") or []
            )

        if not job_uid:
            return False
        try:
            if not terminal(self._batch.read_namespaced_job(job_name, self.namespace)):
                return False
            inventory = self._core.list_namespaced_pod(self.namespace)
            metadata = _field(inventory, "metadata")
            if _field(metadata, "continue", "_continue") or _field(
                metadata, "remainingItemCount", "remaining_item_count"
            ) not in (None, 0):
                return False
            pods = _field(inventory, "items")
            if not isinstance(pods, list):
                return False
            for pod in pods:
                pod_metadata = _field(pod, "metadata")
                if pod_metadata is None:
                    return False
                references = _field(pod_metadata, "ownerReferences", "owner_references") or []
                owned = False
                for reference in references:
                    if _field(reference, "kind") != "Job":
                        continue
                    uid = _field(reference, "uid")
                    if _field(reference, "name") == job_name and uid != job_uid:
                        return False
                    owned |= uid == job_uid
                if not owned:
                    continue
                status, spec = _field(pod, "status"), _field(pod, "spec")
                if _field(status, "phase") not in {"Succeeded", "Failed"} or spec is None:
                    return False
                for declared_key, status_key, status_attr in (
                    ("containers", "containerStatuses", "container_statuses"),
                    ("initContainers", "initContainerStatuses", "init_container_statuses"),
                    (
                        "ephemeralContainers",
                        "ephemeralContainerStatuses",
                        "ephemeral_container_statuses",
                    ),
                ):
                    declared_attr = {
                        "initContainers": "init_containers",
                        "ephemeralContainers": "ephemeral_containers",
                    }.get(declared_key, declared_key)
                    declared = _field(spec, declared_key, declared_attr) or []
                    statuses = _field(status, status_key, status_attr) or []
                    if declared_key == "containers" and not declared:
                        return False
                    names = [_field(container, "name") for container in declared]
                    observed_names = [_field(container, "name") for container in statuses]
                    if (
                        any(not isinstance(name, str) or not name for name in names)
                        or len(set(names)) != len(names)
                        or len(statuses) != len(names)
                        or set(observed_names) != set(names)
                    ):
                        return False
                    for container in statuses:
                        state = _field(container, "state")
                        terminated = _field(state, "terminated")
                        exit_code = _field(terminated, "exitCode", "exit_code")
                        if (
                            terminated is None
                            or type(exit_code) is not int
                            or _field(state, "running") is not None
                            or _field(state, "waiting") is not None
                        ):
                            return False
            return terminal(self._batch.read_namespaced_job(job_name, self.namespace))
        except Exception:  # noqa: BLE001 - incomplete control-plane proof is never authority
            return False

    def cleanup_credentials(self, names: PublicationResourceNames) -> None:
        try:
            self._core.delete_namespaced_secret(names.secret, self.namespace)
        except k8s_client.ApiException as exc:
            if not self._is_not_found(exc):
                raise

    def cleanup_terminal(self, names: PublicationResourceNames) -> None:
        operations: tuple[tuple[Any, str, dict[str, Any]], ...] = (
            (self._batch.delete_namespaced_job, names.job, {"propagation_policy": "Background"}),
            (self._core.delete_namespaced_config_map, names.config_map, {}),
        )
        for delete, name, kwargs in operations:
            try:
                delete(name, self.namespace, **kwargs)
            except k8s_client.ApiException as exc:
                if not self._is_not_found(exc):
                    raise
