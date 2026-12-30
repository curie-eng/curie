"""Shared setup for disposable kind chart installs."""

from __future__ import annotations

import os
import re
import subprocess
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

# kind nodes use their own containerd registry configuration.
DOCKER_HUB_MIRROR_PATCH = (
    '[plugins."io.containerd.grpc.v1.cri".registry.mirrors."docker.io"]\n'
    '  endpoint = ["https://mirror.gcr.io", "https://registry-1.docker.io"]\n'
)
# A caller that already built the API image from this exact tree, such as the
# CI job that loads the ci-images candidate, names it here. A source-built
# fixture then installs that image instead of rebuilding apps/api/Dockerfile,
# whose unmirrored PyPI fetch is network the caller already paid for. The
# image belongs to the caller, so the fixture never removes it.
SUPPLIED_API_IMAGE_ENV = "CURIE_E2E_CANDIDATE_API_IMAGE"
# CI builds the candidate CLI and images once per workflow run. Fixtures reuse
# them when supplied and fall back to a local build when unset.
CANDIDATE_CLI_ENV = "CURIE_C4_CANDIDATE_CLI"
CANDIDATE_IMAGES_ENV = "CURIE_C4_CANDIDATE_IMAGES"


def supplied_candidate_cli() -> Path | None:
    """The caller's prebuilt candidate CLI binary, or None to build from source."""
    raw = os.environ.get(CANDIDATE_CLI_ENV, "").strip()
    if not raw:
        return None
    path = Path(raw)
    if not path.is_file() or not os.access(path, os.X_OK):
        raise RuntimeError(f"{CANDIDATE_CLI_ENV} does not name an executable file: {raw}")
    return path


def supplied_api_image() -> str | None:
    """The caller's prebuilt candidate API image, or None to build from source."""
    direct = os.environ.get(SUPPLIED_API_IMAGE_ENV, "").strip()
    if direct:
        return direct
    template = os.environ.get(CANDIDATE_IMAGES_ENV, "").strip()
    if not template:
        return None
    if "{component}" not in template:
        raise RuntimeError(
            f"{CANDIDATE_IMAGES_ENV} must include the '{{component}}' placeholder: {template}"
        )
    return template.format(component="api")


_DIAGNOSTIC_URL = re.compile(
    r"""[A-Za-z][A-Za-z0-9+.-]*://"""
    r"""(?:(mirror\.gcr\.io|registry-1\.docker\.io)(?=[/?#\s"'<>]|$))?[^\s"'<>]*"""
)


@contextmanager
def diagnose_helm_install(
    kubectl: Callable[..., subprocess.CompletedProcess[str]],
    namespace: str,
    fullname: str,
    redact: Callable[[str], str],
) -> Iterator[None]:
    """Attach scoped diagnostics to the install error before fixture teardown."""
    try:
        yield
    except Exception as error:
        snapshots = (
            ("Postgres pod", ("get", "pod", f"{fullname}-postgres-0", "--ignore-not-found")),
            ("Namespace warnings", ("get", "events", "--field-selector=type=Warning")),
            (
                "Schema migration logs",
                (
                    "logs",
                    "-l",
                    f"batch.kubernetes.io/job-name={fullname}-schema-migrate",
                    "--prefix=true",
                    "--tail=20",
                    "--pod-running-timeout=3s",
                ),
            ),
        )
        details = []
        for label, args in snapshots:
            try:
                result = kubectl("-n", namespace, *args, timeout=8, check=False)
            except (OSError, RuntimeError, subprocess.SubprocessError):
                details.append(f"{label}: unable to collect")
                continue
            output = redact(result.stdout + result.stderr)
            output = _DIAGNOSTIC_URL.sub(
                lambda url: f"{url[1]}/<redacted>" if url[1] else "<redacted-url>", output
            )
            details.append(f"{label} (exit {result.returncode}):\n{output.strip()[-6000:]}")
        error.add_note("Helm install diagnostics:\n" + "\n".join(details))
        raise
