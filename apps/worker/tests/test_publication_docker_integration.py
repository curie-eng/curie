"""Offline real-Docker integration tests for DockerPublicationCluster (ADR 0314).

Exercises the real Docker daemon and a real ``curie-runner``-compatible
container pushing a real git patch over HTTPS (with a self-signed CA bundle
seeded via ``ca_bundle_ref`` / ``ca_bundle_path``) to an in-process local
``git http-backend`` server bound to loopback (``127.0.0.1``).

No external network, GitHub account, or LLM API key is required. When Docker is
unavailable locally the tests skip cleanly; in CI unavailable prerequisites fail
closed per repo test policy.

Tests in this module:

1. ``test_docker_publication_pushes_patch_over_https_and_cleans_up`` —
   Runs a full real-container publication (``apply`` -> ``validate_existing`` ->
   ``observe`` -> ``cleanup_credentials`` -> ``cleanup_terminal``) against a
   local TLS git smart-HTTP server requiring Basic auth, verifying the pushed
   commit SHA, parent SHA, applied patch, ``Curie-Revision`` trailer, TLS CA
   trust, auth header delivery, zero secret leakage, immediate credential wipe,
   and zero leftover containers or volumes.

2. ``test_docker_publication_rejects_stale_remote_head_conflict`` —
   Pre-populates the remote publication branch at a diverging commit while
   passing a stale ``expected_remote_head`` lease, verifying the container fails
   cleanly without overwriting the remote branch, leaks no secrets, and tears
   down all Docker resources cleanly.

3. ``test_docker_publication_recovers_from_a_worker_killed_before_start`` —
   Kills the worker after it seeded a volume, and after it created the
   container, and verifies that the next worker still pushes the patch.

4. ``test_docker_publication_adopts_a_container_started_by_a_slow_worker`` —
   Starts the container right before the next worker removes it, and verifies
   that Docker refuses the removal and that the one container pushes.
"""

from __future__ import annotations

import base64
import fcntl
import os
import shutil
import ssl
import subprocess
import sys
import tempfile
import threading
import uuid
from collections.abc import Iterator, Sequence
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, NoReturn
from urllib.parse import urlsplit

import pytest
from curie_worker.publication_docker import (
    DockerPublicationCluster,
    DockerPublicationSettings,
    _default_docker,
)
from curie_worker.publication_spec import (
    PublicationPayload,
    PublicationTransport,
)

REPO = "acme-corp/acme-bot"
CA_BUNDLE_REF = "/etc/curie/code-host-trust/ca.crt"
TEST_SECRET_TOKEN = "EXAMPLE-pub-secret-sentinel-9f4c2a"
TEST_BASIC_CRED = "Basic " + base64.b64encode(
    f"x-access-token:{TEST_SECRET_TOKEN}".encode()
).decode("ascii")
FALLBACK_IMAGE_TAG = "curie-publication-test-runner:local"


def _unavailable(reason: str) -> NoReturn:
    """Skip locally when prerequisites are absent; fail closed in CI."""
    if "CI" in os.environ:
        pytest.fail(reason)
    pytest.skip(reason)


def _require_docker() -> None:
    if shutil.which("docker") is None:
        _unavailable("the docker CLI is not installed")
    probe = subprocess.run(
        ["docker", "version", "--format", "{{.Server.Version}}"],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    if probe.returncode != 0:
        _unavailable(f"the docker engine is unreachable: {probe.stderr.strip()[-300:]}")


def _docker_host_target() -> tuple[str, str, str | None]:
    """Return ``(bind_addr, advertised_host, docker_network)`` reachable from containers."""
    info = subprocess.run(
        ["docker", "info", "--format", "{{.OperatingSystem}}"],
        capture_output=True,
        text=True,
        check=False,
        timeout=15,
    )
    os_name = info.stdout.strip().lower()
    if "docker desktop" in os_name or sys.platform != "linux":
        return ("0.0.0.0", "host.docker.internal", None)
    return ("127.0.0.1", "127.0.0.1", "host")


def _image_exists(image: str) -> bool:
    proc = subprocess.run(
        ["docker", "image", "inspect", image],
        capture_output=True,
        check=False,
        timeout=15,
    )
    return proc.returncode == 0


def _ensure_runner_image() -> str:
    """Pick an existing local curie-runner image or build a minimal Debian git+python image."""
    candidates = [
        os.environ.get("CURIE_PUBLICATION_TEST_RUNNER_IMAGE", "").strip(),
        os.environ.get("CURIE_RUNNER_IMAGE", "").strip(),
        "ghcr.io/curie-eng/curie-runner:dev",
        "curie-runner:latest",
        "ghcr.io/curie-eng/curie-runner:latest",
        FALLBACK_IMAGE_TAG,
    ]
    for candidate in candidates:
        if candidate and _image_exists(candidate):
            return candidate

    lock_path = Path(tempfile.gettempdir()) / "curie-publication-test-runner.lock"
    with lock_path.open("w", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        try:
            if _image_exists(FALLBACK_IMAGE_TAG):
                return FALLBACK_IMAGE_TAG
            dockerfile = (
                "FROM python:3.13-slim\n"
                "RUN apt-get update && apt-get install -y --no-install-recommends "
                "git ca-certificates "
                "&& rm -rf /var/lib/apt/lists/* "
                "&& useradd -u 1000 -m runner\n"
                "USER 1000:1000\n"
            )
            build = subprocess.run(
                ["docker", "build", "-q", "-t", FALLBACK_IMAGE_TAG, "-"],
                input=dockerfile.encode("utf-8"),
                capture_output=True,
                check=False,
                timeout=180,
            )
            if build.returncode != 0:
                _unavailable(
                    "failed to build fallback publication test runner image: "
                    f"{build.stderr.decode('utf-8', errors='replace').strip()[-300:]}"
                )
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    return FALLBACK_IMAGE_TAG


class _LocalHttpsGitServer:
    """Disposable local HTTPS git smart-HTTP server with Basic auth and self-signed CA."""

    def __init__(
        self,
        root: Path,
        expected_auth: str,
        *,
        bind_addr: str = "127.0.0.1",
        advertised_host: str = "127.0.0.1",
    ) -> None:
        self.root = root.resolve()
        self.expected_auth = expected_auth
        self.bind_addr = bind_addr
        self.advertised_host = advertised_host
        self.ca_file = self.root / "ca.pem"
        self.git_root = self.root / "repos"
        self.repo_dir = self.git_root / f"{REPO}.git"
        self.received_auth_headers: list[str] = []
        self.base_sha: str = ""
        self.port: int = 0
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def origin(self) -> str:
        return f"https://{self.advertised_host}:{self.port}"

    @property
    def clone_url(self) -> str:
        return f"{self.origin}/{REPO}.git"

    def _run(
        self, *args: str, input_bytes: bytes | None = None, env: dict[str, str] | None = None
    ) -> bytes:
        proc = subprocess.run(
            args,
            input=input_bytes,
            capture_output=True,
            check=True,
            timeout=30,
            env=env,
        )
        return proc.stdout

    def start(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        # Generate self-signed CA and server cert valid for IP:127.0.0.1.
        self._run(
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "2",
            "-subj",
            "/CN=Curie Local Test CA",
            "-keyout",
            str(self.root / "ca.key"),
            "-out",
            str(self.ca_file),
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        )
        self._run(
            "openssl",
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=127.0.0.1",
            "-keyout",
            str(self.root / "server.key"),
            "-out",
            str(self.root / "server.csr"),
        )
        ext = self.root / "server.ext"
        ext.write_text(
            "subjectAltName=IP:127.0.0.1,DNS:localhost,DNS:host.docker.internal\n"
            "basicConstraints=critical,CA:FALSE\n"
            "keyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\n",
            encoding="utf-8",
        )
        self._run(
            "openssl",
            "x509",
            "-req",
            "-in",
            str(self.root / "server.csr"),
            "-CA",
            str(self.ca_file),
            "-CAkey",
            str(self.root / "ca.key"),
            "-CAcreateserial",
            "-days",
            "2",
            "-out",
            str(self.root / "server.pem"),
            "-extfile",
            str(ext),
        )

        # Initialize bare repo with one commit on main.
        self.repo_dir.parent.mkdir(parents=True, exist_ok=True)
        self._run("git", "init", "--bare", "--initial-branch=main", str(self.repo_dir))
        self._run("git", "--git-dir", str(self.repo_dir), "config", "http.receivepack", "true")

        seed_dir = self.root / "seed"
        seed_dir.mkdir()
        (seed_dir / "README.md").write_text("hello\n", encoding="utf-8")
        seed_env = {**os.environ, "GIT_INDEX_FILE": str(self.root / "seed.index")}
        self._run(
            "git",
            "--git-dir",
            str(self.repo_dir),
            "--work-tree",
            str(seed_dir),
            "add",
            "README.md",
            env=seed_env,
        )
        tree = (
            self._run("git", "--git-dir", str(self.repo_dir), "write-tree", env=seed_env)
            .decode()
            .strip()
        )
        self.base_sha = (
            self._run(
                "git",
                "-c",
                "user.name=Example Author",
                "-c",
                "user.email=author@example.com",
                "--git-dir",
                str(self.repo_dir),
                "commit-tree",
                tree,
                input_bytes=b"Initial seed commit\n",
            )
            .decode()
            .strip()
        )
        self._run(
            "git",
            "--git-dir",
            str(self.repo_dir),
            "update-ref",
            "refs/heads/main",
            self.base_sha,
        )

        server_ref = self

        class _GitHandler(BaseHTTPRequestHandler):
            def log_message(self, _format: str, *args: Any) -> None:
                return

            def _handle(self) -> None:
                auth = self.headers.get("Authorization")
                if auth is None:
                    self.send_response(401)
                    self.send_header("WWW-Authenticate", 'Basic realm="Curie Local Git"')
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                server_ref.received_auth_headers.append(auth)
                if auth != server_ref.expected_auth:
                    self.send_response(403)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return

                length = int(self.headers.get("Content-Length") or "0")
                body = self.rfile.read(length) if length > 0 else b""
                parsed = urlsplit(self.path)
                env = {
                    **os.environ,
                    "GIT_PROJECT_ROOT": str(server_ref.git_root),
                    "GIT_HTTP_EXPORT_ALL": "1",
                    "PATH_INFO": parsed.path,
                    "QUERY_STRING": parsed.query,
                    "REQUEST_METHOD": self.command,
                    "CONTENT_TYPE": self.headers.get("Content-Type", ""),
                    "CONTENT_LENGTH": str(len(body)),
                    "REMOTE_USER": "x-access-token",
                    "REMOTE_ADDR": self.client_address[0],
                    "HTTP_GIT_PROTOCOL": self.headers.get("Git-Protocol", ""),
                }
                raw = server_ref._run("git", "http-backend", input_bytes=body, env=env)
                raw_headers, _, content = raw.partition(b"\r\n\r\n")
                headers = [
                    line.decode("latin-1").split(":", 1)
                    for line in raw_headers.split(b"\r\n")
                    if b":" in line
                ]
                status = next(
                    (int(val.strip().split()[0]) for key, val in headers if key == "Status"),
                    200,
                )
                self.send_response(status)
                for key, val in headers:
                    if key != "Status":
                        self.send_header(key, val.strip())
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

            def do_GET(self) -> None:
                self._handle()

            def do_POST(self) -> None:
                self._handle()

        httpd = ThreadingHTTPServer((self.bind_addr, 0), _GitHandler)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(
            certfile=str(self.root / "server.pem"),
            keyfile=str(self.root / "server.key"),
        )
        httpd.socket = ctx.wrap_socket(httpd.socket, server_side=True)
        self.port = int(httpd.server_address[1])
        self._server = httpd
        self._thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def rev_parse(self, ref: str) -> str:
        return (
            self._run("git", "--git-dir", str(self.repo_dir), "rev-parse", ref)
            .decode()
            .strip()
        )

    def commit_message(self, sha: str) -> str:
        return self._run(
            "git", "--git-dir", str(self.repo_dir), "log", "-1", "--format=%B", sha
        ).decode()

    def file_at(self, sha: str, path: str) -> str:
        return self._run(
            "git", "--git-dir", str(self.repo_dir), "show", f"{sha}:{path}"
        ).decode()

    def create_branch_commit(self, branch: str, parent_sha: str, message: str) -> str:
        tree = (
            self._run("git", "--git-dir", str(self.repo_dir), "rev-parse", f"{parent_sha}^{{tree}}")
            .decode()
            .strip()
        )
        sha = (
            self._run(
                "git",
                "-c",
                "user.name=Competing Pusher",
                "-c",
                "user.email=other@example.com",
                "--git-dir",
                str(self.repo_dir),
                "commit-tree",
                tree,
                "-p",
                parent_sha,
                input_bytes=f"{message}\n".encode(),
            )
            .decode()
            .strip()
        )
        self._run(
            "git",
            "--git-dir",
            str(self.repo_dir),
            "update-ref",
            f"refs/heads/{branch}",
            sha,
        )
        return sha


@pytest.fixture(scope="module")
def runner_image() -> str:
    _require_docker()
    return _ensure_runner_image()


@pytest.fixture()
def https_git_server(tmp_path: Path) -> Iterator[tuple[_LocalHttpsGitServer, str | None]]:
    bind_addr, advertised_host, container_network = _docker_host_target()
    server = _LocalHttpsGitServer(
        tmp_path / "git-stub",
        expected_auth=TEST_BASIC_CRED,
        bind_addr=bind_addr,
        advertised_host=advertised_host,
    )
    server.start()
    try:
        yield server, container_network
    finally:
        server.close()


def _docker_exists(kind: str, name: str) -> bool:
    cmd = (
        ["docker", "inspect", name]
        if kind == "container"
        else ["docker", "volume", "inspect", name]
    )
    return subprocess.run(cmd, capture_output=True, check=False, timeout=15).returncode == 0


def test_docker_publication_pushes_patch_over_https_and_cleans_up(
    runner_image: str,
    https_git_server: tuple[_LocalHttpsGitServer, str | None],
) -> None:
    """Push a real patch from a hardened container over HTTPS with custom CA and verify cleanup."""
    server, container_network = https_git_server
    pub_id = uuid.uuid4()
    rev_id = uuid.uuid4()
    branch = f"curie/publication-{pub_id.hex}"
    patch = (
        b"diff --git a/README.md b/README.md\n"
        b"--- a/README.md\n"
        b"+++ b/README.md\n"
        b"@@ -1 +1,2 @@\n"
        b" hello\n"
        b"+published by docker\n"
    )
    settings = DockerPublicationSettings(
        runner_image=runner_image,
        git_user_name="Curie Bot",
        git_user_email="curie@example.com",
        ca_bundle_path=str(server.ca_file),
        network=container_network,
    )
    cluster = DockerPublicationCluster(settings)
    transport = PublicationTransport(
        origin=server.origin,
        header_form="authorization_basic",
        ca_bundle_ref=CA_BUNDLE_REF,
    )
    payload = PublicationPayload(
        publication_id=pub_id,
        revision_id=rev_id,
        revision_number=1,
        repo_full_name=REPO,
        clean_clone_url=server.clone_url,
        base_branch="main",
        base_sha=server.base_sha,
        expected_prior_head=server.base_sha,
        expected_remote_head=None,
        patch=patch,
        branch=branch,
        title="Add docker publication line",
        transport=transport,
        adoptable_revision_ids=(),
    )
    resources = cluster.build_resources(payload, credential=TEST_BASIC_CRED)

    try:
        cluster.apply(resources)
        cluster.validate_existing(resources)

        wait = subprocess.run(
            ["docker", "wait", resources.container_name],
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
        assert wait.returncode == 0, wait.stderr

        obs = cluster.observe(resources.container_name)
        assert obs.phase == "succeeded", f"unexpected failure: {obs.error}\nlogs:\n{obs.logs}"
        assert obs.commit_sha is not None and len(obs.commit_sha) == 40
        assert obs.transport == transport
        assert TEST_SECRET_TOKEN not in obs.logs
        assert TEST_BASIC_CRED not in obs.logs

        # Verify git server received authenticated Basic requests and the pushed commit.
        assert server.received_auth_headers
        assert all(h == TEST_BASIC_CRED for h in server.received_auth_headers)
        assert server.rev_parse(f"refs/heads/{branch}") == obs.commit_sha
        assert server.rev_parse(f"{obs.commit_sha}^") == server.base_sha
        assert server.file_at(obs.commit_sha, "README.md") == "hello\npublished by docker\n"
        assert f"Curie-Revision: {rev_id}" in server.commit_message(obs.commit_sha)

        # Credential wipe succeeds while the exited container still exists and unlinks the file.
        cluster.cleanup_credentials(resources.names)
        check_cred = subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "--network",
                "none",
                "--mount",
                f"type=volume,src={resources.cred_volume},dst=/seed,readonly",
                "--entrypoint",
                "python",
                runner_image,
                "-c",
                "import os, sys; sys.exit(1 if os.path.exists('/seed/credential') else 0)",
            ],
            capture_output=True,
            check=False,
            timeout=30,
        )
        assert check_cred.returncode == 0, "credential file was not unlinked by cleanup_credentials"

        # Terminal cleanup removes both the container and both per-publication volumes.
        cluster.cleanup_terminal(resources.names)
        assert not _docker_exists("container", resources.container_name)
        assert not _docker_exists("volume", resources.pub_volume)
        assert not _docker_exists("volume", resources.cred_volume)
    finally:
        cluster.cleanup_terminal(resources.names)


def test_docker_publication_rejects_stale_remote_head_conflict(
    runner_image: str,
    https_git_server: tuple[_LocalHttpsGitServer, str | None],
) -> None:
    """Reject a push when the remote publication branch moved past expected_remote_head."""
    server, container_network = https_git_server
    pub_id = uuid.uuid4()
    rev_id = uuid.uuid4()
    branch = f"curie/publication-{pub_id.hex}"
    competing_sha = server.create_branch_commit(
        branch,
        server.base_sha,
        "Competing commit on publication branch",
    )
    patch = (
        b"diff --git a/README.md b/README.md\n"
        b"--- a/README.md\n"
        b"+++ b/README.md\n"
        b"@@ -1 +1,2 @@\n"
        b" hello\n"
        b"+stale lease push\n"
    )
    settings = DockerPublicationSettings(
        runner_image=runner_image,
        git_user_name="Curie Bot",
        git_user_email="curie@example.com",
        ca_bundle_path=str(server.ca_file),
        network=container_network,
    )
    cluster = DockerPublicationCluster(settings)
    transport = PublicationTransport(
        origin=server.origin,
        header_form="authorization_basic",
        ca_bundle_ref=CA_BUNDLE_REF,
    )
    payload = PublicationPayload(
        publication_id=pub_id,
        revision_id=rev_id,
        revision_number=2,
        repo_full_name=REPO,
        clean_clone_url=server.clone_url,
        base_branch="main",
        base_sha=server.base_sha,
        expected_prior_head=server.base_sha,
        expected_remote_head=server.base_sha,
        patch=patch,
        branch=branch,
        title="Conflicting revision",
        transport=transport,
        adoptable_revision_ids=(),
    )
    resources = cluster.build_resources(payload, credential=TEST_BASIC_CRED)

    try:
        cluster.apply(resources)
        wait = subprocess.run(
            ["docker", "wait", resources.container_name],
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
        assert wait.returncode == 0, wait.stderr

        obs = cluster.observe(resources.container_name)
        assert obs.phase == "failed"
        assert obs.commit_sha is None
        assert obs.error is not None
        assert "publication branch head conflict" in obs.error
        assert TEST_SECRET_TOKEN not in obs.logs
        assert TEST_SECRET_TOKEN not in obs.error

        # Competing remote commit must remain intact.
        assert server.rev_parse(f"refs/heads/{branch}") == competing_sha

        cluster.cleanup_terminal(resources.names)
        assert not _docker_exists("container", resources.container_name)
        assert not _docker_exists("volume", resources.pub_volume)
        assert not _docker_exists("volume", resources.cred_volume)
    finally:
        cluster.cleanup_terminal(resources.names)


class _WorkerKilled(BaseException):
    """The worker process is gone, so its cleanup code reaches Docker no more."""


def _restart_case(
    runner_image: str, server: _LocalHttpsGitServer, container_network: str | None
) -> tuple[DockerPublicationSettings, PublicationPayload]:
    """Settings and payload of a publication that two workers handle."""
    pub_id = uuid.uuid4()
    settings = DockerPublicationSettings(
        runner_image=runner_image,
        git_user_name="Curie Bot",
        git_user_email="curie@example.com",
        ca_bundle_path=str(server.ca_file),
        network=container_network,
    )
    payload = PublicationPayload(
        publication_id=pub_id,
        revision_id=uuid.uuid4(),
        revision_number=1,
        repo_full_name=REPO,
        clean_clone_url=server.clone_url,
        base_branch="main",
        base_sha=server.base_sha,
        expected_prior_head=server.base_sha,
        expected_remote_head=None,
        patch=(
            b"diff --git a/README.md b/README.md\n"
            b"--- a/README.md\n"
            b"+++ b/README.md\n"
            b"@@ -1 +1,2 @@\n"
            b" hello\n"
            b"+published after a restart\n"
        ),
        branch=f"curie/publication-{pub_id.hex}",
        title="Publish after a restart",
        transport=PublicationTransport(
            origin=server.origin,
            header_form="authorization_basic",
            ca_bundle_ref=CA_BUNDLE_REF,
        ),
        adoptable_revision_ids=(),
    )
    return settings, payload


@pytest.mark.parametrize("killed_after", ["run", "create"])
def test_docker_publication_recovers_from_a_worker_killed_before_start(
    runner_image: str,
    https_git_server: tuple[_LocalHttpsGitServer, str | None],
    killed_after: str,
) -> None:
    """The next worker publishes when a worker died before it started the container."""
    server, container_network = https_git_server
    settings, payload = _restart_case(runner_image, server, container_network)
    killed = False

    def dying_docker(
        args: Sequence[str], stdin_bytes: bytes | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        nonlocal killed
        if killed:
            raise _WorkerKilled
        result = _default_docker(args, stdin_bytes)
        killed = args[0] == killed_after
        return result

    cluster = DockerPublicationCluster(settings)
    # The credential of the dead worker has expired by the time of the restart.
    stale = cluster.build_resources(payload, credential="Basic c3RhbGU6c3RhbGU=")
    resources = cluster.build_resources(payload, credential=TEST_BASIC_CRED)
    try:
        with pytest.raises(_WorkerKilled):
            DockerPublicationCluster(settings, docker=dying_docker).apply(stale)
        assert _docker_exists("volume", resources.pub_volume)

        assert cluster.observe(resources.container_name).exists is False
        cluster.apply(resources)
        subprocess.run(
            ["docker", "wait", resources.container_name],
            capture_output=True,
            check=True,
            timeout=60,
        )
        obs = cluster.observe(resources.container_name)
        assert obs.phase == "succeeded", f"unexpected failure: {obs.error}\nlogs:\n{obs.logs}"
        assert server.rev_parse(f"refs/heads/{payload.branch}") == obs.commit_sha
    finally:
        cluster.cleanup_terminal(resources.names)


def test_docker_publication_adopts_a_container_started_by_a_slow_worker(
    runner_image: str,
    https_git_server: tuple[_LocalHttpsGitServer, str | None],
) -> None:
    """Docker refuses to remove a container that started after it was inspected."""
    server, container_network = https_git_server
    settings, payload = _restart_case(runner_image, server, container_network)
    created: list[str] = []
    refusals: list[str] = []

    def slow_docker(
        args: Sequence[str], stdin_bytes: bytes | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        if created:
            raise _WorkerKilled
        result = _default_docker(args, stdin_bytes)
        if args[0] == "create":
            created.append(result.stdout.decode().strip())
        return result

    def next_docker(
        args: Sequence[str], stdin_bytes: bytes | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        if args[0] != "rm":
            return _default_docker(args, stdin_bytes)
        # Paused, the container cannot finish before the removal is refused.
        for command in ("start", "pause"):
            assert _default_docker([command, created[0]]).returncode == 0
        result = _default_docker(args, stdin_bytes)
        refusals.append(result.stderr.decode())
        assert result.returncode != 0
        assert _default_docker(["unpause", created[0]]).returncode == 0
        return result

    cluster = DockerPublicationCluster(settings)
    resources = cluster.build_resources(payload, credential=TEST_BASIC_CRED)
    try:
        with pytest.raises(_WorkerKilled):
            DockerPublicationCluster(settings, docker=slow_docker).apply(resources)
        DockerPublicationCluster(settings, docker=next_docker).apply(resources)
        assert len(refusals) == 1

        subprocess.run(
            ["docker", "wait", resources.container_name],
            capture_output=True,
            check=True,
            timeout=60,
        )
        obs = cluster.observe(resources.container_name)
        assert obs.phase == "succeeded", f"unexpected failure: {obs.error}\nlogs:\n{obs.logs}"
        assert obs.job_uid == created[0]
        assert server.rev_parse(f"refs/heads/{payload.branch}") == obs.commit_sha
    finally:
        cluster.cleanup_terminal(resources.names)
