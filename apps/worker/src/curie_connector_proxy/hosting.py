"""Serve one connector implementation and its public proxies without Kubernetes."""

from __future__ import annotations

import asyncio
import ipaddress
import json
import logging
import os
import re
import signal
import ssl
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Annotated, Any, Literal, Self
from urllib.parse import quote

from aiohttp import web
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from . import caller, network, proof
from .server import (
    GRANT_STORE_PASSWORD_ENV,
    PROOF_IDENTITY_FILE_ENV,
    ProxyConfig,
    RouteConfig,
    _ValkeyGrantStore,
    make_app,
    peer_from_lists,
)

CONFIG_ENV = "CURIE_CONNECTOR_SERVE_CONFIG"
PASSWORD_ENV = "CURIE_CONNECTOR_GRANT_STORE_PASSWORD"
Port = Annotated[int, Field(ge=1, le=65535)]
Name = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,62}$")]


# ADR 0297 run 2b: with proof configured, the host starts as root, runs the
# implementation as the image's unprivileged user, and keeps the proxy on a
# distinct user, so the proxy identity it loaded never becomes readable by
# the implementation.
IMPLEMENTATION_UID = 65532
IMPLEMENTATION_GID = 65532
PROXY_UID = 65531
PROXY_GID = 65531
UPLOAD_PROOF_REQUIRED_ENV = "CURIE_CONNECTOR_UPLOAD_PROOF_REQUIRED"
_IDENTITY_PROBE = (
    "import sys\n"
    "try:\n"
    "    open(sys.argv[1], 'rb').close()\n"
    "except PermissionError:\n"
    "    raise SystemExit(0)\n"
    "except OSError:\n"
    "    raise SystemExit(4)\n"
    "raise SystemExit(3)\n"
)


class ProofIsolationError(RuntimeError):
    """Static hosting cannot keep the proxy identity away from the implementation."""


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)


class TLSConfig(_Model):
    cert_file: str
    key_file: str

    @field_validator("cert_file", "key_file")
    @classmethod
    def absolute_file(cls, value: str) -> str:
        if not Path(value).is_absolute():
            raise ValueError("TLS files must use absolute mounted paths")
        return value

    def context(self) -> ssl.SSLContext:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(self.cert_file, self.key_file)
        return context


class Listener(_Model):
    host: str
    port: Port
    tls: TLSConfig | None = None
    insecure_http: bool = False

    @field_validator("host")
    @classmethod
    def bind_address(cls, value: str) -> str:
        ipaddress.ip_address(value)
        return value

    @model_validator(mode="after")
    def require_secure_transport(self) -> Self:
        if self.tls is None and not self.insecure_http:
            raise ValueError("plaintext listener requires insecure_http=true")
        if self.tls is not None and self.insecure_http:
            raise ValueError("TLS listener must not opt into plaintext")
        return self


class Implementation(_Model):
    command: Annotated[list[str], Field(min_length=1)]
    port: Port = 8000
    upstream_host: Literal["localhost", "127.0.0.1", "::1"] = "127.0.0.1"

    @field_validator("command")
    @classmethod
    def nonempty_command(cls, value: list[str]) -> list[str]:
        if any(not part or "\0" in part for part in value):
            raise ValueError("implementation command arguments must be nonempty")
        return value


class Route(_Model):
    path: str
    methods: Annotated[list[Literal["POST", "PUT"]], Field(min_length=1)]
    max_body_bytes: Annotated[int, Field(ge=1, le=256 * 1024 * 1024)]

    @field_validator("path")
    @classmethod
    def canonical_path(cls, value: str) -> str:
        if not re.fullmatch(r"/(?:[a-z0-9_-]+/)*[a-z0-9_-]+", value) or value == "/mcp":
            raise ValueError("routes require a canonical lowercase path distinct from /mcp")
        return value

    def proxy_route(self) -> RouteConfig:
        return RouteConfig(self.path, frozenset(self.methods), self.max_body_bytes)


class Upload(_Model):
    listener: Listener
    upstream_port: Port = 8001
    path: str
    max_body_bytes: Annotated[int, Field(ge=1, le=256 * 1024 * 1024)]
    proof_required: bool = False

    @field_validator("path")
    @classmethod
    def canonical_path(cls, value: str) -> str:
        return Route.canonical_path(value)


class ProofConfig(_Model):
    issuer: str
    audience: str
    jwks_origin: str
    exchange_url: str
    ca_file: str
    proxy_identity_file: str

    @field_validator("issuer")
    @classmethod
    def valid_issuer(cls, value: str) -> str:
        return proof._parse_issuer(value)

    @field_validator("audience")
    @classmethod
    def valid_audience(cls, value: str) -> str:
        proof._parse_connector_audience(value)
        return value

    @field_validator("jwks_origin")
    @classmethod
    def valid_origin(cls, value: str) -> str:
        return proof._validate_https_url(value, origin_only=True).rstrip("/")

    @field_validator("exchange_url")
    @classmethod
    def valid_exchange_url(cls, value: str) -> str:
        return proof._validate_https_url(value)

    @field_validator("ca_file", "proxy_identity_file")
    @classmethod
    def absolute_file(cls, value: str) -> str:
        if not Path(value).is_absolute():
            raise ValueError("proof files must use absolute mounted paths")
        return value


class GrantStore(_Model):
    host: str
    port: Port = 6379
    username: Name
    ca_file: str | None = None

    @field_validator("host")
    @classmethod
    def hostname(cls, value: str) -> str:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]*", value):
            raise ValueError("grant store host must be a DNS name or IPv4 address")
        return value

    @field_validator("username")
    @classmethod
    def scoped_user(cls, value: str) -> str:
        if value == "default":
            raise ValueError("grant store requires a dedicated ACL user")
        return value

    @field_validator("ca_file")
    @classmethod
    def absolute_ca(cls, value: str | None) -> str | None:
        if value is not None and not Path(value).is_absolute():
            raise ValueError("grant store CA requires an absolute mounted path")
        return value


class HostConfig(_Model):
    version: Literal[1]
    connector: Name
    listener: Listener
    implementation: Implementation
    public_keys: Annotated[list[str], Field(min_length=1)]
    admits: Annotated[list[Name], Field(min_length=1)]
    gated_tools: list[str]
    routes: list[Route] = Field(default_factory=list)
    grant_store: GrantStore
    upload: Upload | None = None
    proof_required: bool = False
    proof: ProofConfig | None = None
    # ADR 0297 hosted peer calls: connector URNs admitted to call this one as a
    # peer, and the agent URNs a peer token's originating agent must be. Both
    # listeners admit peers; the upload listener only with upload proof.
    peer_callers: list[str] = Field(default_factory=list)
    peer_admits: list[str] = Field(default_factory=list)

    @field_validator("version", mode="before")
    @classmethod
    def integer_version(cls, value: Any) -> Any:
        if type(value) is not int:
            raise ValueError("version must be the integer 1")
        return value

    @field_validator("public_keys")
    @classmethod
    def verification_keys(cls, value: list[str]) -> list[str]:
        for text in value:
            caller.public_key(text)
        return value

    @field_validator("gated_tools")
    @classmethod
    def nonempty_patterns(cls, value: list[str]) -> list[str]:
        if any(not pattern.strip() for pattern in value):
            raise ValueError("gated patterns must be nonempty")
        return value

    @model_validator(mode="after")
    def distinct_boundaries(self) -> Self:
        public_ports = [self.listener.port]
        private_ports = [self.implementation.port]
        paths = [route.path for route in self.routes]
        if self.upload is not None:
            public_ports.append(self.upload.listener.port)
            private_ports.append(self.upload.upstream_port)
            paths.append(self.upload.path)
        if len(set(public_ports)) != len(public_ports) or set(public_ports) & set(private_ports):
            raise ValueError("public listeners must use distinct ports outside task loopback")
        if len(set(paths)) != len(paths):
            raise ValueError("route and upload paths must be distinct")
        if self.upload is not None and self.upload.proof_required and not self.proof_required:
            raise ValueError("upload.proof_required requires proof_required=true")
        if self.proof_required and self.proof is None:
            raise ValueError("proof configuration is required when proof_required is true")
        if not self.proof_required and self.proof is not None:
            raise ValueError("proof configuration requires proof_required=true")
        if (self.peer_callers or self.peer_admits) and not self.proof_required:
            raise ValueError("peer_callers and peer_admits require proof_required=true")
        if bool(self.peer_callers) != bool(self.peer_admits):
            raise ValueError("peer_callers and peer_admits are configured together")
        return self

    def grant_spender(self, env: Mapping[str, str]) -> _ValkeyGrantStore:
        password = env.get(PASSWORD_ENV, "")
        if not password:
            raise ValueError("grant store password is required")
        store = self.grant_store
        url = (
            f"rediss://{quote(store.username, safe='')}:{quote(password, safe='')}"
            f"@{store.host}:{store.port}/0"
        )
        return _ValkeyGrantStore(
            url, ca_file=store.ca_file, key_prefix=f"connector-grant:{self.connector}:"
        )

    def proxy_configs(self, env: Mapping[str, str]) -> tuple[ProxyConfig, ProxyConfig | None]:
        keys = tuple(caller.public_key(text) for text in self.public_keys)
        proof_config = (
            proof.load_proof_config(
                issuer=self.proof.issuer,
                audience=self.proof.audience,
                exchange_url=self.proof.exchange_url,
                ca_file=self.proof.ca_file,
                identity_file=self.proof.proxy_identity_file,
            )
            if self.proof_required and self.proof is not None
            else None
        )
        peer = (
            peer_from_lists(
                proof_config,
                callers=self.peer_callers,
                admits=self.peer_admits,
                jwks_origin=self.proof.jwks_origin if self.proof is not None else None,
            )
            if proof_config is not None and self.peer_callers
            else None
        )
        main = ProxyConfig(
            listen_port=self.listener.port,
            upstream_port=self.implementation.port,
            public_keys=keys,
            admits=frozenset(self.admits),
            connector=self.connector,
            upstream_host=self.implementation.upstream_host,
            gated_tools=tuple(self.gated_tools),
            routes=tuple(route.proxy_route() for route in self.routes),
            grant_store=self.grant_spender(env),
            upload_path=self.upload.path if self.upload is not None else None,
            proof=proof_config,
            peer=peer,
        )
        upload = None
        if self.upload is not None:
            upload = ProxyConfig(
                listen_port=self.upload.listener.port,
                upstream_port=self.upload.upstream_port,
                public_keys=keys,
                admits=frozenset(self.admits),
                connector=self.connector,
                upstream_host=self.implementation.upstream_host,
                routes=(
                    RouteConfig(self.upload.path, frozenset({"POST"}), self.upload.max_body_bytes),
                ),
                upload_only=True,
                proof=proof_config if self.upload.proof_required else None,
                peer=peer if self.upload.proof_required else None,
            )
        return main, upload


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate host configuration key")
        result[key] = value
    return result


def load_config(env: Mapping[str, str]) -> HostConfig:
    try:
        path = Path(env[CONFIG_ENV])
        if not path.is_absolute():
            raise ValueError
        document = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_object)
        return HostConfig.model_validate(document)
    except (KeyError, OSError, ValueError):
        raise ValueError(
            "invalid connector host configuration; check the mounted JSON file"
        ) from None


def _implementation_env(env: Mapping[str, str], config: HostConfig | None = None) -> dict[str, str]:
    proxy_secrets = {PASSWORD_ENV, GRANT_STORE_PASSWORD_ENV, PROOF_IDENTITY_FILE_ENV}
    filtered = {name: value for name, value in env.items() if name not in proxy_secrets}
    if config is not None and config.proof_required and config.proof is not None:
        filtered.update(
            {
                "CURIE_CONNECTOR_PROOF_REQUIRED": "true",
                "CURIE_CONNECTOR_PROOF_ISSUER": config.proof.issuer,
                "CURIE_CONNECTOR_PROOF_AUDIENCE": config.proof.audience,
                "CURIE_CONNECTOR_PROOF_JWKS_ORIGIN": config.proof.jwks_origin,
                "CURIE_CONNECTOR_PROOF_CA_FILE": config.proof.ca_file,
            }
        )
        if config.upload is not None and config.upload.proof_required:
            filtered[UPLOAD_PROOF_REQUIRED_ENV] = "true"
    return filtered


class _ProofIsolation:
    """Run the implementation as a user that cannot read the proxy identity.

    The host must start as root. Before the implementation starts, a probe
    process running as the implementation's user must be refused the identity
    file. The implementation then runs with every user and group ID set to
    ``IMPLEMENTATION_UID``, and the proxy drops to effective and saved
    ``PROXY_UID`` with no supplementary groups and no capabilities. The proxy
    keeps the implementation's ID as its real ID only so it can forward
    SIGTERM to the implementation's process group; a process can read
    another's memory or environment only when all of that process's user IDs
    match its own, so the implementation still cannot inspect the proxy.
    """

    def __init__(self, identity_file: str) -> None:
        self._identity_file = identity_file

    @staticmethod
    def require_root() -> None:
        # Checked before anything reads the root-owned identity file, so a
        # host started without root gets this message, not a file error.
        if os.geteuid() != 0:
            raise ProofIsolationError(
                "proof_required static hosting must start as root to run the "
                "implementation under a separate user"
            )

    async def require_unreadable(self) -> None:
        probe = await asyncio.create_subprocess_exec(
            sys.executable,
            "-I",
            "-c",
            _IDENTITY_PROBE,
            self._identity_file,
            **self.child_credentials(),
        )
        if await probe.wait() != 0:
            raise ProofIsolationError(
                "the proxy identity file must not be readable by the implementation "
                f"user {IMPLEMENTATION_UID}; mount it owned by root with mode 0400"
            )

    @staticmethod
    def child_credentials() -> dict[str, Any]:
        return {"user": IMPLEMENTATION_UID, "group": IMPLEMENTATION_GID, "extra_groups": []}

    @staticmethod
    def drop_proxy_privileges() -> None:
        os.setgroups([])
        os.setresgid(IMPLEMENTATION_GID, PROXY_GID, PROXY_GID)
        os.setresuid(IMPLEMENTATION_UID, PROXY_UID, PROXY_UID)
        if (
            os.getresuid() != (IMPLEMENTATION_UID, PROXY_UID, PROXY_UID)
            or os.getresgid() != (IMPLEMENTATION_GID, PROXY_GID, PROXY_GID)
            or os.getgroups()
        ):
            raise ProofIsolationError("the proxy could not drop its privileges")


async def serve(config: HostConfig, env: Mapping[str, str]) -> int:
    if config.proof_required and config.proof is not None:
        _ProofIsolation.require_root()
    main, upload = config.proxy_configs(env)
    listeners = [(config.listener, main)]
    if config.upload is not None and upload is not None:
        listeners.append((config.upload.listener, upload))
    contexts = [listener.tls.context() if listener.tls else None for listener, _ in listeners]
    await asyncio.to_thread(config.grant_spender(env).require_scoped_acl)
    isolation = (
        _ProofIsolation(config.proof.proxy_identity_file)
        if config.proof_required and config.proof is not None
        else None
    )
    if isolation is not None:
        await isolation.require_unreadable()
    stopped = asyncio.Event()
    stop_signal = signal.SIGTERM

    def stop_requested(sig: signal.Signals) -> None:
        nonlocal stop_signal
        stop_signal = sig
        stopped.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop_requested, sig)
    child = await asyncio.create_subprocess_exec(
        *config.implementation.command,
        env=_implementation_env(env, config),
        start_new_session=True,
        **(isolation.child_credentials() if isolation is not None else {}),
    )
    if isolation is not None:
        try:
            isolation.drop_proxy_privileges()
        except BaseException:
            os.killpg(child.pid, signal.SIGKILL)
            await child.wait()
            raise
    runners: list[web.AppRunner] = []
    child_exit = asyncio.create_task(child.wait())
    stop = asyncio.create_task(stopped.wait())
    result = 0
    ports = tuple(
        sorted(
            {
                config.implementation.port,
                *([config.upload.upstream_port] if config.upload is not None else []),
            }
        )
    )

    async def pause(seconds: float) -> None:
        try:
            await asyncio.wait_for(stopped.wait(), timeout=seconds)
        except TimeoutError:
            pass

    async def monitor() -> None:
        while not stopped.is_set():
            await network.require_loopback_only(ports)
            await pause(1)

    watchdog: asyncio.Task[None] | None = None
    try:
        deadline = loop.time() + 30
        while not stopped.is_set():
            await network.require_loopback_only(ports)
            if all([await network.reachable("127.0.0.1", port) for port in ports]):
                await network.require_loopback_only(ports)
                break
            if child.returncode is not None or loop.time() >= deadline:
                raise ValueError("implementation did not start its loopback listeners")
            await pause(0.1)
        if not stopped.is_set():
            for (listener, proxy), context in zip(listeners, contexts, strict=True):
                runner = web.AppRunner(
                    make_app(proxy), handler_cancellation=True, shutdown_timeout=5
                )
                runners.append(runner)
                await runner.setup()
                await web.TCPSite(runner, listener.host, listener.port, ssl_context=context).start()
            watchdog = asyncio.create_task(monitor())
            done, _ = await asyncio.wait(
                (child_exit, stop, watchdog), return_when=asyncio.FIRST_COMPLETED
            )
            if watchdog in done:
                watchdog.result()
            if child_exit in done:
                result = max(child_exit.result(), 1)
    finally:
        if watchdog is not None:
            watchdog.cancel()
            await asyncio.gather(watchdog, return_exceptions=True)
        for runner in runners:
            await runner.cleanup()
        if child.returncode is None:
            os.killpg(child.pid, stop_signal)
            try:
                await asyncio.wait_for(asyncio.shield(child_exit), timeout=10)
            except TimeoutError:
                os.killpg(child.pid, signal.SIGKILL)
                await child_exit
                result = 1
        stop.cancel()
        await asyncio.gather(stop, return_exceptions=True)
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.remove_signal_handler(sig)
    return result


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    try:
        return asyncio.run(serve(load_config(os.environ), os.environ))
    except ProofIsolationError as exc:
        print(f"connector host startup refused: {exc}", file=sys.stderr)
        return 2
    except (OSError, ValueError):
        print(
            "connector host startup failed; check configuration and mounted TLS files",
            file=sys.stderr,
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
