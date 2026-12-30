"""Authenticated metadata and enqueue transport, @spec PROTECTED-HOOK-LANE-2/3/SOURCE-6."""

from __future__ import annotations

import hashlib
import hmac
import re
import ssl
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from socket import SHUT_RDWR, socket
from threading import Lock
from typing import Any

from cryptography import x509
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from redis._parsers.helpers import parse_info
from redis.backoff import NoBackoff
from redis.connection import SSLConnection
from redis.exceptions import ConnectionError, ResponseError
from redis.maint_notifications import MaintNotificationsConfig
from redis.retry import Retry

from curie_protected_hooks.admission_records import DeliveryIdentity, delivery_digest
from curie_protected_hooks.atomic_admission import AtomicAdmission
from curie_protected_hooks.authority_records import Manifest, _scalar
from curie_protected_hooks.broker_metadata import (
    _CONTROL_KEY,
    BrokerMetadataUnavailable,
    BrokerObservation,
)
from curie_protected_hooks.source_fence import (
    SourceFence,
    SourceFenceConflict,
    SourceFenceExhausted,
    SourceFenceInvalid,
    SourceState,
    _decode_source,
    _source_key,
)

# @spec PROTECTED-HOOK-LANE-2/3 @spec PROTECTED-HOOK-SOURCE-9
_BEGIN = "-----BEGIN CERTIFICATE-----"
_END = "-----END CERTIFICATE-----"
_SPACE = frozenset(" \t\n\r\f\v")
_BODY = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/=\r\n")
_EOL = frozenset("\r\n")


def _pem_body(body: str) -> bool:
    """Whether ``body`` is whitespace then base64 lines, @spec PROTECTED-HOOK-SOURCE-9.

    The language of ``\\s+[A-Za-z0-9+/=\\r\\n]+`` decided in one pass: a nonempty
    whitespace prefix, then body characters only. When the body is all
    whitespace, the classes share only CR and LF, so it must end in one of them
    after at least one other character.
    """
    prefix = 0
    while prefix < len(body) and body[prefix] in _SPACE:
        prefix += 1
    if prefix == 0:
        return False
    if prefix < len(body):
        return all(character in _BODY for character in body[prefix:])
    return len(body) >= 2 and body[-1] in _EOL


def _pem_certificates(text: str) -> bool:
    """Whether ``text`` is one or more certificate PEM blocks, in linear time.

    Accepts exactly what the former pattern
    ``\\s*(?:-----BEGIN CERTIFICATE-----\\s+[A-Za-z0-9+/=\\r\\n]+-----END
    CERTIFICATE-----\\s*)+`` (ASCII) accepted, without backtracking: neither
    class contains ``-``, so each body ends at the next ``-``.
    @spec PROTECTED-HOOK-LANE-2/3 @spec PROTECTED-HOOK-SOURCE-9.
    """
    index, size, blocks = 0, len(text), 0
    while True:
        while index < size and text[index] in _SPACE:
            index += 1
        if index == size:
            return blocks > 0
        if not text.startswith(_BEGIN, index):
            return False
        index += len(_BEGIN)
        end = text.find("-", index)
        if end < 0 or not _pem_body(text[index:end]) or not text.startswith(_END, end):
            return False
        index = end + len(_END)
        blocks += 1


def trusted_ca_pem(ca_pem: str) -> str:
    """Validated broker CA certificates or the single safe refusal.

    @spec PROTECTED-HOOK-LANE-2/3 @spec PROTECTED-HOOK-SOURCE-9.
    """
    try:
        if not isinstance(ca_pem, str) or not _pem_certificates(ca_pem):
            raise BrokerMetadataUnavailable()
        if not x509.load_pem_x509_certificates(ca_pem.encode("ascii")):
            raise BrokerMetadataUnavailable()
    except Exception:  # noqa: BLE001  Any certificate parse failure is the one unavailable refusal.
        raise BrokerMetadataUnavailable() from None
    return ca_pem


_BUDGET = threading.local()


@contextmanager
def metadata_reader_budget(seconds: float) -> Iterator[None]:
    """Bound every reader this thread connects inside the block to one deadline.

    The deadline covers connecting and every later operation of those readers:
    each command checks it first, and a watchdog shuts the socket down when it
    passes, so a broker that answers slowly byte by byte cannot outlast it. A
    reader over budget fails with its single safe error and stays unusable.
    @spec PROTECTED-HOOK-SOURCE-9 @spec PROTECTED-HOOK-LANE-2/3.
    """
    if type(seconds) not in (int, float) or not 0 < seconds <= 3600:
        raise ValueError("invalid metadata reader budget")
    previous = getattr(_BUDGET, "deadline", None)
    deadline = time.monotonic() + seconds
    _BUDGET.deadline = deadline if previous is None else min(previous, deadline)
    try:
        yield
    finally:
        _BUDGET.deadline = previous


class _Watchdog:
    """One reader's deadline, @spec PROTECTED-HOOK-SOURCE-9 @spec PROTECTED-HOOK-LANE-2/3."""

    def __init__(self, deadline: float) -> None:
        """@spec PROTECTED-HOOK-SOURCE-9."""
        self._deadline = deadline
        self._lock = Lock()
        self._shadow: socket | None = None
        self._done = False
        self._timer = threading.Timer(max(0.0, deadline - time.monotonic()), self._expire)
        self._timer.daemon = True
        self._timer.start()

    def expired(self) -> bool:
        """Whether the watchdog fired or was released, @spec PROTECTED-HOOK-SOURCE-9.

        Either state means there is no live session left to QUIT: firing shut
        the socket down, and release only happens once disconnect ran.
        """
        return self._done

    def remaining(self) -> float:
        """Seconds left, refusing once spent or released, @spec PROTECTED-HOOK-SOURCE-9."""
        left = self._deadline - time.monotonic()
        if self._done or left <= 0:
            raise BrokerMetadataUnavailable()
        return left

    def watch(self, sock: socket) -> None:
        """Hold a duplicate of the connected socket to shut it down at the deadline.

        A duplicate survives the TLS wrap detaching the original, and shutting
        it down ends the one kernel socket both name. @spec PROTECTED-HOOK-SOURCE-9.
        """
        with self._lock:
            if self._done:
                raise BrokerMetadataUnavailable()
            if self._shadow is not None:
                self._shadow.close()
            self._shadow = sock.dup()

    def _expire(self) -> None:
        """@spec PROTECTED-HOOK-SOURCE-9."""
        with self._lock:
            self._done = True
            if self._shadow is not None:
                try:
                    self._shadow.shutdown(SHUT_RDWR)
                except OSError:
                    pass

    def release(self) -> None:
        """Stop watching for good, @spec PROTECTED-HOOK-SOURCE-9."""
        self._timer.cancel()
        with self._lock:
            self._done = True
            if self._shadow is not None:
                try:
                    self._shadow.close()
                except OSError:
                    pass
                self._shadow = None


@dataclass(frozen=True, slots=True)
class MetadataReaderCredential:
    """Explicit provisioning credential, @spec PROTECTED-HOOK-LANE-2/3."""

    username: str = field(repr=False)
    password: str = field(repr=False)

    def __post_init__(self) -> None:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        if (
            not isinstance(self.username, str)
            or not self.username
            or self.username == "default"
            or not isinstance(self.password, str)
            or not self.password
        ):
            raise BrokerMetadataUnavailable() from None


@dataclass(frozen=True, slots=True)
class SourceWriterCredential:
    """Provisioner supplied source writer principal, @spec PROTECTED-HOOK-SOURCE-6."""

    username: str = field(repr=False)
    password: str = field(repr=False)

    def __post_init__(self) -> None:
        """@spec PROTECTED-HOOK-SOURCE-6 @spec PROTECTED-HOOK-LANE-3."""
        if (
            not isinstance(self.username, str)
            or not self.username
            or self.username == "default"
            or not isinstance(self.password, str)
            or not self.password
        ):
            raise BrokerMetadataUnavailable() from None


@dataclass(frozen=True, slots=True)
class EnqueueCredential:
    """Provisioner supplied LANE-3 enqueue principal, @spec PROTECTED-HOOK-SOURCE-6 LANE-3."""

    username: str = field(repr=False)
    password: str = field(repr=False)

    def __post_init__(self) -> None:
        """@spec PROTECTED-HOOK-SOURCE-6 @spec PROTECTED-HOOK-LANE-3."""
        if (
            not isinstance(self.username, str)
            or not self.username
            or self.username == "default"
            or not isinstance(self.password, str)
            or not self.password
        ):
            raise BrokerMetadataUnavailable() from None


_Credential = MetadataReaderCredential | SourceWriterCredential | EnqueueCredential


def _trusted_identity(
    manifest: Manifest, credential: _Credential, expected: type, ca_pem: str
) -> dict[str, Any]:
    """Validate every connection input before any network, @spec PROTECTED-HOOK-LANE-2/3."""
    if type(manifest) is not Manifest or type(credential) is not expected:
        raise BrokerMetadataUnavailable()
    credential.__post_init__()
    identity: dict[str, Any] = Manifest(manifest.canonical_bytes).as_dict()["broker_identity"]
    if identity["endpoint"]["host"] != identity["tls_server_name"]:
        raise BrokerMetadataUnavailable()
    trusted_ca_pem(ca_pem)
    return identity


def _get(connection: _PinnedConnection, key: str) -> bytes | None:
    """One GET whose answer is bytes or nil, @spec PROTECTED-HOOK-LANE-3/SOURCE-6."""
    connection.send_command("GET", key, check_health=False)
    raw: Any = connection.read_response()
    if raw is not None and type(raw) is not bytes:
        raise BrokerMetadataUnavailable()
    return raw


def _quit_quietly(sock: socket) -> None:
    """Ask the broker to end the session before the socket closes.

    QUIT is exempt from ACLs, so it also ends an unauthenticated session.
    The broker frees the client when it processes QUIT, while a socket
    close alone is only processed whenever the broker next runs. Every
    failure is ignored because the caller is disconnecting anyway.
    @spec PROTECTED-HOOK-LANE-2/3 @spec PROTECTED-HOOK-SOURCE-6.
    """
    try:
        timeout = sock.gettimeout()
        deadline = time.monotonic() + (2.0 if timeout is None else timeout)
        sock.settimeout(max(0.0, deadline - time.monotonic()))
        sock.sendall(b"QUIT\r\n")
        reply = b""
        while b"\r\n" not in reply and len(reply) < 64:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            sock.settimeout(remaining)
            chunk = sock.recv(64)
            if not chunk:
                break
            reply += chunk
    except Exception:  # noqa: BLE001  Disconnecting anyway, so QUIT is best effort.
        pass


def _observe(connection: _PinnedConnection, run_id: str) -> BrokerObservation:
    """Broker TIME on the verified connection, @spec PROTECTED-HOOK-LANE-2/3."""
    connection.send_command("TIME", check_health=False)
    clock: Any = connection.read_response()
    if (
        type(clock) is not list
        or len(clock) != 2
        or any(type(value) is not bytes for value in clock)
        or any(re.fullmatch(rb"[0-9]+", value) is None for value in clock)
    ):
        raise BrokerMetadataUnavailable()
    seconds, microseconds = int(clock[0]), int(clock[1])
    if not 0 <= microseconds < 1000000:
        raise BrokerMetadataUnavailable()
    return BrokerObservation(run_id, seconds * 1000 + microseconds // 1000)


class _PinnedConnection(SSLConnection):
    """Socket identity enforcement, @spec PROTECTED-HOOK-LANE-2/3."""

    def __init__(
        self,
        identity: dict[str, Any],
        credential: _Credential,
        ca_pem: str,
    ) -> None:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        self._expected_pin = identity["tls_spki_sha256"]
        self._expected_run_id = identity["run_id"]
        deadline = getattr(_BUDGET, "deadline", None)
        self._watchdog = _Watchdog(deadline) if deadline is not None else None
        timeout = 2.0 if self._watchdog is None else min(2.0, self._watchdog.remaining())
        super().__init__(
            host=identity["endpoint"]["host"],
            port=identity["endpoint"]["port"],
            db=0,
            username=credential.username,
            password=credential.password,
            ssl_ca_data=ca_pem,
            ssl_cert_reqs=ssl.CERT_REQUIRED,
            ssl_check_hostname=True,
            socket_timeout=timeout,
            socket_connect_timeout=timeout,
            retry=Retry(NoBackoff(), 0),
            retry_on_error=[],
            retry_on_timeout=False,
            protocol=3,
            decode_responses=False,
            health_check_interval=0,
            client_name=None,
            driver_info=None,
            maint_notifications_config=MaintNotificationsConfig(enabled=False),
        )

    def __repr__(self) -> str:
        """The broker endpoint stays out of logs, @spec PROTECTED-HOOK-LANE-2/3.

        redis-py 8.2 renders the live connection into its debug failure log.
        """
        return "PinnedConnection()"

    def _host_error(self) -> str:
        """Exception text names no endpoint, @spec PROTECTED-HOOK-LANE-2/3."""
        return "broker"

    def extract_connection_details(self) -> str:
        """Debug failure detail names no endpoint, @spec PROTECTED-HOOK-LANE-2/3."""
        return "broker connection"

    def _wrap_socket_with_ssl(self, sock: socket) -> ssl.SSLSocket:
        """@spec PROTECTED-HOOK-LANE-2/3 @spec PROTECTED-HOOK-SOURCE-9."""
        if self._watchdog is not None:
            try:
                self._watchdog.watch(sock)
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                raise ConnectionError("Broker metadata unavailable") from None
        secured: ssl.SSLSocket = super()._wrap_socket_with_ssl(sock)  # type: ignore[no-untyped-call]
        try:
            certificate = secured.getpeercert(binary_form=True)
            if not certificate:
                raise BrokerMetadataUnavailable()
            spki = (
                x509.load_der_x509_certificate(certificate)
                .public_key()
                .public_bytes(Encoding.DER, PublicFormat.SubjectPublicKeyInfo)
            )
            if not hmac.compare_digest(hashlib.sha256(spki).hexdigest(), self._expected_pin):
                raise BrokerMetadataUnavailable()
            return secured
        except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
            if self._watchdog is None or not self._watchdog.expired():
                _quit_quietly(secured)
            secured.close()
            raise ConnectionError("Broker metadata unavailable") from None

    def send_command(self, *args: Any, **kwargs: Any) -> None:
        """Every command first checks the budget, @spec PROTECTED-HOOK-SOURCE-9."""
        if self._watchdog is not None:
            try:
                self._watchdog.remaining()
            except BrokerMetadataUnavailable:
                raise ConnectionError("Broker metadata unavailable") from None
        super().send_command(*args, **kwargs)  # type: ignore[no-untyped-call]

    def disconnect(self, *args: Any, **kwargs: Any) -> None:
        """End the broker session, then close, @spec PROTECTED-HOOK-SOURCE-9.

        A disconnected budgeted reader never reconnects.
        """
        try:
            if self._sock is not None and (self._watchdog is None or not self._watchdog.expired()):
                _quit_quietly(self._sock)
            super().disconnect(*args, **kwargs)  # type: ignore[no-untyped-call]
        finally:
            if self._watchdog is not None:
                self._watchdog.release()

    def on_connect_check_health(self, check_health: bool = True) -> None:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        try:
            super().on_connect_check_health(check_health=check_health)
            self._identity()
        except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
            self.disconnect()
            raise ConnectionError("Broker metadata unavailable") from None

    def _identity(self) -> str:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        self.send_command("INFO", "server", check_health=False)
        info = parse_info(self.read_response())  # type: ignore[no-untyped-call]
        run_id = info.get("run_id")
        if type(run_id) is not str or run_id != self._expected_run_id:
            self.disconnect()
            raise BrokerMetadataUnavailable() from None
        return run_id


class AuthenticatedMetadataReader:
    """Closed metadata reader, @spec PROTECTED-HOOK-LANE-2/3/SOURCE-6."""

    __slots__ = ("__connection", "__lock", "__closed")
    __connection: _PinnedConnection
    __lock: Lock
    __closed: bool

    def __new__(cls) -> AuthenticatedMetadataReader:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        raise BrokerMetadataUnavailable() from None

    def __repr__(self) -> str:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        return "AuthenticatedMetadataReader()"

    @classmethod
    def connect(
        cls, manifest: Manifest, credential: MetadataReaderCredential, ca_pem: str
    ) -> AuthenticatedMetadataReader:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        connection: _PinnedConnection | None = None
        try:
            identity = _trusted_identity(manifest, credential, MetadataReaderCredential, ca_pem)
            connection = _PinnedConnection(identity, credential, ca_pem)
            connection.connect()  # type: ignore[no-untyped-call]
            reader = object.__new__(cls)
            reader.__connection = connection
            reader.__lock = Lock()
            reader.__closed = False
            return reader
        except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
            if connection is not None:
                connection.disconnect()
            raise BrokerMetadataUnavailable() from None

    def __identity(self) -> str:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        if self.__closed:
            raise BrokerMetadataUnavailable()
        return self.__connection._identity()

    def read_source(self, agent_id: str, hook: str) -> SourceState:
        """@spec PROTECTED-HOOK-LANE-3/SOURCE-6."""
        try:
            key = _source_key(agent_id, hook)
        except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
            raise BrokerMetadataUnavailable() from None
        with self.__lock:
            try:
                self.__identity()
                raw = _get(self.__connection, key)
                if raw is None:
                    return {"floor": 0, "operation_id": None, "active": None}
                return _decode_source(raw)
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def read_control(self, key: str) -> bytes | None:
        """@spec PROTECTED-HOOK-LANE-3."""
        if type(key) is not str or _CONTROL_KEY.fullmatch(key) is None:
            raise BrokerMetadataUnavailable() from None
        with self.__lock:
            try:
                self.__identity()
                return _get(self.__connection, key)
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def observe(self) -> BrokerObservation:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        with self.__lock:
            try:
                return _observe(self.__connection, self.__identity())
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def close(self) -> None:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        with self.__lock:
            if self.__closed:
                return
            self.__closed = True
            try:
                self.__connection.disconnect()
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                raise BrokerMetadataUnavailable() from None


class _PinnedWriterConnection(_PinnedConnection):
    """Writer socket: same pinning and budget, no INFO and never a second connect.

    The source writer role has no INFO authority, so the live run_id is left to
    the control reader that brackets every writer effect.
    @spec PROTECTED-HOOK-SOURCE-6 @spec PROTECTED-HOOK-LANE-3.
    """

    _connected_once = False

    def connect_check_health(self, *args: Any, **kwargs: Any) -> None:
        """Connect exactly once; a lost connection stays lost, @spec PROTECTED-HOOK-SOURCE-6."""
        if self._sock:
            return
        if self._connected_once:
            raise ConnectionError("Broker metadata unavailable")
        self._connected_once = True
        super().connect_check_health(*args, **kwargs)

    def on_connect_check_health(self, check_health: bool = True) -> None:
        """Handshake and authentication only, @spec PROTECTED-HOOK-SOURCE-6."""
        try:
            SSLConnection.on_connect_check_health(self, check_health=check_health)
        except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
            self.disconnect()
            raise ConnectionError("Broker metadata unavailable") from None


class _FenceClient:
    """The one EVAL surface SourceFence needs, over the pinned writer socket.

    @spec PROTECTED-HOOK-SOURCE-6.
    """

    __slots__ = ("_connection",)

    def __init__(self, connection: _PinnedWriterConnection) -> None:
        """@spec PROTECTED-HOOK-SOURCE-6."""
        self._connection = connection

    def eval(self, script: str, numkeys: int, *args: Any) -> Any:
        """@spec PROTECTED-HOOK-SOURCE-6."""
        self._connection.send_command("EVAL", script, numkeys, *args, check_health=False)
        return self._connection.read_response()


_FENCE_REFUSALS = (SourceFenceConflict, SourceFenceExhausted, SourceFenceInvalid)


class AuthenticatedSourceWriter:
    """Closed source writer: reserve, ordinary and protected publication and close only.

    It validates input, pins TLS and authenticates exactly as the metadata
    reader does and honors ``metadata_reader_budget``, but sends no INFO and
    never reconnects: any connection loss leaves it permanently unusable. A
    fence refusal (floor or operation mismatch, exhaustion, malformed record)
    is raised as the fence raises it; every other failure is the single safe
    error. @spec PROTECTED-HOOK-SOURCE-6 @spec PROTECTED-HOOK-SOURCE-7
    @spec PROTECTED-HOOK-LANE-3.
    """

    __slots__ = ("__connection", "__fence", "__lock", "__closed")
    __connection: _PinnedWriterConnection
    __fence: SourceFence
    __lock: Lock
    __closed: bool

    def __new__(cls) -> AuthenticatedSourceWriter:
        """@spec PROTECTED-HOOK-SOURCE-6."""
        raise BrokerMetadataUnavailable() from None

    def __repr__(self) -> str:
        """@spec PROTECTED-HOOK-SOURCE-6."""
        return "AuthenticatedSourceWriter()"

    @classmethod
    def connect(
        cls, manifest: Manifest, credential: SourceWriterCredential, ca_pem: str
    ) -> AuthenticatedSourceWriter:
        """@spec PROTECTED-HOOK-SOURCE-6 @spec PROTECTED-HOOK-LANE-3."""
        connection: _PinnedWriterConnection | None = None
        try:
            identity = _trusted_identity(manifest, credential, SourceWriterCredential, ca_pem)
            connection = _PinnedWriterConnection(identity, credential, ca_pem)
            connection.connect()  # type: ignore[no-untyped-call]
            writer = object.__new__(cls)
            writer.__connection = connection
            writer.__fence = SourceFence(_FenceClient(connection))  # type: ignore[arg-type]
            writer.__lock = Lock()
            writer.__closed = False
            return writer
        except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
            if connection is not None:
                connection.disconnect()
            raise BrokerMetadataUnavailable() from None

    def reserve_and_revoke(
        self,
        agent_id: str,
        hook: str,
        expected_floor: int,
        operation_id: str,
        min_generation: int,
    ) -> int:
        """@spec PROTECTED-HOOK-SOURCE-6/7."""
        with self.__lock:
            if self.__closed:
                raise BrokerMetadataUnavailable()
            try:
                return self.__fence.reserve_and_revoke(
                    agent_id, hook, expected_floor, operation_id, min_generation
                )
            except _FENCE_REFUSALS:
                raise
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def publish_ordinary(
        self,
        agent_id: str,
        hook: str,
        generation: int,
        operation_id: str,
        policy_fingerprint: str,
    ) -> bool:
        """@spec PROTECTED-HOOK-SOURCE-3/6/7."""
        with self.__lock:
            if self.__closed:
                raise BrokerMetadataUnavailable()
            try:
                return self.__fence.publish_ordinary(
                    agent_id, hook, generation, operation_id, policy_fingerprint
                )
            except _FENCE_REFUSALS:
                raise
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def publish_protected(
        self,
        agent_id: str,
        hook: str,
        generation: int,
        operation_id: str,
        policy_fingerprint: str,
    ) -> bool:
        """@spec PROTECTED-HOOK-SOURCE-6/7."""
        with self.__lock:
            if self.__closed:
                raise BrokerMetadataUnavailable()
            try:
                return self.__fence.publish_protected(
                    agent_id, hook, generation, operation_id, policy_fingerprint
                )
            except _FENCE_REFUSALS:
                raise
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def close(self) -> None:
        """@spec PROTECTED-HOOK-SOURCE-6."""
        with self.__lock:
            if self.__closed:
                return
            self.__closed = True
            try:
                self.__connection.disconnect()
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                raise BrokerMetadataUnavailable() from None


class _PinnedEnqueueConnection(_PinnedConnection):
    """Enqueue socket: reader pinning, budget and INFO run_id, connected exactly once.

    @spec PROTECTED-HOOK-LANE-3 @spec PROTECTED-HOOK-SOURCE-2.
    """

    _connected_once = False

    def connect_check_health(self, *args: Any, **kwargs: Any) -> None:
        """Connect exactly once; a lost connection stays lost, @spec PROTECTED-HOOK-LANE-3."""
        if self._sock:
            return
        if self._connected_once:
            raise ConnectionError("Broker metadata unavailable")
        self._connected_once = True
        super().connect_check_health(*args, **kwargs)


_INTENT_PREFIX = "protected:admission:intent:"
_INTENT_TYPES = {b"none": False, b"string": True}
_BINDING_PREFIX = "protected:admission:binding:"
_BINDING_MAXIMUM = 16384


class _AdmissionCommands:
    """The commands the admission facade issues, over the pinned enqueue socket only.

    Private: the facade receives it as its client and nothing exports it. Each
    command holds the enqueue client's lock; any failure other than a command
    error reply drops the connection for good, so a lost socket is never
    reopened. @spec PROTECTED-HOOK-ADMISSION-1 @spec PROTECTED-HOOK-LANE-3.
    """

    __slots__ = ("_connection", "_lock")

    def __init__(self, connection: _PinnedEnqueueConnection, lock: Lock) -> None:
        """@spec PROTECTED-HOOK-ADMISSION-1."""
        self._connection = connection
        self._lock = lock

    def __repr__(self) -> str:
        """@spec PROTECTED-HOOK-ADMISSION-1."""
        return "<admission commands>"

    def _call(self, *args: Any) -> Any:
        """@spec PROTECTED-HOOK-ADMISSION-1 @spec PROTECTED-HOOK-LANE-3."""
        with self._lock:
            try:
                self._connection.send_command(*args, check_health=False)
                return self._connection.read_response()
            except ResponseError:
                raise
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self._connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def get(self, key: str) -> Any:
        """@spec PROTECTED-HOOK-ADMISSION-4."""
        return self._call("GET", key)

    def eval(self, script: str, numkeys: int, *args: Any) -> Any:
        """@spec PROTECTED-HOOK-ADMISSION-4/5."""
        return self._call("EVAL", script, numkeys, *args)

    def zrange(self, key: str, start: int, end: int) -> Any:
        """@spec PROTECTED-HOOK-ADMISSION-5 @spec PROTECTED-HOOK-ADMISSION-6."""
        return self._call("ZRANGE", key, start, end)

    def sismember(self, key: str, member: str) -> Any:
        """Read only owed-repair membership, @spec PROTECTED-HOOK-LANE-6."""
        return self._call("SISMEMBER", key, member)

    def zcard(self, key: str) -> Any:
        """@spec PROTECTED-HOOK-LANE-4."""
        return self._call("ZCARD", key)

    def info(self, section: str) -> Any:
        """@spec PROTECTED-HOOK-ADMISSION-4 @spec PROTECTED-HOOK-LANE-2."""
        return parse_info(self._call("INFO", section))  # type: ignore[no-untyped-call]

    def time(self) -> tuple[int, int]:
        """@spec PROTECTED-HOOK-ADMISSION-4 @spec PROTECTED-HOOK-LANE-2."""
        clock: Any = self._call("TIME")
        if (
            type(clock) is not list
            or len(clock) != 2
            or any(type(value) is not bytes for value in clock)
            or any(re.fullmatch(rb"[0-9]+", value) is None for value in clock)
        ):
            raise BrokerMetadataUnavailable()
        return int(clock[0]), int(clock[1])


class AuthenticatedEnqueueClient:
    """Closed LANE-3 enqueue transport over one pinned, authenticated connection.

    It validates input, pins TLS, authenticates by name, verifies the live
    ``INFO server`` run_id on connection and before every operation as the
    metadata reader does, honors ``metadata_reader_budget`` and never
    reconnects: any connection loss leaves it permanently unusable. It exports
    the source and control reads and observation the shared authority
    evaluation uses, a presence check of one delivery's private intent key and
    ``close``; never a raw client or generic command. Every failure is the
    single safe error. @spec PROTECTED-HOOK-LANE-3 @spec PROTECTED-HOOK-SOURCE-2/8/9.
    """

    __slots__ = ("__connection", "__lock", "__closed")
    __connection: _PinnedEnqueueConnection
    __lock: Lock
    __closed: bool

    def __new__(cls) -> AuthenticatedEnqueueClient:
        """@spec PROTECTED-HOOK-LANE-3."""
        raise BrokerMetadataUnavailable() from None

    def __repr__(self) -> str:
        """@spec PROTECTED-HOOK-LANE-3."""
        return "AuthenticatedEnqueueClient()"

    @classmethod
    def connect(
        cls, manifest: Manifest, credential: EnqueueCredential, ca_pem: str
    ) -> AuthenticatedEnqueueClient:
        """@spec PROTECTED-HOOK-LANE-3."""
        connection: _PinnedEnqueueConnection | None = None
        try:
            identity = _trusted_identity(manifest, credential, EnqueueCredential, ca_pem)
            connection = _PinnedEnqueueConnection(identity, credential, ca_pem)
            connection.connect()  # type: ignore[no-untyped-call]
            client = object.__new__(cls)
            client.__connection = connection
            client.__lock = Lock()
            client.__closed = False
            return client
        except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
            if connection is not None:
                connection.disconnect()
            raise BrokerMetadataUnavailable() from None

    def __identity(self) -> str:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        if self.__closed:
            raise BrokerMetadataUnavailable()
        return self.__connection._identity()

    def read_source(self, agent_id: str, hook: str) -> SourceState:
        """@spec PROTECTED-HOOK-LANE-3/SOURCE-6."""
        try:
            key = _source_key(agent_id, hook)
        except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
            raise BrokerMetadataUnavailable() from None
        with self.__lock:
            try:
                self.__identity()
                raw = _get(self.__connection, key)
                if raw is None:
                    return {"floor": 0, "operation_id": None, "active": None}
                return _decode_source(raw)
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def read_control(self, key: str) -> bytes | None:
        """@spec PROTECTED-HOOK-LANE-3."""
        if type(key) is not str or _CONTROL_KEY.fullmatch(key) is None:
            raise BrokerMetadataUnavailable() from None
        with self.__lock:
            try:
                self.__identity()
                return _get(self.__connection, key)
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def observe(self) -> BrokerObservation:
        """@spec PROTECTED-HOOK-LANE-2/3."""
        with self.__lock:
            try:
                return _observe(self.__connection, self.__identity())
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def intent_present(self, identity: DeliveryIdentity) -> bool:
        """Whether one delivery's private intent key exists, reading no bytes.

        @spec PROTECTED-HOOK-SOURCE-8 @spec PROTECTED-HOOK-ADMISSION-2.
        """
        if type(identity) is not DeliveryIdentity:
            raise BrokerMetadataUnavailable() from None
        try:
            key = _INTENT_PREFIX + delivery_digest(identity)
        except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
            raise BrokerMetadataUnavailable() from None
        with self.__lock:
            try:
                self.__identity()
                self.__connection.send_command("TYPE", key, check_health=False)
                kind: Any = self.__connection.read_response()
                if type(kind) is not bytes or kind not in _INTENT_TYPES:
                    raise BrokerMetadataUnavailable()
                return _INTENT_TYPES[kind]
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def read_binding(self, event_id: str) -> bytes | None:
        """One event's binding (its envelope bytes), or None when absent.

        A plain GET on the retained session, never a write; only an opaque_ref
        event id names a binding key, refused before any command. The nomination
        route resolves a protected event through it.
        @spec AUTOMATED-REMEDIATION-6 @spec PROTECTED-HOOK-LANE-3.
        """
        try:
            _scalar(event_id, "opaque_ref")
            key = _BINDING_PREFIX + event_id
        except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
            raise BrokerMetadataUnavailable() from None
        with self.__lock:
            try:
                self.__identity()
                raw = _get(self.__connection, key)
                if raw is not None and len(raw) > _BINDING_MAXIMUM:
                    raise BrokerMetadataUnavailable()
                return raw
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None

    def admission(
        self, trusted_manifest: Manifest, *, trusted_max_readiness_ms: int, backlog_limit: int
    ) -> AtomicAdmission:
        """The admission facade bound to this connection, which this client owns.

        The facade constructs and closes no connection; closing this client
        ends it. It first confirms the live run_id. @spec PROTECTED-HOOK-ADMISSION-1
        @spec PROTECTED-HOOK-LANE-3.
        """
        with self.__lock:
            try:
                self.__identity()
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                self.__connection.disconnect()
                raise BrokerMetadataUnavailable() from None
        return AtomicAdmission(
            _AdmissionCommands(self.__connection, self.__lock),  # type: ignore[arg-type]
            trusted_manifest=trusted_manifest,
            trusted_max_readiness_ms=trusted_max_readiness_ms,
            backlog_limit=backlog_limit,
        )

    def close(self) -> None:
        """@spec PROTECTED-HOOK-LANE-3."""
        with self.__lock:
            if self.__closed:
                return
            self.__closed = True
            try:
                self.__connection.disconnect()
            except Exception:  # noqa: BLE001  Credential-bearing transport errors must stay redacted.
                raise BrokerMetadataUnavailable() from None
