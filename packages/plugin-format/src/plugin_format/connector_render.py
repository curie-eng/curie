"""Derive Kubernetes objects from a declared connector (ADR-0086).

This is the half of #1063 that deletes the bundle author's Kubernetes. Given a
``ConnectorSpec``, it produces the Deployment, Service, and the two
NetworkPolicies -- egress from the sandbox, ingress to the connector -- that
Curie previously expected every author to write by hand.

Deriving rather than documenting is the point. Two defects in the hand-written
version were hit in practice, and both are unrepresentable here:

1. **A NetworkPolicy naming a Service ClusterIP can never match.** kube-proxy
   DNATs the destination to a pod IP before NetworkPolicy is evaluated
   (netfilter runs ``nat`` before ``filter``), so an ``ipBlock`` of the
   ClusterIP is dead on arrival -- and the symptom is a bare connection
   refused. Worse, it *appears* to work on a cluster whose CNI ignores
   NetworkPolicy (minikube's default), so a broken rule and a correct one are
   indistinguishable until the bundle reaches a cluster that enforces. This
   renderer only ever emits a ``podSelector``, so the broken form cannot be
   written.

2. **Host-header validation.** Servers that guard against DNS rebinding
   (``mcp-grafana`` 0.17+) default their allowlist to loopback, so an
   in-cluster caller reaching them by Service DNS gets
   ``forbidden: host not allowed``. Curie names the Service, so Curie can
   supply every name the sandbox may dial -- see ``host_aliases``.

Hardening is applied here, not left to the author: non-root, read-only rootfs,
all capabilities dropped, resource bounds. An author cannot forget what they do
not write.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import re
from collections.abc import Collection
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import PurePosixPath
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

from .connectors import ADMITS_SELF, ConnectorSpec

# Service names are DNS labels, so 63 characters is the hard ceiling. Names that
# would exceed it are truncated and disambiguated with a digest rather than
# clipped, since clipping alone can collide two distinct connectors back
# together -- the exact failure this module's naming is meant to prevent.
_DNS_LABEL_MAX = 63
_DIGEST_LEN = 8

# The literal that joins the agent to the connector in `object_name` (#1116).
# It is a bare substring INSIDE one DNS label, not a structural separator: the
# rendered name has no field boundary, so the join point cannot be recovered
# from the result. `curie-a-mcp-b-mcp-c` reads equally well as
# (agent=`a-mcp-b`, connector=`c`) and (agent=`a`, connector=`b-mcp-c`), and
# both render byte-identical objects. Defined once so the rule below and the
# concatenation it guards cannot drift apart -- a second copy of this literal
# is how the guard silently stops matching what is actually rendered (#1446).
_JOIN = "-mcp-"


class AmbiguousObjectName(ValueError):
    """A name would make the rendered object name ambiguous (#1446).

    A named subclass rather than a bare ``ValueError`` on purpose. The two
    consumers that contain this failure -- the API's connector-manifest render
    and the runner's ``.mcp.json`` derivation -- have to catch exactly this
    condition and nothing else. Catching bare ``ValueError`` there would also
    swallow ordinary programming errors and degrade them into "mounted no
    connectors", which is the same silent, unlogged wrong-credential outcome
    this exception exists to prevent.
    """


def agent_forges_join(agent: str) -> bool:
    """Whether this agent name would forge a second ``-mcp-`` in the object name.

    The rule is NOT "the name contains ``-mcp-``", which is the fix the issue
    itself proposed and which does not close the hole: agent ``x-mcp`` with
    connector ``c`` and agent ``x`` with connector ``mcp-c`` both render
    ``curie-x-mcp-mcp-c``, while neither ``x-mcp`` nor ``mcp-c`` contains the
    delimiter as a substring at all. The property that matters is whether
    the name FORGES a second occurrence of the delimiter once the concatenation
    happens, so each side is tested against the half of the delimiter it abuts.

    The agent is immediately FOLLOWED by the join, so appending the join's
    leading dash is exactly what it will sit against. A trailing ``-mcp`` is
    therefore fatal here (``grafana-mcp`` + ``-mcp-c...`` completes a second
    join) while a LEADING ``mcp-`` is harmless (an alternative split of
    ``curie-mcp-x-mcp-c`` would leave an EMPTY agent, which no bundle can
    declare). That is the mirror image of ``connector_forges_join`` below, and
    the asymmetry reads like a bug until the derivation is done -- a symmetric
    rule would be wrong in both directions, over-refusing agent ``mcp-x`` and
    connector ``c-mcp`` and breaking working installs for no security gain.

    The RELEASE is deliberately not guarded by any equivalent predicate. A
    ``-mcp-`` on the release side cannot create an (agent, connector)
    ambiguity: every alternative split of ``grafana-mcp-acme-mcp-grafana``
    either leaves an empty agent or stops preserving the release prefix. The
    obvious-looking whole-string guard, ``base.count(_JOIN) == 1``, would refuse
    every deploy of a release literally named ``grafana-mcp``.

    The rule is SOUND, not exact. It never MISSES a collision -- that is the
    security property -- but under the validators' 40-character name cap it can
    refuse a name whose only alternative split would need a partner longer than
    the cap, i.e. a name for which no valid colliding partner exists. Refusing
    loudly at validation time is the correct direction of error for a name that
    is the sole binding between a sandbox and a credential.
    """

    return _JOIN in f"{agent}-"


def connector_forges_join(connector: str) -> bool:
    """Whether this connector name would forge a second ``-mcp-`` in the object name.

    The mirror of ``agent_forges_join``: the connector is PRECEDED by the join,
    so prepending the join's trailing dash is what it will sit against. A
    LEADING ``mcp-`` is fatal here, while a trailing ``-mcp`` is harmless --
    nothing follows the connector, so ``c-mcp`` has nothing to complete a second
    join with. ``kubernetes``, ``netpol-probe`` and ``grafana-mcp`` therefore
    stay renderable, which matters because the first two are the connector names
    this repo's own example bundles ship.

    See ``agent_forges_join`` for why the release is not guarded and why the
    rule is sound rather than exact.
    """

    return _JOIN in f"-{connector}"


# The port the caller proxy listens on in every hosted connector pod (ADR-0168
# decision 7), and the one it moves to when a server declares that port itself.
# Every example declares 8000.
CALLER_PROXY_PORT = 8480
CALLER_PROXY_ALTERNATE_PORT = 8481
CALLER_PROXY_CONTAINER = "caller-proxy"
_CALLER_PORT_NAME = "caller"
_PUBLIC_KEY_BYTES = 32
# The suffix of the Service that reaches a proxied connector's server directly.
_DIRECT_SUFFIX = "-direct"
_PULL_POLICIES = frozenset({"Always", "IfNotPresent", "Never"})
# A Secret name: a DNS subdomain.
_SECRET_NAME = re.compile(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*")
_SECRET_NAME_MAX = 253


@dataclass(frozen=True)
class ConnectorProxy:
    """What the render needs to put a caller proxy in front of a connector.

    ``public_keys`` is the current key first, then the previous one during a
    rotation, each the standard base64 of a 32-byte Ed25519 public key. The
    proxy admits a token either key verifies.

    The proxy runs from the worker image, so it pulls as the worker does:
    ``pull_policy`` and ``pull_secrets`` are the worker's, and ``None`` and
    ``()`` leave the cluster default.
    """

    image: str
    public_keys: tuple[str, ...]
    pull_policy: str | None = None
    pull_secrets: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.image.strip():
            raise ValueError("the connector proxy image is empty")
        if self.pull_policy is not None and self.pull_policy not in _PULL_POLICIES:
            raise ValueError(
                f"the connector proxy pull policy {self.pull_policy!r} is not one of "
                f"{', '.join(sorted(_PULL_POLICIES))}"
            )
        for name in self.pull_secrets:
            if len(name) > _SECRET_NAME_MAX or not _SECRET_NAME.fullmatch(name):
                raise ValueError(f"the connector proxy pull secret {name!r} is not a Secret name")
        if not self.public_keys:
            raise ValueError("the connector proxy has no caller public key")
        for text in self.public_keys:
            try:
                raw = base64.b64decode(text, validate=True)
            except (binascii.Error, ValueError):
                raise ValueError("a caller public key is not standard base64") from None
            if len(raw) != _PUBLIC_KEY_BYTES:
                raise ValueError(
                    f"a caller public key decodes to {len(raw)} bytes; an Ed25519 public "
                    f"key is {_PUBLIC_KEY_BYTES}"
                )


_GRANT_STORE_SCHEMES = frozenset({"redis", "rediss"})


@dataclass(frozen=True)
class GrantStore:
    """Where the caller proxy spends one-shot grants, and how it authenticates.

    ``address`` is a credential-free ``redis://`` or ``rediss://`` URL, and the
    proxy container gets it as a literal. The password never enters the
    rendered objects: the proxy reads it from ``secret_key`` of the Secret
    ``secret_name`` by ``secretKeyRef``. A username, a port and a database path
    are allowed in the address. No message here echoes the address, since a
    refused one may be refused for carrying a password.
    """

    address: str
    secret_name: str
    secret_key: str

    def __post_init__(self) -> None:
        try:
            parts = urlsplit(self.address)
            _ = parts.port  # parsing the port is the check
        except ValueError:
            raise ValueError("the grant store address is not a parsable URL") from None
        if parts.scheme not in _GRANT_STORE_SCHEMES:
            raise ValueError("the grant store address scheme is not redis or rediss")
        if not parts.hostname:
            raise ValueError("the grant store address has no host")
        if parts.password is not None:
            raise ValueError(
                "the grant store address carries a password; the password belongs in a Secret"
            )
        if parts.query or parts.fragment or "?" in self.address or "#" in self.address:
            raise ValueError("the grant store address carries a query or a fragment")
        name = self.secret_name
        if len(name) > _SECRET_NAME_MAX or not _SECRET_NAME.fullmatch(name):
            raise ValueError(f"the grant store Secret {name!r} is not a Secret name")
        if not self.secret_key:
            raise ValueError("the grant store Secret key is empty")


# ADR 0297: mounted paths and reserved env names for hosted connector workload proofs.
CONNECTOR_PROOF_CA_MOUNT_DIR = "/var/run/curie/connector-proof-ca"
CONNECTOR_PROOF_CA_MOUNT_PATH = f"{CONNECTOR_PROOF_CA_MOUNT_DIR}/ca.crt"
CONNECTOR_PROXY_IDENTITY_MOUNT_DIR = "/var/run/curie/connector-proxy-identity"
CONNECTOR_PROXY_IDENTITY_MOUNT_PATH = f"{CONNECTOR_PROXY_IDENTITY_MOUNT_DIR}/identity.json"
CONNECTOR_PROOF_EXCHANGE_PATH = "/v1/connector-proofs/exchange"
CONNECTOR_PROOF_ENV_PREFIX = "CURIE_CONNECTOR_PROOF_"
PROXY_KEY_GENERATION_ANNOTATION = "curie.dev/proxy-key-generation"
_PROXY_IDENTITY_SUFFIX = "-proxy-identity"
# ADR 0297 hosted peer calls: the calling connector's opaque peer-exchange
# credential, mounted read-only into its implementation alone.
CONNECTOR_PEER_ENV_PREFIX = "CURIE_CONNECTOR_PEER_"
CONNECTOR_PEER_CREDENTIAL_MOUNT_DIR = "/var/run/curie/connector-peer-credential"
CONNECTOR_PEER_CREDENTIAL_KEY = "credential"
CONNECTOR_PEER_CREDENTIAL_MOUNT_PATH = (
    f"{CONNECTOR_PEER_CREDENTIAL_MOUNT_DIR}/{CONNECTOR_PEER_CREDENTIAL_KEY}"
)
CONNECTOR_PEER_EXCHANGE_PATH = "/v1/connector-proofs/peer-exchange"
_PEER_CREDENTIAL_SUFFIX = "-peer-credential"
_AGENT_URN = re.compile(
    r"^urn:curie:agent:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}:"
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)
_CONFIGMAP_KEY = re.compile(r"^[A-Za-z0-9._-]+$")


def _canonical_uuid(text: str) -> bool:
    try:
        return bool(text) and text == str(UUID(text))
    except ValueError:
        return False


def _is_valid_issuer_urn(text: str) -> bool:
    prefix = "urn:curie:installation:"
    return text.startswith(prefix) and _canonical_uuid(text.removeprefix(prefix))


def _is_valid_connector_audience(text: str) -> bool:
    prefix = "urn:curie:connector:"
    if not text.startswith(prefix):
        return False
    tenant, separator, connector_id = text.removeprefix(prefix).partition(":")
    return bool(separator) and _canonical_uuid(tenant) and _canonical_uuid(connector_id)


def _is_valid_https_origin(text: str) -> bool:
    if not text or any(ch.isspace() or ord(ch) < 32 for ch in text):
        return False
    try:
        parts = urlsplit(text)
        _ = parts.port
    except ValueError:
        return False
    return (
        parts.scheme == "https"
        and bool(parts.hostname)
        and parts.username is None
        and parts.password is None
        and parts.path in ("", "/")
        and "?" not in text
        and "#" not in text
    )


def proxy_identity_secret_name(release: str, agent: str, connector: str) -> str:
    """Per-connector Secret carrying only the caller-proxy's signed exchange key."""

    return f"{object_name(release, agent, connector)}{_PROXY_IDENTITY_SUFFIX}"


def peer_credential_secret_name(release: str, agent: str, connector: str) -> str:
    """Per-connector Secret carrying only the implementation's peer-exchange credential."""

    return f"{object_name(release, agent, connector)}{_PEER_CREDENTIAL_SUFFIX}"


def _is_peer_url(text: str, *, mcp: bool) -> bool:
    if not text or any(ch.isspace() or ord(ch) < 32 for ch in text):
        return False
    try:
        parts = urlsplit(text)
        _ = parts.port
    except ValueError:
        return False
    return (
        parts.scheme in ("http", "https")
        and bool(parts.hostname)
        and parts.username is None
        and parts.password is None
        and "?" not in text
        and "#" not in text
        and (parts.path == "/mcp" if mcp else parts.path not in ("", "/"))
    )


@dataclass(frozen=True)
class PeerTarget:
    """A peer connector this connector's implementation may call (ADR 0297).

    ``name`` is ``<agent>/<connector>``; ``mcp_url`` is the peer's caller-proxy
    Service ``/mcp`` URL and ``upload_url`` its upload listener, if any.
    """

    name: str
    audience: str
    mcp_url: str
    upload_url: str | None = None

    def __post_init__(self) -> None:
        agent, separator, connector = self.name.partition("/")
        if not separator or not agent or not connector or "/" in connector:
            raise ValueError("a peer target name is <agent>/<connector>")
        if not _is_valid_connector_audience(self.audience):
            raise ValueError("a peer target audience must be a canonical connector URN")
        if not _is_peer_url(self.mcp_url, mcp=True):
            raise ValueError("a peer target MCP URL must be an http(s) URL ending in /mcp")
        if self.upload_url is not None and not _is_peer_url(self.upload_url, mcp=False):
            raise ValueError("a peer target upload URL must be an http(s) URL with a path")


@dataclass(frozen=True)
class PeerCaller:
    """A connector admitted to call this one as a peer, by audience and object names."""

    audience: str
    agent: str
    connector: str

    def __post_init__(self) -> None:
        if not _is_valid_connector_audience(self.audience):
            raise ValueError("a peer caller audience must be a canonical connector URN")
        if not self.agent or not self.connector:
            raise ValueError("a peer caller names its agent and connector")


@dataclass(frozen=True)
class ConnectorProof:
    """Operator workload proof settings rendered to proxy and receiver (ADR 0297).

    Carries only public routing and Secret-reference metadata; the per-connector
    proxy private key is generated where its Secret is created and never passes
    through this renderer or any API response.
    """

    issuer: str
    audience: str
    jwks_origin: str
    ca_configmap_name: str
    ca_configmap_key: str
    proxy_identity_secret_name: str
    proxy_key_generation: int = 1
    # ADR 0297 run 4: upstream MCP tool names whose calls also need a human
    # approval assertion, from the route bindings' ``proof_required_tools``.
    approval_tools: tuple[str, ...] = ()
    # ADR 0297 hosted peer calls. Targets are the peers this connector's
    # implementation may call, with the Secret holding its peer credential.
    # Callers are the connectors admitted to call this one, and peer admits
    # the agent URNs a peer token's originating agent must be one of.
    peer_targets: tuple[PeerTarget, ...] = ()
    peer_credential_secret_name: str | None = None
    peer_callers: tuple[PeerCaller, ...] = ()
    peer_admits: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        self._check_peers()
        if not isinstance(self.approval_tools, tuple) or any(
            not isinstance(tool, str) or not tool for tool in self.approval_tools
        ) or len(set(self.approval_tools)) != len(self.approval_tools):
            raise ValueError("connector proof approval tools must be distinct tool names")
        if not _is_valid_issuer_urn(self.issuer):
            raise ValueError("connector proof issuer must be a canonical installation URN")
        if not _is_valid_connector_audience(self.audience):
            raise ValueError("connector proof audience must be a canonical connector URN")
        if not _is_valid_https_origin(self.jwks_origin):
            raise ValueError("connector proof jwks_origin must be an HTTPS origin")
        if not is_secret_name(self.ca_configmap_name):
            raise ValueError("connector proof CA ConfigMap name is invalid")
        if not self.ca_configmap_key or not _CONFIGMAP_KEY.fullmatch(self.ca_configmap_key):
            raise ValueError("connector proof CA ConfigMap key is invalid")
        if not is_secret_name(self.proxy_identity_secret_name):
            raise ValueError("connector proxy identity Secret name is invalid")
        if type(self.proxy_key_generation) is not int or self.proxy_key_generation < 1:
            raise ValueError("connector proxy key generation must be a positive integer")

    def _check_peers(self) -> None:
        if not isinstance(self.peer_targets, tuple) or not all(
            isinstance(item, PeerTarget) for item in self.peer_targets
        ):
            raise ValueError("connector proof peer targets must be PeerTarget values")
        if len({item.name for item in self.peer_targets}) != len(self.peer_targets) or len(
            {item.audience for item in self.peer_targets}
        ) != len(self.peer_targets):
            raise ValueError("connector proof peer targets must be distinct")
        if bool(self.peer_targets) != (self.peer_credential_secret_name is not None):
            raise ValueError(
                "connector proof peer targets and the peer credential Secret go together"
            )
        if self.peer_credential_secret_name is not None and not is_secret_name(
            self.peer_credential_secret_name
        ):
            raise ValueError("connector peer credential Secret name is invalid")
        if not isinstance(self.peer_callers, tuple) or not all(
            isinstance(item, PeerCaller) for item in self.peer_callers
        ):
            raise ValueError("connector proof peer callers must be PeerCaller values")
        if len({item.audience for item in self.peer_callers}) != len(self.peer_callers):
            raise ValueError("connector proof peer callers must be distinct")
        if any(item.audience == self.audience for item in self.peer_callers) or any(
            item.audience == self.audience for item in self.peer_targets
        ):
            raise ValueError("a connector cannot be its own peer")
        if (
            not isinstance(self.peer_admits, tuple)
            or any(
                not isinstance(item, str) or _AGENT_URN.fullmatch(item) is None
                for item in self.peer_admits
            )
            or len(set(self.peer_admits)) != len(self.peer_admits)
        ):
            raise ValueError("connector proof peer admits must be distinct agent URNs")

    @property
    def normalized_origin(self) -> str:
        return self.jwks_origin.rstrip("/")

    @property
    def exchange_url(self) -> str:
        return f"{self.normalized_origin}{CONNECTOR_PROOF_EXCHANGE_PATH}"

    @property
    def peer_exchange_url(self) -> str:
        return f"{self.normalized_origin}{CONNECTOR_PEER_EXCHANGE_PATH}"


def caller_proxy_port(spec: ConnectorSpec) -> int:
    """The port the caller proxy takes in this connector's pod."""

    return CALLER_PROXY_ALTERNATE_PORT if spec.port == CALLER_PROXY_PORT else CALLER_PROXY_PORT


def resolved_admits(spec: ConnectorSpec, agent: str) -> list[str]:
    """The agent names this connector's proxy admits, with ``self`` resolved.

    A missing list is the deploying agent alone and ``[]`` is nobody (ADR-0168
    decision 7). ``self`` becomes ``agent``, the stored name the worker signs
    into the token, and a list naming both collapses to one entry.
    """

    if spec.admits is None:
        return [agent]
    admitted: list[str] = []
    for entry in spec.admits:
        name = agent if entry == ADMITS_SELF else entry
        if name not in admitted:
            admitted.append(name)
    return admitted


def sandbox_selector(release: str, app_name: str) -> dict[str, str]:
    """The pods Rail 1's default-deny egress selects, exactly.

    Must match the chart's own selector. Two failure modes if it does not:

    - Too NARROW and it selects nothing, so the allow widens nothing and the
      sandbox still cannot reach the connector (NetworkPolicy is additive; it
      can only add to what another permits -- ADR-0067).
    - Too BROAD -- e.g. keying only on ``component`` -- and it also selects the
      sandbox pods of every OTHER Curie release in the namespace, granting them
      egress to a connector that is not theirs. That is a cross-release leak,
      and it is silent.

    ``instance`` is the Helm release, ``name`` is nameOverride; they differ
    whenever a release is installed under a different name than the app.
    """

    return {
        "app.kubernetes.io/name": app_name,
        "app.kubernetes.io/instance": release,
        "app.kubernetes.io/component": "runner-sandbox",
    }


def object_name(release: str, agent: str, connector: str) -> str:
    """Kubernetes object name for a connector. Stable and derivable.

    Scoped to the AGENT, not just the release. Curie runs many agents per
    release, so a release-scoped name means two agents that each declare a
    connector called ``grafana`` render byte-identical objects and silently
    overwrite one another -- with different images, different env, and a
    different credential. The dev-tier agent ends up pointed at the prod
    endpoint holding the prod token, and nothing errors (#1116).

    It also makes pruning safe. Objects are pruned by an owner label; with
    colliding names, ownership silently transfers to whoever deployed last, and
    one agent removing a connector deletes another agent's running server.

    Fails closed on a name that forges a second ``-mcp-`` (#1446). #1116 made
    names distinct per (release, agent, connector) but the join it introduced is
    a bare substring, so two DIFFERENT tuples could still render one Service,
    one Deployment, both NetworkPolicies and -- worst -- one
    ``app.kubernetes.io/name``, which IS the pod selector. That selector is what
    both NetworkPolicies and the Service bind to, and the caller proxy's
    ``admits`` list rides in the Deployment it names (ADR-0168 decision 7), so a
    collision hands one agent another agent's production token with nothing
    logged.

    Raising, rather than quietly deriving some other unique name, is what keeps
    the other half of this function's contract intact. "Stable and derivable"
    means every name that renders today renders byte-identically tomorrow; a
    disambiguating rename would orphan every live Service, Deployment and
    NetworkPolicy under a name nothing reconciles any more -- still running,
    still holding its credential -- while a fresh set came up beside it.
    """

    # BEFORE `base` is built, and before the length check below, deliberately.
    # The truncate-with-digest branch looks like it would disambiguate these and
    # cannot: the digest is taken over `base`, and a forging pair produces the
    # SAME `base` from both tuples, hence the same sha256 and the same
    # truncation. It reproduces the collision byte for byte rather than breaking
    # it. The agent is checked FIRST so a name offending on both sides reports
    # the agent deterministically, instead of an incidentally ordered message.
    if agent_forges_join(agent):
        raise AmbiguousObjectName(
            f"agent `{agent}` would forge a second `{_JOIN}` in the connector object "
            f"name `<release>-<agent>{_JOIN}<connector>`, so a different "
            "agent/connector pair would render the same Service, Deployment, both "
            "NetworkPolicies and the same `app.kubernetes.io/name` pod selector -- "
            "one agent's sandbox would reach the other's connector and the credential "
            "bound to it (ADR-0086). Rename the agent."
        )
    if connector_forges_join(connector):
        raise AmbiguousObjectName(
            f"connector `{connector}` would forge a second `{_JOIN}` in the connector "
            f"object name `<release>-<agent>{_JOIN}<connector>`, so a different "
            "agent/connector pair would render the same Service, Deployment, both "
            "NetworkPolicies and the same `app.kubernetes.io/name` pod selector -- "
            "one agent's sandbox would reach the other's connector and the credential "
            "bound to it (ADR-0086). Rename the connector."
        )
    base = f"{release}-{agent}{_JOIN}{connector}"
    if len(base) <= _DNS_LABEL_MAX:
        return base
    # Truncate WITH a digest of the full name: clipping alone would map two long
    # names that share a prefix onto the same object, reintroducing the very
    # collision this function exists to prevent.
    digest = hashlib.sha256(base.encode()).hexdigest()[:_DIGEST_LEN]
    keep = _DNS_LABEL_MAX - _DIGEST_LEN - 1
    return f"{base[:keep].rstrip('-')}-{digest}"


def direct_service_name(release: str, agent: str, connector: str) -> str:
    """The name of the Service that reaches a proxied connector's server directly.

    ``object_name`` with ``-direct`` appended. A name that would pass the DNS
    label limit keeps the suffix and is shortened with a digest of the whole
    name, as ``object_name`` shortens its own.
    """

    base = f"{object_name(release, agent, connector)}{_DIRECT_SUFFIX}"
    if len(base) <= _DNS_LABEL_MAX:
        return base
    digest = hashlib.sha256(base.encode()).hexdigest()[:_DIGEST_LEN]
    keep = _DNS_LABEL_MAX - len(_DIRECT_SUFFIX) - _DIGEST_LEN - 1
    return f"{base[:keep].rstrip('-')}-{digest}{_DIRECT_SUFFIX}"


def shadows_a_direct_service(connector: str, hosted: Collection[str]) -> bool:
    """Whether this connector's object name is a hosted sibling's direct Service name.

    Connector ``x-direct`` and the direct Service of sibling ``x`` render one
    name, so the two would overwrite a single Service.
    """

    return connector.endswith(_DIRECT_SUFFIX) and connector[: -len(_DIRECT_SUFFIX)] in hosted


def service_dns(release: str, agent: str, connector: str, namespace: str) -> str:
    return f"{object_name(release, agent, connector)}.{namespace}.svc.cluster.local"


def host_aliases(release: str, agent: str, connector: str, namespace: str, port: int) -> list[str]:
    """Every name the sandbox might use to reach this connector.

    Passed to servers that validate the Host header. Curie created the Service,
    so Curie knows the full set -- the author would have had to guess it, and
    guessing wrong yields ``forbidden: host not allowed`` with no hint.
    """

    short = object_name(release, agent, connector)
    return [
        f"{short}:{port}",
        f"{short}.{namespace}:{port}",
        f"{service_dns(release, agent, connector, namespace)}:{port}",
    ]


def render_service(
    release: str,
    agent: str,
    connector: str,
    spec: ConnectorSpec,
    proxy: ConnectorProxy | None = None,
) -> dict[str, Any]:
    """The Service the sandbox dials. It keeps ``spec.port``, so the URL and the
    allowed hosts do not move; with a proxy it lands on the proxy's port."""

    name = object_name(release, agent, connector)
    target = _CALLER_PORT_NAME if proxy is not None else "http"
    return {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": name, "labels": _labels(release, agent, connector)},
        "spec": {
            "type": "ClusterIP",
            "selector": _labels(release, agent, connector),
            "ports": [{"name": "http", "port": spec.port, "targetPort": target}],
        },
    }


def render_direct_service(
    release: str, agent: str, connector: str, spec: ConnectorSpec
) -> dict[str, Any]:
    """The Service that reaches a proxied connector's server itself (ADR-0168 decision 7).

    For callers that are not agents, such as a keep-alive Job. It selects the
    same pods on ``spec.port``, which neither rendered NetworkPolicy opens, so
    only an operator-applied peer-ingress policy naming that port admits a
    caller through it.
    """

    return {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {
            "name": direct_service_name(release, agent, connector),
            "labels": _labels(release, agent, connector),
        },
        "spec": {
            "type": "ClusterIP",
            "selector": _labels(release, agent, connector),
            "ports": [{"name": "http", "port": spec.port, "targetPort": "http"}],
        },
    }


# Placeholders an author may write in `args`/`env`, substituted at render with
# values only Curie can know. Declared here and re-exported for the validator,
# so the accepted set and the substituted set cannot drift apart.
PLACEHOLDERS = (
    "CURIE_ALLOWED_HOSTS",
    "CURIE_CONNECTOR_HOST",
    "CURIE_CONNECTOR_PORT",
    "CURIE_CONNECTOR_URL",
)


def substitutions(
    release: str, agent: str, connector: str, namespace: str, port: int
) -> dict[str, str]:
    """What each ``${CURIE_*}`` placeholder expands to for this connector.

    Every value here is one the AUTHOR cannot know: they are all derived from
    the Service name Curie invents, which embeds the release, the agent, and
    the namespace, and which differs per agent since #1116. A bundle deployed
    as two agents needs two different answers from the same file.
    """

    short = object_name(release, agent, connector)
    return {
        # Servers that guard against DNS rebinding default their allowlist to
        # loopback, so an in-cluster caller reaching them by Service DNS gets
        # `forbidden: host not allowed` (ADR-0086). All three forms, because
        # which one the sandbox dials depends on how the URL was written.
        "CURIE_ALLOWED_HOSTS": ",".join(host_aliases(release, agent, connector, namespace, port)),
        "CURIE_CONNECTOR_HOST": short,
        "CURIE_CONNECTOR_PORT": str(port),
        "CURIE_CONNECTOR_URL": f"http://{service_dns(release, agent, connector, namespace)}:{port}",
    }


def substitute(value: str, subs: dict[str, str]) -> str:
    """Expand ``${CURIE_*}`` placeholders in one arg or env value."""

    for key, replacement in subs.items():
        value = value.replace(f"${{{key}}}", replacement)
    return value


# Placeholders a `SecretRef.from_secret` may carry. Deliberately one, and
# disjoint from `PLACEHOLDERS`: a Secret name is chosen by the operator who
# provisions it out of band, so the only thing worth varying is which agent
# reads it. One bundle deployed as `foo` and `foo-dev` in one namespace then
# references `example-read-foo` and `example-read-foo-dev`. Re-exported for the
# validator, so the accepted set and the substituted set are one list.
SECRET_REF_PLACEHOLDERS = ("CURIE_AGENT",)


def is_secret_name(name: str) -> bool:
    """Whether ``name`` is a Kubernetes Secret name (a DNS-1123 subdomain)."""

    return len(name) <= _SECRET_NAME_MAX and bool(_SECRET_NAME.fullmatch(name))


def is_service_account_name(name: str) -> bool:
    """Whether ``name`` is a Kubernetes ServiceAccount name.

    The API server validates a ServiceAccount name as a DNS-1123 subdomain, the
    same grammar as a Secret name.
    """

    return is_secret_name(name)


def referenced_secret_name(from_secret: str, agent: str) -> str:
    """The Secret a ``SecretRef`` points at when deployed as ``agent``.

    A literal ``from_secret`` is returned unchanged, exactly as before
    ``${CURIE_AGENT}`` existed. The validator proves a templated one expands to
    a Secret name for every valid agent name; the agent arrives separately
    here, so the expansion is checked again rather than handing the API server
    a name it refuses at apply.
    """

    if "${" not in from_secret:
        return from_secret
    name = substitute(from_secret, {"CURIE_AGENT": agent})
    if not is_secret_name(name):
        raise ValueError(
            f"`from_secret: {from_secret}` expands to `{name}` for agent `{agent}`, "
            "which is not a Kubernetes Secret name (lowercase alphanumeric, `-` or "
            f"`.`, starting and ending alphanumeric, at most {_SECRET_NAME_MAX} "
            "characters). Rename the agent or the Secret template."
        )
    return name


def _readiness_probe(port: str = "http") -> dict[str, Any]:
    """``tcpSocket`` on the named container port.

    Without a declared ``readiness_path`` the probe checks the one thing every
    MCP server must do: accept a connection on its port. That
    catches a server that hangs before binding, fails to bind, or listens on
    the wrong port (#3058). The caller proxy gets the same probe on its own
    port, because with a proxy that is the port the Service targets.
    """

    return {
        "tcpSocket": {"port": port},
        "initialDelaySeconds": 2,
        "periodSeconds": 10,
        "timeoutSeconds": 3,
        "failureThreshold": 3,
    }


def _server_readiness_probe(spec: ConnectorSpec) -> dict[str, Any]:
    """The server container's probe: ``httpGet`` on a declared path, else TCP.

    Exactly one handler either way, because the API server refuses a probe
    that carries two.
    """

    if spec.readiness_path is None:
        return _readiness_probe()
    return {
        "httpGet": {"path": spec.readiness_path, "port": "http"},
        "initialDelaySeconds": 2,
        "periodSeconds": 10,
        "timeoutSeconds": 5,
        "failureThreshold": 3,
    }


def render_deployment(
    release: str,
    agent: str,
    namespace: str,
    connector: str,
    spec: ConnectorSpec,
    secret_name: str,
    proxy: ConnectorProxy | None = None,
    gated_tools: tuple[str, ...] = (),
    grant_store: GrantStore | None = None,
    service_account: str | None = None,
    proof: ConnectorProof | None = None,
) -> dict[str, Any]:
    if service_account is not None and not is_service_account_name(service_account):
        raise ValueError(
            f"service_account {service_account!r} for connector {connector!r} is not a "
            "Kubernetes ServiceAccount name (lowercase alphanumeric, `-` or `.`, starting "
            f"and ending alphanumeric, at most {_SECRET_NAME_MAX} characters)"
        )
    if proof is not None:
        if proxy is None:
            raise ValueError(
                "hosted_connector_requires_caller_key: proof-required hosted connector "
                "requires a caller proxy"
            )
        if not spec.workload_proof_verification:
            raise ValueError(
                f"connector_proof_receiver_unsupported: connector {connector!r} must declare "
                "workload_proof_verification: true in connectors.yaml before proof_required "
                "can be enabled"
            )
        _check_proof_bundle_conflicts(connector, spec)
        ungated = [
            tool
            for tool in proof.approval_tools
            if not any(
                fnmatchcase(candidate, pattern)
                for pattern in gated_tools
                for candidate in (f"{connector}/{tool}", f"mcp__{connector}__{tool}")
            )
        ]
        if ungated:
            raise ValueError(
                f"connector_approval_proof_ungated: connector {connector!r} requires approval "
                f"proof for {', '.join(sorted(ungated))}, which no approval gate covers"
            )
    name = object_name(release, agent, connector)
    subs = substitutions(release, agent, connector, namespace, spec.port)
    env: list[dict[str, Any]] = [
        {"name": k, "value": substitute(v, subs)} for k, v in sorted(spec.env.items())
    ]
    # Declared secrets arrive by reference, never as literals in the manifest.
    # A declared secret points either at the Secret Curie owns for this agent,
    # or at one provisioned out of band (#1163), whose name may carry
    # `${CURIE_AGENT}` so each agent reads its own. Both render the same shape --
    # a secretKeyRef, never a literal -- so the container cannot tell them
    # apart and nothing downstream needs to.
    for declared in spec.secrets:
        if isinstance(declared, str):
            env.append(
                {
                    "name": declared,
                    "valueFrom": {
                        "secretKeyRef": {
                            "name": secret_name,
                            "key": declared,
                            "optional": False,
                        }
                    },
                }
            )
        else:
            env.append(
                {
                    "name": declared.name,
                    "valueFrom": {
                        "secretKeyRef": {
                            "name": referenced_secret_name(declared.from_secret, agent),
                            "key": declared.secret_key(),
                            # Not optional: a referenced Secret that does not
                            # exist must stop the pod, not start it without the
                            # credential and 401 on every call.
                            "optional": False,
                        }
                    },
                }
            )
    # `config` names are per-agent settings from the same per-agent Secret.
    # Same delivery as a plain secret; only the credential handling differs,
    # and that lives in the Bearer derivation, not here.
    for config_name in spec.config:
        env.append(
            {
                "name": config_name,
                "valueFrom": {
                    "secretKeyRef": {
                        "name": secret_name,
                        "key": config_name,
                        "optional": False,
                    }
                },
            }
        )
    # secret_files project the SAME per-agent Secret as a file instead of an
    # env var, for servers that authenticate from disk (#1402). One volume per
    # file so each carries only its own key: a single volume with several items
    # would put every credential in one directory, and a server that reads a
    # directory would see the others.
    volumes: list[dict[str, Any]] = []
    volume_mounts: list[dict[str, Any]] = []
    for index, (secret_key, mount_path) in enumerate(sorted(spec.secret_files.items())):
        vol = f"secret-file-{index}"
        volumes.append(
            {
                "name": vol,
                "secret": {
                    "secretName": secret_name,
                    "items": [{"key": secret_key, "path": PurePosixPath(mount_path).name}],
                    # 0440, not 0400, and paired with the pod's fsGroup below.
                    # Secret volume files are owned by root:fsGroup -- NOT by
                    # runAsUser -- so an owner-only 0400 is unreadable by the
                    # 65532 the container actually runs as, and the server dies
                    # with `permission denied` on a file that is right there.
                    # Group-readable plus a matching fsGroup is the narrowest
                    # mode that a non-root container can actually open.
                    "defaultMode": 0o440,
                    # Not optional, matching `secrets:` -- a missing key must
                    # stop the pod rather than start a server that 401s on every
                    # call.
                    "optional": False,
                },
            }
        )
        volume_mounts.append(
            {
                "name": vol,
                "mountPath": mount_path,
                "subPath": PurePosixPath(mount_path).name,
                "readOnly": True,
            }
        )

    # A declared scratch volume (#5415): disk-backed, so it never counts
    # against the memory limit, bounded by its sizeLimit, and writable on the
    # server container alone. An emptyDir is world-writable, so the non-root
    # user writes it without the fsGroup that secret files need.
    if spec.scratch is not None:
        volumes.append({"name": "scratch", "emptyDir": {"sizeLimit": spec.scratch.size_limit}})
        volume_mounts.append({"name": "scratch", "mountPath": spec.scratch.path})

    if proof is not None:
        env.extend(
            [
                {"name": "CURIE_CONNECTOR_PROOF_REQUIRED", "value": "true"},
                {"name": "CURIE_CONNECTOR_PROOF_ISSUER", "value": proof.issuer},
                {"name": "CURIE_CONNECTOR_PROOF_AUDIENCE", "value": proof.audience},
                {"name": "CURIE_CONNECTOR_PROOF_JWKS_ORIGIN", "value": proof.normalized_origin},
                {"name": "CURIE_CONNECTOR_PROOF_CA_FILE", "value": CONNECTOR_PROOF_CA_MOUNT_PATH},
            ]
        )
        if proof.approval_tools:
            env.append(
                {
                    "name": "CURIE_CONNECTOR_PROOF_APPROVAL_TOOLS",
                    "value": json.dumps(sorted(proof.approval_tools), separators=(",", ":")),
                }
            )
        if proof.peer_callers:
            # The receiver checks a peer token's subject against these.
            env.append(
                {
                    "name": "CURIE_CONNECTOR_PROOF_PEER_CALLERS",
                    "value": json.dumps(
                        sorted(item.audience for item in proof.peer_callers),
                        separators=(",", ":"),
                    ),
                }
            )
        if proof.peer_targets:
            env.extend(
                [
                    {
                        "name": "CURIE_CONNECTOR_PEER_CREDENTIAL_FILE",
                        "value": CONNECTOR_PEER_CREDENTIAL_MOUNT_PATH,
                    },
                    {
                        "name": "CURIE_CONNECTOR_PEER_EXCHANGE_URL",
                        "value": proof.peer_exchange_url,
                    },
                    {
                        "name": "CURIE_CONNECTOR_PEER_TARGETS",
                        "value": json.dumps(
                            {
                                item.name: {
                                    "audience": item.audience,
                                    "mcp_url": item.mcp_url,
                                    "upload_url": item.upload_url,
                                }
                                for item in proof.peer_targets
                            },
                            separators=(",", ":"),
                            sort_keys=True,
                        ),
                    },
                ]
            )
            assert proof.peer_credential_secret_name is not None
            volumes.append(
                {
                    "name": "connector-peer-credential",
                    "secret": {
                        "secretName": proof.peer_credential_secret_name,
                        "items": [
                            {
                                "key": CONNECTOR_PEER_CREDENTIAL_KEY,
                                "path": CONNECTOR_PEER_CREDENTIAL_KEY,
                            }
                        ],
                        "defaultMode": 0o440,
                        "optional": False,
                    },
                }
            )
            # Mounted as a directory, not a subPath, so a rotated credential
            # reaches the running implementation. The server alone mounts it.
            volume_mounts.append(
                {
                    "name": "connector-peer-credential",
                    "mountPath": CONNECTOR_PEER_CREDENTIAL_MOUNT_DIR,
                    "readOnly": True,
                }
            )
        volumes.append(
            {
                "name": "connector-proof-ca",
                "configMap": {
                    "name": proof.ca_configmap_name,
                    "items": [{"key": proof.ca_configmap_key, "path": "ca.crt"}],
                    "optional": False,
                },
            }
        )
        volumes.append(
            {
                "name": "connector-proxy-identity",
                "secret": {
                    "secretName": proof.proxy_identity_secret_name,
                    "items": [{"key": "identity.json", "path": "identity.json"}],
                    "defaultMode": 0o440,
                    "optional": False,
                },
            }
        )
        # Mount ONLY the public CA bundle into the connector server container;
        # the proxy identity Secret is mounted exclusively into caller-proxy.
        volume_mounts.append(
            {
                "name": "connector-proof-ca",
                "mountPath": CONNECTOR_PROOF_CA_MOUNT_PATH,
                "subPath": "ca.crt",
                "readOnly": True,
            }
        )

    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": name, "labels": _labels(release, agent, connector)},
        "spec": {
            "replicas": 1,
            "selector": {"matchLabels": _labels(release, agent, connector)},
            "template": {
                "metadata": {
                    "labels": _labels(release, agent, connector),
                    **(
                        {
                            "annotations": {
                                PROXY_KEY_GENERATION_ANNOTATION: str(proof.proxy_key_generation)
                            }
                        }
                        if proof is not None
                        else {}
                    ),
                },
                "spec": {
                    # Hardened by construction. The author never writes this, so
                    # the author cannot omit it.
                    "securityContext": {
                        "runAsNonRoot": True,
                        "runAsUser": 65532,
                        "seccompProfile": {"type": "RuntimeDefault"},
                        # Only when a secret is projected as a file: it makes
                        # the kubelet chgrp the volume so the non-root user can
                        # read a 0440 credential. Omitted otherwise, because
                        # fsGroup applies to every volume in the pod and there
                        # is no reason to widen ownership for a connector that
                        # mounts nothing.
                        **({"fsGroup": 65532} if (spec.secret_files or proof is not None) else {}),
                    },
                    "containers": [
                        {
                            "name": "server",
                            "image": spec.image,
                            "args": [substitute(a, subs) for a in spec.args],
                            "env": env,
                            **({"volumeMounts": volume_mounts} if volume_mounts else {}),
                            "ports": [{"name": "http", "containerPort": spec.port}],
                            # Without a probe, Ready means only "the process
                            # started", so a server that hangs, fails to bind,
                            # or listens on the wrong port stays Available and
                            # CurieConnectorNotReady can never see it (#3058).
                            # Readiness only, never liveness: a slow upstream
                            # leaves the Service, it is not restarted in a loop.
                            "readinessProbe": _server_readiness_probe(spec),
                            "securityContext": {
                                "allowPrivilegeEscalation": False,
                                "readOnlyRootFilesystem": True,
                                "capabilities": {"drop": ["ALL"]},
                            },
                            "resources": spec.server_resources(),
                        },
                        *(
                            [
                                _proxy_container(
                                    agent,
                                    connector,
                                    spec,
                                    proxy,
                                    gated_tools=gated_tools,
                                    grant_store=grant_store,
                                    proof=proof,
                                )
                            ]
                            if proxy is not None
                            else []
                        ),
                    ],
                    **({"volumes": volumes} if volumes else {}),
                    # An operator-named ServiceAccount, for a connector whose
                    # projected token is its cloud identity. Absent, the pod
                    # runs as `default` and the render is unchanged. Token
                    # mounting stays the ServiceAccount's own setting. The
                    # deprecated alias is declared too, so that a later apply
                    # without either field removes both: the API server fills
                    # the alias on write, and an alias this field manager does
                    # not own survives the apply and restores the name.
                    **(
                        {"serviceAccountName": service_account, "serviceAccount": service_account}
                        if service_account is not None
                        else {}
                    ),
                    **(
                        {"imagePullSecrets": [{"name": name} for name in proxy.pull_secrets]}
                        if proxy is not None and proxy.pull_secrets
                        else {}
                    ),
                },
            },
        },
    }


def _paths_overlap(left: str, right: str) -> bool:
    a = left.rstrip("/") or "/"
    b = right.rstrip("/") or "/"
    return a == b or a.startswith(b + "/") or b.startswith(a + "/")


def _check_proof_bundle_conflicts(connector: str, spec: ConnectorSpec) -> None:
    """Refuse bundle declarations that would shadow operator proof configuration."""

    declared_names = (
        list(spec.env)
        + [item if isinstance(item, str) else item.name for item in spec.secrets]
        + list(spec.config)
    )
    for name in declared_names:
        if name.startswith((CONNECTOR_PROOF_ENV_PREFIX, CONNECTOR_PEER_ENV_PREFIX)):
            raise ValueError(
                f"connector_proof_config_conflict: connector {connector!r} may not declare "
                f"operator-managed proof environment variable {name!r}"
            )
    for managed in (CONNECTOR_PROOF_CA_MOUNT_DIR, CONNECTOR_PEER_CREDENTIAL_MOUNT_DIR):
        for mount in spec.secret_files.values():
            if _paths_overlap(mount, managed):
                raise ValueError(
                    f"connector_proof_config_conflict: connector {connector!r} secret_files "
                    f"path {mount!r} overlaps operator-managed mount {managed!r}"
                )
        if spec.scratch is not None and _paths_overlap(spec.scratch.path, managed):
            raise ValueError(
                f"connector_proof_config_conflict: connector {connector!r} scratch path "
                f"{spec.scratch.path!r} overlaps operator-managed mount {managed!r}"
            )


def _proxy_container(
    agent: str,
    connector: str,
    spec: ConnectorSpec,
    proxy: ConnectorProxy,
    *,
    gated_tools: tuple[str, ...] = (),
    grant_store: GrantStore | None = None,
    proof: ConnectorProof | None = None,
) -> dict[str, Any]:
    """The caller proxy: it checks each request's token and forwards to the server.

    Every value is a literal except the grant store password, which arrives by
    ``secretKeyRef`` so no credential is written into the Deployment, its
    ReplicaSets or its Pods. The public keys are public, the grant store
    address carries no password, and the proxy holds no key that can mint. The
    hardening and the bounds match the server's; 128Mi is roughly three times
    the proxy's measured peak.
    """

    port = caller_proxy_port(spec)
    env: list[dict[str, Any]] = [
        {"name": "CURIE_CALLER_PROXY_PORT", "value": str(port)},
        {"name": "CURIE_CALLER_PROXY_UPSTREAM_PORT", "value": str(spec.port)},
        {"name": "CURIE_CALLER_PROXY_PUBLIC_KEYS", "value": ",".join(proxy.public_keys)},
        {
            "name": "CURIE_CALLER_PROXY_ADMITS",
            "value": json.dumps(resolved_admits(spec, agent), separators=(",", ":")),
        },
        {"name": "CURIE_CALLER_PROXY_CONNECTOR", "value": connector},
    ]
    if gated_tools:
        env.append(
            {
                "name": "CURIE_CALLER_PROXY_GATED_TOOLS",
                "value": json.dumps(list(gated_tools), separators=(",", ":")),
            }
        )
    if grant_store is not None:
        # The address stays a `value` entry, as it always was, so a live
        # Deployment never flips one entry between `value` and `valueFrom`.
        env.append({"name": "CURIE_CALLER_PROXY_GRANT_STORE", "value": grant_store.address})
        env.append(
            {
                "name": "CURIE_CALLER_PROXY_GRANT_STORE_PASSWORD",
                "valueFrom": {
                    "secretKeyRef": {
                        "name": grant_store.secret_name,
                        "key": grant_store.secret_key,
                        "optional": False,
                    }
                },
            }
        )
    # ADR 0229: the Host presented on admitted requests only. The server
    # and both Services render unchanged, so a direct caller keeps its Host.
    if spec.proxy_upstream_host is not None:
        env.append({"name": "CURIE_CALLER_PROXY_UPSTREAM_HOST", "value": spec.proxy_upstream_host})
    # ADR 0240 decision 3. `callers` stays out: the proxy cannot tell one
    # sandbox process from another, so the runner enforces it.
    if spec.routes:
        env.append(
            {
                "name": "CURIE_CALLER_PROXY_ROUTES",
                "value": json.dumps(
                    [
                        {
                            "path": route.path,
                            "methods": list(route.methods),
                            "max_body_bytes": route.max_body_bytes,
                        }
                        for route in spec.routes
                    ],
                    separators=(",", ":"),
                ),
            }
        )
    proxy_mounts: list[dict[str, Any]] = []
    if proof is not None:
        env.extend(
            [
                {"name": "CURIE_CALLER_PROXY_PROOF_REQUIRED", "value": "true"},
                {"name": "CURIE_CALLER_PROXY_PROOF_ISSUER", "value": proof.issuer},
                {"name": "CURIE_CALLER_PROXY_PROOF_AUDIENCE", "value": proof.audience},
                {"name": "CURIE_CALLER_PROXY_PROOF_EXCHANGE_URL", "value": proof.exchange_url},
                {
                    "name": "CURIE_CALLER_PROXY_PROOF_CA_FILE",
                    "value": CONNECTOR_PROOF_CA_MOUNT_PATH,
                },
                {
                    "name": "CURIE_CALLER_PROXY_PROOF_IDENTITY_FILE",
                    "value": CONNECTOR_PROXY_IDENTITY_MOUNT_PATH,
                },
            ]
        )
        if proof.approval_tools:
            env.append(
                {
                    "name": "CURIE_CALLER_PROXY_PROOF_APPROVAL_TOOLS",
                    "value": json.dumps(sorted(proof.approval_tools), separators=(",", ":")),
                }
            )
        if proof.peer_callers:
            env.extend(
                [
                    {
                        "name": "CURIE_CALLER_PROXY_PEER_CALLERS",
                        "value": json.dumps(
                            sorted(item.audience for item in proof.peer_callers),
                            separators=(",", ":"),
                        ),
                    },
                    {
                        "name": "CURIE_CALLER_PROXY_PEER_ADMITS",
                        "value": json.dumps(sorted(proof.peer_admits), separators=(",", ":")),
                    },
                ]
            )
        proxy_mounts.extend(
            [
                {
                    "name": "connector-proof-ca",
                    "mountPath": CONNECTOR_PROOF_CA_MOUNT_PATH,
                    "subPath": "ca.crt",
                    "readOnly": True,
                },
                {
                    "name": "connector-proxy-identity",
                    "mountPath": CONNECTOR_PROXY_IDENTITY_MOUNT_PATH,
                    "subPath": "identity.json",
                    "readOnly": True,
                },
            ]
        )
    return {
        "name": CALLER_PROXY_CONTAINER,
        "image": proxy.image,
        **({"imagePullPolicy": proxy.pull_policy} if proxy.pull_policy is not None else {}),
        "command": ["python", "-m", "curie_connector_proxy"],
        "env": env,
        **({"volumeMounts": proxy_mounts} if proxy_mounts else {}),
        "ports": [{"name": _CALLER_PORT_NAME, "containerPort": port}],
        "readinessProbe": _readiness_probe(_CALLER_PORT_NAME),
        "securityContext": {
            "allowPrivilegeEscalation": False,
            "readOnlyRootFilesystem": True,
            "capabilities": {"drop": ["ALL"]},
        },
        "resources": {
            "requests": {"cpu": "10m", "memory": "64Mi"},
            "limits": {"cpu": "500m", "memory": "128Mi"},
        },
    }


def _policy_port(spec: ConnectorSpec, proxy: ConnectorProxy | None) -> int:
    # NetworkPolicy matches the destination pod port after the Service DNAT
    # (see the module docstring), so with a proxy both policies name the
    # proxy's port and nothing Curie renders opens `spec.port`.
    return caller_proxy_port(spec) if proxy is not None else spec.port


def render_networkpolicy(
    release: str,
    agent: str,
    app_name: str,
    connector: str,
    spec: ConnectorSpec,
    proxy: ConnectorProxy | None = None,
) -> dict[str, Any]:
    """Egress from the sandbox to this connector.

    Always a ``podSelector``. See the module docstring for why an ``ipBlock`` of
    the Service ClusterIP silently never matches.
    """

    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {
            "name": f"{object_name(release, agent, connector)}-allow",
            "labels": _labels(release, agent, connector),
        },
        "spec": {
            "podSelector": {"matchLabels": sandbox_selector(release, app_name)},
            "policyTypes": ["Egress"],
            "egress": [
                {
                    "to": [{"podSelector": {"matchLabels": _labels(release, agent, connector)}}],
                    "ports": [{"protocol": "TCP", "port": _policy_port(spec, proxy)}],
                }
            ],
        },
    }


def _ingress_from_labels(release: str, app_name: str, agent: str) -> dict[str, str]:
    """Release sandbox labels plus the owning agent. Not ``sandbox_selector``."""

    return {**sandbox_selector(release, app_name), "curietech.ai/agent": agent}


def render_ingress_networkpolicy(
    release: str,
    agent: str,
    app_name: str,
    connector: str,
    spec: ConnectorSpec,
    proxy: ConnectorProxy | None = None,
    peer_callers: tuple[PeerCaller, ...] = (),
) -> dict[str, Any]:
    """Ingress to this connector from one agent's sandboxes, and nothing else.

    The peer is only pods labeled ``curietech.ai/agent`` with this agent, plus
    the release sandbox labels from ``sandbox_selector``. A pod wearing another
    agent's label does not match. The egress policy above stays release-wide:
    it says where a sandbox may GO, and this policy says who may ARRIVE.
    Without this, every pod in the namespace can call the connector. With a
    caller proxy (ADR-0168 decision 7) this policy decides who may ask at all
    and the proxy decides which agent is asking. With a proxy it opens only
    the proxy's port (``_policy_port``).

    What that is worth is concrete: a connector holds a production credential
    and answers anyone who asks. In a namespace that also runs Postgres,
    ClickHouse, Valkey, an object store and an OTLP collector, "any neighbour
    can read production through it" is a real step in a compromise, and those
    datastores already carry a default-deny of their own. The connector holding
    the credential should not be the one object without one.

    One policy, not the customary deny/allow PAIR. A NetworkPolicy that selects
    a pod and declares ``policyTypes: [Ingress]`` already denies every source it
    does not list (ADR-0067: policies are additive, and selecting a pod at all
    switches it from allow-by-default to deny-by-default for that direction).
    A separate default-deny object would be inert.

    The connector Deployment carries a readiness probe (#3058), and this policy
    deliberately grows no kubelet rule for it. The NetworkPolicy API guarantees
    it: "When a pod is isolated for ingress, the only allowed connections into
    the pod are those from the pod's node and those allowed by the ingress list"
    (kubernetes.io, Network Policies). The kubelet's probe comes from the pod's
    node, so it needs no ``from``. A CNI that denies it violates that contract
    and breaks every probed pod behind a policy, not just this one. Adding one would
    mean an ``ipBlock`` of node addresses: unknowable at render time, and wide
    enough to readmit every hostNetwork pod this rule exists to keep out.
    """

    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        # Not "-allow-ingress" paired with a renamed "-allow-egress": the
        # existing object ships as "-allow" on every live install, and renaming
        # it strands a policy that still grants egress under a name nothing
        # reconciles any more. Additive is the safe shape for a rule whose
        # failure mode is silent.
        "metadata": {
            "name": f"{object_name(release, agent, connector)}-allow-ingress",
            "labels": _labels(release, agent, connector),
        },
        "spec": {
            # Selects the CONNECTOR, where the egress policy selects the sandbox.
            "podSelector": {"matchLabels": _labels(release, agent, connector)},
            "policyTypes": ["Ingress"],
            "ingress": [
                {
                    "from": [
                        {
                            "podSelector": {
                                "matchLabels": _ingress_from_labels(release, app_name, agent)
                            }
                        }
                    ],
                    "ports": [{"protocol": "TCP", "port": _policy_port(spec, proxy)}],
                },
                # ADR 0297 hosted peer calls: each admitted peer connector's
                # pods, on the proxy port only. The implementation port stays
                # closed to peers; the proxy verifies every peer token.
                *(
                    [
                        {
                            "from": [
                                {
                                    "podSelector": {
                                        "matchLabels": _labels(
                                            release, caller.agent, caller.connector
                                        )
                                    }
                                }
                                for caller in peer_callers
                            ],
                            "ports": [{"protocol": "TCP", "port": caller_proxy_port(spec)}],
                        }
                    ]
                    if peer_callers and proxy is not None
                    else []
                ),
            ],
        },
    }


def render(
    *,
    release: str,
    agent: str,
    namespace: str,
    app_name: str,
    connector: str,
    spec: ConnectorSpec,
    secret_name: str,
    proxy: ConnectorProxy | None = None,
    gated_tools: tuple[str, ...] = (),
    grant_store: GrantStore | None = None,
    service_account: str | None = None,
    proof: ConnectorProof | None = None,
) -> list[dict[str, Any]]:
    """Every object needed to run one hosted connector. Empty for a remote one.

    Keyword-only, deliberately. Four of the seven parameters are strings that
    look interchangeable at a call site -- release, agent, namespace, app_name --
    and they are not: in a real install `curie cluster up --namespace my-agent
    --release my-agent` against a chart whose `nameOverride` is empty leaves
    app_name as `curie` while release and namespace are both `my-agent`, so no
    one value can stand in for all four. Swapping release and app_name
    positionally makes `sandbox_selector` emit `app.kubernetes.io/name: my-agent`
    instead of `curie`, and both NetworkPolicies then parse, apply, and select
    no pod: every connector tool call dies as a bare connection timeout with no
    policy error anywhere. A positional call site cannot express that mistake
    here because there is no positional call site.

    A `build:` connector whose lock has not been applied raises instead of
    rendering (ADR 0113). The alternative is `render_deployment` emitting
    `"image": None`, which applies as an invalid Deployment and surfaces as an
    opaque Kubernetes error a long way from its cause. `connector_lock.apply_lock`
    is what resolves it, so the message names the artifact that is missing.
    """

    if not spec.is_hosted:
        if proof is not None:
            raise ValueError(
                f"proof_required_requires_hosted_connector: connector {connector!r} is a remote "
                "connector and cannot enforce ADR 0297 workload proof"
            )
        return []
    if spec.image is None:
        raise ValueError(
            f"connector {connector!r} declares `build:` and has no resolved image. "
            "Its digest lives in connectors.lock.yaml, which `curie build "
            "--plugin-dir <dir>` writes, and connector_lock.apply_lock applies "
            "before anything renders."
        )
    # Only a render that would publish objects. A remote connector already
    # returned [], and a build: connector with no image already raised.
    if proxy is None:
        raise ValueError(
            "hosted_connector_requires_caller_key: a hosted connector needs a caller public key"
        )
    if proof is not None and not spec.workload_proof_verification:
        raise ValueError(
            f"connector_proof_receiver_unsupported: connector {connector!r} must declare "
            "workload_proof_verification: true in connectors.yaml before proof_required "
            "can be enabled"
        )
    return [
        render_service(release, agent, connector, spec, proxy),
        *([render_direct_service(release, agent, connector, spec)] if proxy is not None else []),
        render_deployment(
            release,
            agent,
            namespace,
            connector,
            spec,
            secret_name,
            proxy,
            gated_tools=gated_tools,
            grant_store=grant_store,
            service_account=service_account,
            proof=proof,
        ),
        render_networkpolicy(release, agent, app_name, connector, spec, proxy),
        render_ingress_networkpolicy(
            release,
            agent,
            app_name,
            connector,
            spec,
            proxy,
            peer_callers=proof.peer_callers if proof is not None else (),
        ),
    ]


def _derived_headers(spec: ConnectorSpec) -> dict[str, Any]:
    """The ``Authorization`` header for a hosted connector, or ``{}``.

    ``github-mcp-server``'s HTTP transport authenticates the CLIENT, so an entry
    without ``Authorization: Bearer`` gets a 401 on the capability probe and the
    agent silently lists no tools -- no error the author can see (#2503).

    Derived, not authored, for the same reason the URL above is: under ADR-0086
    the author writes no URL and no header, so there is nothing to get wrong.
    The value is the ``${NAME}`` placeholder -- no secret VALUE is ever read or
    rendered here. The name is ``spec.bearer_secret`` when set, otherwise a
    single plain string secret (the github-mcp-server shape). A ``SecretRef``
    does not imply client authentication. An explicit ``bearer_secret`` still
    requests a header for that name.
    A hosted connector with several secrets, any of them a plain string, and no
    ``bearer_secret`` is refused at validation rather than silently using
    ``secrets[0]`` (#2559). One whose secrets are all ``SecretRef``s is valid and
    derives no header (#3057). Remaining
    secrets keep their pod-side ``secretKeyRef`` delivery.

    With the header present, a wrong token surfaces from the tool call as
    GitHub's ``401 Bad credentials``. A ``SecretRef`` value never reaches the
    sandbox under ADR-0090, which is why an implicit reference emits no header.
    An explicitly selected reference still emits the requested placeholder so
    the runner can diagnose its missing sandbox value honestly.
    """

    if spec.no_client_auth is not None:
        return {}
    if spec.bearer_secret:
        name = spec.bearer_secret
    elif len(spec.secrets) == 1 and isinstance(spec.secrets[0], str):
        name = spec.secrets[0]
    else:
        return {}
    return {"headers": {"Authorization": f"Bearer ${{{name}}}"}}


def unhosted_mcp_entry(spec: ConnectorSpec) -> dict[str, Any] | None:
    """The entry for a tier that cannot host this connector, or None.

    None is a real answer, not a failure: a hosted connector with nowhere to
    point at IS "declared but not exercisable here" (#1093). Mounting a URL that
    resolves nowhere would turn that into a connection refused mid-turn.

    The ``Authorization`` header is derived here exactly as ``mcp_entry``
    derives it: the skill and local tiers stage the Bearer secret named by
    ``_derived_headers`` into the runner env (#2518), so the ``${NAME}``
    placeholder expands there the same way it does in a cluster sandbox.
    """

    if not spec.is_hosted:
        return mcp_entry("", "", "", "", spec)
    if not spec.unhosted_url:
        return None
    return {"type": "http", "url": spec.unhosted_url, **_derived_headers(spec)}


def mcp_entry(
    release: str, agent: str, namespace: str, connector: str, spec: ConnectorSpec
) -> dict[str, Any]:
    """The ``.mcp.json`` entry Curie injects, so the author writes no URL.

    For a hosted connector the URL is derived from the Service that Curie just
    created; hand-writing it is how a bundle ends up with an address that does
    not resolve in the tier it is deployed to. Its ``Authorization`` header is
    derived from ``bearer_secret`` (or one plain string secret) for the same
    reason, so the author writes no header either -- see ``_derived_headers``.
    """

    if spec.is_hosted:
        return {
            "type": "http",
            "url": f"http://{service_dns(release, agent, connector, namespace)}:{spec.port}/mcp",
            **_derived_headers(spec),
        }
    entry: dict[str, Any] = {"type": "http", "url": spec.url}
    if spec.headers:
        entry["headers"] = dict(spec.headers)
    return entry


def _labels(release: str, agent: str, connector: str) -> dict[str, str]:
    return {
        "app.kubernetes.io/name": object_name(release, agent, connector),
        "app.kubernetes.io/part-of": release,
        # Valkey's data-tier allow selects this. It is on the pod and the
        # selector together so a policy that names the connector still matches.
        "app.kubernetes.io/component": "mcp-connector",
    }
