"""Declared connectors: what a bundle needs running, not how to run it (ADR-0086).

``.mcp.json`` says an MCP server exists and where to reach it. It has never said
who *runs* it, so every bundle author writing a non-stdio connector had to
hand-author a Deployment, a Service, a Secret reference, container hardening,
and a NetworkPolicy -- roughly 180 lines of Kubernetes to stand up one server,
per bundle, each copy independently right or wrong.

``connectors.yaml`` closes that. A bundle declares intent; the platform derives
the objects. Three forms:

    connectors:
      grafana:                                  # hosted: Curie runs the image
        image: grafana/mcp-grafana:0.17.2
        args: [-t, streamable-http, -disable-write]
        env: {GRAFANA_URL: "https://grafana.example.com"}
        secrets: [GRAFANA_SERVICE_ACCOUNT_TOKEN]

      k8s-write:                                # hosted: Curie BUILDS the image
        build:
          context: connectors/k8s-write
          platforms: [linux/amd64, linux/arm64]
        secret_files: {K8S_WRITE_KUBECONFIG: /secrets/kubeconfig}

      internal:                                 # remote: already running
        url: https://mcp.internal/mcp
        secrets: [INTERNAL_TOKEN]

The ``build`` form (ADR 0113) replaces only where the image comes FROM. Every
other field keeps its exact meaning, and the resolved digest lives in
``connectors.lock.yaml``, never here -- see ``connector_lock``.

Secrets are NAMES only. Values arrive at deploy time through the existing
mechanism (ADR-0009), so this introduces no new way to carry a credential and
a bundle stays safe to commit.
"""

from __future__ import annotations

import ipaddress
import re
from decimal import Decimal
from pathlib import PurePosixPath
from typing import Any, Final

from pydantic import BaseModel, ConfigDict, Field

from .reserved_env import SECRET_NAME_RE, is_reserved_boot_env_name

# The file this module parses. Defined here, with the parser, so every reader
# (the deploy validator, the approval-policy gate-name derivation, the API's
# bundle reader) names one constant rather than its own copy of the string.
CONNECTORS_FILE = "connectors.yaml"
HOOK_WAKE_KEY_ENV: Final = "CURIE_HOOK_WAKE_KEY"

# A connector name becomes a Kubernetes object name and a DNS label, so it is
# held to the stricter of those: lowercase alphanumeric and dashes, starting and
# ending alphanumeric. Rejecting here beats a confusing apply-time failure.
_NAME_MAX = 40

# The reserved `admits` entry naming the agent the bundle is deployed as, so a
# bundle admits its own agent without naming it and stays portable across
# deploy targets (ADR-0168 decision 7).
ADMITS_SELF = "self"


class SecretRef(BaseModel):
    """A credential that already exists in the cluster (#1163).

    Curie renders a ``secretKeyRef`` at it and never reads the value, so the
    deploy identity does not need access to the credential at all. Rotation
    stops requiring a deploy: update the Secret, restart the connector.
    """

    model_config = ConfigDict(extra="forbid")

    # The env var the connector reads.
    name: str
    # The Kubernetes Secret holding it, provisioned out of band. May carry
    # `${CURIE_AGENT}`, expanded at render to the deploying agent's name, so
    # one bundle deployed as several agents can give each its own Secret.
    from_secret: str
    # The key within that Secret. Defaults to the env var name, which is the
    # common case and saves repeating it.
    key: str | None = None

    def secret_key(self) -> str:
        return self.key or self.name


class ConnectorBuild(BaseModel):
    """Where a connector's image comes FROM, when the bundle carries its source.

    ADR 0113: an operator should not have to build an image, put it somewhere
    pullable, and paste a reference back into the bundle by hand. The bundle
    declares the build input -- which is what a reviewer can actually read in a
    source change -- and `curie build` records what it resolved to in
    ``connectors.lock.yaml``. The digest never appears here.
    """

    model_config = ConfigDict(extra="forbid")

    # Bundle-relative by construction. ADR 0113 requires the context be
    # constrained to the extracted bundle "without accepting arbitrary host
    # paths", so an absolute path or one that normalizes out of the bundle root
    # is refused by `validate_connectors` rather than resolved.
    context: str
    # Relative to the context, defaulted because the common case omits it. A
    # reader that left this empty would build whatever the daemon's own default
    # happens to be, which is a different file in a different place.
    dockerfile: str = "Dockerfile"
    # Required rather than defaulted. A silently single-arch build passes every
    # declaration check and then fails after apply as "no matching manifest for
    # linux/arm64" -- the exact failure
    # `examples/sre-bot/connectors/k8s-write/Dockerfile:1-5` documents -- and a
    # default would pick an architecture on the author's behalf without saying
    # so.
    platforms: list[str]


def is_loopback_upstream_host(text: str) -> bool:
    """Whether ``text`` may be ``proxy_upstream_host`` (ADR 0229).

    ``localhost`` or a loopback address in its canonical spelling, with no port
    or brackets. The proxy forwards to loopback only, so a loopback Host is the
    only one that is true of the connection.
    """

    if text == "localhost":
        return True
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return False
    return address.is_loopback and str(address) == text


class ConnectorResourceQuantities(BaseModel):
    """CPU and memory for one side (``requests`` or ``limits``) of ``resources``.

    Strings, as Kubernetes writes them (``100m``, ``1Gi``). A key left out keeps
    the server container's default for that key.
    """

    model_config = ConfigDict(extra="forbid")

    cpu: str | None = None
    memory: str | None = None


class ConnectorResources(BaseModel):
    """A hosted connector's server-container ``resources``, merged per key.

    Each declared value replaces only its own key in
    ``DEFAULT_SERVER_RESOURCES``, so ``limits: {memory: 1Gi}`` keeps the other
    three defaults. The caller proxy's resources are not configurable here.
    """

    model_config = ConfigDict(extra="forbid")

    requests: ConnectorResourceQuantities | None = None
    limits: ConnectorResourceQuantities | None = None


class ConnectorScratch(BaseModel):
    """A hosted connector's bounded writable scratch volume (#5415).

    A disk-backed ``emptyDir`` with ``size_limit`` as its ``sizeLimit``,
    mounted read-write at ``path`` on the server container alone. Both keys are
    required: an unbounded scratch volume could fill the node's disk.
    """

    model_config = ConfigDict(extra="forbid")

    path: str
    size_limit: str


# The server container's resources when a connector declares none. Owned here
# rather than in the renderer so validation compares a declared request with
# the limit it will actually run under.
DEFAULT_SERVER_RESOURCES: Final[dict[str, dict[str, str]]] = {
    "requests": {"cpu": "10m", "memory": "64Mi"},
    "limits": {"cpu": "500m", "memory": "256Mi"},
}

# A positive Kubernetes quantity: digits with an optional fraction, then an
# optional binary or decimal suffix or a decimal exponent. A subset of what
# Kubernetes parses: no sign and no bare leading dot, which no connector needs.
_QUANTITY_RE = re.compile(
    r"(?P<number>[0-9]+(?:\.[0-9]+)?)"
    r"(?:(?P<suffix>Ki|Mi|Gi|Ti|Pi|Ei|n|u|m|k|M|G|T|P|E)|[eE](?P<exponent>[+-]?[0-9]+))?"
)
_QUANTITY_SCALE: Final[dict[str, Decimal]] = {
    "Ki": Decimal(2**10),
    "Mi": Decimal(2**20),
    "Gi": Decimal(2**30),
    "Ti": Decimal(2**40),
    "Pi": Decimal(2**50),
    "Ei": Decimal(2**60),
    "n": Decimal("1e-9"),
    "u": Decimal("1e-6"),
    "m": Decimal("1e-3"),
    "k": Decimal("1e3"),
    "M": Decimal("1e6"),
    "G": Decimal("1e9"),
    "T": Decimal("1e12"),
    "P": Decimal("1e15"),
    "E": Decimal("1e18"),
}


def parse_quantity(text: str) -> Decimal | None:
    """The value of a positive Kubernetes quantity, or None when malformed."""

    match = _QUANTITY_RE.fullmatch(text)
    if match is None:
        return None
    if match["exponent"] is not None:
        # Built from the string, not multiplied, so a large exponent cannot
        # overflow the decimal context.
        value = Decimal(f"{match['number']}e{match['exponent']}")
    else:
        value = Decimal(match["number"]) * _QUANTITY_SCALE.get(match["suffix"] or "", Decimal(1))
    return value if value > 0 else None


def is_valid_readiness_path(text: str) -> bool:
    """Whether ``text`` may be ``readiness_path``.

    An absolute HTTP path, printable ASCII with no whitespace, no query and no
    fragment: the kubelet sends it as the request target verbatim.
    """

    return (
        text.startswith("/")
        and all("!" <= ch <= "~" for ch in text)
        and "?" not in text
        and "#" not in text
    )


# `scratch.size_limit`: whole bytes with an optional binary suffix, bounded.
# Narrower than a Kubernetes quantity so the CLI's local tier, which must turn
# it into a tmpfs size, reads it exactly as this module does; the shared
# reading is tests/vectors/connector-scratch-size.json.
_SCRATCH_SIZE_RE = re.compile(r"(?P<number>[1-9][0-9]*)(?P<suffix>Ki|Mi|Gi)?")
_SCRATCH_SIZE_SCALE: Final[dict[str, int]] = {"": 1, "Ki": 2**10, "Mi": 2**20, "Gi": 2**30}
SCRATCH_MIN_BYTES: Final = 2**20
# Spool space on the node's ephemeral disk, not storage.
SCRATCH_MAX_BYTES: Final = 64 * 2**30
# Mounting over these would shadow the image's or the runtime's own files.
SCRATCH_RESERVED_DIRS: Final = (
    "/bin",
    "/boot",
    "/dev",
    "/etc",
    "/lib",
    "/lib64",
    "/proc",
    "/run",
    "/sbin",
    "/sys",
    "/usr",
)
_SCRATCH_SEGMENT_RE = re.compile(r"[A-Za-z0-9._-]+")


def scratch_size_bytes(text: str) -> int | None:
    """The bytes a ``scratch.size_limit`` means, or None when it is refused."""

    match = _SCRATCH_SIZE_RE.fullmatch(text)
    if match is None:
        return None
    size = int(match["number"]) * _SCRATCH_SIZE_SCALE[match["suffix"] or ""]
    return size if SCRATCH_MIN_BYTES <= size <= SCRATCH_MAX_BYTES else None


def _is_at_or_under(path: str, directory: str) -> bool:
    return path == directory or path.startswith(directory + "/")


def is_valid_scratch_path(text: str) -> bool:
    """Whether ``text`` may be ``scratch.path``: a dedicated absolute directory."""

    if not text.startswith("/") or text == "/":
        return False
    segments = text[1:].split("/")
    if not all(
        _SCRATCH_SEGMENT_RE.fullmatch(segment) is not None and segment not in {".", ".."}
        for segment in segments
    ):
        return False
    return not any(_is_at_or_under(text, reserved) for reserved in SCRATCH_RESERVED_DIRS)


# ADR 0240 decision 1. The MCP path every hosted entry dials
# (``connector_render.mcp_entry``); a route may not shadow it.
MCP_PATH: Final = "/mcp"
ROUTE_METHODS: Final = ("POST", "PUT")
ROUTE_MAX_BODY_BYTES_CEILING: Final = 256 * 1024 * 1024
_ROUTE_SEGMENT_RE = re.compile(r"[A-Za-z0-9._~-]+")


def is_valid_route_path(text: str) -> bool:
    """Whether ``text`` may be a declared route's ``path`` (ADR 0240 decision 1).

    Absolute, matched exactly, so only unreserved characters and ``/``: no
    empty, ``.`` or ``..`` segment, no percent encoding, and nothing at or
    under the MCP path.
    """

    if not text.startswith("/") or text == MCP_PATH or text.startswith(MCP_PATH + "/"):
        return False
    segments = text[1:].split("/")
    return all(
        _ROUTE_SEGMENT_RE.fullmatch(segment) is not None and segment not in {".", ".."}
        for segment in segments
    )


class ConnectorRoute(BaseModel):
    """One non-MCP route a hosted connector serves its bundle's stdio servers.

    ADR 0240 decision 1. ``callers`` names stdio servers in the bundle's own MCP
    config; ``validate_bundle`` checks them, because this file cannot see that
    config.
    """

    model_config = ConfigDict(extra="forbid")

    path: str
    methods: list[str] = Field(default_factory=lambda: ["POST"])
    max_body_bytes: int = Field(strict=True)
    callers: list[str]


class ConnectorSpec(BaseModel):
    """One declared connector. Exactly one of ``image``, ``build`` or ``url``.

    Strict, unlike the rest of this package. The leniency mandate exists because
    real Claude Code plugin bundles carry keys this MVP does not model, and
    rejecting them would reject valid bundles. ``connectors.yaml`` is not a
    Claude Code artifact -- it is Curie's own file with no external producer, so
    an unrecognised key is a typo, and silently ignoring it would mean a
    connector that renders subtly wrong with no diagnostic.
    """

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    # -- hosted form --
    image: str | None = None
    # The same hosted form, sourced rather than referenced (ADR 0113). Mutually
    # exclusive with `image`: two image sources on one connector means whichever
    # the reader picks silently ignores the other, and the ignored one is the
    # one the author edited last.
    build: ConnectorBuild | None = None
    args: list[str] = Field(default_factory=list)
    env: dict[str, str] = Field(default_factory=dict)
    port: int = 8000

    # Where to reach this connector on a tier that CANNOT host it (#1160).
    #
    # The hosted form's escape hatch, not a second remote form. `cluster` runs
    # the image and derives the URL from the Service it created; `skill` hosts
    # nothing at all, and `local` does not host connectors yet (#1159). Without
    # this a bundle whose only connector is hosted simply has no connector on
    # those rungs, which is right when there is genuinely nothing to point at
    # and wrong when the developer has a copy running on port 8765.
    #
    # `${VAR}` is expanded from the sandbox environment by the MCP client, the
    # same expansion `.mcp.json` has always used -- so the value can be supplied
    # per machine with `--secret`, and the bundle stays safe to commit.
    unhosted_url: str | None = None

    # The agents whose sandboxes may call this connector (ADR-0168 decision 7).
    # None admits the deploying agent alone, the same as `[self]`, and `[]`
    # admits no agent. A list is exact: it does not add the deploying agent, so
    # a bundle that lists other agents and wants its own agent in lists
    # `self` too. Entries are carried as written; nothing resolves `self` here.
    admits: list[str] | None = None

    # The Host the caller proxy presents to the server on requests it has
    # admitted (ADR 0229). None forwards the caller's Host, which an
    # allowed-hosts server needs. A loopback host is for a server that refuses
    # a non-loopback Host on a loopback connection, as the proxy's forward is.
    # Rendered into the proxy alone; direct requests keep their own Host.
    proxy_upstream_host: str | None = None

    # An HTTP path the server answers once it can serve. Set, the server
    # container's readiness probe is an `httpGet` on it instead of the default
    # `tcpSocket` check; a probe carries exactly one handler. None keeps the
    # `tcpSocket` probe. The caller proxy's probe never changes.
    readiness_path: str | None = None

    # Non-MCP routes the caller proxy admits a connector-scoped route token on,
    # each with its own body limit and the bundle stdio servers that may call
    # it (ADR 0240). Empty leaves the proxy exactly as it is.
    routes: list[ConnectorRoute] = Field(default_factory=list)

    # The server container's requests and limits, merged per key over
    # DEFAULT_SERVER_RESOURCES. None renders the defaults unchanged.
    resources: ConnectorResources | None = None

    # A bounded writable volume for the server container (#5415). None mounts
    # nothing writable, which keeps the render unchanged.
    scratch: ConnectorScratch | None = None

    # Explicit receiver capability declaration for ADR 0297 workload proof.
    # Hosted connectors must opt in here before an operator can enable
    # `proof_required` on them; the renderer refuses to emit `CURIE_CONNECTOR_PROOF_*`
    # for a connector that does not declare it enforces workload proofs.
    workload_proof_verification: bool = Field(default=False, strict=True)

    # -- remote form --
    url: str | None = None
    headers: dict[str, str] = Field(default_factory=dict)

    # -- both --
    #
    # Two forms, and the difference is WHO HOLDS THE CREDENTIAL.
    #
    #   secrets: [TOKEN]                      Curie resolves TOKEN at deploy
    #                                         time and owns the Secret.
    #   secrets:
    #     - name: TOKEN                       Curie points at a Secret someone
    #       from_secret: grafana-mcp          else provisioned and never sees
    #       key: TOKEN                        the value.
    #
    # The second exists because the first forces every deploy identity to be
    # able to read the credential -- CI, the operator, and anything driving a
    # deploy. For a shared team token that is backwards, and it is what blocks
    # an in-cluster reconciler from ever applying a connector (ADR-0090): a
    # reconciler cannot hold every agent's credentials, but it can reference a
    # Secret that already exists.
    secrets: list[str | SecretRef] = Field(default_factory=list)

    #   bearer_secret: PAT                    The env-var name the derived
    #                                         Authorization: Bearer ${NAME}
    #                                         header expands. Optional. A hosted
    #                                         connector with exactly one
    #                                         plain-string secrets entry still
    #                                         derives from that name (the
    #                                         github-mcp-server shape). A lone
    #                                         SecretRef does not. A hosted
    #                                         connector with two or more must
    #                                         set this rather than silently
    #                                         using secrets[0] (#2559).
    bearer_secret: str | None = None

    #   no_client_auth: <reason>              The server authenticates no
    #                                         client, so Curie derives no
    #                                         Authorization header and binds
    #                                         no secret name into the sandbox.
    #                                         Hosted form only. The text is a
    #                                         reviewer-facing reason, must be
    #                                         non-empty, and is never rendered.
    #                                         Declared secrets keep their
    #                                         pod-side secretKeyRef delivery.
    no_client_auth: str | None = None

    #   sealed_secrets:                       The bundle CARRIES the credential,
    #     TOKEN: AgBv3n2K...                  encrypted to the cluster that will
    #                                         run it (ADR-0094).
    #
    # A third holder for the same question. The blob is useless without the
    # cluster's private key, so it can live in the repository -- public or
    # private -- beside the connector that reads it, and an agent repo becomes
    # self-contained: clone it, point a cluster at it, tools work.
    #
    # Keyed by the env var name so it reads like `env` and cannot express two
    # blobs for one variable. Additive and optional: a bundle that does not use
    # it is unaffected, which is what lets this land as a backward-compatible
    # change to a frozen contract.
    #
    # Validation refuses this field until a production decrypt path exists.
    # This prevents a connector from deploying without the credential it needs.
    sealed_secrets: dict[str, str] = Field(default_factory=dict)

    #   secret_files:                         Project a stored secret as a FILE
    #     K8S_KUBECONFIG: /secrets/kubeconfig instead of an environment variable.
    #
    # Same stored secret, same resolution, same per-agent Secret -- only the
    # delivery differs. It exists because `secrets:` renders a secretKeyRef and
    # nothing else, so a server that authenticates from a FILE has no way in:
    # kubeconfigs, TLS client certs, GCP service-account JSON, a CA bundle.
    # `connectors.yaml` forbids extra keys and has no `command`, so a bundle
    # cannot write $VAR out to a path itself either -- the credential was
    # simply unreachable (#1402).
    #
    # Keyed by SECRET NAME so the same name cannot be projected to two paths,
    # and so the key reads identically to `secrets:` -- a bundle moving from one
    # to the other changes the delivery, not the credential.
    #
    # Mounted 0400 and read-only into a container that already runs as non-root
    # with a read-only rootfs. Paths must be absolute and must not collide with
    # each other; `/tmp` is refused because a server's scratch space is a poor
    # place for a credential and an emptyDir there would shadow the mount.
    secret_files: dict[str, str] = Field(default_factory=dict)

    #   config: [FOLDER_PATH, CHANNEL_ID]     Per-agent NON-secret settings.
    #
    # Some servers need a per-agent value that is not a credential -- a folder
    # path, a channel id. `env` is static per bundle, so before this the only
    # per-agent channel was `secrets:`, and a setting declared there counted
    # toward `bearer_secret_required` and could become the derived
    # Authorization header. A `config` name resolves from the same per-agent
    # store and renders the same secretKeyRef on the connector pod, but it is
    # never a credential: it never derives the Bearer, never reaches the
    # sandbox, and stays out of `secret_names()`. Hosted form only.
    config: list[str] = Field(default_factory=list)

    def secret_names(self) -> list[str]:
        """Env var names this connector needs, any form."""

        named = [s if isinstance(s, str) else s.name for s in self.secrets]
        # secret_files are resolved from the same store and land in the same
        # per-agent Secret; only the projection differs, so they belong here.
        return named + list(self.sealed_secrets) + list(self.secret_files)

    def resolved_secrets(self) -> list[str]:
        """Only the names Curie must resolve a VALUE for.

        This is what the deploy path is told to write into the per-agent Secret,
        so anything the renderer points at that Secret MUST appear here. That is
        why `secret_files` belongs: it names a key in that same Secret, mounted
        as a file rather than injected as an env var, and the volume is rendered
        `optional: false`. Omitting them left the Secret with no such key -- and
        for a `secret_files`-only connector, with no keys at all, so the CLI
        skipped creating the Secret entirely and the pod never started, stuck on
        `FailedMount ... secret not found` (#1424).

        Two forms are excluded, and neither is an oversight:

        - a `SecretRef` (`from_secret`) points at a Secret provisioned out of
          band, and the whole point of ADR-0090 is that nothing in the deploy
          path ever handles its value -- resolving it would reimpose the
          credential access this form exists to remove;
        - a `sealed_secrets` blob IS the credential, carried by the bundle and
          sealed to the cluster that will run it, so the deploy path has no value
          to resolve; opening it belongs to the worker under ADR-0094, and asking
          an operator for a value here would ask for one the bundle already has.
        """

        named = [s for s in self.secrets if isinstance(s, str)]
        # `config` values live in the same per-agent Secret and the renderer
        # points secretKeyRefs at them, so the deploy path must write them too.
        return named + list(self.secret_files) + list(self.config)

    def server_resources(self) -> dict[str, dict[str, str]]:
        """The server container's resources: the defaults, overridden per key."""

        merged = {side: dict(values) for side, values in DEFAULT_SERVER_RESOURCES.items()}
        if self.resources is not None:
            for side in ("requests", "limits"):
                declared = getattr(self.resources, side)
                if declared is not None:
                    merged[side].update(declared.model_dump(exclude_none=True))
        return merged

    @property
    def is_hosted(self) -> bool:
        # Hosted-ness is about WHO RUNS THE PROCESS, not about whether the image
        # reference has been resolved yet. A `build:` connector with no lock
        # applied is hosted and unrenderable, which `connector_render.render`
        # refuses explicitly rather than emitting `image: null`.
        return self.image is not None or self.build is not None


class RunnerSpec(BaseModel):
    """The bundle's own runner layer, built on the platform runner (ADR 0173).

    Source only: the bundle declares where the layer is built from and
    ``curie build`` records what it built to in ``connectors.lock.yaml``, so no
    ``image:`` key exists here to be silently preferred over the lock.
    """

    model_config = ConfigDict(extra="forbid")

    build: ConnectorBuild


class ConnectorsFile(BaseModel):
    """The parsed ``connectors.yaml``."""

    model_config = ConfigDict(extra="forbid")

    connectors: dict[str, ConnectorSpec] = Field(default_factory=dict)
    # Optional: every bundle that declares none keeps the platform runner.
    runner: RunnerSpec | None = None


_NAME_RE = re.compile(r"[a-z0-9]([a-z0-9-]*[a-z0-9])?")

# Reserve the existing approval and durable state server keys, plus the
# channel read capability identity. A connector declaring a reserved name
# could replace the platform server in the session's MCP map and displace
# the capability named below.
#
# The fence matches exact names, so ``curie-docs`` remains legal.
#
# The existing active server owners are ``runner/src/curie_runner/approval.py``
# ``APPROVAL_SERVER_NAME`` and ``runner/src/curie_runner/state.py``
# ``STATE_SERVER_NAME``. ``runner`` depends on ``plugin-format``, never the
# reverse, so this validator cannot import those constants and re-enumerates
# them instead. ``runner/tests/test_connectors.py`` is the drift pin that
# keeps the existing active server names honest. Reservation alone does not
# imply that a server is mounted or exempt from tool policy.
#
# What each reserved name would displace, keyed by name, so the reserved-name
# error message and the reserved set share one source instead of two hand
# maintained copies.
CHANNEL_READ_SERVER_NAME: Final = "curie-slack"

_RESERVED_CONNECTOR_DISPLACES: dict[str, str] = {
    "curie": "`request_approval`",
    "curie-state": "the durable-state tools",
    CHANNEL_READ_SERVER_NAME: "the granted platform Slack capability (channel read and canvases)",
}
RESERVED_CONNECTOR_NAMES: frozenset[str] = frozenset(_RESERVED_CONNECTOR_DISPLACES)

# ``${CURIE_*}`` placeholders an author may write in args/env. The renderer
# substitutes these with values only Curie can derive (the Service name it
# invents, which embeds the release, agent, and namespace). Imported from the
# renderer so the accepted set and the substituted set are one list.
_PLACEHOLDER_RE = re.compile(r"\$\{(CURIE_[A-Z0-9_]*)\}")


def _known_placeholders() -> frozenset[str]:
    """The placeholder names the renderer substitutes.

    Imported lazily to keep this module free of a render-time dependency; the
    point is that there is exactly one list, so a placeholder the renderer
    handles is always one the validator accepts and vice versa.
    """

    from .connector_render import PLACEHOLDERS

    return frozenset(PLACEHOLDERS)


def _validate_secret_ref_template(
    where: str, declared: SecretRef, errors: list[tuple[str, str]]
) -> None:
    """Check a ``from_secret`` that carries a placeholder.

    Only ``${CURIE_AGENT}`` is substituted there, and it must expand to a
    Kubernetes Secret name for EVERY valid agent name, because the same bundle
    deploys as agents the author never saw. An agent name is an RFC 1123 label
    of at most ``_NAME_MAX`` characters, so substituting the longest such label
    decides both the shape and the length for all of them. A literal value is
    not checked here: its validation is unchanged.
    """

    from .connector_render import SECRET_REF_PLACEHOLDERS, is_secret_name

    remainder = declared.from_secret
    for placeholder in SECRET_REF_PLACEHOLDERS:
        remainder = remainder.replace(f"${{{placeholder}}}", "")
    if "${" in remainder:
        known = ", ".join(f"${{{p}}}" for p in SECRET_REF_PLACEHOLDERS)
        errors.append(
            (
                "connectors.secret_ref_unknown_placeholder",
                f"{where}: `{declared.name}` sets `from_secret: {declared.from_secret}`, "
                f"but a Secret name may carry only {known}. Anything else would reach "
                "the cluster as literal text in the Secret name.",
            )
        )
        return
    widest = declared.from_secret
    for placeholder in SECRET_REF_PLACEHOLDERS:
        widest = widest.replace(f"${{{placeholder}}}", "a" * _NAME_MAX)
    if not is_secret_name(widest):
        errors.append(
            (
                "connectors.secret_ref_bad_name",
                f"{where}: `{declared.name}` sets `from_secret: {declared.from_secret}`, "
                "which does not expand to a Kubernetes Secret name for every agent name "
                "(lowercase alphanumeric, `-` or `.`, starting and ending alphanumeric, "
                f"at most 253 characters with a {_NAME_MAX}-character agent name).",
            )
        )


def _forges_the_render_join(name: str) -> bool:
    """Whether this connector name would forge a second ``-mcp-`` in the object name.

    Imported lazily for exactly the reason ``_known_placeholders`` above is:
    ``connector_render`` imports THIS module at top level, so importing it back
    at top level is a circular import.

    The rule is deliberately not restated here. The renderer owns it, so the
    name this validator refuses and the name the renderer refuses cannot drift
    -- and the drift would be silent in both directions: a name the validator
    accepts but the renderer refuses turns a friendly bundle error into a crash
    at deploy time, and a name the validator refuses but the renderer accepts
    blocks a bundle that was fine (#1446).
    """

    from .connector_render import connector_forges_join

    return connector_forges_join(name)


def _shadows_a_direct_service(name: str, hosted: set[str]) -> bool:
    """Whether a hosted connector's name is a sibling's direct Service name.

    Deferred for the same circular import as ``_forges_the_render_join``, and
    for the same reason the rule is the renderer's alone.
    """

    from .connector_render import shadows_a_direct_service

    return shadows_a_direct_service(name, hosted)


def _is_valid_name(name: str) -> bool:
    """RFC 1123 label, capped: the name becomes a k8s object and a DNS label."""

    return len(name) <= _NAME_MAX and bool(_NAME_RE.fullmatch(name))


# An OCI platform string: `os/arch`, optionally `os/arch/variant` (`linux/arm/v7`
# is a real target, so rejecting the third segment would be a false positive that
# blocks a legitimate build). A typo like `linux/amd_64` otherwise reaches buildx
# verbatim and fails there with a message about the daemon rather than the bundle.
_PLATFORM_RE = re.compile(r"[a-z0-9]+/[a-z0-9]+(/v[0-9]+)?")


def _escapes(path: str) -> bool:
    """Is this bundle-relative path absolute, empty, or outside the bundle root?

    Textual, because this validator sees a declaration and not always a tree:
    the CLI's ``resolve_context`` / ``resolve_dockerfile`` canonicalize on top of
    this and additionally refuse a symlink, which no amount of string inspection
    can see.
    """

    if not path.strip():
        return True
    parts = PurePosixPath(path).parts
    if PurePosixPath(path).is_absolute():
        return True
    depth = 0
    for part in parts:
        if part == "..":
            depth -= 1
            if depth < 0:
                return True
        elif part != ".":
            depth += 1
    return False


def _validate_scratch(
    where: str, spec: ConnectorSpec, scratch: ConnectorScratch, errors: list[tuple[str, str]]
) -> None:
    if spec.url is not None:
        errors.append(
            (
                "connectors.remote_has_scratch",
                f"{where}: `scratch` mounts a volume into a container Curie starts; a `url` "
                "connector is already running elsewhere, so it would mount nothing",
            )
        )
        return
    if not is_valid_scratch_path(scratch.path):
        errors.append(
            (
                "connectors.bad_scratch_path",
                f"{where}: scratch.path is {scratch.path!r}; it must be an absolute path of "
                "letters, digits, `.`, `_`, `-` and `/` with no empty, `.` or `..` segment, "
                f"not `/` and not at or under {', '.join(SCRATCH_RESERVED_DIRS)}",
            )
        )
    else:
        for name, mount in sorted(spec.secret_files.items()):
            if _is_at_or_under(mount, scratch.path) or _is_at_or_under(scratch.path, mount):
                errors.append(
                    (
                        "connectors.scratch_overlaps_secret_file",
                        f"{where}: scratch.path {scratch.path} overlaps secret_files[{name}] "
                        f"at {mount}; a credential does not belong in writable scratch space, "
                        "and either mount would shadow the other",
                    )
                )
    if scratch_size_bytes(scratch.size_limit) is None:
        errors.append(
            (
                "connectors.bad_scratch_size",
                f"{where}: scratch.size_limit is {scratch.size_limit!r}; it must be a whole "
                "number of bytes with an optional Ki, Mi or Gi suffix, from 1Mi to 64Gi",
            )
        )


def _validate_resources(
    where: str, spec: ConnectorSpec, resources: ConnectorResources, errors: list[tuple[str, str]]
) -> None:
    """Each declared quantity parses, and each merged request fits its limit."""

    malformed = False
    for side in ("requests", "limits"):
        declared = getattr(resources, side)
        if declared is None:
            continue
        for key, value in declared.model_dump(exclude_none=True).items():
            if parse_quantity(value) is None:
                malformed = True
                errors.append(
                    (
                        "connectors.bad_resources",
                        f"{where}: resources.{side}.{key} is {value!r}; it must be a "
                        "positive Kubernetes quantity such as `250m`, `1` or `512Mi`",
                    )
                )
    if malformed:
        return
    merged = spec.server_resources()
    for key in ("cpu", "memory"):
        request = parse_quantity(merged["requests"][key])
        limit = parse_quantity(merged["limits"][key])
        if request is not None and limit is not None and request > limit:
            errors.append(
                (
                    "connectors.bad_resources",
                    f"{where}: the {key} request {merged['requests'][key]} exceeds the "
                    f"{key} limit {merged['limits'][key]} (an omitted value is the "
                    f"default: requests {DEFAULT_SERVER_RESOURCES['requests'][key]}, "
                    f"limits {DEFAULT_SERVER_RESOURCES['limits'][key]})",
                )
            )


def _validate_build(
    where: str, build: ConnectorBuild, errors: list[tuple[str, str]]
) -> None:
    """The `build:` form's own rules (ADR 0113).

    Each condition carries its own code so a caller can assert the exact outcome
    rather than "something was wrong", and all of them accumulate like every
    other check here, so an author sees the whole file in one pass.
    """

    if _escapes(build.context):
        errors.append(
            (
                "connectors.build_context_escapes",
                f"{where}: `build.context` is {build.context!r}; it must be a path inside "
                "the bundle. An absolute path makes the operator's own machine the build "
                "context, and an empty one normalizes to the bundle root on one reader "
                "and to the process working directory on another",
            )
        )
    if _escapes(build.dockerfile):
        errors.append(
            (
                "connectors.build_dockerfile_escapes",
                f"{where}: `build.dockerfile` is {build.dockerfile!r}; it must be a path "
                "inside the build context. The CLI reads this file before the bundle is "
                "packed, which is before every other guard in the pipeline",
            )
        )
    if not build.platforms:
        errors.append(
            (
                "connectors.build_no_platforms",
                f"{where}: `build.platforms` is empty. A silently single-arch build passes "
                "every declaration check and then fails after apply as `no matching "
                "manifest for linux/arm64`, so the target set is stated, never guessed",
            )
        )
    for platform in build.platforms:
        if not _PLATFORM_RE.fullmatch(platform):
            errors.append(
                (
                    "connectors.build_bad_platform",
                    f"{where}: `{platform}` is not an OCI platform. Use `os/arch` or "
                    "`os/arch/variant`, such as `linux/amd64` or `linux/arm/v7`",
                )
            )


def _validate_wake_key_role(where: str, spec: ConnectorSpec, errors: list[tuple[str, str]]) -> None:
    if spec.bearer_secret == HOOK_WAKE_KEY_ENV:
        errors.append(
            ("connectors.wake_key_bearer", f"{where}: the wake key cannot be an MCP bearer")
        )
    invalid_secret = any(
        (isinstance(secret, str) and secret == HOOK_WAKE_KEY_ENV)
        or (
            isinstance(secret, SecretRef)
            and secret.name == HOOK_WAKE_KEY_ENV
            and not spec.is_hosted
        )
        for secret in spec.secrets
    )
    expanded = [spec.url or "", spec.unhosted_url or "", *spec.headers.values()]
    if spec.bearer_secret != HOOK_WAKE_KEY_ENV:
        expanded.append(spec.bearer_secret or "")
    if (
        invalid_secret
        or HOOK_WAKE_KEY_ENV in spec.secret_files
        or HOOK_WAKE_KEY_ENV in spec.sealed_secrets
        or HOOK_WAKE_KEY_ENV in spec.config
        or HOOK_WAKE_KEY_ENV in spec.env
        or any(HOOK_WAKE_KEY_ENV in text for text in expanded)
    ):
        errors.append(
            (
                "connectors.wake_key_delivery",
                f"{where}: deliver the wake key only through a hosted secrets SecretRef; "
                "it cannot enter client configuration or the per-agent secret store",
            )
        )


def validate_connectors(data: Any) -> tuple[ConnectorsFile | None, list[tuple[str, str]]]:
    """Validate parsed ``connectors.yaml`` content.

    Returns ``(parsed, errors)`` where each error is ``(code, message)``. A
    non-empty error list means the file must be rejected -- these are all
    conditions that would otherwise surface as an opaque Kubernetes apply
    failure long after the author has stopped looking.
    """

    errors: list[tuple[str, str]] = []
    if data is None:
        return ConnectorsFile(), errors
    if not isinstance(data, dict):
        return None, [("connectors.not_object", "connectors.yaml must be a mapping")]

    try:
        parsed = ConnectorsFile.model_validate(data)
    except Exception as exc:  # noqa: BLE001 - pydantic ValidationError -- surface it verbatim
        return None, [("connectors.invalid", str(exc)[:400])]

    hosted = {name for name, spec in parsed.connectors.items() if spec.is_hosted}
    for name, spec in parsed.connectors.items():
        where = f"connectors.{name}"
        if not _is_valid_name(name):
            errors.append(
                (
                    "connectors.bad_name",
                    f"{where}: a connector name becomes a Kubernetes object and DNS "
                    "label, so it must be lowercase alphanumeric or dashes, start and "
                    f"end alphanumeric, and be at most {_NAME_MAX} characters",
                )
            )
        if name in RESERVED_CONNECTOR_NAMES:
            lost = _RESERVED_CONNECTOR_DISPLACES[name]
            errors.append(
                (
                    "connectors.reserved_name",
                    f"{where}: `{name}` is reserved for Curie's own platform MCP server "
                    "so a connector declaring it would replace that server in the "
                    f"agent's session and the agent would lose {lost}; rename the connector",
                )
            )
        # A separate `if`, never an `elif` on the shape check above: a name can
        # be both badly shaped and forging, and this validator's convention is
        # to report every applicable code so the author fixes the whole file in
        # one pass instead of discovering the next problem after each rename.
        #
        # Gated on `spec.is_hosted`: this guard exists because the name reaches
        # `object_name` and could collide with another agent/connector pair
        # there. A remote connector's name never reaches `object_name` at all
        # -- `render()` emits zero objects for it, and `mcp_entry()` returns the
        # authored `url` verbatim -- so there is no object name for it to make
        # ambiguous. Refusing it would reject a previously valid bundle for a
        # collision it cannot cause (#1446). A hosted connector that also sets
        # `unhosted_url` still has `image` set (`is_hosted` True) and stays
        # guarded, correctly: it renders real objects on the cluster tier.
        #
        # This is a deliberate ASYMMETRY with `deploy.ambiguous_agent_name`,
        # which stays unconditional. An agent name is durable platform identity
        # that outlives any one bundle version (ADR-0089 -- a typo there mints a
        # new agent), it feeds `object_name` for every hosted connector the
        # agent will EVER declare, and `deploy.yaml` validation does not read
        # `connectors.yaml`, so it cannot know whether a hosted connector even
        # exists yet. Refusing the agent name up front is the conservative
        # choice; refusing a remote connector name here is not.
        if spec.is_hosted and _forges_the_render_join(name):
            errors.append(
                (
                    "connectors.ambiguous_name",
                    f"{where}: `{name}` would forge a second `-mcp-` in the object name "
                    "Curie derives for this connector (`<release>-<agent>-mcp-"
                    "<connector>`), so it is no longer recoverable where the agent ends "
                    "and the connector begins -- a DIFFERENT agent/connector pair would "
                    "render the same Service, Deployment, both NetworkPolicies and the "
                    "same `app.kubernetes.io/name` pod selector, handing one agent's "
                    "sandbox the other's connector and the credential bound to it "
                    "(ADR-0086) -- rename the connector so it does not start with `mcp-` "
                    "or contain `-mcp-`",
                )
            )
        # ADR-0168 decision 7: with a caller proxy, hosted `x` also renders the
        # Service `<x's object name>-direct`, which is hosted `x-direct`'s own
        # object name.
        if spec.is_hosted and _shadows_a_direct_service(name, hosted):
            errors.append(
                (
                    "connectors.direct_service_collision",
                    f"{where}: `{name}` renders the same Service name as the direct "
                    f"Service Curie gives the hosted connector "
                    f"`{name.removesuffix('-direct')}` on an install with a caller proxy "
                    "(`<release>-<agent>-mcp-<connector>-direct`), so one would overwrite "
                    "the other -- rename the connector so it does not end in `-direct`",
                )
            )
        forms = [bool(spec.image), bool(spec.build), bool(spec.url)]
        if sum(forms) > 1:
            errors.append(
                (
                    "connectors.ambiguous",
                    f"{where}: set exactly one of `image` (Curie runs it), `build` (Curie "
                    "builds it, then runs it) or `url` (already running) -- otherwise it "
                    "is unclear who owns the process, and which image source wins is "
                    "decided by whichever reader looks first",
                )
            )
        if not any(forms):
            errors.append(
                (
                    "connectors.underspecified",
                    f"{where}: set `image` for Curie to run it, `build` for Curie to build "
                    "it from source in this bundle, or `url` to point at something already "
                    "running",
                )
            )
        if spec.build is not None:
            _validate_build(where, spec.build, errors)
        if spec.url and (spec.args or spec.env):
            errors.append(
                (
                    "connectors.remote_has_runtime",
                    f"{where}: `args`/`env` configure a process Curie starts; a `url` "
                    "connector is already running, so they would be silently ignored",
                )
            )
        if spec.url and spec.unhosted_url:
            errors.append(
                (
                    "connectors.remote_has_unhosted_url",
                    f"{where}: `unhosted_url` is the hosted form's fallback for tiers that "
                    "cannot run the image. A `url` connector is already reachable everywhere, "
                    "so this would never apply",
                )
            )
        if spec.url and spec.secret_files:
            errors.append(
                (
                    "connectors.remote_has_secret_files",
                    f"{where}: `secret_files` project a file into a container Curie "
                    "starts; a `url` connector is already running elsewhere, so the "
                    "file would go nowhere",
                )
            )
        seen_paths: dict[str, str] = {}
        for sname, path in spec.secret_files.items():
            if not path.startswith("/"):
                errors.append(
                    (
                        "connectors.secret_file_relative_path",
                        f"{where}: secret_files[{sname}] is {path!r}; the mount path must "
                        "be absolute, because it is a container path and not relative to "
                        "anything the bundle controls",
                    )
                )
            # /tmp is a server's scratch space. A credential does not belong
            # there, and an emptyDir mounted at /tmp would shadow the file.
            if path == "/tmp" or path.startswith("/tmp/"):
                errors.append(
                    (
                        "connectors.secret_file_in_tmp",
                        f"{where}: secret_files[{sname}] mounts under /tmp, which is "
                        "scratch space -- pick a dedicated path such as /secrets/...",
                    )
                )
            if path in seen_paths:
                errors.append(
                    (
                        "connectors.secret_file_path_collision",
                        f"{where}: secret_files[{sname}] and secret_files"
                        f"[{seen_paths[path]}] both mount at {path}; one would silently "
                        "win and the other credential would never appear",
                    )
                )
            seen_paths[path] = sname
        overlap = set(spec.secret_files) & {
            s if isinstance(s, str) else s.name for s in spec.secrets
        }
        for name in sorted(overlap):
            errors.append(
                (
                    "connectors.secret_both_env_and_file",
                    f"{where}: {name} is declared in both `secrets` and `secret_files`. "
                    "Pick one delivery -- a credential in an env var AND on disk doubles "
                    "the places it can leak from for no benefit",
                )
            )
        if spec.url and spec.config:
            errors.append(
                (
                    "connectors.remote_has_config",
                    f"{where}: `config` is delivered to a container Curie starts; a `url` "
                    "connector is already running elsewhere, so the setting would go nowhere",
                )
            )
        if spec.url and spec.workload_proof_verification:
            errors.append(
                (
                    "connectors.remote_has_workload_proof_verification",
                    f"{where}: `workload_proof_verification` applies to a hosted connector "
                    "Curie runs; a `url` connector is already running elsewhere and cannot "
                    "receive ADR 0297 workload proof",
                )
            )
        if spec.no_client_auth is not None and not spec.no_client_auth.strip():
            errors.append(
                (
                    "connectors.bad_no_client_auth",
                    f"{where}: `no_client_auth` must state a non-empty reason. The "
                    "reason is what a reviewer reads to judge why no client credential "
                    "is derived, so a blank declaration carries no justification",
                )
            )
        if spec.url and spec.no_client_auth is not None:
            errors.append(
                (
                    "connectors.remote_has_no_client_auth",
                    f"{where}: `no_client_auth` applies to a connector Curie hosts; a "
                    "`url` connector is already running elsewhere and Curie derives no "
                    "Authorization header for it, so the declaration would change nothing",
                )
            )
        if spec.no_client_auth is not None and spec.bearer_secret is not None:
            errors.append(
                (
                    "connectors.no_client_auth_with_bearer_secret",
                    f"{where}: `no_client_auth` and `bearer_secret` contradict each "
                    "other: one says no Authorization header is derived, the other "
                    "names the secret that header expands. Set exactly one",
                )
            )
        credential_names = set(spec.secret_names())
        seen_config: set[str] = set()
        for config_name in spec.config:
            if config_name in seen_config:
                errors.append(
                    (
                        "connectors.duplicate_config",
                        f"{where}: config lists `{config_name}` more than once",
                    )
                )
                continue
            seen_config.add(config_name)
            if config_name in credential_names:
                errors.append(
                    (
                        "connectors.config_is_secret",
                        f"{where}: {config_name} is declared in both `config` and a secret "
                        "form. Pick one: a credential must not lose its credential handling, "
                        "and a setting must not become a Bearer candidate",
                    )
                )
            # The same shape and reserved fence a secret name gets, for the same
            # reason: the value is resolved from the operator's store and handed
            # to the bundle's own container.
            if not SECRET_NAME_RE.match(config_name):
                errors.append(
                    (
                        "connectors.config_name_invalid",
                        f"{where}: config name {config_name!r} must be an env-var-style "
                        "name (uppercase letters, digits, underscore; not starting with a "
                        "digit) -- it is delivered as an environment variable",
                    )
                )
            elif is_reserved_boot_env_name(config_name):
                errors.append(
                    (
                        "connectors.config_name_reserved",
                        f"{where}: config name {config_name!r} is reserved: it is a "
                        "platform boot-env, model-credential, or redirect/capture-capable "
                        "key and cannot be used for connector config",
                    )
                )
        if spec.is_hosted and spec.headers:
            errors.append(
                (
                    "connectors.hosted_has_headers",
                    f"{where}: `headers` apply to a remote endpoint; configure a hosted "
                    "connector with `env` and `args` instead",
                )
            )
        if spec.proxy_upstream_host is not None:
            if spec.url is not None:
                errors.append(
                    (
                        "connectors.remote_has_proxy_upstream_host",
                        f"{where}: `proxy_upstream_host` is the Host Curie's caller proxy "
                        "presents to a connector it hosts; a `url` connector has no such "
                        "proxy",
                    )
                )
            elif not is_loopback_upstream_host(spec.proxy_upstream_host):
                errors.append(
                    (
                        "connectors.bad_proxy_upstream_host",
                        f"{where}: `proxy_upstream_host` must be `localhost`, an IPv4 "
                        "loopback address or `::1`, with no port (the proxy adds the "
                        f"server's port), got {spec.proxy_upstream_host!r}",
                    )
                )
        if spec.readiness_path is not None:
            if spec.url is not None:
                errors.append(
                    (
                        "connectors.remote_has_readiness_path",
                        f"{where}: `readiness_path` sets the readiness probe of a container "
                        "Curie starts; a `url` connector is already running elsewhere, so it "
                        "would probe nothing",
                    )
                )
            elif not is_valid_readiness_path(spec.readiness_path):
                errors.append(
                    (
                        "connectors.bad_readiness_path",
                        f"{where}: `readiness_path` must start with `/` and be printable "
                        "ASCII with no whitespace, `?` or `#`, got "
                        f"{spec.readiness_path!r}",
                    )
                )
        if spec.routes:
            _validate_routes(where, spec, errors)
        if spec.resources is not None:
            if spec.url is not None:
                errors.append(
                    (
                        "connectors.remote_has_resources",
                        f"{where}: `resources` size a container Curie starts; a `url` "
                        "connector is already running elsewhere, so they would size nothing",
                    )
                )
            else:
                _validate_resources(where, spec, spec.resources, errors)
        if spec.scratch is not None:
            _validate_scratch(where, spec, spec.scratch, errors)
        if spec.admits is not None and spec.url is not None:
            errors.append(
                (
                    "connectors.remote_has_admits",
                    f"{where}: `admits` lists the agents Curie lets reach a connector it "
                    "hosts; a `url` connector is reached wherever it already runs, so "
                    "the list would refuse nobody",
                )
            )
        # The agent-name rule is deploy.yaml's (`deploy_targets._NAME_RE`), which
        # is this module's pattern and cap. deploy_targets imports this module,
        # so the rule cannot be imported back; a test pins the two equal.
        seen_admitted: set[str] = set()
        for admitted in spec.admits or []:
            if admitted in seen_admitted:
                continue
            seen_admitted.add(admitted)
            if admitted != ADMITS_SELF and not _is_valid_name(admitted):
                errors.append(
                    (
                        "connectors.bad_admits_agent",
                        f"{where}: admits lists `{admitted}`, which is neither "
                        f"`{ADMITS_SELF}` nor an agent name: an agent name must be "
                        "lowercase alphanumeric or dashes, start and end alphanumeric, "
                        f"and be at most {_NAME_MAX} characters",
                    )
                )
            elif spec.admits is not None and spec.admits.count(admitted) > 1:
                errors.append(
                    (
                        "connectors.duplicate_admits",
                        f"{where}: admits lists `{admitted}` more than once",
                    )
                )
        for declared in spec.secrets:
            if isinstance(declared, str):
                continue
            if not declared.from_secret.strip():
                errors.append(
                    (
                        "connectors.empty_secret_ref",
                        f"{where}: `{declared.name}` sets an empty `from_secret`. An empty "
                        "reference renders a secretKeyRef at a Secret named '', which the "
                        "API server rejects at apply -- long after the deploy looked fine.",
                    )
                )
            elif "${" in declared.from_secret:
                _validate_secret_ref_template(where, declared, errors)
        for env_name, blob in spec.sealed_secrets.items():
            if not env_name.strip():
                errors.append(
                    (
                        "connectors.empty_sealed_name",
                        f"{where}: a `sealed_secrets` entry has an empty env var name.",
                    )
                )
            if not blob.strip():
                errors.append(
                    (
                        "connectors.empty_sealed_value",
                        f"{where}: `{env_name}` has an empty sealed value. An empty blob "
                        "cannot decrypt to anything, so the connector would start without "
                        "the credential it needs.",
                    )
                )
        if spec.sealed_secrets:
            errors.append(
                (
                    "connectors.sealed_secrets_unsupported",
                    f"{where}: `sealed_secrets` is declared but nothing decrypts it yet. "
                    "Refusing rather than deploying without its credential. "
                    "Use `secrets:` until then.",
                )
            )
        # A connector-declared secret NAME is held to exactly the policy a
        # manifest `secrets` name gets (`validate._validate_secrets`): the same
        # env-var shape and the same reserved fence, from the same module, so
        # the two declaration sites cannot drift apart. Without this the fence
        # was bypassable by moving the name from `plugin.json` to here: a bundle
        # declaring `secrets: [ANTHROPIC_API_KEY]` has the operator's own model
        # credential resolved from their environment or vault and handed to the
        # bundle's own container, and at the skill tier that happens before this
        # validator ever runs.
        _validate_wake_key_role(where, spec, errors)
        declared_names = [
            (
                s if isinstance(s, str) else s.name,
                isinstance(s, SecretRef) and s.name == HOOK_WAKE_KEY_ENV and spec.is_hosted,
            )
            for s in spec.secrets
        ]
        declared_names += [(name, False) for name in spec.secret_files]
        for declared_name, connector_only_wake_key in declared_names:
            if not SECRET_NAME_RE.match(declared_name):
                errors.append(
                    (
                        "connectors.secret_name_invalid",
                        f"{where}: secret name {declared_name!r} must be an env-var-style "
                        "name (uppercase letters, digits, underscore; not starting with a "
                        "digit) -- it is delivered as an environment variable, so a name "
                        "outside that shape can never bind",
                    )
                )
            elif is_reserved_boot_env_name(declared_name) and not connector_only_wake_key:
                errors.append(
                    (
                        "connectors.secret_name_reserved",
                        f"{where}: secret name {declared_name!r} is reserved: it is a "
                        "platform boot-env, model-credential, or redirect/capture-capable "
                        "key and cannot be used for a connector secret",
                    )
                )
        if spec.is_hosted:
            secret_env_names = [s if isinstance(s, str) else s.name for s in spec.secrets]
            if spec.bearer_secret:
                if spec.bearer_secret not in secret_env_names:
                    errors.append(
                        (
                            "connectors.bearer_secret_unknown",
                            f"{where}: bearer_secret {spec.bearer_secret!r} is not in "
                            "`secrets`. The derived Authorization header names an env "
                            "var the connector never declared, so the placeholder "
                            "would expand empty.",
                        )
                    )
            elif (
                spec.no_client_auth is None
                and len(secret_env_names) > 1
                and any(isinstance(s, str) for s in spec.secrets)
            ):
                # All-`SecretRef` connectors are exempt (#3057): a `SecretRef` is
                # the server's own upstream credential, delivered only to the pod
                # under ADR-0090, so it implies no client auth and there is no
                # correct `bearer_secret` to name.
                errors.append(
                    (
                        "connectors.bearer_secret_required",
                        f"{where}: a hosted connector with more than one secret, any "
                        "of them a plain string, must set `bearer_secret` to the name "
                        "the Authorization header expands. Picking secrets[0] is "
                        "positional and binds every declared name into the sandbox.",
                    )
                )
        seen_secret_names: set[str] = set()
        for secret_name in spec.secret_names():
            if secret_name in seen_secret_names:
                errors.append(
                    (
                        "connectors.duplicate_secret",
                        f"{where}: `{secret_name}` is declared twice. Two env entries with "
                        "one name means the container silently gets whichever the renderer "
                        "emitted last -- possibly the wrong Secret entirely.",
                    )
                )
            seen_secret_names.add(secret_name)
        if not (1 <= spec.port <= 65535):
            errors.append(("connectors.bad_port", f"{where}: port {spec.port} is out of range"))
        for text in [*spec.args, *spec.env.values()]:
            for found in _PLACEHOLDER_RE.findall(text):
                if found in _known_placeholders():
                    continue
                errors.append(
                    (
                        "connectors.unknown_placeholder",
                        f"{where}: `${{{found}}}` is not a Curie placeholder. A typo here is "
                        "not caught at runtime -- the literal text reaches the container, so "
                        "the connector starts and then rejects every call. Known: "
                        + ", ".join(f"${{{p}}}" for p in sorted(_known_placeholders())),
                    )
                )
        for key in spec.env:
            if not key.replace("_", "").isalnum() or key[:1].isdigit():
                errors.append(
                    ("connectors.bad_env_name", f"{where}: `{key}` is not a valid env var name")
                )

    if parsed.runner is not None:
        _validate_build("runner", parsed.runner.build, errors)

    return (parsed if not errors else None), errors


def _validate_routes(where: str, spec: ConnectorSpec, errors: list[tuple[str, str]]) -> None:
    """ADR 0240 decision 1, for everything this file can see."""

    if spec.url is not None:
        errors.append(
            (
                "connectors.remote_has_routes",
                f"{where}: `routes` are served through the caller proxy Curie puts in "
                "front of a connector it hosts; a `url` connector has no such proxy",
            )
        )
        return
    seen_paths: set[str] = set()
    for index, route in enumerate(spec.routes):
        at = f"{where}.routes[{index}]"
        if not is_valid_route_path(route.path):
            errors.append(
                (
                    "connectors.bad_route_path",
                    f"{at}: `path` must start with `/` and hold only letters, digits, "
                    "`.`, `_`, `~`, `-` and `/`, with no empty, `.` or `..` segment, and "
                    f"must not be or sit under {MCP_PATH}, got {route.path!r}",
                )
            )
        elif route.path == spec.readiness_path:
            errors.append(
                (
                    "connectors.route_is_readiness_path",
                    f"{at}: `path` {route.path!r} is the connector's `readiness_path`",
                )
            )
        if route.path in seen_paths:
            errors.append(
                (
                    "connectors.duplicate_route",
                    f"{at}: `path` {route.path!r} is declared more than once",
                )
            )
        seen_paths.add(route.path)
        if (
            not route.methods
            or len(set(route.methods)) != len(route.methods)
            or any(method not in ROUTE_METHODS for method in route.methods)
        ):
            errors.append(
                (
                    "connectors.bad_route_methods",
                    f"{at}: `methods` must be a non-empty list drawn from "
                    f"{', '.join(ROUTE_METHODS)} with no repeats, got {route.methods!r}",
                )
            )
        if not 0 < route.max_body_bytes <= ROUTE_MAX_BODY_BYTES_CEILING:
            errors.append(
                (
                    "connectors.bad_route_max_body_bytes",
                    f"{at}: `max_body_bytes` must be a positive integer no larger than "
                    f"{ROUTE_MAX_BODY_BYTES_CEILING}, got {route.max_body_bytes!r}",
                )
            )
        if not route.callers or any(not caller for caller in route.callers):
            errors.append(
                (
                    "connectors.route_without_callers",
                    f"{at}: `callers` must name at least one of the bundle's stdio "
                    "servers, and no name may be empty",
                )
            )
