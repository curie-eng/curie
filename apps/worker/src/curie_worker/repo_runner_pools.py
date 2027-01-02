"""Schema and reader for the CURIE_REPO_RUNNER_POOLS worker input (ADR 0216).

The worker parses this at startup; the sandbox substrate selects a
repository's pool from it. Pool names are opaque: chart rendering owns the
agent and digest identity behind each name.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from ipaddress import ip_network
from typing import Annotated, Any, Literal, Self

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    RootModel,
    StrictBool,
    StrictInt,
    StrictStr,
    TypeAdapter,
    ValidationError,
    field_validator,
    model_validator,
)

from .sandbox.daemon_config import ToolDaemonConfig

REPO_RUNNER_POOLS_ENV = "CURIE_REPO_RUNNER_POOLS"
_IMAGE_DIGEST = re.compile(r"@(sha256:[0-9a-f]{64})$")

Digest = Annotated[StrictStr, Field(pattern=r"^sha256:[0-9a-f]{64}$")]
RepositoryPath = Annotated[
    StrictStr,
    Field(pattern=r"^[A-Za-z0-9_][A-Za-z0-9._~-]*(?:/[A-Za-z0-9_][A-Za-z0-9._~-]*)+$"),
]
PoolName = Annotated[
    StrictStr, Field(max_length=63, pattern=r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
]
# The api's build-probe name semantics (``NonBlank``: contains a non-whitespace
# character) within the observation bounds. NUL cannot be stored in a facts row.
MAX_PROBES = 8
MAX_PROBE_ARGUMENTS = 16
MAX_PROBE_ARGUMENT_LENGTH = 256
ProbeName = Annotated[StrictStr, Field(min_length=1, max_length=63, pattern=r"\S")]
ProbeArgument = Annotated[StrictStr, Field(max_length=256)]


def _probe_executable(command: tuple[str, ...]) -> tuple[str, ...]:
    if not command[0].strip():
        raise ValueError("a probe command must start with a non-blank executable")
    if command[0].startswith("-"):
        # The no-shell transport execs the argv directly, so a dash-initial
        # executable could be parsed as an option and never become a pass.
        raise ValueError("a probe executable must not begin with a dash")
    return command


def _probe_transport_safe(command: tuple[str, ...]) -> tuple[str, ...]:
    for word in command:
        if "\x00" in word:
            raise ValueError("probe arguments must not contain NUL")
        if "$" in word:
            raise ValueError(
                "probe arguments must not contain a dollar sign: the credential-free "
                "probe transport executes argv literally and does not expand variables"
            )
    return command


def _probe_name_without_nul(name: str) -> str:
    if "\x00" in name:
        raise ValueError("probe names must not contain NUL")
    return name


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)


class EgressPort(_Model):
    """One TCP destination port, matching the chart's existing egress shape."""

    protocol: Literal["TCP"] = "TCP"
    port: Annotated[StrictInt, Field(ge=1, le=65535)]


class EgressRule(_Model):
    """A destination CIDR and its allowed TCP ports."""

    cidr: Annotated[StrictStr, Field(pattern=r"^[^\s/]+/[0-9]{1,3}$")]
    ports: tuple[EgressPort, ...] = Field(min_length=1)

    @field_validator("cidr")
    @classmethod
    def check_cidr(cls, value: str) -> str:
        ip_network(value)
        return value


class RepoRunnerProbe(_Model):
    """One operator-declared command probe of a repository runner (#6236).

    ``command`` is a bounded argv executed without a shell in the selected
    credential-free runner; a blank argument beyond the executable stays valid,
    matching the api's build-probe contract. ``public_safe`` is the operator's
    publication authorization for the probe ID (#6236 decision 5): omitted is
    false, validated as a boolean only, and carried current-valued with the
    probe ID through the selected-runner binding metadata. A false value is
    carried by omission.
    """

    name: Annotated[ProbeName, AfterValidator(_probe_name_without_nul)]
    command: Annotated[
        tuple[ProbeArgument, ...],
        Field(min_length=1, max_length=MAX_PROBE_ARGUMENTS),
        AfterValidator(_probe_executable),
        AfterValidator(_probe_transport_safe),
    ]
    public_safe: StrictBool = Field(default=False, exclude_if=lambda value: not value)


class RepoRunnerPool(_Model):
    """An opaque pool with index, amd64 and arm64 image identities in order."""

    model_config = ConfigDict(
        json_schema_extra={
            "if": {"properties": {"docker": {"const": True}}},
            "then": {"required": ["daemon"], "properties": {"daemon": {"type": "object"}}},
            "else": {"not": {"required": ["daemon"]}},
        }
    )

    pool: PoolName
    digests: tuple[Digest, Digest, Digest]
    base: Digest
    docker: StrictBool
    egress: tuple[EgressRule, ...] = ()
    probes: tuple[RepoRunnerProbe, ...] = Field(
        default=(), max_length=MAX_PROBES, exclude_if=lambda value: not value
    )
    daemon: ToolDaemonConfig | None = Field(default=None, exclude_if=lambda value: value is None)

    @model_validator(mode="after")
    def check_unique_probe_names(self) -> Self:
        names = [probe.name for probe in self.probes]
        if len(set(names)) != len(names):
            raise ValueError("repository runner probes must have unique names")
        return self

    @model_validator(mode="before")
    @classmethod
    def check_daemon_presence(cls, value: Any) -> Any:
        if isinstance(value, Mapping):
            if value.get("docker") is True and value.get("daemon") is None:
                raise ValueError("Docker-enabled pools require a daemon object")
            if value.get("docker") is False and "daemon" in value:
                raise ValueError("Docker-disabled pools forbid daemon configuration")
        return value


class RepoRunnerPools(RootModel[dict[RepositoryPath, RepoRunnerPool]]):
    """The repository binding paths carried by worker repository names."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)


def parse_repo_runner_pools(raw: str | None) -> RepoRunnerPools:
    """Parse the env value; blank is empty, anything invalid fails closed."""

    if raw is None or not raw.strip():
        return RepoRunnerPools({})
    try:
        return RepoRunnerPools.model_validate_json(raw)
    except ValidationError as exc:
        first = exc.errors(include_input=False, include_context=False, include_url=False)[0]
        category = "invalid JSON" if first["type"] == "json_invalid" else "invalid configuration"
        raise ValueError(
            f"{REPO_RUNNER_POOLS_ENV} is not a valid repository runner pool map: "
            f"{exc.error_count()} error(s), {category}"
        ) from None


def platform_runner_digest(image: str | None) -> str | None:
    """The ``sha256:`` digest pinned on a runner image reference, or None."""

    match = _IMAGE_DIGEST.search(image or "")
    return match.group(1) if match else None


def build_schema() -> dict[str, Any]:
    """Export the pool input as a JSON Schema document."""

    schema = RepoRunnerPools.model_json_schema()
    schema["propertyNames"] = TypeAdapter(RepositoryPath).json_schema()
    schema["$schema"] = "https://json-schema.org/draft/2020-12/schema"
    schema["$id"] = "https://curietech.ai/schemas/repo-runner-pools.schema.json"
    return schema


def render_schema() -> str:
    """Render the canonical schema with sorted keys and a trailing newline."""

    return json.dumps(build_schema(), indent=2, sort_keys=True) + "\n"
