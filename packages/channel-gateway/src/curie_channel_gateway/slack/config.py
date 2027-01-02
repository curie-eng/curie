"""Typed configuration for the dispatcher, read from the process environment.

The dispatcher needs two Slack tokens (an app-level token for Socket Mode and a
bot token for Web API calls), a Valkey connection, and the stream/dedupe/backoff
knobs. ``DispatcherConfig`` is a ``pydantic_settings.BaseSettings`` (the house
pattern, see ``apps/api``): construct it with no arguments and it reads the
environment on init, falling back to the defaults below for anything absent.

Env mapping:
    SLACK_APP_TOKEN            -> slack_app_token   (xapp-..., Socket Mode)
    SLACK_BOT_TOKEN            -> slack_bot_token   (xoxb-..., Web API)
    SLACK_SIGNING_SECRET       -> slack_signing_secret (optional; unused in
                                  Socket Mode, kept for Bolt App construction)
    CURIE_SLACK_IDENTITIES     -> slack_identities (ADR-0168 decision 1)
    CURIE_SLACK_OMIT_DEFAULT_IDENTITY -> slack_omit_default_identity
    VALKEY_HOST                -> valkey_host
    VALKEY_PORT                -> valkey_port
    VALKEY_PASSWORD            -> valkey_password
    VALKEY_DB                  -> valkey_db
    VALKEY_TLS                 -> valkey_tls
    CURIE_STREAM             -> stream
    CURIE_DEDUPE_PREFIX      -> dedupe_prefix
    CURIE_DEDUPE_TTL_SECONDS -> dedupe_ttl_seconds
    CURIE_PLACEHOLDER_TEXT   -> placeholder_text
    CURIE_BACKOFF_INITIAL_SECONDS -> backoff_initial_seconds
    CURIE_BACKOFF_MAX_SECONDS     -> backoff_max_seconds
    CURIE_BACKOFF_MULTIPLIER      -> backoff_multiplier
    CURIE_API_URL            -> api_base_url  (CURIE_API_BASE_URL: deprecated alias)
    CURIE_API_KEY            -> api_key
    CURIE_APPROVAL_CHAT_ATTESTER_SECRET -> approval_chat_attester_secret
    CURIE_API_PREFLIGHT_TIMEOUT_SECONDS -> api_preflight_timeout_s
    CURIE_ADMISSION_CACHE_TTL_SECONDS -> admission_cache_ttl_s
    CURIE_ADMISSION_STALE_SECONDS     -> admission_stale_s
    CURIE_ADMISSION_CACHE_PREFIX      -> admission_cache_prefix
    CURIE_THREAD_CONTEXT_CACHE_PREFIX -> thread_context_cache_prefix
    CURIE_THREAD_CONTEXT_TTL_SECONDS  -> thread_context_ttl_seconds
    CURIE_MENTION_RECEIPT_TTL_SECONDS -> mention_receipt_ttl_seconds
    FACTORY_VOICE_ENABLED            -> factory_voice_enabled
    CURIE_DM_CONTINUITY_MAX_MESSAGES  -> dm_continuity_max_messages
    CURIE_HEARTBEAT_FILE             -> heartbeat_file
    CURIE_HEARTBEAT_INTERVAL_SECONDS -> heartbeat_interval_s
    CURIE_TEST_INSTALLATION_ENABLED  -> test_installation_enabled (ADR 0202)
    CURIE_TEST_INSTALLATION_DRIVERS  -> test_installation_drivers (ADR 0202)
"""

import json
import os
from typing import Annotated

from aci_protocol.service_config import (
    API_KEY_ENV,
    HEARTBEAT_FILE_ENV,
    HEARTBEAT_INTERVAL_ENV,
    RUNS_STREAM_DEFAULT,
    STREAM_ENV,
    AliasOnlyEnvSource,
    api_url_validation_alias,
    warn_if_deprecated_api_url_env,
)
from aci_protocol.slack_identities import SLACK_IDENTITIES_ENV, SlackIdentities
from aci_protocol.turn import DEFAULT_IDENTITY
from curie_internal.driver_declaration import (
    TEST_INSTALLATION_DRIVERS_ENV,
    TEST_INSTALLATION_ENABLED_ENV,
    DeclaredDriver,
    parse_drivers,
    refuse_published_defaults,
)
from curie_internal.identity_context import CanonicalUUID
from curie_internal.keyspace import (
    ADMISSION_KEY_PREFIX_DEFAULT,
    DEDUPE_KEY_PREFIX_DEFAULT,
    DELIVERY_RETRY_KEY_PREFIX_DEFAULT,
    THREAD_CONTEXT_KEY_PREFIX_DEFAULT,
)
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict
from pydantic_settings.sources import (
    PydanticBaseSettingsSource,
)


def release_identity() -> str:
    """Which Curie release this process is, for overlap logs.

    Not a Settings field and not a chart env. Reads the environment at call
    time so a test can set ``CURIE_RELEASE_IDENTITY`` or ``HOSTNAME`` without
    reconstructing ``DispatcherConfig``. Kubernetes already supplies
    ``HOSTNAME`` as the pod name.
    """
    return os.environ.get("CURIE_RELEASE_IDENTITY") or os.environ.get("HOSTNAME") or "unknown"


class ThreadedBotAdmission(BaseModel):
    """One explicitly trusted bot in one channel; no wildcard or cross product."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    channel_id: str = Field(strict=True, pattern=r"^[CG][A-Z0-9]+$")
    bot_id: str = Field(strict=True, pattern=r"^B[A-Z0-9]+$")


SLACK_APP_ID_PATTERN = r"^A[A-Z0-9]+$"


class AppMentionAdmission(BaseModel):
    """Trust one posting Slack app for one receiving installation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider_installation_id: CanonicalUUID
    app_id: str = Field(strict=True, pattern=SLACK_APP_ID_PATTERN)


class DispatcherConfig(BaseSettings):
    """Everything the dispatcher needs to run, in one typed object."""

    model_config = SettingsConfigDict(
        frozen=True, populate_by_name=True, extra="ignore"
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Swap the env source so aliased fields read only their alias."""
        # Surface the CURIE_API_BASE_URL -> CURIE_API_URL rename (#496).
        warn_if_deprecated_api_url_env()
        return (
            init_settings,
            AliasOnlyEnvSource(settings_cls),
            dotenv_settings,
            file_secret_settings,
        )

    slack_app_token: str = ""
    slack_bot_token: str = ""
    slack_signing_secret: str = ""
    # The Slack identities the chart declares (ADR-0168 decision 1). Parsed
    # here so a malformed declaration refuses boot; the dispatcher connects one
    # Bolt app per declared identity (decision 2, `identities.py`).
    slack_identities: SlackIdentities = Field(default=(), validation_alias=SLACK_IDENTITIES_ENV)
    # Opt in to a deployment that declares only named identities: ``default``
    # stays declared (a route that names no identity still means it) but its
    # Bolt app is not connected, so blank default tokens cannot crash boot.
    slack_omit_default_identity: bool = Field(
        default=False, validation_alias="CURIE_SLACK_OMIT_DEFAULT_IDENTITY"
    )
    slack_threaded_bot_allowlist: Annotated[tuple[ThreadedBotAdmission, ...], NoDecode] = Field(
        default=(), validation_alias="CURIE_SLACK_THREADED_BOT_ALLOWLIST"
    )
    slack_app_mention_allowlist: Annotated[tuple[AppMentionAdmission, ...], NoDecode] = Field(
        default=(), validation_alias="CURIE_SLACK_APP_MENTION_ALLOWLIST"
    )
    # Channels whose mentions only prove delivery (#4960): counted and refused
    # before admission, so a scheduled poster can probe every identity.
    slack_delivery_canary_channels: Annotated[
        tuple[Annotated[str, Field(strict=True, pattern=r"^[CG][A-Z0-9]+$")], ...], NoDecode
    ] = Field(default=(), validation_alias="CURIE_SLACK_DELIVERY_CANARY_CHANNELS")

    # The test installation declaration (ADR 0202 decision 1), rendered only
    # by the chart. On, the boot refuses a published default secret, and the
    # Slack preflight keeps each driver identity to its own agent
    # (preflight.check_test_installation_drivers).
    test_installation_enabled: bool = Field(
        default=False, validation_alias=TEST_INSTALLATION_ENABLED_ENV
    )
    test_installation_drivers: Annotated[tuple[DeclaredDriver, ...], NoDecode] = Field(
        default=(), validation_alias=TEST_INSTALLATION_DRIVERS_ENV
    )
    test_installation_thread_turn_limit: int = Field(
        default=10, ge=1, le=100, validation_alias="CURIE_TEST_INSTALLATION_THREAD_TURN_LIMIT"
    )

    valkey_host: str = "localhost"
    valkey_port: int = 6379
    valkey_password: str = ""
    valkey_db: int = 0
    # TLS transport for a BYO Valkey, rendered by the chart from valkey.tls.
    # Off by default: the in-chart store and the compose lane are both cleartext
    # by design (#2315).
    valkey_tls: bool = False

    stream: str = Field(default=RUNS_STREAM_DEFAULT, validation_alias=STREAM_ENV)
    dedupe_prefix: str = Field(
        default=DEDUPE_KEY_PREFIX_DEFAULT, validation_alias="CURIE_DEDUPE_PREFIX"
    )
    dedupe_ttl_seconds: int = Field(
        default=3600, validation_alias="CURIE_DEDUPE_TTL_SECONDS"
    )
    # Bounded durable retry in Valkey for inbound Slack deliveries paused only
    # because admission or the platform API is unavailable.
    delivery_retry_prefix: str = Field(
        default=DELIVERY_RETRY_KEY_PREFIX_DEFAULT,
        validation_alias="CURIE_DELIVERY_RETRY_PREFIX",
    )
    delivery_retry_window_s: float = Field(
        default=180.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="CURIE_DELIVERY_RETRY_WINDOW_SECONDS",
    )
    delivery_retry_initial_s: float = Field(
        default=2.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="CURIE_DELIVERY_RETRY_INITIAL_SECONDS",
    )
    delivery_retry_max_s: float = Field(
        default=30.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="CURIE_DELIVERY_RETRY_MAX_SECONDS",
    )

    # Platform API for the approval click-to-resolve flow (#246). Defaults match
    # the API's dev stack, mirroring the worker's settings for the same seam.
    api_base_url: str = Field(
        default="http://localhost:8000", validation_alias=api_url_validation_alias()
    )
    api_key: str = Field(default="curie-dev-key", validation_alias=API_KEY_ENV)
    # Socket Mode proves which Slack user acted, but the platform API accepts
    # that fact only when the dispatcher attests it with a credential held by
    # no other caller class (ADR-0106). This is deliberately required: falling
    # back to the widely shared platform key would let any holder mint a chat
    # identity and recreate the caller-asserted boundary under a signed shape.
    approval_chat_attester_secret: str = Field(
        validation_alias="CURIE_APPROVAL_CHAT_ATTESTER_SECRET"
    )
    # The operator directory holding receivers.json (HTTP-INVOCATION-EXECUTION-20).
    # Unset selects no HTTP receiver; any value must initialize completely.
    http_receiver_dir: str | None = Field(
        default=None, validation_alias="CURIE_HTTP_RECEIVER_DIR"
    )
    # Deadline for the boot-time gate on that wiring (see preflight.py). Long
    # enough to absorb the API's own startup. Must be positive: the gate is the
    # AC2 requirement, so a non-positive value is a config error at boot rather
    # than a silent way to turn it off. Non-finite is rejected for the same
    # reason: `inf` passes `gt=0` but hangs the boot gate forever, so the pod
    # never exits, never crash-loops, and the operator never gets the signal the
    # gate exists to produce.
    api_preflight_timeout_s: float = Field(
        default=30.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="CURIE_API_PREFLIGHT_TIMEOUT_SECONDS",
    )

    # How long an admission answer from the platform API counts (ADR 0175
    # decision 2), which is also how long a caller-list change takes to apply
    # in Slack. The stale window is how long an EXPIRED answer still counts
    # while the API cannot answer; past it, and with nothing cached, a caller
    # is refused. Finite and positive for the same reason as the preflight
    # deadline: `inf` would turn the fail-closed rule off without saying so.
    admission_cache_ttl_s: float = Field(
        default=30.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="CURIE_ADMISSION_CACHE_TTL_SECONDS",
    )
    admission_stale_s: float = Field(
        default=300.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="CURIE_ADMISSION_STALE_SECONDS",
    )
    # Where the admission answers persist in Valkey, so a restarted dispatcher
    # keeps them (every key expires with the stale window). A prefix for the
    # same reason `dedupe_prefix` is one: two installs sharing a Valkey must not
    # read each other's answers.
    admission_cache_prefix: str = Field(
        default=ADMISSION_KEY_PREFIX_DEFAULT, validation_alias="CURIE_ADMISSION_CACHE_PREFIX"
    )

    # @spec slack-alert-followup-context: Context cache and restart behavior.
    # Where a validated thread-root answer persists, so a restart keeps the
    # context a later reply needs; a prefix so two installs sharing a Valkey
    # never read each other's. The retention matches the idle transcript window.
    thread_context_cache_prefix: str = Field(
        default=THREAD_CONTEXT_KEY_PREFIX_DEFAULT,
        validation_alias="CURIE_THREAD_CONTEXT_CACHE_PREFIX",
    )
    thread_context_ttl_seconds: int = Field(
        default=30 * 24 * 60 * 60,
        gt=0,
        validation_alias="CURIE_THREAD_CONTEXT_TTL_SECONDS",
    )
    # How long a threaded human mention's receipt (#5414) is kept for the
    # worker's factory steering check; past it, a mapped root refuses the turn.
    mention_receipt_ttl_seconds: int = Field(
        default=7 * 24 * 60 * 60,
        gt=0,
        validation_alias="CURIE_MENTION_RECEIPT_TTL_SECONDS",
    )
    factory_voice_enabled: bool = Field(default=False, validation_alias="FACTORY_VOICE_ENABLED")
    # How many earlier direct messages a top-level im may quote. Zero turns
    # the read off. The alias is the only env name; a boolean is not a count.
    dm_continuity_max_messages: int = Field(
        default=20,
        ge=0,
        le=40,
        validation_alias="CURIE_DM_CONTINUITY_MAX_MESSAGES",
    )

    placeholder_text: str = Field(
        default="On it. Working on your request.",
        validation_alias="CURIE_PLACEHOLDER_TEXT",
    )
    # CURIE_SHIMMER and CURIE_STATUS_TEXT are deliberately NOT read here (#1312).
    # The dispatcher no longer touches the Slack assistant-thread status: setting
    # it from this side put a best-effort cosmetic call in front of the durable
    # enqueue, and split set/clear across two processes. Both env names are
    # unchanged and now read by the worker alone -- see
    # apps/worker/src/curie_worker/config.py.
    #
    # One token does change meaning, and it is worth naming rather than claiming
    # blanket compatibility: the deleted parser here accepted `on` as truthy and
    # the worker's does not. `CURIE_SHIMMER=on` therefore used to mean "the
    # dispatcher raises the caption and the worker never lowers it", which is the
    # stranded shimmer #1312 was filed to kill, not a working configuration. It
    # was produced by nothing in the repo, documented nowhere, and rendered by
    # neither chart Deployment.

    backoff_initial_seconds: float = Field(
        default=1.0, gt=0, validation_alias="CURIE_BACKOFF_INITIAL_SECONDS"
    )
    backoff_max_seconds: float = Field(
        default=30.0, gt=0, validation_alias="CURIE_BACKOFF_MAX_SECONDS"
    )
    backoff_multiplier: float = Field(
        default=2.0, gt=1, validation_alias="CURIE_BACKOFF_MULTIPLIER"
    )

    # A daemon thread touches heartbeat_file every heartbeat_interval_s so an exec
    # liveness probe can restart the pod if the process fully wedges.
    heartbeat_file: str = Field(
        default="/tmp/curie-dispatcher.heartbeat",
        validation_alias=HEARTBEAT_FILE_ENV,
    )
    heartbeat_interval_s: float = Field(
        default=10.0, validation_alias=HEARTBEAT_INTERVAL_ENV
    )

    @field_validator("slack_threaded_bot_allowlist", "slack_app_mention_allowlist", mode="before")
    @classmethod
    def _decode_slack_allowlist(cls, value: object) -> object:
        # Decode here so JSON null is rejected instead of being discarded by
        # the settings env source and silently replaced by the empty default.
        return json.loads(value) if isinstance(value, str) else value

    @field_validator("slack_delivery_canary_channels", mode="before")
    @classmethod
    def _decode_delivery_canary_channels(cls, value: object) -> object:
        # As above: decode here so JSON null and a bare string are refused,
        # not replaced by the empty default or split into characters.
        decoded = json.loads(value) if isinstance(value, str) else value
        if not isinstance(decoded, list | tuple):
            raise ValueError("CURIE_SLACK_DELIVERY_CANARY_CHANNELS must be a JSON list")
        return decoded

    @field_validator("test_installation_thread_turn_limit", mode="before")
    @classmethod
    def _thread_cap_is_not_a_boolean(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError(
                "test installation thread turn limit must be an integer, not a boolean"
            )
        return value

    @field_validator("dm_continuity_max_messages", mode="before")
    @classmethod
    def _dm_continuity_bound_is_not_a_boolean(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("dm continuity max messages must be an integer, not a boolean")
        return value

    @field_validator("test_installation_drivers", mode="before")
    @classmethod
    def _parse_test_installation_drivers(cls, value: object) -> object:
        return parse_drivers(value)

    @model_validator(mode="after")
    def _refuse_published_defaults_on_a_test_installation(self) -> "DispatcherConfig":
        """Refuse boot on a published default secret while declared a test installation.

        The chart cannot see a secret supplied another way, and a compose stack
        never renders the chart (ADR 0202). The dispatcher checks the two it
        holds; the API checks its own.
        """
        refuse_published_defaults(
            self.test_installation_enabled,
            {
                API_KEY_ENV: self.api_key,
                "CURIE_APPROVAL_CHAT_ATTESTER_SECRET": self.approval_chat_attester_secret,
            },
        )
        return self

    @model_validator(mode="after")
    def _omitting_default_needs_named_identities_and_no_default_tokens(
        self,
    ) -> "DispatcherConfig":
        """Refuse an omitted default identity that has nothing else to connect or holds tokens."""

        if not self.slack_omit_default_identity:
            return self
        if not any(identity.name != DEFAULT_IDENTITY for identity in self.slack_identities):
            raise ValueError(
                "CURIE_SLACK_OMIT_DEFAULT_IDENTITY needs CURIE_SLACK_IDENTITIES to "
                "declare at least one identity besides 'default'"
            )
        if self.slack_app_token.strip() or self.slack_bot_token.strip():
            raise ValueError(
                "CURIE_SLACK_OMIT_DEFAULT_IDENTITY is set but the default Slack "
                "tokens (SLACK_APP_TOKEN, SLACK_BOT_TOKEN) are not blank; unset "
                "them or unset the omit setting"
            )
        return self

    @model_validator(mode="after")
    def _stale_window_covers_the_ttl(self) -> "DispatcherConfig":
        """Refuse a stale window shorter than the TTL it extends."""

        if self.admission_stale_s < self.admission_cache_ttl_s:
            raise ValueError(
                "CURIE_ADMISSION_STALE_SECONDS must be at least "
                "CURIE_ADMISSION_CACHE_TTL_SECONDS: it is how long an expired "
                "answer still counts while the API is down"
            )
        return self

    @model_validator(mode="after")
    def _require_independent_chat_attester(self) -> "DispatcherConfig":
        """Fail boot when the Slack identity attester is absent or shared."""

        if not self.approval_chat_attester_secret.strip():
            raise ValueError("CURIE_APPROVAL_CHAT_ATTESTER_SECRET must be non-blank")
        if self.approval_chat_attester_secret == self.api_key:
            raise ValueError(
                "CURIE_APPROVAL_CHAT_ATTESTER_SECRET must differ from CURIE_API_KEY"
            )
        return self

    def dedupe_key(self, slack_event_id: str) -> str:
        """The Valkey key that guards a single Slack event id against retries."""
        return f"{self.dedupe_prefix}{slack_event_id}"
