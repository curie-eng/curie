"""Runtime configuration for the Curie API server.

All values default to the compose dev stack (see compose.dev.yaml and
.env.example) so a local run needs no .env, with one exception: the two S3
credentials default to empty, because an empty credential is the signal that
selects the AWS provider chain for the key-free BYO object store path (#1559).
A local run against the compose RustFS therefore has to supply them, from .env
or the environment; the dev values live in .env.example and compose.dev.yaml.
Override any field via the matching environment variable for shared or
production deployments.
"""

import json
import re
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Any, Literal, Self
from urllib.parse import quote, unquote, urlsplit, urlunsplit

from aci_protocol import (
    DEAD_LETTER_STREAM_ENV,
    EVAL_STREAM_DEFAULT,
    RUNS_STREAM_DEFAULT,
    STREAM_ENV,
    WORKER_GROUP_DEFAULT,
    derive_dead_letter_stream_name,
)
from aci_protocol.slack_identities import SLACK_IDENTITIES_ENV, SlackIdentities
from curie_channel_gateway.token_custody import refuse_slack_tokens
from curie_internal.driver_declaration import (
    PUBLISHED_DEFAULT_API_KEY,
    PUBLISHED_DEFAULT_APPROVAL_CHAT_ATTESTER_SECRET,
    PUBLISHED_DEFAULT_INTERNAL_WORKER_TOKEN,
    PUBLISHED_DEFAULT_REMEDIATION_AUTHORITY_KEY,
    TEST_INSTALLATION_DRIVERS_ENV,
    TEST_INSTALLATION_ENABLED_ENV,
    DeclaredDriver,
    parse_drivers,
    refuse_published_defaults,
)
from curie_internal.keyspace import SANDBOX_KEY_PREFIX_DEFAULT, WORKER_KEY_PREFIX_DEFAULT
from curie_upgrade_pause import authoritative_key
from plugin_format.connector_render import ConnectorProxy, GrantStore, is_service_account_name
from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from .e2e_connector import E2EInstall
from .forges import types as forge_types
from .forges.config import ForgesConfig
from .repo_full_name import normalize_repo_full_name
from .workspace_policy import valid_allowlist_entry

# Dev-only default secrets. The production boot gate refuses to start when any of
# these is still in place under ENVIRONMENT=prod.
_DEV_DEFAULT_API_KEY = PUBLISHED_DEFAULT_API_KEY
_DEV_DEFAULT_WEBHOOK_SECRET = "dev-webhook-secret"
_DEV_DEFAULT_INTERNAL_WORKER_TOKEN = PUBLISHED_DEFAULT_INTERNAL_WORKER_TOKEN
_DEV_DEFAULT_APPROVAL_CHAT_ATTESTER_SECRET = PUBLISHED_DEFAULT_APPROVAL_CHAT_ATTESTER_SECRET
_DEV_DEFAULT_REMEDIATION_AUTHORITY_KEY = PUBLISHED_DEFAULT_REMEDIATION_AUTHORITY_KEY
# A Kubernetes namespace name, the shape personal_claude_custody_namespace_ck pins.
_DNS_LABEL = re.compile(r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?")

# The key of the chart Secret that holds the Valkey password, the same key the
# API, worker and dispatcher read VALKEY_PASSWORD from (#5550).
GRANT_STORE_SECRET_KEY = "valkeyPassword"


class ScheduledPilot(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    target_ref: str = Field(min_length=1)
    job: str = Field(min_length=1)
    test_step: str = Field(min_length=1)
    dispatch_job: str = Field(min_length=1)
    verify_job: str = Field(min_length=1)

    @field_validator("target_ref", "job", "test_step", "dispatch_job", "verify_job")
    @classmethod
    def _text(cls, value: str) -> str:
        if not value.strip() or value != value.strip():
            raise ValueError("must be non-empty text without surrounding whitespace")
        return value


class ScheduledSourceSetting(BaseModel):
    """One configured scheduled CI source (ADR 0299 decision 2, #6065).

    The wrapper workflow fires on ``cron`` in ``repository`` (its immutable id
    is ``repository_id``; the path is for display) and dispatches the child
    workflow on ``target_ref``; a failure of ``test_step`` in ``job`` is the
    signal. Every field is required and unknown fields are refused.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    repository: str = Field(min_length=3)
    repository_id: int = Field(gt=0)
    wrapper_workflow_id: int = Field(gt=0)
    cron: str = Field(min_length=1)
    target_ref: str = Field(min_length=1)
    child_workflow_id: int = Field(gt=0)
    job: str = Field(min_length=1)
    test_step: str = Field(min_length=1)

    @field_validator("repository")
    @classmethod
    def _repository(cls, value: str) -> str:
        return normalize_repo_full_name(value)

    @field_validator("cron", "target_ref", "job", "test_step")
    @classmethod
    def _text(cls, value: str) -> str:
        if not value.strip() or value != value.strip():
            raise ValueError("must be non-empty text without surrounding whitespace")
        return value


def parse_scheduled_sources(value: object) -> tuple[ScheduledSourceSetting, ...]:
    """FACTORY_SCHEDULED_SOURCES: a JSON list of sources; empty turns intake off.

    A malformed value refuses boot. Two sources with the same repository id,
    wrapper workflow would settle each other's runs (one source decides every run
    of its wrapper, whatever the cron), so they are refused.
    """

    if isinstance(value, str):
        try:
            value = json.loads(value) if value.strip() else []
        except ValueError:
            raise ValueError("FACTORY_SCHEDULED_SOURCES must be a JSON list") from None
    if isinstance(value, tuple):
        value = list(value)
    if not isinstance(value, list):
        raise ValueError("FACTORY_SCHEDULED_SOURCES must be a JSON list")
    sources: list[ScheduledSourceSetting] = []
    for index, entry in enumerate(value):
        if isinstance(entry, ScheduledSourceSetting):
            sources.append(entry)
            continue
        try:
            sources.append(ScheduledSourceSetting.model_validate(entry))
        except ValidationError as exc:
            fields = sorted({".".join(str(p) for p in error["loc"]) for error in exc.errors()})
            raise ValueError(
                f"FACTORY_SCHEDULED_SOURCES[{index}] is invalid: {', '.join(fields) or 'entry'}"
            ) from None
    keys = [(s.repository_id, s.wrapper_workflow_id) for s in sources]
    if len(set(keys)) != len(keys):
        raise ValueError(
            "FACTORY_SCHEDULED_SOURCES names one repository and wrapper workflow twice"
        )
    return tuple(sources)


class Settings(BaseSettings):
    # hide_input_in_errors: a boot ValidationError renders the whole env-sourced
    # input dict as `input_value`, secrets included (CURIE_OIDC_CLIENT_SECRET,
    # API_KEY, ...), and that message lands in container logs. The validators'
    # own messages still name the offending variables, never their values.
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", hide_input_in_errors=True)

    # Deploy environment the API boots as, "dev" or "prod" (the chart renders it
    # from api.environment onto the ENVIRONMENT var). "prod" arms the production
    # boot gate below, which refuses the dev-default secrets.
    environment: str = "dev"

    # Postgres (async driver). Dedicated `curie` schema keeps our tables clear
    # of Langfuse's own tables on the same database.
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:25432/postgres"
    db_schema: str = "curie"
    # Bounds on the API's database connections (#5995), applied by db.py to the
    # main and liveness pools. Without them one stuck holder can keep a pooled
    # connection for as long as the process lives. How long a caller waits for
    # a main pool connection before its request fails.
    db_pool_timeout_seconds: float = Field(default=30.0, gt=0, allow_inf_nan=False)
    # How long opening one connection may take.
    db_connect_timeout_seconds: float = Field(default=10.0, gt=0, allow_inf_nan=False)
    # Client side bound on one database call, for a server that never answers
    # (a dead TCP flow). Above the statement timeout on purpose: on a healthy
    # connection the server's own timeout fires first and the connection stays
    # reusable. 0 disables it.
    db_command_timeout_seconds: float = Field(default=75.0, ge=0, allow_inf_nan=False)
    # Postgres statement_timeout, lock_timeout and
    # idle_in_transaction_session_timeout for every API session. 0 leaves the
    # server's own setting in place. The idle transaction bound is deliberately
    # long: API paths hold an open transaction across slow external calls. The
    # server ends the session of any transaction idle that long, and the
    # request holding it fails on its next database call.
    db_statement_timeout_seconds: float = Field(default=60.0, ge=0, allow_inf_nan=False)
    db_lock_timeout_seconds: float = Field(default=30.0, ge=0, allow_inf_nan=False)
    db_idle_in_transaction_timeout_seconds: float = Field(default=900.0, ge=0, allow_inf_nan=False)
    # TCP keepalive on both ends of each database connection, so a dead peer is
    # noticed and the server releases a dead client's locks. With an idle of 0
    # the API sets neither side, so the operating system's and the server's own
    # settings stay in effect. The user timeout bounds unacknowledged sent data,
    # which keepalive does not cover; with 0 the API does not set it.
    db_tcp_keepalive_idle_seconds: int = Field(default=30, ge=0)
    db_tcp_keepalive_interval_seconds: int = Field(default=10, gt=0)
    db_tcp_keepalive_count: int = Field(default=3, gt=0)
    db_tcp_user_timeout_seconds: int = Field(default=60, ge=0)
    # The main pool watch (db_pool_watch.py): how often it samples the pool (0
    # disables it), how long its probe checkout may wait, and how long nothing,
    # the probe included, may be handed a connection before /ready fails and,
    # with the database still answering, before /health fails so the kubelet
    # restarts the process. A restart threshold of 0 disables the /health part.
    db_pool_watch_interval_seconds: float = Field(default=5.0, ge=0, allow_inf_nan=False)
    db_pool_probe_timeout_seconds: float = Field(default=1.0, gt=0, allow_inf_nan=False)
    db_pool_ready_starved_seconds: float = Field(default=30.0, gt=0, allow_inf_nan=False)
    db_pool_restart_starved_seconds: float = Field(default=120.0, ge=0, allow_inf_nan=False)
    # One deadline over the identity fence's advisory lock wait and its Valkey
    # acknowledgment; expiry answers identity_writer_unavailable.
    identity_fence_acquire_timeout_seconds: float = Field(default=30.0, gt=0, allow_inf_nan=False)

    # Single shared API key. Dev-only default; override in any shared deployment.
    api_key: str = "curie-dev-key"
    # Dedicated credential with which the dispatcher attests a Slack identity,
    # channel, and approval id.  It has no built-in value and must never fall
    # back to the platform key: sharing those keys would let any API-key holder
    # forge the chat evidence that channel/group approver sets trust.
    approval_chat_attester_secret: str = Field(
        default="",
        validation_alias=AliasChoices(
            "CURIE_APPROVAL_CHAT_ATTESTER_SECRET", "approval_chat_attester_secret"
        ),
    )
    # Independent key that binding and arming a remediation policy require in
    # X-Curie-Remediation-Authority (ADR 0231). It has no built-in value and must
    # never equal the platform key: every worker holds the platform key and can
    # mint a remediation operator principal from it, so only a key the platform
    # key cannot derive keeps a compromised worker from authorizing automatic
    # remediation. Unset refuses every bind and arm.
    remediation_authority_key: str = Field(
        default="",
        validation_alias=AliasChoices(
            "CURIE_REMEDIATION_AUTHORITY_KEY", "remediation_authority_key"
        ),
    )
    # Break-glass approval recovery (#2753). OFF by default, and it is NOT a
    # credential: there is no second secret and no new auth scheme. Enabling it
    # widens what the EXISTING platform key can do, deliberately and
    # installation-wide -- any platform-key holder can then reject an approval,
    # INCLUDING one the ordinary path could have resolved perfectly well. That
    # blast radius is accepted rather than mitigated, because a recovery
    # authority restricted to rows some predicate calls unrecoverable is useless
    # in exactly the situation nobody foresaw.
    # What makes the acceptance reviewable is that every use writes its audit
    # row in the SAME transaction as its effect, so the trail cannot be missing
    # for an effect that landed. Leave it false except during a recovery.
    approval_recovery_enabled: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            "CURIE_APPROVAL_RECOVERY_ENABLED", "approval_recovery_enabled"
        ),
    )
    # @spec ACTION-EXECUTOR-1: the action executor is closed by default. The
    # chart value ``actionExecutor.enabled`` and the matching compose value
    # render this one setting into both the API and the worker. Off, the undo
    # ruling refuses ``executor_disabled`` before it creates any execution and
    # the claim route hands out no work.
    action_executor_enabled: bool = Field(
        default=False,
        validation_alias=AliasChoices("CURIE_ACTION_EXECUTOR_ENABLED", "action_executor_enabled"),
    )
    # @spec AUTOMATED-REMEDIATION-12 (executor amendment E9): the most executions
    # live (claimed or dispatched) across the installation at once, so ordinary
    # turns keep sandbox quota. The chart value
    # ``actionExecutor.maxConcurrentSandboxes`` and the matching compose value
    # render this one setting into both the API and the worker; the claim route
    # enforces it, keeping one slot for write-kind executions while two or more
    # exist.
    action_executor_max_concurrent_sandboxes: int = Field(
        default=2,
        ge=1,
        validation_alias=AliasChoices(
            "CURIE_ACTION_EXECUTOR_MAX_CONCURRENT_SANDBOXES",
            "action_executor_max_concurrent_sandboxes",
        ),
    )
    # @spec AUTOMATED-REMEDIATION-1: automated remediation is closed by default.
    # The chart value ``remediation.enabled`` and the matching compose value
    # render this one setting into both the API and the worker. Enabling it
    # requires the action executor; the policy routes stay readable and
    # writable with it off, so a policy can be staged before activation.
    remediation_enabled: bool = Field(
        default=False,
        validation_alias=AliasChoices("CURIE_REMEDIATION_ENABLED", "remediation_enabled"),
    )

    # The test installation declaration (ADR 0202 decision 1). Rendered only
    # by the chart from testInstallation.enabled and testInstallation.drivers,
    # never derived from a channel name, a deployment's env or anything an
    # agent says. Off by default. On, the boot refuses a published default
    # secret (``_refuse_published_defaults_on_a_test_installation``).
    test_installation_enabled: bool = Field(
        default=False,
        validation_alias=AliasChoices(TEST_INSTALLATION_ENABLED_ENV, "test_installation_enabled"),
    )
    test_installation_drivers: Annotated[tuple[DeclaredDriver, ...], NoDecode] = Field(
        default=(),
        validation_alias=AliasChoices(TEST_INSTALLATION_DRIVERS_ENV, "test_installation_drivers"),
    )

    # Opt-in lazy attachment facade; never infer activation from a URL.
    attachment_access_enabled: bool = False
    attachment_broker_url: str = ""
    attachment_sandbox_key_prefix: str = SANDBOX_KEY_PREFIX_DEFAULT
    attachment_transfer_timeout_seconds: int = Field(default=300, ge=1, le=3600)

    workspace_recovery_enabled: bool = Field(
        default=False, validation_alias="CURIE_WORKSPACE_RECOVERY_ENABLED"
    )
    workspace_bucket: str = Field(
        default="curie-workspaces", min_length=1, validation_alias="CURIE_WORKSPACE_BUCKET"
    )
    workspace_reference_ttl_seconds: int = Field(
        default=300, ge=1, validation_alias="CURIE_WORKSPACE_REFERENCE_TTL_SECONDS"
    )
    workspace_recovery_max_bytes: int | None = Field(
        default=None, gt=0, validation_alias="CURIE_WORKSPACE_RECOVERY_MAX_BYTES"
    )
    workspace_max_archive_bytes: int = Field(
        default=268435456, gt=0, validation_alias="CURIE_WORKSPACE_MAX_ARCHIVE_BYTES"
    )
    # Private publication candidates (#5428): on by default. A disabled ledger
    # refuses new captures and readers but still drains through collection.
    # The chart renders this off when managed workspaces are off.
    publication_candidates_enabled: bool = Field(
        default=True, validation_alias="CURIE_PUBLICATION_CANDIDATES_ENABLED"
    )
    publication_candidate_max_bytes: int = Field(
        default=1073741824, gt=0, validation_alias="CURIE_PUBLICATION_CANDIDATE_MAX_BYTES"
    )

    @model_validator(mode="after")
    def _validate_workspace_recovery(self) -> "Settings":
        if self.workspace_recovery_enabled and self.workspace_recovery_max_bytes is None:
            raise ValueError("workspace recovery requires a positive installation byte cap")
        return self

    # Separate trust boundary for credential redemption. The operator/CLI API
    # key can administer deployments but cannot redeem the GitHub identity.
    internal_worker_token: str = Field(
        default=_DEV_DEFAULT_INTERNAL_WORKER_TOKEN,
        validation_alias=AliasChoices("CURIE_INTERNAL_WORKER_TOKEN", "INTERNAL_WORKER_TOKEN"),
    )

    # Generic OIDC console login (#2908, ADR 0155): authorization code + PKCE
    # against any standards-compliant IdP. OFF when the issuer is empty, which
    # is the default, so an appliance without an IdP keeps the ADR-0083
    # login-code flow and nothing else. Issuer, audience, JWKS URL and redirect
    # URI are all-or-none (see `_validate_oidc`): a half-configured login would
    # fail at the first callback instead of at boot.
    #
    # The audience doubles as the OIDC client_id. The ID token's `aud` must
    # contain the client_id anyway, so a separate CLIENT_ID setting could only
    # ever be a second copy that is allowed to disagree.
    oidc_issuer: str = Field(default="", validation_alias="CURIE_OIDC_ISSUER")
    oidc_audience: str = Field(default="", validation_alias="CURIE_OIDC_AUDIENCE")
    oidc_jwks_url: str = Field(default="", validation_alias="CURIE_OIDC_JWKS_URL")
    # Optional: empty makes Curie a public client whose code exchange is bound
    # by the PKCE verifier alone (RFC 7636), which some IdPs require for
    # public registrations.
    oidc_client_secret: str = Field(default="", validation_alias="CURIE_OIDC_CLIENT_SECRET")
    oidc_redirect_uri: str = Field(default="", validation_alias="CURIE_OIDC_REDIRECT_URI")
    # Claims a validated ID token must carry to be admitted, as a JSON object of
    # claim name -> required string, e.g. {"groups": "curie-admins"}. A string
    # claim must equal the value; a list claim must contain it as an element.
    # Authentication at the IdP says who someone is, not that they belong here:
    # without a requirement every account the IdP will sign in is admitted.
    # NoDecode: the validator below parses the JSON itself, so malformed input
    # is a ValidationError naming the variable rather than a settings-source
    # crash.
    oidc_required_claims: Annotated[dict[str, str], NoDecode] = Field(
        default_factory=dict, validation_alias="CURIE_OIDC_REQUIRED_CLAIMS"
    )
    # Space-separated scopes the authorize redirect requests. Configurable
    # because the claims above are often released only for an extra scope
    # (e.g. "groups"); `openid` is mandatory, since without it there is no ID
    # token to validate.
    oidc_scopes: str = Field(default="openid email profile", validation_alias="CURIE_OIDC_SCOPES")
    # The explicit "every account the IdP authenticates may log in" switch.
    # Under prod an enabled OIDC login must name its admission policy: either
    # required claims or this flag, never neither (an IdP shared with the whole
    # company would otherwise admit the whole company by omission) and never
    # both (the claims would read as a restriction that does not apply).
    oidc_admit_all_authenticated: bool = Field(
        default=False, validation_alias="CURIE_OIDC_ADMIT_ALL_AUTHENTICATED"
    )

    # Human-readable org/workspace name the UI reads (open /config endpoint) to
    # brand the app. Overridable via ORG_NAME for a white-labeled deployment.
    org_name: str = "Curie"

    # Runner template's model when an agent has no per-agent override.
    default_model: str = Field(default="", validation_alias="CURIE_DEFAULT_MODEL")

    # The worker's default budget, only to show it: the chart and the compose files
    # give both services the same value. Unset means unknown, not unlimited.
    default_max_usd_per_run: float | None = Field(
        default=None, gt=0, allow_inf_nan=False, validation_alias="CURIE_DEFAULT_MAX_USD_PER_RUN"
    )
    default_max_output_tokens_per_run: int | None = Field(
        default=None, gt=0, validation_alias="CURIE_DEFAULT_MAX_OUTPUT_TOKENS_PER_RUN"
    )

    # Level for this service's own loggers (#1270). The API has no entry point
    # of its own -- uvicorn imports the app -- and uvicorn configures only its
    # own three loggers with no root entry, so without this every
    # `curie_api.*` INFO record is discarded by the last-resort handler.
    log_level: str = "INFO"

    # Langfuse proxy target (the dev project keys baked into compose.dev.yaml).
    langfuse_host: str = "http://localhost:23000"
    langfuse_public_key: str = "pk-lf-curie-dev"
    langfuse_secret_key: str = "sk-lf-curie-dev"
    # Which Langfuse read API generation to call. "v3" uses the legacy traces /
    # observations / metrics endpoints (the compose and chart pin, and every
    # self-hosted v3). "v4" uses Observations API v2 and Metrics API v2, the
    # only read path on Langfuse Cloud from 2026-11-16, when Langfuse removes the
    # legacy read APIs there.
    langfuse_api_version: Literal["v3", "v4"] = "v3"

    # RustFS / S3 for immutable plugin bundles (compose stack RustFS on 29000).
    # The credentials default to EMPTY on purpose (#1559): an empty credential
    # selects the AWS provider chain, which is the key-free BYO path the chart
    # README documents under "Key-free object store auth" (IRSA, an instance
    # role, an ambient profile). The dev static credential now lives in
    # `.env.example` and `compose.dev.yaml`, which set S3_ACCESS_KEY /
    # S3_SECRET_KEY explicitly for the compose stack's RustFS. Never reintroduce
    # a non-empty value as a default here: a baked-in key is precisely what made
    # the key-free path inert, because it is handed to boto3 as an explicit
    # credential and the provider chain is never consulted.
    s3_endpoint_url: str = "http://localhost:29000"
    s3_access_key: str = ""
    s3_secret_key: str = ""
    s3_region: str = "us-east-1"
    bundle_bucket: str = "curie-bundles"
    object_store: Literal["s3", "filesystem"] = Field(
        default="s3",
        validation_alias="CURIE_OBJECT_STORE",
    )
    object_store_path: str = Field(
        default="",
        validation_alias="CURIE_OBJECT_STORE_PATH",
    )
    # Bundle ingestion bounds (ADR-0059 decision 3). Three independent caps:
    # - bundle_upload_max_bytes gates the raw upload body, enforced before it
    #   is fully read into memory (routers/bundles.py's `_read_bounded_upload`,
    #   mirroring `_read_bounded_body` below). 200 MiB comfortably covers a
    #   real plugin bundle (source, skill docs, small fixtures) while bounding
    #   a runaway upload.
    # - bundle_max_uncompressed_bytes and bundle_max_compression_ratio gate
    #   `safe_extract`/`check_archive_bounds` (`plugin_format.archive`): the
    #   total size the archive would extract to, and its overall compression
    #   ratio. A legitimate source/text bundle rarely compresses past ~10x; a
    #   zip-bomb-shaped archive routinely clears 1000x, so 100x sits well
    #   above real bundles and well below a bomb. These two also gate
    #   `deploy.revalidate_stored_bundle`'s deploy-time recheck of an
    #   already-stored bundle against the CURRENT caps (the legacy-bundle
    #   backward-compatibility case).
    # - bundle_max_members caps the NUMBER of archive members, enforced
    #   INCREMENTALLY during the pre-scan (#815) so a many-member archive (a
    #   tiny tar.gz of hundreds of thousands of zero-byte members clears both
    #   size caps yet exhausts memory building one TarInfo per member) is
    #   refused mid-walk. A real bundle has hundreds to low thousands of files;
    #   10_000 sits well above that and far below a member-count DoS.
    # Mirrored in the worker's `WorkerConfig` (apps/worker/src/curie_worker/
    # config.py) under the same names/defaults -- the worker's Docker-substrate
    # bundle-fetch and the eval-stream suite loader apply the same caps to the
    # same stored bytes, so keep the two in sync (a parity seam per AGENTS.md).
    bundle_upload_max_bytes: int = 200 * 1024 * 1024  # 200 MiB
    bundle_max_uncompressed_bytes: int = 1024 * 1024 * 1024  # 1 GiB
    bundle_max_compression_ratio: float = 100.0
    bundle_max_members: int = 10_000

    # Git flow (J1). The webhook secret authenticates inbound GitHub events; the
    # two bot identities are the routing targets recorded on each deployment.
    github_webhook_secret: str = "dev-webhook-secret"
    # Durable git-flow notice outbox retry cadence. Production keeps the
    # reconciler on: turning it off abandons notices whose first publish
    # failed. The API test suite turns it off, as it does the work-item
    # reconciler, and drives reconcile_once directly.
    deploy_notice_reconciler_enabled: bool = Field(
        default=True,
        validation_alias=AliasChoices("CURIE_DEPLOY_NOTICE_RECONCILER_ENABLED"),
    )
    deploy_notice_reconciler_interval_s: float = Field(default=5.0, gt=0)
    # Review-feedback ingress is separately gated from push handling. Keep it
    # off unless the GitHub App identity, webhook HMAC, and reconciler cadence
    # form a complete bootable configuration.
    github_review_ingress_enabled: bool = False
    github_review_reconciler_interval_s: float = 5.0
    # A review can arrive before the publication records the PR's GitHub
    # identity (#2962). Such feedback is held and replayed for this long after
    # the lineage was created, then rejected as lineage_absent_or_ambiguous.
    github_review_identity_hold_s: float = 900.0
    # The factory (ADR 0197, #4397). FACTORY_ENABLED switches intake on;
    # CURIE_FORGES is the one typed config of its code hosts, trackers and
    # bindings (`forges.config.ForgesConfig`), loaded through
    # `forges.loader.load_forges_json`, which reads each credential from the
    # mounted file it names and refuses an inline secret. A dict passed in code
    # (tests) is validated directly.
    factory_enabled: bool = False
    factory_maintenance_repair_enabled: bool = False
    # Polling is the default intake (#3745). Webhook mode is opt-in and keeps
    # the missed-label backstop. The poll interval is the GitHub tracker's.
    factory_intake: Literal["poll", "webhook"] = "poll"
    # Personal GitHub labels use the linked requester and normal owner validation.
    factory_model_auth_mode: Literal["service", "personal"] = "service"
    factory_github_app_client_id: str = ""
    factory_github_app_client_secret: SecretStr = SecretStr("")
    # Service mode: people link their own Slack and GitHub accounts (ADR 0322).
    # On by default; it offers nothing until the App client id and secret and an
    # https Console origin are set. False stops new links and keeps existing ones.
    factory_account_linking_enabled: bool = True
    # The Console's absolute https origin (chart value console.origin).
    console_origin: str = Field(default="", validation_alias="CURIE_CONSOLE_ORIGIN")
    # ADR 0278 (#5592): the worker and runner deliver, validate and acknowledge
    # the pinned document, so admission selects it by default.
    requester_coding_instructions_apply: bool = Field(
        default=True,
        validation_alias=AliasChoices("CURIE_REQUESTER_CODING_INSTRUCTIONS_APPLY"),
    )
    factory_base_label_settle_s: int = Field(default=60, ge=0)
    # Scheduled CI intake (ADR 0299 decision 2, #6065): the configured wrapper
    # workflows whose scheduled failures admit work without a label. Empty is
    # off. Each poll pass reads completed wrapper runs created within the
    # lookback; a run still unsettled when it leaves it is recorded unresolved.
    factory_scheduled_sources: Annotated[tuple[ScheduledSourceSetting, ...], NoDecode] = Field(
        default=(),
        validation_alias=AliasChoices("FACTORY_SCHEDULED_SOURCES", "factory_scheduled_sources"),
    )
    factory_scheduled_pilot: ScheduledPilot | None = None
    factory_scheduled_lookback_s: float = Field(default=172800.0, ge=0, allow_inf_nan=False)
    # A failed label delivery is never redelivered by GitHub (#3081). The work
    # item reconciler lists labeled open issues this often and admits any with
    # no WorkItem once its label is older than the grace, so a delivery still
    # in flight lands first. 0 disables the listing. Both are bounded the way
    # FACTORY_CI_WAIT_S is: a negative or non finite value is refused at boot
    # rather than surfacing as a mid-reconcile timedelta error (#3709).
    factory_reconcile_interval_s: float = Field(default=300.0, ge=0, allow_inf_nan=False)
    factory_reconcile_grace_s: float = Field(default=300.0, ge=0, allow_inf_nan=False)
    # How often the API reads each factory pull request still open on its
    # lineage, to record one merged or closed outside a publication (#3831).
    # Runs with the work item reconciler and factory ingress; 0 disables it.
    factory_lineage_reconcile_interval_s: float = Field(default=60, ge=0, allow_inf_nan=False)
    # How often the API settles learned rule candidates (ADR 0287, #5796) of a
    # pull request an older replica recorded merged or closed without settling.
    # It runs whatever the reconciler and factory switches say, so it has no
    # off value: no setting may strand a candidate.
    memory_rule_settlement_interval_s: float = Field(default=60, gt=0, allow_inf_nan=False)
    # How often the API publishes optional UI evidence a worker uploaded for a
    # recorded publication, as one marked pull request comment. It reads the
    # code publication and never changes it; 0 disables it.
    ui_evidence_reconcile_interval_s: float = Field(default=10, ge=0, allow_inf_nan=False)
    # How long a published factory run waits on its pull request's CI, from the
    # push (#3162). The execution deadline still caps it; the wait stays at most
    # 10800 s, a separate bound from the execution deadline, which ADR 0249
    # raised to 43200 s.
    factory_ci_wait_s: int = Field(
        default=3600,
        gt=0,
        le=10800,
        validation_alias="FACTORY_CI_WAIT_S",
    )
    forges: Annotated[ForgesConfig, NoDecode] = Field(
        default_factory=ForgesConfig,
        validation_alias=AliasChoices("CURIE_FORGES", "forges"),
    )
    # Public model price list the factory's per-run cost estimate reads
    # (#3223), OpenRouter-shaped. Fetched at most every 6 h; any failure leaves
    # the estimate unset and the token counts are still stored. Empty disables.
    factory_price_source_url: str = "https://openrouter.ai/api/v1/models"
    dev_branch: str = "dev"
    prod_branch: str = "main"
    # Outbound GitHub credential. Used for the eval PR check's commit-status
    # API (K1) AND to authenticate the git-flow bundle clone, without which
    # a private repository cannot deploy at all (#1058). Sent as a scoped
    # http.extraheader, never embedded in the clone URL.
    github_api_url: str = "https://api.github.com"

    @property
    def github_html_base(self) -> str:
        """Derive the forge HTML base from its configured API endpoint."""

        parts = urlsplit(self.github_api_url.rstrip("/"))
        authority = "github.com" if parts.netloc == "api.github.com" else parts.netloc
        path = parts.path.removesuffix("/api/v3")
        return urlunsplit((parts.scheme, authority, path, "", ""))

    github_token: str = ""
    # GitHub App identity (ADR-0092). When both are set the platform mints a
    # one-hour token scoped to the single repository being cloned, instead of
    # using the org-wide `github_token` above. Nothing to rotate, no human
    # owner, and repository access is administered on the App's installation
    # page rather than by re-issuing a credential.
    #
    # `github_token` is NOT deprecated by this: it remains the fallback for a
    # GitHub Enterprise or air-gapped install with no App, and for a first-run
    # operator proving the flow works before registering one. Neither set is
    # also valid -- a public repository clones with no credential.
    github_app_id: str = ""
    # The App's PEM private key, whole. It can mint tokens for every repository
    # in the installation, so it is the most sensitive value here: never log it,
    # never place it in argv.
    github_app_private_key: str = ""
    # A file that holds the same key, read once at boot when the value above is
    # blank, so the key can stay out of the environment.
    github_app_private_key_file: str = ""
    github_app_timeout_seconds: float = 15.0
    # Repositories the runtime workspace selector may bind to a thread. Exact
    # owner/repository entries and owner-wide owner/* entries are supported.
    # Empty is fail-closed: enabling workspace capability alone grants no
    # repository access.
    github_repo_allowlist: tuple[str, ...] = ()
    factory_publication_labels: Annotated[dict[str, list[str]], NoDecode] = Field(
        default_factory=dict,
        validation_alias=AliasChoices(
            "CURIE_FACTORY_PUBLICATION_LABELS", "factory_publication_labels"
        ),
    )
    # Commit polling (issue #1239). A self-hosted cluster that accepts no
    # inbound traffic cannot receive a GitHub webhook, so without this it has
    # no push-to-deploy at all. Outbound always works, so the API asks GitHub
    # whether the deploy branches moved.
    #
    # 0 disables it. The webhook stays the fast path wherever it can reach;
    # this is the floor, not a replacement, and a poll after a webhook already
    # handled the push is a no-op.
    commit_poll_interval_s: float = 0.0
    # The one git origin this installation deploys from. The webhook payload's
    # `clone_url` is compared against `<base>/<repo_full_name>.git` and a
    # mismatch is rejected before any subprocess starts; git is then handed the
    # derived URL rather than the payload's, so the credential above can only
    # ever reach this host (#1122). Point it at a GitHub Enterprise Server base
    # to deploy from GHE, exactly as with `github_api_url` above.
    github_clone_base: str = "https://github.com"
    # A PEM CA bundle for a code host whose certificate no public root covers
    # (ADR 0197, #3831): the path the chart mounts the operator's
    # codeHostTrust.caBundle at. The API's code host HTTP clients trust it in
    # addition to the public roots, and it is returned as ``ca_bundle_ref``
    # with every repository credential so the worker, the sandbox and the
    # publication Job trust the same file. Empty trusts the public roots only.
    code_host_ca_bundle: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_CODE_HOST_CA_BUNDLE", "code_host_ca_bundle"),
    )
    # Upper bound on the GitHub webhook request body, enforced before the body is
    # fully buffered, parsed, or HMAC-authenticated (#633) so an unauthenticated
    # oversized request cannot exhaust memory. GitHub caps webhook payloads at
    # 25 MB and does not deliver anything larger, so a legitimately signed push
    # is always under this bound. Keep any ingress/proxy body-size limit fronting
    # the API aligned with (>=) this value so the two agree on what is rejected.
    github_webhook_max_body_bytes: int = 25 * 1024 * 1024  # 25 MiB
    eval_check_context: str = "curie/evals"
    # Suite name put on the fan-out request for a dev-push eval run (the plugin
    # bundle carries the suite itself; the consumer resolves it by this name).
    eval_default_suite: str = "default"
    # Clone-URL schemes the git-flow builder will fetch from. file:// supports
    # the hermetic local-bare-repo tests; anything else (e.g. git ext::) is
    # refused before a subprocess runs.
    git_allowed_schemes: tuple[str, ...] = ("file://", "https://", "http://")

    # Valkey for the kill switch (L1): SET the flag + PUBLISH the kill event.
    # The DSN is built from the parts so the compose VALKEY_PASSWORD override is
    # honored. valkey_tls is the supported TLS signal -- chart-rendered from
    # valkey.tls and shared with the worker and dispatcher, so all three agree on
    # the transport of one store (#2315). valkey_url stays the whole-DSN escape
    # for anything the parts cannot express (a different host, a non-default db,
    # credentials embedded differently) and still wins outright.
    valkey_password: str = "valkeypass"
    valkey_host: str = "localhost"
    valkey_port: int = 26379
    valkey_tls: bool = False
    valkey_url: str | None = None
    # Socket bounds for every Valkey client the API process builds (#5995), so
    # a server that stops answering cannot hold a caller, or a database
    # connection the caller holds, forever. No API command blocks on the
    # server by design, so a client wide read timeout is safe.
    valkey_socket_timeout_seconds: float = Field(default=5.0, gt=0, allow_inf_nan=False)
    valkey_socket_connect_timeout_seconds: float = Field(default=2.0, gt=0, allow_inf_nan=False)
    # Terminal review reconciliation reads the worker's completion/dead-letter
    # keyspace. Match WorkerConfig's actual legacy environment contract:
    # KEY_PREFIX overrides it; CURIE_KEY_PREFIX deliberately does not.
    worker_key_prefix: str = Field(default=WORKER_KEY_PREFIX_DEFAULT, validation_alias="KEY_PREFIX")
    # The Helm installation the worker's upgrade quiesce marker is scoped to
    # (#2374, mirrored from WorkerConfig.installation_id). Blank is standalone
    # or Compose, which use the legacy release-wide key.
    installation_id: str = Field(default="", validation_alias="CURIE_INSTALLATION_ID")
    connector_proof_key_dir: Path = Field(
        default=Path("/var/run/curie/connector-proof"),
        validation_alias="CURIE_CONNECTOR_PROOF_KEY_DIR",
    )
    # Optional internal HTTPS listener for connector proof JWKS and exchange
    # endpoints (ADR 0297). Served alongside the existing HTTP port when set.
    api_tls_port: int | None = Field(
        default=None,
        ge=1,
        le=65535,
        validation_alias="CURIE_API_TLS_PORT",
    )
    api_tls_cert_file: str = Field(default="", validation_alias="CURIE_API_TLS_CERT_FILE")
    api_tls_key_file: str = Field(default="", validation_alias="CURIE_API_TLS_KEY_FILE")
    # HTTPS origin (no path/query) and public-only CA ConfigMap rendered to
    # hosted connectors when workload proof is required (ADR 0297 Run 2a).
    connector_proof_jwks_origin: str = Field(
        default="", validation_alias="CURIE_CONNECTOR_PROOF_JWKS_ORIGIN"
    )
    connector_proof_ca_configmap_name: str = Field(
        default="", validation_alias="CURIE_CONNECTOR_PROOF_CA_CONFIGMAP_NAME"
    )
    connector_proof_ca_configmap_key: str = Field(
        default="ca.crt", validation_alias="CURIE_CONNECTOR_PROOF_CA_CONFIGMAP_KEY"
    )
    # Cluster-wide operator toggle enforcing workload proof on hosted connectors.
    connector_proof_required: bool = Field(
        default=False, validation_alias="CURIE_CONNECTOR_PROOF_REQUIRED"
    )

    connector_proof_issuer: str = Field(default="", validation_alias="CURIE_CONNECTOR_PROOF_ISSUER")

    # The runs stream approval resolutions enqueue resume turns onto (#244).
    # Must match the worker's CURIE_STREAM (its consumer side) -- which is why
    # the default is the shared declaration both lanes import (#492) rather than
    # a literal mirrored here. RUNS_STREAM remains accepted as the API's
    # historical name, CURIE_STREAM (the worker's name) also works, and a
    # RUNS_STREAM that disagrees with CURIE_STREAM is refused at boot rather
    # than silently winning (#3565). The graveyard derived from it stays in
    # agreement with the worker's (#668).
    runs_stream: str = Field(
        default=RUNS_STREAM_DEFAULT,
        validation_alias=AliasChoices("RUNS_STREAM", STREAM_ENV),
    )
    # CURIE_STREAM read on its own so the boot check can see a disagreement
    # with RUNS_STREAM. Not used for anything else; consumers read runs_stream.
    curie_stream: str = Field(default="", validation_alias=STREAM_ENV)

    # The eval fan-out stream the API enqueues onto (K1). Must match the worker's
    # CURIE_EVAL_STREAM (its consumer side); the default is the shared aci_protocol
    # declaration both lanes import (#626), not a literal mirrored here.
    eval_stream: str = Field(default=EVAL_STREAM_DEFAULT, validation_alias="CURIE_EVAL_STREAM")

    # Dead-letter graveyard watcher (#531). The worker moves a permanently-failing
    # entry to the graveyard (ADR-0039, #505) and acks it; this watcher is the
    # reader that alerts on each new dead-letter so the observable-single-loss
    # trade is actually observable. Interval <= 0 disables it (tests/off-switch).
    # The graveyard name is derived by the shared `derive_dead_letter_stream_name`
    # (#668), so the API now honors the same CURIE_DEAD_LETTER_STREAM /
    # CURIE_STREAM overrides the worker does, natively: the operator and the API
    # agree on the stream name with no manual sync.
    dead_letter_watch_interval_s: float = 30.0

    # The API mirror of the worker's CURIE_DEAD_LETTER_STREAM override, so the
    # graveyard watcher tracks the SAME stream the worker dead-letters to. Empty
    # derives `<runs_stream>:dead`. DISTINCT from `resume_dead_letter_stream` below
    # (the narrower ResumeQueue-only override); this is the general graveyard name.
    dead_letter_stream: str = Field(default="", validation_alias=DEAD_LETTER_STREAM_ENV)

    def dead_letter_stream_name(self) -> str:
        return derive_dead_letter_stream_name(self.runs_stream, self.dead_letter_stream)

    def deploy_notice_stream_name(self) -> str:
        """Keep notices in this run stream's installation, not a global lane."""
        base = f"{self.runs_stream}:deploy-notices"
        return f"{base}:{self.installation_id}" if self.installation_id else base

    def deploy_notice_group_name(self) -> str:
        return f"{self.runs_consumer_group}-deploy-notices"

    # How often the expiry sweeper scans for lapsed pending approvals (#412) and
    # resumes their stranded sessions. Values <= 0 disable the sweeper (the
    # operator kill lever and the fully-inert-app escape hatch for tests).
    approval_sweep_interval_s: float = 30.0
    approval_reminders_enabled: bool = Field(
        default=False, validation_alias="CURIE_APPROVAL_REMINDERS_ENABLED"
    )
    # Publication patches are private control-plane inputs. The ingress bound
    # and terminal retention are operator-owned, and the periodic approval
    # sweeper also reaps terminal bytes after this retention window.
    publication_patch_max_bytes: int = Field(
        default=900_000,
        gt=0,
        le=900_000,
        validation_alias="CURIE_PUBLICATION_PATCH_MAX_BYTES",
    )
    publication_patch_retention_seconds: int = Field(
        default=3600,
        gt=0,
        validation_alias="CURIE_PUBLICATION_RETENTION_SECONDS",
    )

    # Resume reconciler (#411): the backstop that re-enqueues resume turns for
    # resolved approvals whose inline enqueue failed. enabled is the off-switch
    # for tests/deploys; batch_limit caps one pass's work-list.
    #
    # grace is LOAD-BEARING, not approximate. It MUST exceed the worker's maximum
    # single-turn processing time (runner_total_timeout_s, default 600s in the
    # worker) so the reconciler never re-enqueues while an inline-delivered resume
    # turn is still live: the cross-thread turn lock would steer a duplicate into
    # that live turn and it could re-run the approved action. The worker's
    # done-marker only dedupes a re-enqueue once the turn has reached terminal, so
    # the Helm chart derives its grace from the worker delivery budget plus its
    # shutdown reserve. This non-Helm Settings fallback remains the intentionally
    # conservative 900s default (analogous to the migration's 24h done-marker /
    # idempotency_ttl_s coupling). Residual: worker retry loops (max_attempts,
    # backoff) can extend total processing past a single turn, so a fully airtight
    # guarantee needs a worker-side in-flight lease (follow-up); 900s covers the
    # common single-attempt case with margin.
    resume_reconciler_enabled: bool = True
    # A zero or negative interval turns run_forever into a busy spin (a
    # graveyard scan plus a Postgres query per iteration, back to back), so
    # boot refuses it (#3725). enabled is the off-switch, not this field.
    resume_reconciler_interval_seconds: int = Field(default=30, gt=0)
    resume_reconciler_grace_seconds: int = 900
    # An owed wake resolved longer ago than this is settled without a wake
    # (#6310): past the worker's done-marker retention (``idempotency_ttl_s``,
    # one day) a replay of a turn that ran and lost its mark would run again.
    # Keep it at or below that retention and above the grace.
    resume_reconciler_max_age_seconds: int = Field(default=86400, gt=0)
    resume_reconciler_batch_limit: int = 100

    # Dead-lettered resume backstop (#532): each reconciler pass first scans the
    # graveyard for resume turns that reached the runs stream (resumed_at marked)
    # but then died at the worker's delivery cap (#505) and were dead-lettered,
    # re-opening them (resumed_at -> NULL) so the reconcile pass re-enqueues them.
    #
    # resume_dead_letter_stream overrides the graveyard stream the backstop scans;
    # empty derives `<runs_stream>:dead`. It MUST match the worker's
    # CURIE_DEAD_LETTER_STREAM / its `<stream>:dead` derivation, or the backstop
    # reads the wrong stream.
    #
    # resume_dead_letter_scan_limit caps the graveyard rows scanned per pass
    # (XRANGE COUNT). Resume-turn dead-letters are rare and the graveyard is
    # MAXLEN-bounded, so this only caps a pathological scan; a row beyond the cap
    # is picked up on a later pass as the graveyard trims.
    resume_dead_letter_stream: str = ""
    resume_dead_letter_scan_limit: int = 1000

    work_item_reconciler_enabled: bool = Field(
        default=True,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_RECONCILER_ENABLED",
            "WORK_ITEM_RECONCILER_ENABLED",
        ),
    )
    work_item_reconciler_interval_seconds: int = Field(
        default=5,
        gt=0,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_RECONCILER_INTERVAL_SECONDS",
            "WORK_ITEM_RECONCILER_INTERVAL_SECONDS",
        ),
    )
    work_item_batch_limit: int = Field(
        default=50,
        gt=0,
        validation_alias=AliasChoices("CURIE_WORK_ITEM_BATCH_LIMIT", "WORK_ITEM_BATCH_LIMIT"),
    )
    work_item_wait_budget_seconds: int = Field(
        default=86400,
        gt=0,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_WAIT_BUDGET_SECONDS",
            "WORK_ITEM_WAIT_BUDGET_SECONDS",
        ),
    )
    work_item_dispatch_lease_seconds: int = Field(
        default=30,
        gt=0,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_DISPATCH_LEASE_SECONDS",
            "WORK_ITEM_DISPATCH_LEASE_SECONDS",
        ),
    )
    work_item_acquire_lease_seconds: int = Field(
        default=60,
        ge=40,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_ACQUIRE_LEASE_SECONDS",
            "WORK_ITEM_ACQUIRE_LEASE_SECONDS",
        ),
    )
    work_item_runtime_ttl_seconds: int = Field(
        default=45,
        gt=0,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_RUNTIME_TTL_SECONDS",
            "WORK_ITEM_RUNTIME_TTL_SECONDS",
        ),
    )
    work_item_cancel_settle_seconds: int = Field(
        default=120,
        ge=1,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_CANCEL_SETTLE_SECONDS",
            "WORK_ITEM_CANCEL_SETTLE_SECONDS",
        ),
    )
    work_item_backoff_base_seconds: int = Field(
        default=10,
        gt=0,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_BACKOFF_BASE_SECONDS",
            "WORK_ITEM_BACKOFF_BASE_SECONDS",
        ),
    )
    work_item_backoff_max_seconds: int = Field(
        default=120,
        gt=0,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_BACKOFF_MAX_SECONDS",
            "WORK_ITEM_BACKOFF_MAX_SECONDS",
        ),
    )
    # How often a retry gated on a raised resource limit is offered again
    # (#5427): the dispatch delay after its admission and after every
    # ``resource_gate_unmet`` defer, which is never counted as a start.
    work_item_resource_gate_probe_seconds: int = Field(
        default=300,
        gt=0,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_RESOURCE_GATE_PROBE_SECONDS",
            "WORK_ITEM_RESOURCE_GATE_PROBE_SECONDS",
        ),
    )
    work_item_start_deferral_limit: int = Field(
        default=5,
        gt=0,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_START_DEFERRAL_LIMIT",
            "WORK_ITEM_START_DEFERRAL_LIMIT",
        ),
    )
    work_item_terminate_retry_seconds: int = Field(
        default=30,
        gt=0,
        validation_alias=AliasChoices(
            "CURIE_WORK_ITEM_TERMINATE_RETRY_SECONDS",
            "WORK_ITEM_TERMINATE_RETRY_SECONDS",
        ),
    )
    runs_consumer_group: str = Field(
        default=WORKER_GROUP_DEFAULT,
        min_length=1,
        validation_alias=AliasChoices("CURIE_CONSUMER_GROUP", "RUNS_CONSUMER_GROUP"),
    )

    # Provider credentials stay in the gateway; this is the API caller capability.
    channel_gateway_url: str = Field(default="", validation_alias="CURIE_CHANNEL_GATEWAY_URL")
    channel_gateway_token: str = Field(
        default="", validation_alias="CURIE_CHANNEL_GATEWAY_TOKEN", repr=False
    )
    channel_gateway_allow_insecure: bool = Field(
        default=False, validation_alias="CURIE_CHANNEL_GATEWAY_ALLOW_INSECURE"
    )

    @model_validator(mode="before")
    @classmethod
    def _refuse_slack_credentials(cls, values: object) -> object:
        return refuse_slack_tokens(values)

    # The Slack identities the chart declares (ADR-0168 decision 1), which
    # `identities.declared_identities` checks a binding against; see
    # `aci_protocol.slack_identities.declared_slack_identity_names` for what
    # an empty declaration means. Reads only the chart's reserved name, like
    # the worker and dispatcher: no bare `slack_identities` kwarg alias, or a
    # same-named stray env var would let this service alone admit names the
    # other two never see.
    slack_identities: SlackIdentities = Field(default=(), validation_alias=SLACK_IDENTITIES_ENV)
    # How long a fetched user-group member set is reused (#420).
    # usergroups.users.list is a Slack Tier 2 method (~20 req/min), so a fetch
    # per click would let a busy approval channel hit the rate limit; 60s of
    # revocation lag against an hours-to-days human flow is negligible. 0 is the
    # operator lever for a per-resolve fetch, trading that headroom for no lag.
    slack_usergroup_cache_ttl_s: float = 60.0

    # Observability (OB1). kube_config_path points the runner-logs proxy at a
    # cluster; when unset the API tries in-cluster config, and if neither is
    # available the logs endpoint degrades to 503 rather than crashing.
    kube_config_path: str | None = None

    # Personal Claude enrollment custody (#5377, ADR 0268 section 4). The
    # dedicated namespace that holds each enrollment generation's immutable
    # grant Secret. Empty leaves custody unconfigured: the owner mutations answer
    # 503 custody_unconfigured and write nothing, and no custody reconciler runs.
    # The custody client is private to custody and reads kube_config_path, or
    # in-cluster config when that is unset.
    personal_grant_namespace: str = Field(
        default="", validation_alias=AliasChoices("CURIE_PERSONAL_GRANT_NAMESPACE")
    )
    # The custody cleanup loop (personal_custody_reconciler.py). It runs only
    # when the grant namespace is set, and never depends on factory enablement.
    personal_custody_reconciler_enabled: bool = Field(
        default=True, validation_alias=AliasChoices("CURIE_PERSONAL_CUSTODY_RECONCILER_ENABLED")
    )
    personal_custody_reconcile_interval_seconds: int = Field(
        default=30,
        gt=0,
        validation_alias=AliasChoices("CURIE_PERSONAL_CUSTODY_RECONCILE_INTERVAL_SECONDS"),
    )
    # How long a staged custody row may wait for its writer to publish before a
    # reclaim may abandon it. Far above one Secret create plus two transactions.
    personal_custody_stage_lease_seconds: int = Field(
        default=300,
        gt=0,
        validation_alias=AliasChoices("CURIE_PERSONAL_CUSTODY_STAGE_LEASE_SECONDS"),
    )
    # Bound on one custody Secret request. The client never retries.
    personal_custody_kube_timeout_seconds: float = Field(
        default=10,
        gt=0,
        allow_inf_nan=False,
        validation_alias=AliasChoices("CURIE_PERSONAL_CUSTODY_KUBE_TIMEOUT_SECONDS"),
    )
    # Hold personal enrollment writes and personal trusted admission while the
    # API replicas of this installation run different pod templates (#5377): an
    # older replica would expire a personal transcript a fenced run must keep.
    # Single-instance stacks and the test suite set it false explicitly.
    personal_rollout_hold: bool = Field(
        default=True, validation_alias=AliasChoices("CURIE_PERSONAL_ROLLOUT_HOLD")
    )
    metrics_default_window_hours: int = 168  # 7 days
    # Durable state store size caps (#248). A hard non-goal of the store is that
    # it never becomes a database product, so a single value and a whole
    # namespace are both bounded. Sizes are the serialized-JSON byte length.
    state_max_value_bytes: int = 64 * 1024  # 64 KiB per value
    state_max_namespace_bytes: int = 1024 * 1024  # 1 MiB per (agent, namespace)
    # Hosted connector durable state limits (ADR 0311). Each hosted connector
    # gets one isolated namespace backed by the same JSONB table, with a larger
    # per-namespace byte budget and a per-registration Valkey request rate cap.
    state_connector_max_namespace_bytes: int = Field(
        default=16 * 1024 * 1024, gt=0
    )  # 16 MiB per (agent, connector) namespace
    state_connector_rate_limit: int = Field(default=120, gt=0)
    state_connector_rate_window_seconds: int = Field(default=60, gt=0)
    # Conversation transcripts (ADR-0170, #3070) live in their own table, capped
    # per thread with no agent-wide total, so many threads never share a budget.
    # The runner bounds each turn to this cap less its append reserve and
    # compacts the thread when an append is refused. The default holds a whole
    # factory turn (several plan-review rounds with subagent reviewer output,
    # #3301); 64 KiB did not. Chart value api.transcriptMaxThreadBytes. A thread
    # with no WorkItem expires after this long without an append; a WorkItem
    # thread is deleted at its terminal.
    transcript_max_thread_bytes: int = 16 * 1024 * 1024  # 16 MiB per thread
    transcript_idle_ttl_seconds: int = 30 * 24 * 3600  # 30 days
    # The thread attachment ledger (ADR 0205, #4079) lives as long as the
    # transcript. This caps how many file references one thread may record;
    # an append that would pass it is refused whole (413). The worker's own
    # per-boot budget is separate and smaller.
    thread_attachment_max_refs: int = 200
    # Cap on behavior-packs content per agent (#936, introduced by #883). Packs
    # are stored on the agent row and injected verbatim into the runner context
    # at each bind, so an uncapped pack bloats both the row and the prompt. Size
    # is the serialized-JSON byte length of the whole packs config, mirroring the
    # durable-state per-value cap above.
    behavior_packs_max_bytes: int = 64 * 1024  # 64 KiB
    # Per-agent cap on the NUMBER of namespaces (#852). #840 made the namespace an
    # arbitrary model-supplied string, so without this a single sandbox could
    # create unbounded namespaces -- each under the byte caps -- bloating the
    # shared store and permanently enlarging the enumeration GROUP BY. Only
    # creating a NEW namespace past the cap is refused; existing-namespace writes
    # are unaffected.
    state_max_namespaces: int = 256
    # Disconnected ``curie cluster message`` replies are a short-lived handoff,
    # not a transcript store.  Bound every bucket on all three axes so a worker
    # retry storm or a chatty turn cannot turn the relay into durable unbounded
    # state.  Operators may tighten these without changing the reply protocol.
    cluster_message_replies_ttl_s: int = Field(
        default=3600,
        gt=0,
        le=86400,
        validation_alias="CLUSTER_MESSAGE_REPLIES_TTL_S",
    )
    cluster_message_replies_max_events: int = Field(
        default=512,
        gt=0,
        le=4096,
        validation_alias="CLUSTER_MESSAGE_REPLIES_MAX_EVENTS",
    )
    cluster_message_replies_max_bytes: int = Field(
        default=2 * 1024 * 1024,
        gt=0,
        le=16 * 1024 * 1024,
        validation_alias="CLUSTER_MESSAGE_REPLIES_MAX_BYTES",
    )
    # The namespace the runner sandboxes run in, and the label selector that
    # identifies them (the chart labels sandbox pods
    # app.kubernetes.io/component=runner-sandbox). Used by the pod-list endpoint
    # that populates the Logs tab's pod dropdown.
    runner_namespace: str = "curie"
    runner_pod_label_selector: str = "app.kubernetes.io/component=runner-sandbox"

    # Channel ingress (ADR-0096 phase 2, #1459). The turn body bound is enforced
    # BEFORE authentication and before JSON parsing (`routers/channels.py`), so an
    # oversized body is refused without the server ever HMAC-verifying or
    # deserializing it -- the same posture `github_webhook_max_body_bytes` takes
    # above, two orders of magnitude tighter because a turn is a message, not a
    # git payload, and 256 KiB is far above any real email body an adapter
    # extracts. The route is reachable from outside the first-party network, so
    # the bound is what keeps it from being an unauthenticated memory-pressure
    # surface.
    channel_turn_max_body_bytes: int = 256 * 1024  # 256 KiB
    # The delivery claim's lease: how long ONE in-flight ingress request owns a
    # `delivery_id` before a retry may take it. Deliberately short -- it bounds
    # how long a delivery whose winner died stays un-enqueued (nothing else
    # recovers that case), while being far longer than the enqueue it covers.
    channel_delivery_lease_s: int = 300
    # There is deliberately NO receipt TTL beside the lease above. Once the turn
    # is enqueued the claim key becomes a PERMANENT receipt: an expiry on it lets
    # the same `delivery_id` win a fresh `SET NX` after the window and enqueue a
    # second time, so the correspondent is answered twice, silently, days later
    # (the divergence from the dispatcher's `dedupe_ttl_seconds`, which guards a
    # queue rather than an outward-facing reply).
    #
    # How many NEW deliveries one binding may enqueue per window. A `chn` token
    # is scoped to a binding but not metered by one, so a compromised adapter can
    # otherwise submit unlimited unique `delivery_id`s and fill the shared stream
    # (and, since receipts are permanent, the shared Valkey) until every tenant is
    # affected. Counted per binding and per fixed window, on the claim -- so an
    # adapter's retries of a delivery it already got through are free -- and
    # exceeded requests are refused 429 rather than queued. It bounds the rate of
    # NEW work, not the depth of unconsumed work: the API cannot observe what the
    # worker has consumed without infrastructure phase 2 does not build.
    # Inbound hook ingress (ADR-0079, #269). Body bound sized like the GitHub
    # webhook's rather than the channel turn's: a hook payload is a machine
    # document, not a person's message, and the whole document becomes the turn
    # text today.
    hook_max_body_bytes: int = 1024 * 1024
    # Metered per AGENT: the thing worth bounding is how much work one agent's
    # upstreams can create, and a per-hook counter would let a source multiply
    # its own allowance by inventing hook names.
    hook_backlog_limit: int = 64
    # Both windows floor `backlog_reservation`'s time bucket (delivery.py), so 0
    # divides by zero -- a 500 on every new delivery AFTER the claim was taken,
    # with the claim unreleased until `channel_delivery_lease_s` lapses -- and
    # a negative window makes the quota script's EXPIRE delete the counter
    # immediately, silently disabling the quota. Bounded at construction the
    # same way as FACTORY_RECONCILE_INTERVAL_S (#3709): refused at boot
    # rather than surfacing mid-delivery (#3720).
    hook_backlog_window_s: int = Field(default=60, gt=0)
    # Protected runtime bootstrap directory (PROTECTED-HOOK-SOURCE-9). Only the
    # out of band provisioner writes it and mounts it read only into the API:
    # manifest.json, ca.pem and bootstrap.json, read afresh by each support probe
    # evaluation. Unset means no protected runtime is provisioned here, so a
    # protected row reports runtime_unavailable. Nothing in this API creates it.
    protected_runtime_dir: str | None = Field(
        default=None, validation_alias="CURIE_PROTECTED_RUNTIME_DIR"
    )
    # The operator directory holding api-runtime.json (HTTP-INVOCATION-EXECUTION-20).
    # Unset is the unconfigured install; any value must initialize completely.
    http_identity_dir: str | None = Field(
        default=None, validation_alias="CURIE_HTTP_IDENTITY_DIR"
    )
    # How long one identity lookup waits for a free concurrency slot before its
    # two second exchange budget starts. The slot cap stays two. Exceeding this
    # wait, or the caller's remaining capacity budget, refuses the turn before
    # enqueue. Default matches http_transport.ADMISSION_WAIT_SECONDS (3 seconds).
    http_identity_admission_wait_seconds: float = Field(
        default=3.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="CURIE_HTTP_IDENTITY_ADMISSION_WAIT_SECONDS",
    )
    channel_binding_backlog_limit: int = 64
    channel_binding_backlog_window_s: int = Field(default=60, gt=0)
    # Sandbox ResourceQuota hard limits (#3209). The chart sets all four when
    # the quota object renders, and leaves all four unset otherwise. A partial
    # set is a broken install: the agent write refuses rather than skipping the
    # check. Unset means this API has no quota to compare against.
    sandbox_quota_requests_cpu: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "CURIE_SANDBOX_QUOTA_REQUESTS_CPU", "sandbox_quota_requests_cpu"
        ),
    )
    sandbox_quota_requests_memory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "CURIE_SANDBOX_QUOTA_REQUESTS_MEMORY", "sandbox_quota_requests_memory"
        ),
    )
    sandbox_quota_limits_cpu: str | None = Field(
        default=None,
        validation_alias=AliasChoices("CURIE_SANDBOX_QUOTA_LIMITS_CPU", "sandbox_quota_limits_cpu"),
    )
    sandbox_quota_limits_memory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "CURIE_SANDBOX_QUOTA_LIMITS_MEMORY", "sandbox_quota_limits_memory"
        ),
    )

    # The caller proxy every hosted connector render carries (ADR-0168
    # decision 7): the public key the worker's signing key pairs with, the one
    # it replaced during a rotation, and the image the proxy runs from, with
    # the worker's pull policy and comma-separated pull secret names. An empty
    # current key renders no proxy.
    connector_caller_public_key: str = Field(
        default="",
        validation_alias=AliasChoices(
            "CURIE_CONNECTOR_CALLER_PUBLIC_KEY", "connector_caller_public_key"
        ),
    )
    connector_caller_previous_public_key: str = Field(
        default="",
        validation_alias=AliasChoices(
            "CURIE_CONNECTOR_CALLER_PREVIOUS_PUBLIC_KEY", "connector_caller_previous_public_key"
        ),
    )
    connector_proxy_image: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_CONNECTOR_PROXY_IMAGE", "connector_proxy_image"),
    )
    connector_proxy_image_pull_policy: str = Field(
        default="",
        validation_alias=AliasChoices(
            "CURIE_CONNECTOR_PROXY_IMAGE_PULL_POLICY", "connector_proxy_image_pull_policy"
        ),
    )
    connector_proxy_image_pull_secrets: str = Field(
        default="",
        validation_alias=AliasChoices(
            "CURIE_CONNECTOR_PROXY_IMAGE_PULL_SECRETS", "connector_proxy_image_pull_secrets"
        ),
    )
    # The Secret holding the Valkey password (#5550). The chart renders the
    # name it gives VALKEY_PASSWORD's own secretKeyRef, so the caller proxy
    # reads the password by reference and no rendered object holds it.
    connector_grant_store_secret_name: str = Field(
        default="",
        validation_alias=AliasChoices(
            "CURIE_CONNECTOR_GRANT_STORE_SECRET_NAME", "connector_grant_store_secret_name"
        ),
    )
    # The operator's ServiceAccount for one agent's hosted connector, as the
    # JSON list the chart renders from `connectorServiceAccounts`. Contract:
    # docs/interfaces/connector-host/INTERFACE.md, "A connector's own
    # ServiceAccount". Validated at boot by `_validate_connector_service_accounts`.
    connector_service_accounts: str = Field(
        default="",
        validation_alias=AliasChoices(
            "CURIE_CONNECTOR_SERVICE_ACCOUNTS", "connector_service_accounts"
        ),
    )
    # The PriorityClass every rendered connector Deployment carries
    # (ADR-0059 decision 5). The chart passes `priorityClasses.platform.name`,
    # so a hosted connector outranks the sandboxes whose turns depend on it.
    # Empty leaves the pod template without a class, as before.
    connector_priority_class: str = Field(
        default="",
        validation_alias=AliasChoices(
            "CURIE_CONNECTOR_PRIORITY_CLASS", "connector_priority_class"
        ),
    )
    e2e_connector_enabled: bool = Field(
        default=False,
        validation_alias=AliasChoices("CURIE_E2E_CONNECTOR_ENABLED", "e2e_connector_enabled"),
    )
    e2e_connector_image: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_E2E_CONNECTOR_IMAGE", "e2e_connector_image"),
    )
    e2e_namespace_prefix: str = Field(
        default="curie-e2e-",
        validation_alias=AliasChoices("CURIE_E2E_NAMESPACE_PREFIX", "e2e_namespace_prefix"),
    )
    e2e_owner_label_key: str = Field(
        default="curietech.ai/e2e-owner",
        validation_alias=AliasChoices("CURIE_E2E_OWNER_LABEL_KEY", "e2e_owner_label_key"),
    )
    e2e_owner_label_value: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_E2E_OWNER_LABEL_VALUE", "e2e_owner_label_value"),
    )
    e2e_service_account: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_E2E_SERVICE_ACCOUNT", "e2e_service_account"),
    )
    e2e_service_account_namespace: str = Field(
        default="",
        validation_alias=AliasChoices(
            "CURIE_E2E_SERVICE_ACCOUNT_NAMESPACE", "e2e_service_account_namespace"
        ),
    )
    e2e_worker_cluster_role: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_E2E_WORKER_CLUSTER_ROLE", "e2e_worker_cluster_role"),
    )
    e2e_ttl_seconds: int = Field(
        default=3600,
        validation_alias=AliasChoices("CURIE_E2E_TTL_SECONDS", "e2e_ttl_seconds"),
    )
    e2e_pod_security: str = Field(
        default="baseline",
        validation_alias=AliasChoices("CURIE_E2E_POD_SECURITY", "e2e_pod_security"),
    )
    e2e_registry: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_E2E_REGISTRY", "e2e_registry"),
    )
    e2e_build_cache_repo: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_E2E_BUILD_CACHE_REPO", "e2e_build_cache_repo"),
    )
    e2e_registry_insecure: bool = Field(
        default=False,
        validation_alias=AliasChoices("CURIE_E2E_REGISTRY_INSECURE", "e2e_registry_insecure"),
    )
    e2e_registry_token_hosts: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_E2E_REGISTRY_TOKEN_HOSTS", "e2e_registry_token_hosts"),
    )
    e2e_builder_image: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_E2E_BUILDER_IMAGE", "e2e_builder_image"),
    )
    e2e_git_image: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_E2E_GIT_IMAGE", "e2e_git_image"),
    )
    e2e_push_image: str = Field(
        default="",
        validation_alias=AliasChoices("CURIE_E2E_PUSH_IMAGE", "e2e_push_image"),
    )
    e2e_build_timeout_seconds: int = Field(
        default=1200,
        validation_alias=AliasChoices(
            "CURIE_E2E_BUILD_TIMEOUT_SECONDS", "e2e_build_timeout_seconds"
        ),
    )
    e2e_source_hosts: str = Field(
        default="github.com",
        validation_alias=AliasChoices("CURIE_E2E_SOURCE_HOSTS", "e2e_source_hosts"),
    )

    def connector_proxy(self) -> ConnectorProxy | None:
        """The proxy each hosted connector renders with, or None for none."""

        current = self.connector_caller_public_key.strip()
        if not current:
            return None
        previous = self.connector_caller_previous_public_key.strip()
        return ConnectorProxy(
            image=self.connector_proxy_image.strip(),
            public_keys=(current, previous) if previous else (current,),
            pull_policy=self.connector_proxy_image_pull_policy.strip() or None,
            pull_secrets=tuple(
                name.strip()
                for name in self.connector_proxy_image_pull_secrets.split(",")
                if name.strip()
            ),
        )

    def _connector_service_account_map(self) -> dict[tuple[str, str], str]:
        """``(agent, connector) -> ServiceAccount`` from the operator's list.

        Raises ``ValueError`` naming ``CURIE_CONNECTOR_SERVICE_ACCOUNTS`` on any
        entry the renderer could not use.
        """

        env = "CURIE_CONNECTOR_SERVICE_ACCOUNTS"
        raw = self.connector_service_accounts.strip()
        if not raw:
            return {}
        try:
            entries = json.loads(raw)
        except json.JSONDecodeError:
            raise ValueError(f"{env} is not valid JSON") from None
        if not isinstance(entries, list):
            raise ValueError(f"{env} must be a JSON list of entries")
        keys = {"agent", "connector", "serviceAccountName"}
        mapping: dict[tuple[str, str], str] = {}
        for index, entry in enumerate(entries):
            if not isinstance(entry, dict) or set(entry) != keys:
                raise ValueError(
                    f"{env} entry {index} must be an object with exactly the keys "
                    "agent, connector and serviceAccountName"
                )
            if not all(isinstance(entry[key], str) and entry[key].strip() for key in keys):
                raise ValueError(f"{env} entry {index} has an empty or non-string value")
            account = entry["serviceAccountName"]
            if not is_service_account_name(account):
                raise ValueError(
                    f"{env} entry {index} serviceAccountName {account!r} is not a Kubernetes "
                    "ServiceAccount name (a DNS-1123 subdomain of at most 253 characters)"
                )
            pair = (entry["agent"], entry["connector"])
            if pair in mapping:
                raise ValueError(
                    f"{env} names agent {pair[0]!r} connector {pair[1]!r} more than once"
                )
            mapping[pair] = account
        return mapping

    def connector_service_accounts_for(self, agent: str) -> dict[str, str]:
        """The operator-named ServiceAccount of each of ``agent``'s connectors
        that has one, keyed by connector name."""

        return {
            connector: account
            for (owner, connector), account in self._connector_service_account_map().items()
            if owner == agent
        }

    def connector_grant_store(self) -> GrantStore:
        """Where the caller proxy spends grants: a credential-free address and
        the Secret reference its password arrives by (#5550).

        The address is ``valkey_dsn()`` without its password. A ``VALKEY_URL``
        whose password is not ``VALKEY_PASSWORD`` is refused: the proxy reads
        the password from the chart Secret, so it would authenticate with the
        wrong one. No message here carries a password or the URL.
        """

        secret_name = self.connector_grant_store_secret_name.strip()
        if not secret_name:
            raise ValueError(
                "hosted_connector_requires_grant_store_secret: a hosted connector's caller "
                "proxy reads the Valkey password from a Secret, and no Secret is named; "
                "the chart sets CURIE_CONNECTOR_GRANT_STORE_SECRET_NAME on the API"
            )
        if self.valkey_url:
            try:
                parts = urlsplit(self.valkey_url)
                password = parts.password
            except ValueError:
                raise ValueError("VALKEY_URL is not a parsable URL") from None
            if password and unquote(password) != self.valkey_password:
                raise ValueError(
                    "grant_store_password_not_in_secret: VALKEY_URL carries a password "
                    "that differs from VALKEY_PASSWORD, and the caller proxy reads only "
                    "the Secret behind VALKEY_PASSWORD"
                )
            userinfo, at, hostport = parts.netloc.rpartition("@")
            username = userinfo.split(":", 1)[0] if at else ""
            netloc = f"{username}@{hostport}" if username else hostport
            address = urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))
        else:
            # The same scheme choice as valkey_dsn(): the scheme carries valkey_tls.
            scheme = "rediss" if self.valkey_tls else "redis"
            address = f"{scheme}://{self.valkey_host}:{self.valkey_port}/0"
        return GrantStore(
            address=address, secret_name=secret_name, secret_key=GRANT_STORE_SECRET_KEY
        )

    def e2e_install(self) -> E2EInstall:
        return E2EInstall(
            enabled=self.e2e_connector_enabled,
            image=self.e2e_connector_image.strip(),
            namespace_prefix=self.e2e_namespace_prefix.strip(),
            owner_label_key=self.e2e_owner_label_key.strip(),
            owner_label_value=self.e2e_owner_label_value.strip(),
            service_account=self.e2e_service_account.strip(),
            service_account_namespace=self.e2e_service_account_namespace.strip(),
            worker_cluster_role=self.e2e_worker_cluster_role.strip(),
            ttl_seconds=self.e2e_ttl_seconds,
            pod_security=self.e2e_pod_security.strip() or "baseline",
            registry=self.e2e_registry.strip(),
            build_cache_repo=self.e2e_build_cache_repo.strip(),
            registry_insecure=self.e2e_registry_insecure,
            registry_token_hosts=self.e2e_registry_token_hosts.strip(),
            builder_image=self.e2e_builder_image.strip(),
            git_image=self.e2e_git_image.strip(),
            push_image=self.e2e_push_image.strip(),
            build_timeout_seconds=self.e2e_build_timeout_seconds,
            source_hosts=self.e2e_source_hosts.strip() or "github.com",
        )

    def valkey_dsn(self) -> str:
        if self.valkey_url:
            return self.valkey_url
        # The scheme IS the transport: redis-py picks SSLConnection off
        # `rediss://` alone, so this one character is what carries valkey_tls
        # through from_url to the pool (#2315).
        scheme = "rediss" if self.valkey_tls else "redis"
        password = quote(self.valkey_password, safe="")
        return f"{scheme}://:{password}@{self.valkey_host}:{self.valkey_port}/0"

    def valkey_client_options(self) -> dict[str, Any]:
        """Socket bounds every API Valkey client is built with (#5995).

        Only options every redis-py connection class accepts: a unix:// URL
        builds a connection that rejects socket_keepalive.
        """
        return {
            "socket_timeout": self.valkey_socket_timeout_seconds,
            "socket_connect_timeout": self.valkey_socket_connect_timeout_seconds,
        }

    def upgrade_quiesce_key(self) -> str:
        return authoritative_key(self.worker_key_prefix, self.installation_id)

    @field_validator("forges", mode="before")
    @classmethod
    def _load_forges(cls, value: Any) -> Any:
        """Route the ``CURIE_FORGES`` string through the file loader; a mapping
        passed in code is validated as ``ForgesConfig`` directly."""

        if isinstance(value, str):
            # Imported here: the loader imports the forge registry, which imports
            # the adapter packages, which import this module.
            from .forges.loader import load_forges_json

            return load_forges_json(value)
        return value

    @model_validator(mode="after")
    def _remediation_requires_the_executor(self) -> "Settings":
        """@spec AUTOMATED-REMEDIATION-1: fail closed with the executor off.

        The chart refuses this combination at render; compose cannot refuse a
        render, so the API refuses to boot with it instead.
        """
        if self.remediation_enabled and not self.action_executor_enabled:
            raise ValueError(
                "CURIE_REMEDIATION_ENABLED=true requires CURIE_ACTION_EXECUTOR_ENABLED=true "
                "(remediation.enabled requires actionExecutor.enabled)"
            )
        return self

    @model_validator(mode="after")
    def _validate_api_tls(self) -> "Settings":
        """Require complete TLS listener settings when any TLS option is set."""
        cert = self.api_tls_cert_file.strip()
        key = self.api_tls_key_file.strip()
        present = [self.api_tls_port is not None, bool(cert), bool(key)]
        if any(present) and not all(present):
            raise ValueError(
                "CURIE_API_TLS_PORT, CURIE_API_TLS_CERT_FILE and CURIE_API_TLS_KEY_FILE "
                "must be set together"
            )
        if cert and not Path(cert).is_absolute():
            raise ValueError("CURIE_API_TLS_CERT_FILE must be an absolute path")
        if key and not Path(key).is_absolute():
            raise ValueError("CURIE_API_TLS_KEY_FILE must be an absolute path")
        return self

    def validated_connector_proof_origin(self) -> str:
        """Return the validated HTTPS JWKS/exchange origin without a trailing slash."""
        raw = self.connector_proof_jwks_origin.strip()
        if not raw or any(ch.isspace() or ord(ch) < 32 for ch in raw):
            raise ValueError("CURIE_CONNECTOR_PROOF_JWKS_ORIGIN must be an HTTPS origin")
        parts = urlsplit(raw)
        _ = parts.port
        if (
            parts.scheme != "https"
            or not parts.hostname
            or parts.username is not None
            or parts.password is not None
            or parts.path not in ("", "/")
            or parts.query
            or parts.fragment
            or "#" in raw
            or "?" in raw
        ):
            raise ValueError(
                "CURIE_CONNECTOR_PROOF_JWKS_ORIGIN must be an https:// origin "
                "with no path, query, fragment or credentials"
            )
        return raw.rstrip("/")

    @model_validator(mode="after")
    def _validate_connector_proxy(self) -> "Settings":
        # At boot, not at the first render: a key the proxy cannot use would
        # otherwise surface as a 500 on every connector deploy.
        if (
            self.connector_caller_previous_public_key.strip()
            and not self.connector_caller_public_key.strip()
        ):
            raise ValueError(
                "CURIE_CONNECTOR_CALLER_PREVIOUS_PUBLIC_KEY is set without "
                "CURIE_CONNECTOR_CALLER_PUBLIC_KEY"
            )
        try:
            self.connector_proxy()
        except ValueError as exc:
            raise ValueError(f"the connector caller proxy is misconfigured: {exc}") from None
        return self

    @model_validator(mode="after")
    def _validate_connector_service_accounts(self) -> "Settings":
        # At boot, not at the first render: a list the renderer cannot use
        # would otherwise surface as a 500 on every connector deploy.
        self._connector_service_account_map()
        return self

    @model_validator(mode="after")
    def _validate_runs_stream_agrees_with_curie_stream(self) -> "Settings":
        # The worker and dispatcher read only CURIE_STREAM (#3565).
        if self.curie_stream and self.curie_stream != self.runs_stream:
            raise ValueError(
                f"RUNS_STREAM ({self.runs_stream!r}) and CURIE_STREAM "
                f"({self.curie_stream!r}) disagree: the worker and dispatcher read "
                "only CURIE_STREAM, so the API would enqueue resumes onto a stream "
                "no worker consumes; set one, or set both to the same value"
            )
        return self

    @field_validator("factory_publication_labels", mode="before")
    @classmethod
    def _validate_factory_publication_labels(cls, value: object) -> dict[str, list[str]]:
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError:
                raise ValueError("CURIE_FACTORY_PUBLICATION_LABELS must be a JSON object") from None
        if not isinstance(value, dict):
            raise ValueError("CURIE_FACTORY_PUBLICATION_LABELS must be a JSON object")
        normalized: dict[str, list[str]] = {}
        for repository, labels in value.items():
            try:
                key = normalize_repo_full_name(repository).casefold()
            except ValueError:
                raise ValueError(
                    f"CURIE_FACTORY_PUBLICATION_LABELS key {repository!r} "
                    "must be exactly owner/repository"
                ) from None
            if (
                not isinstance(labels, list)
                or len(labels) > 10
                or any(not isinstance(label, str) or not 1 <= len(label) <= 50 for label in labels)
            ):
                raise ValueError(
                    f"CURIE_FACTORY_PUBLICATION_LABELS key {repository!r} "
                    "must have at most 10 label strings of 1 to 50 characters"
                )
            normalized[key] = labels
        return normalized

    @model_validator(mode="after")
    def _validate_github_repo_allowlist(self) -> "Settings":
        invalid = [
            entry for entry in self.github_repo_allowlist if not valid_allowlist_entry(entry)
        ]
        if invalid:
            raise ValueError("GITHUB_REPO_ALLOWLIST entries must be owner/repository or owner/*")
        return self

    @model_validator(mode="after")
    def _read_github_app_private_key_file(self) -> "Settings":
        path = self.github_app_private_key_file
        if not path or self.github_app_private_key.strip():
            return self
        try:
            self.github_app_private_key = Path(path).read_text()
        except OSError:
            raise ValueError(f"GITHUB_APP_PRIVATE_KEY_FILE {path} cannot be read") from None
        return self

    @model_validator(mode="after")
    def _validate_github_review_ingress(self) -> "Settings":
        if not self.github_review_ingress_enabled:
            return self

        offenders = []
        if not self.github_app_id.strip():
            offenders.append("GITHUB_APP_ID")
        if not self.github_app_private_key.strip():
            offenders.append("GITHUB_APP_PRIVATE_KEY")
        if (
            not self.github_webhook_secret.strip()
            or self.github_webhook_secret == _DEV_DEFAULT_WEBHOOK_SECRET
        ):
            offenders.append("GITHUB_WEBHOOK_SECRET")
        if self.github_review_reconciler_interval_s <= 0:
            offenders.append("GITHUB_REVIEW_RECONCILER_INTERVAL_S")
        if offenders:
            raise ValueError(
                "GitHub review ingress (GITHUB_REVIEW_INGRESS_ENABLED) requires "
                "complete active configuration; "
                f"set valid values for: {', '.join(offenders)}"
            )
        return self

    @model_validator(mode="after")
    def _validate_factory(self) -> "Settings":
        """The factory's boot contract: a tracker and a code host of any
        installed kind in CURIE_FORGES, a webhook secret fit for the intake,
        and, when a GitHub tracker or code host is configured, a repository
        allowlist. Label and mention validity belong to the tracker entry."""

        if not self.factory_enabled:
            return self
        kinds: dict[str, set[str]] = {
            "tracker": {tracker.kind for tracker in self.forges.trackers},
            "code host": {host.kind for host in self.forges.code_hosts},
        }
        missing = [what for what, found in kinds.items() if not found]
        offenders = []
        if missing:
            offenders.append(f"CURIE_FORGES (no {' or '.join(missing)})")
        # Polling may disable signed deliveries with a blank secret, but a
        # published signing key must never authenticate factory deliveries.
        if self.github_webhook_secret == _DEV_DEFAULT_WEBHOOK_SECRET or (
            self.factory_intake == "webhook" and not self.github_webhook_secret.strip()
        ):
            offenders.append("GITHUB_WEBHOOK_SECRET")
        github = any(forge_types.GITHUB in found for found in kinds.values())
        if github and not self.github_repo_allowlist:
            offenders.append("GITHUB_REPO_ALLOWLIST")
        if offenders:
            raise ValueError(
                "the factory (FACTORY_ENABLED) requires complete active configuration; "
                f"set valid values for: {', '.join(offenders)}"
            )
        return self

    @model_validator(mode="after")
    def _validate_forge_github_host(self) -> "Settings":
        """A GitHub code host must live on the install's GitHub host, so stored
        lineage rows and the non-factory lookups agree on one host (#4397)."""

        github = urlsplit(self.github_html_base).netloc.lower() or "github.com"
        wrong = sorted(
            host.name
            for host in self.forges.code_hosts
            if host.kind == forge_types.GITHUB and host.host != github
        )
        if wrong:
            raise ValueError(
                f"CURIE_FORGES github code host {', '.join(wrong)} is not on the host of "
                f"GITHUB_API_URL ({github}); set both to the same GitHub"
            )
        return self

    @property
    def oidc_enabled(self) -> bool:
        """Whether generic OIDC login is configured (the issuer is the switch)."""
        return bool(self.oidc_issuer.strip())

    @field_validator("personal_grant_namespace")
    @classmethod
    def _check_personal_grant_namespace(cls, value: str) -> str:
        """Empty, or a namespace name custody rows can record (migration 0160's CHECK)."""

        if value and not _DNS_LABEL.fullmatch(value):
            raise ValueError("CURIE_PERSONAL_GRANT_NAMESPACE must be a Kubernetes namespace name")
        return value

    @field_validator("oidc_required_claims", mode="before")
    @classmethod
    def _parse_oidc_required_claims(cls, value: Any) -> Any:
        """Accept only a JSON object of non-blank claim names to string values.

        Checked here rather than left to the dict[str, str] coercion so that
        nothing is coerced: a number, boolean, null or list value is refused at
        boot instead of becoming a requirement no token could meet as written.
        """
        if isinstance(value, str):
            try:
                value = json.loads(value) if value.strip() else {}
            except ValueError:
                raise ValueError("CURIE_OIDC_REQUIRED_CLAIMS must be a JSON object") from None
        if not isinstance(value, dict):
            raise ValueError("CURIE_OIDC_REQUIRED_CLAIMS must be a JSON object")
        for name, required in value.items():
            if not isinstance(name, str) or not name.strip() or not isinstance(required, str):
                raise ValueError(
                    "CURIE_OIDC_REQUIRED_CLAIMS maps non-blank claim names to string values"
                )
        return value

    @field_validator("oidc_scopes")
    @classmethod
    def _require_openid_scope(cls, value: str) -> str:
        if "openid" not in value.split():
            raise ValueError("CURIE_OIDC_SCOPES must include openid")
        return value

    @model_validator(mode="after")
    def _validate_oidc(self) -> "Settings":
        """Refuse a partial OIDC configuration, and plaintext IdP URLs or a
        missing admission policy in prod.

        Every one of the four is load-bearing on the first login: without the
        audience no token can be accepted, without the JWKS URL no signature can
        be checked, and without the redirect URI the IdP has nowhere to send the
        browser back. Booting with a subset would advertise a login that can
        only fail, so the subset is a boot error instead. Under prod the issuer,
        the key source and the redirect must be https: the redirect carries the
        authorization code, and a plaintext JWKS fetch lets anyone on the path
        substitute the keys every ID token is checked against.
        """
        values = {
            "CURIE_OIDC_ISSUER": self.oidc_issuer,
            "CURIE_OIDC_AUDIENCE": self.oidc_audience,
            "CURIE_OIDC_JWKS_URL": self.oidc_jwks_url,
            "CURIE_OIDC_REDIRECT_URI": self.oidc_redirect_uri,
        }
        blank = [name for name, value in values.items() if not value.strip()]
        if len(blank) == len(values):
            return self
        if blank:
            raise ValueError(
                "OIDC login needs all of CURIE_OIDC_ISSUER, CURIE_OIDC_AUDIENCE, "
                "CURIE_OIDC_JWKS_URL and CURIE_OIDC_REDIRECT_URI, or none of them; "
                f"missing: {', '.join(blank)}"
            )
        if self.environment.strip().lower() == "prod":
            plaintext = [
                name
                for name in ("CURIE_OIDC_ISSUER", "CURIE_OIDC_JWKS_URL", "CURIE_OIDC_REDIRECT_URI")
                if not values[name].lower().startswith("https://")
            ]
            if plaintext:
                raise ValueError(
                    f"ENVIRONMENT=prod requires https URLs for: {', '.join(plaintext)}"
                )
            if not self.oidc_required_claims and not self.oidc_admit_all_authenticated:
                raise ValueError(
                    "ENVIRONMENT=prod with OIDC login needs an admission policy: set "
                    "CURIE_OIDC_REQUIRED_CLAIMS, or CURIE_OIDC_ADMIT_ALL_AUTHENTICATED=true "
                    "to admit every account the IdP authenticates"
                )
            if self.oidc_required_claims and self.oidc_admit_all_authenticated:
                raise ValueError(
                    "CURIE_OIDC_REQUIRED_CLAIMS and CURIE_OIDC_ADMIT_ALL_AUTHENTICATED=true "
                    "contradict each other; set one of them"
                )
        return self

    @model_validator(mode="after")
    def _check_factory_card_base_url(self) -> "Settings":
        """The card origin is https; http localhost is accepted only in dev."""

        parts = urlsplit(self.forges.card_base_url)
        if parts.scheme == "http" and self.environment.strip().lower() != "dev":
            raise ValueError(
                "CURIE_FORGES factory.cardBaseUrl must be an https:// URL outside ENVIRONMENT=dev"
            )
        return self

    @field_validator("factory_scheduled_sources", mode="before")
    @classmethod
    def _parse_factory_scheduled_sources(cls, value: object) -> object:
        return parse_scheduled_sources(value)

    @model_validator(mode="after")
    def _check_scheduled_pilot(self) -> Self:
        if self.factory_scheduled_sources and self.factory_scheduled_pilot is None:
            raise ValueError("FACTORY_SCHEDULED_PILOT is required for scheduled sources")
        pilot = self.factory_scheduled_pilot
        if pilot is not None:
            for source in self.factory_scheduled_sources:
                if (source.target_ref, source.job, source.test_step) != (
                    pilot.target_ref,
                    pilot.job,
                    pilot.test_step,
                ):
                    raise ValueError("scheduled source is outside the configured pilot")
        return self

    @field_validator("test_installation_drivers", mode="before")
    @classmethod
    def _parse_test_installation_drivers(cls, value: object) -> object:
        # Parse here so JSON null is refused instead of being discarded by the
        # settings env source and silently replaced by the empty default.
        return parse_drivers(value)

    @model_validator(mode="after")
    def _refuse_published_defaults_on_a_test_installation(self) -> "Settings":
        """Refuse boot on a published default secret while declared a test installation.

        The chart refuses the same render, but it cannot see a secret supplied
        another way, and a compose stack never renders the chart (ADR 0202).
        """
        refuse_published_defaults(
            self.test_installation_enabled,
            {
                "API_KEY": self.api_key,
                "CURIE_INTERNAL_WORKER_TOKEN": self.internal_worker_token,
                "CURIE_APPROVAL_CHAT_ATTESTER_SECRET": self.approval_chat_attester_secret,
                "CURIE_REMEDIATION_AUTHORITY_KEY": self.remediation_authority_key,
            },
        )
        return self

    @model_validator(mode="after")
    def _refuse_dev_defaults_in_prod(self) -> "Settings":
        """Refuse blank API keys in every environment.

        Production also refuses unset shared secrets and shipped dev defaults (#57).
        """
        if not self.api_key.strip():
            raise ValueError("API_KEY must be nonblank")
        attester_secret = self.approval_chat_attester_secret
        if attester_secret and not attester_secret.strip():
            raise ValueError("CURIE_APPROVAL_CHAT_ATTESTER_SECRET must be non-blank")
        if attester_secret and attester_secret == self.api_key:
            raise ValueError("CURIE_APPROVAL_CHAT_ATTESTER_SECRET must be distinct from API_KEY")
        authority_key = self.remediation_authority_key
        if "remediation_authority_key" in self.model_fields_set and not authority_key.strip():
            raise ValueError("CURIE_REMEDIATION_AUTHORITY_KEY must be non-blank")
        if authority_key and authority_key == self.api_key:
            raise ValueError("CURIE_REMEDIATION_AUTHORITY_KEY must be distinct from API_KEY")
        if self.environment.strip().lower() != "prod":
            return self
        offenders = []
        if self.api_key in ("", _DEV_DEFAULT_API_KEY):
            offenders.append("API_KEY")
        empty_poll_secret = (
            self.github_webhook_secret == ""
            and self.factory_enabled
            and self.factory_intake == "poll"
        )
        if self.github_webhook_secret == _DEV_DEFAULT_WEBHOOK_SECRET or (
            self.github_webhook_secret == "" and not empty_poll_secret
        ):
            offenders.append("GITHUB_WEBHOOK_SECRET")
        if self.internal_worker_token in ("", _DEV_DEFAULT_INTERNAL_WORKER_TOKEN):
            offenders.append("CURIE_INTERNAL_WORKER_TOKEN")
        if attester_secret in ("", _DEV_DEFAULT_APPROVAL_CHAT_ATTESTER_SECRET):
            offenders.append("CURIE_APPROVAL_CHAT_ATTESTER_SECRET")
        if authority_key in ("", _DEV_DEFAULT_REMEDIATION_AUTHORITY_KEY):
            offenders.append("CURIE_REMEDIATION_AUTHORITY_KEY")
        if offenders:
            raise ValueError(
                "ENVIRONMENT=prod but these secrets are unset or still the dev "
                f"default: {', '.join(offenders)}. Set real values before booting "
                "in production."
            )
        return self

    # Cron claim lease. The chart's 10800 budget is a deployment value. Unset
    # here, the process default matches the worker: 600 seconds. A set lease
    # must cover that budget. Empty is not a lease.
    delivery_budget_s: float = Field(
        default=600.0,
        ge=60.0,
        le=43200.0,
        validation_alias="CURIE_DELIVERY_BUDGET_S",
    )
    hook_claim_lease_s: float | None = Field(
        default=None,
        gt=0,
        validation_alias="CURIE_HOOK_CLAIM_LEASE_S",
    )

    @model_validator(mode="after")
    def _filesystem_object_store_requires_path(self) -> "Settings":
        """Fail closed when filesystem bundle storage has no root directory."""
        if self.object_store == "filesystem" and not self.object_store_path.strip():
            raise ValueError(
                "CURIE_OBJECT_STORE=filesystem requires a non-empty CURIE_OBJECT_STORE_PATH"
            )
        return self

    @model_validator(mode="after")
    def _hook_claim_lease_covers_the_budget(self) -> "Settings":
        """Fail at construction if a cron claim's lease is shorter than a turn."""
        lease = self.hook_claim_lease_s
        if lease is not None and lease < self.delivery_budget_s:
            raise ValueError(
                f"CURIE_HOOK_CLAIM_LEASE_S ({lease!r}) must be at least "
                f"CURIE_DELIVERY_BUDGET_S ({self.delivery_budget_s!r}): a shorter "
                "lease reclaims a scheduled turn that is still running"
            )
        return self

    @property
    def effective_hook_claim_lease_s(self) -> float:
        """The cron claim lease; the delivery budget when none is configured."""
        if self.hook_claim_lease_s is None:
            return self.delivery_budget_s
        return self.hook_claim_lease_s

    factory_voice_enabled: bool = False
    factory_voice_model_path: Path = Path("/var/run/curie/voice/ggml-base.en.bin")
    factory_voice_draft_ttl_seconds: int = Field(default=900, gt=0)


@lru_cache
def get_settings() -> Settings:
    return Settings()
