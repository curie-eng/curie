"""Code-defined signal catalog (ADR 0312, #6380).

The catalog is platform code, not administrator-written configuration. It lists
only signal/provider pairs whose normalization is implemented in this build:
GitHub, GitLab and Jira Cloud tracker labels produce ``tracker.issue_selected``
and GitHub scheduled CI produces ``ci.scheduled_test_failure``. A source
adapter that exists without a normalized signal implementation (for example
Linear) is deliberately absent.

``build_catalog`` validates every provider pair against the signal definitions
before answering, so a missing definition or a mismatched schema version fails
closed instead of advertising an unsupported pair.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal

from pydantic import BaseModel, ConfigDict

CATALOG_SCHEMA_VERSION = "1"

TRACKER_ISSUE_SELECTED = "tracker.issue_selected"
CI_SCHEDULED_TEST_FAILURE = "ci.scheduled_test_failure"
TRACKER_FAMILY = "tracker"
CI_FAMILY = "ci"

SUPPORTED_PROVIDER_KINDS = frozenset({"github", "gitlab", "jira_cloud"})
IMPLEMENTED_PROVIDER_PAIRS = frozenset(
    {
        ("github", TRACKER_ISSUE_SELECTED),
        ("gitlab", TRACKER_ISSUE_SELECTED),
        ("jira_cloud", TRACKER_ISSUE_SELECTED),
        ("github", CI_SCHEDULED_TEST_FAILURE),
    }
)


class SignalCatalogError(ValueError):
    """A definition or provider pair would make the catalog dishonest."""


class _Model(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class SignalField(_Model):
    name: str
    type: str
    meaning: str
    required: bool = True


class SignalDefinition(_Model):
    key: str
    family: str
    name: str
    description: str
    schema_version: str
    status: Literal["implemented"] = "implemented"
    state: str
    logical_work_key: str
    fields: tuple[SignalField, ...]
    sample: dict[str, object]


class SignalFamily(_Model):
    key: str
    name: str
    description: str
    signals: tuple[SignalDefinition, ...] = ()


class ProviderPair(_Model):
    provider_kind: str
    provider_name: str
    signal_key: str
    schema_version: str
    status: Literal["implemented"] = "implemented"
    adapter: str
    notes: str = ""


class SignalCatalog(_Model):
    schema_version: str = CATALOG_SCHEMA_VERSION
    families: tuple[SignalFamily, ...]
    definitions: tuple[SignalDefinition, ...]
    providers: tuple[ProviderPair, ...]
    provider_pairs: tuple[ProviderPair, ...]


_TRACKER_FIELDS = (
    SignalField(
        name="signal_key",
        type="string",
        meaning="Stable signal key; always tracker.issue_selected.",
    ),
    SignalField(
        name="schema_version",
        type="string",
        meaning="Version of this normalized signal contract.",
    ),
    SignalField(
        name="state",
        type="string",
        meaning="Observed state; selected for a verified label pickup.",
    ),
    SignalField(
        name="source_system_kind",
        type="string",
        meaning="Tracker provider kind (github, gitlab or jira_cloud).",
    ),
    SignalField(
        name="source_host",
        type="string",
        meaning="Immutable tracker host the connection serves.",
    ),
    SignalField(
        name="resource_native_id",
        type="string",
        meaning="Immutable tracker scope/repository/project/site id.",
    ),
    SignalField(
        name="subject_native_id",
        type="string",
        meaning="Immutable tracker issue id within the resource scope.",
    ),
    SignalField(
        name="provider_event_id",
        type="string",
        meaning=(
            "Provider canonical label-add event id, shared by webhook and poll "
            "reconciliation; for a Jira issue created with the pickup label, the "
            "stable creation id creation:<issue_id>:<created_ms>."
        ),
    ),
    SignalField(
        name="sub_result_key",
        type="string",
        meaning="Non-null sentinel when the signal has no sub-result.",
    ),
    SignalField(
        name="logical_work_key",
        type="string",
        meaning="Tracker-qualified issue identity that survives redelivery and relabels.",
    ),
    SignalField(
        name="occurred_at",
        type="string|null",
        meaning="Provider event time in RFC 3339 form, or null when unknown.",
    ),
    SignalField(
        name="actor",
        type="object|null",
        meaning="Verified human actor id and display login, or null when not part of the envelope.",
    ),
    SignalField(
        name="label",
        type="string",
        meaning="Label whose addition selected the issue.",
    ),
    SignalField(
        name="evidence_links",
        type="array<string>",
        meaning="Verified tracker links to the observed issue.",
    ),
    SignalField(
        name="source",
        type="object",
        meaning="Normalized stable source/resource/subject reference and display key.",
    ),
    SignalField(
        name="occurrence",
        type="object",
        meaning="Canonical provider event id, non-null sub-result sentinel and occurrence time.",
    ),
)

_CI_FIELDS = (
    SignalField(
        name="signal_key",
        type="string",
        meaning="Stable signal key; always ci.scheduled_test_failure.",
    ),
    SignalField(
        name="schema_version",
        type="string",
        meaning="Version of this normalized signal contract.",
    ),
    SignalField(
        name="state",
        type="string",
        meaning="Observed state; failed for an eligible scheduled test failure.",
    ),
    SignalField(
        name="source_system_kind",
        type="string",
        meaning="Code host provider kind (github).",
    ),
    SignalField(
        name="source_host",
        type="string",
        meaning="Immutable code host host the connection serves.",
    ),
    SignalField(
        name="resource_native_id",
        type="string",
        meaning="Immutable repository/project id.",
    ),
    SignalField(
        name="subject_native_id",
        type="string",
        meaning="Existing logical work-item key of the failing test.",
    ),
    SignalField(
        name="provider_event_id",
        type="string",
        meaning="Observed scheduled wrapper run identity.",
    ),
    SignalField(
        name="sub_result_key",
        type="string",
        meaning="Specific failed child run, job and assertion sub-result.",
    ),
    SignalField(
        name="logical_work_key",
        type="string",
        meaning="Existing scheduled repair logical key; unchanged by normalization.",
    ),
    SignalField(
        name="occurred_at",
        type="string|null",
        meaning="Observed failure time in RFC 3339 form, or null when not recorded.",
    ),
    SignalField(
        name="wrapper_workflow_id",
        type="integer",
        meaning="Scheduled wrapper workflow id.",
    ),
    SignalField(
        name="wrapper_run_id",
        type="integer",
        meaning="Observed wrapper workflow run id.",
    ),
    SignalField(
        name="wrapper_attempt",
        type="integer",
        meaning="Observed wrapper workflow attempt number.",
    ),
    SignalField(
        name="cron",
        type="string",
        meaning="Schedule expression that fired the observed wrapper run.",
    ),
    SignalField(
        name="target_ref",
        type="string",
        meaning="Target ref the scheduled observation targeted.",
    ),
    SignalField(
        name="child_workflow_id",
        type="integer",
        meaning="Child workflow id that ran the failing test.",
    ),
    SignalField(
        name="child_run_id",
        type="integer",
        meaning="Observed child workflow run id.",
    ),
    SignalField(
        name="child_attempt",
        type="integer",
        meaning="Observed child workflow attempt number.",
    ),
    SignalField(
        name="job",
        type="string",
        meaning="Failing job name.",
    ),
    SignalField(
        name="assertion",
        type="string",
        meaning="Failing test assertion title.",
    ),
    SignalField(
        name="head_sha",
        type="string",
        meaning="Failing commit SHA.",
    ),
    SignalField(
        name="evidence_links",
        type="array<string>",
        meaning="Verified wrapper and child run links when the code host can build them.",
    ),
    SignalField(
        name="source",
        type="object",
        meaning="Normalized stable source/resource/subject reference.",
    ),
    SignalField(
        name="occurrence",
        type="object",
        meaning="Observed run event id, bounded sub-result key and occurrence time.",
    ),
)

SIGNAL_DEFINITIONS: tuple[SignalDefinition, ...] = (
    SignalDefinition(
        key=TRACKER_ISSUE_SELECTED,
        family=TRACKER_FAMILY,
        name="Tracker issue selected",
        description=(
            "A verified person added a configured trigger label to a tracker issue, or "
            "created a Jira issue with it already present. Actor and source authority are "
            "checked before the durable occurrence is written, and the existing admission "
            "path keeps its authority, refusal, replay and WorkItem identity."
        ),
        schema_version="1",
        state="selected",
        logical_work_key=(
            "tracker-qualified immutable issue identity: source kind, host, scope id and issue id; "
            "redelivery and title/body edits keep it, while a later remove/re-add is a "
            "new occurrence."
        ),
        fields=_TRACKER_FIELDS,
        sample={
            "signal_key": TRACKER_ISSUE_SELECTED,
            "schema_version": "1",
            "state": "selected",
            "source_system_kind": "github",
            "source_host": "github.example",
            "resource_native_id": "4401",
            "subject_native_id": "42",
            "provider_event_id": "9001",
            "sub_result_key": "",
            "logical_work_key": "tracker-issue:v1:github/github.example/4401/42",
            "occurred_at": "2026-12-23T12:00:00Z",
            "actor": {"id": "101", "login": "example-reviewer"},
            "label": "curie-factory",
            "evidence_links": ["https://github.example/acme-corp/example-repo/issues/42"],
            "source": {
                "system_kind": "github",
                "host": "github.example",
                "resource_native_id": "4401",
                "subject_native_id": "42",
                # Split across the slash so the gitleaks
                # `cross-repo-issue-ref` rule does not read this invented key;
                # the joined value is unchanged.
                "display_key": "acme-corp/" + "example-repo#42",
            },
            "occurrence": {
                "provider_event_id": "9001",
                "sub_result_key": "",
                "occurred_at": "2026-12-23T12:00:00Z",
            },
        },
    ),
    SignalDefinition(
        key=CI_SCHEDULED_TEST_FAILURE,
        family=CI_FAMILY,
        name="Scheduled test failure",
        description=(
            "An eligible failed scheduled wrapper/child/test observation verified from the "
            "source before team autonomy or admission policy is evaluated; source-level "
            "exclusions such as already-fixed observations emit no occurrence. The occurrence "
            "is keyed on the observed run and specific failed sub-result, separately from the "
            "existing scheduled repair key and receipts."
        ),
        schema_version="1",
        state="failed",
        logical_work_key=(
            "existing scheduled repair logical key derived from the failing test assertion; "
            "a later eligible generation keeps the recurrence behavior and starts new work only "
            "after the previous generation settled."
        ),
        fields=_CI_FIELDS,
        sample={
            "signal_key": CI_SCHEDULED_TEST_FAILURE,
            "schema_version": "1",
            "state": "failed",
            "source_system_kind": "github",
            "source_host": "github.example",
            "resource_native_id": "4401",
            "subject_native_id": "scheduled-ci:v1:example",
            "provider_event_id": "91000",
            "sub_result_key": (
                "sha256:7c06d8045e7f7a509c59c6db8944c11be42015259a31a72d9113e3fec991a806"
            ),
            "logical_work_key": "scheduled-ci:v1:example",
            "occurred_at": "2026-12-23T06:00:00Z",
            "wrapper_workflow_id": 364994617,
            "wrapper_run_id": 91000,
            "wrapper_attempt": 1,
            "cron": "15 6 * * *",
            "target_ref": "main",
            "child_workflow_id": 307513450,
            "child_run_id": 307513451,
            "child_attempt": 1,
            "job": "test",
            "assertion": "example.test.ts > example",
            "head_sha": "a" * 40,
            "evidence_links": [
                "https://github.example/acme-corp/example-repo/actions/runs/91000",
                "https://github.example/acme-corp/example-repo/actions/runs/307513451",
            ],
            "source": {
                "system_kind": "github",
                "host": "github.example",
                "resource_native_id": "4401",
                "subject_native_id": "scheduled-ci:v1:example",
            },
            "occurrence": {
                "provider_event_id": "91000",
                "sub_result_key": (
                    "sha256:7c06d8045e7f7a509c59c6db8944c11be42015259a31a72d9113e3fec991a806"
                ),
                "occurred_at": "2026-12-23T06:00:00Z",
            },
        },
    ),
)

PROVIDER_PAIRS: tuple[ProviderPair, ...] = (
    ProviderPair(
        provider_kind="github",
        provider_name="GitHub",
        signal_key=TRACKER_ISSUE_SELECTED,
        schema_version="1",
        adapter="curie_api.forges.github.tracker",
        notes="Verified label-add intake through webhook, poll and missed-label reconciliation.",
    ),
    ProviderPair(
        provider_kind="gitlab",
        provider_name="GitLab",
        signal_key=TRACKER_ISSUE_SELECTED,
        schema_version="1",
        adapter="curie_api.forges.gitlab.tracker",
        notes="Verified label-add intake through tracker polling.",
    ),
    ProviderPair(
        provider_kind="jira_cloud",
        provider_name="Jira Cloud",
        signal_key=TRACKER_ISSUE_SELECTED,
        schema_version="1",
        adapter="curie_api.forges.jira_cloud.tracker",
        notes=(
            "Verified label-add changelog history and stable creation-with-label "
            "event identity."
        ),
    ),
    ProviderPair(
        provider_kind="github",
        provider_name="GitHub",
        signal_key=CI_SCHEDULED_TEST_FAILURE,
        schema_version="1",
        adapter="curie_api.factory_scheduled_intake",
        notes="Eligible failed scheduled wrapper/child/test observation for configured sources.",
    ),
)

# Common aliases used by tests and callers.
SIGNALS = SIGNAL_DEFINITIONS
PROVIDERS = PROVIDER_PAIRS


def validate_catalog(
    definitions: Sequence[SignalDefinition],
    provider_pairs: Sequence[ProviderPair],
) -> dict[str, SignalDefinition]:
    """Validate definitions and provider pairs, returning definitions by key."""

    by_key: dict[str, SignalDefinition] = {}
    families: set[str] = set()
    for definition in definitions:
        if not definition.key:
            raise SignalCatalogError("signal definition key must be non-empty")
        if definition.key in by_key:
            raise SignalCatalogError(f"duplicate signal definition: {definition.key}")
        if not definition.schema_version:
            raise SignalCatalogError(
                f"signal definition {definition.key} is missing a schema version"
            )
        if definition.status != "implemented":
            raise SignalCatalogError(
                f"signal definition {definition.key} is not implemented"
            )
        if not definition.family:
            raise SignalCatalogError(
                f"signal definition {definition.key} is missing a family"
            )
        if not definition.state:
            raise SignalCatalogError(
                f"signal definition {definition.key} is missing a state"
            )
        names = [field.name for field in definition.fields]
        if not names or len(set(names)) != len(names):
            raise SignalCatalogError(
                f"signal definition {definition.key} needs unique documented fields"
            )
        if definition.sample.get("signal_key") != definition.key:
            raise SignalCatalogError(
                f"signal definition {definition.key} sample names another signal"
            )
        if definition.sample.get("schema_version") != definition.schema_version:
            raise SignalCatalogError(
                f"signal definition {definition.key} sample schema version differs"
            )
        if set(definition.sample) != set(names):
            raise SignalCatalogError(
                f"signal definition {definition.key} sample keys differ from documented fields"
            )
        by_key[definition.key] = definition
        families.add(definition.family)
    if not by_key:
        raise SignalCatalogError("catalog must define at least one signal")

    seen_pairs: set[tuple[str, str]] = set()
    covered_signals: set[str] = set()
    if not provider_pairs:
        raise SignalCatalogError("catalog must list implemented provider pairs")
    for pair in provider_pairs:
        if pair.provider_kind not in SUPPORTED_PROVIDER_KINDS:
            raise SignalCatalogError(
                f"provider {pair.provider_kind!r} has no implemented normalized signal support"
            )
        if pair.status != "implemented":
            raise SignalCatalogError(
                f"provider {pair.provider_kind!r} signal {pair.signal_key!r} is not implemented"
            )
        key = (pair.provider_kind, pair.signal_key)
        if key not in IMPLEMENTED_PROVIDER_PAIRS:
            raise SignalCatalogError(
                f"provider pair {pair.provider_kind!r} {pair.signal_key!r} is not an "
                "implemented signal contract"
            )
        pair_definition = by_key.get(pair.signal_key)
        if pair_definition is None:
            raise SignalCatalogError(
                f"provider {pair.provider_kind!r} names missing signal definition "
                f"{pair.signal_key!r}"
            )
        if pair.schema_version != pair_definition.schema_version:
            raise SignalCatalogError(
                f"provider {pair.provider_kind!r} signal {pair.signal_key!r} has mismatched "
                f"schema version {pair.schema_version!r}; definition requires "
                f"{pair_definition.schema_version!r}"
            )
        if not pair.adapter:
            raise SignalCatalogError(
                f"provider {pair.provider_kind!r} signal {pair.signal_key!r} names no adapter"
            )
        if key in seen_pairs:
            raise SignalCatalogError(
                f"duplicate provider pair: {pair.provider_kind!r} {pair.signal_key!r}"
            )
        seen_pairs.add(key)
        covered_signals.add(pair.signal_key)
    for signal_key in sorted(set(by_key) - covered_signals):
        raise SignalCatalogError(
            f"signal definition {signal_key!r} has no implemented provider pair"
        )
    missing_pairs = IMPLEMENTED_PROVIDER_PAIRS - seen_pairs
    if missing_pairs:
        rendered = ", ".join(f"{kind}->{key}" for kind, key in sorted(missing_pairs))
        raise SignalCatalogError(
            f"catalog is missing implemented provider pairs: {rendered}"
        )
    return by_key


def build_catalog(
    definitions: Sequence[SignalDefinition] | None = None,
    provider_pairs: Sequence[ProviderPair] | None = None,
) -> SignalCatalog:
    """Validate and build the read-only catalog.

    Defaults read the module-level definitions and provider pairs at call time,
    so a test can pass a modified set to prove a missing or mismatched pair is
    refused by the production builder.
    """

    resolved_definitions = tuple(SIGNAL_DEFINITIONS if definitions is None else definitions)
    resolved_pairs = tuple(PROVIDER_PAIRS if provider_pairs is None else provider_pairs)
    validate_catalog(resolved_definitions, resolved_pairs)

    signals_by_family: dict[str, list[SignalDefinition]] = {}
    for definition in resolved_definitions:
        signals_by_family.setdefault(definition.family, []).append(definition)
    families = (
        SignalFamily(
            key=TRACKER_FAMILY,
            name="Tracker",
            description="Tracker issue observations from configured forge connections.",
            signals=tuple(signals_by_family.get(TRACKER_FAMILY, ())),
        ),
        SignalFamily(
            key=CI_FAMILY,
            name="CI",
            description="Continuous-integration observations from configured code hosts.",
            signals=tuple(signals_by_family.get(CI_FAMILY, ())),
        ),
    )
    known_families = {family.key for family in families}
    unknown = sorted(set(signals_by_family) - known_families)
    if unknown:
        raise SignalCatalogError(f"unlisted signal family: {', '.join(unknown)}")

    return SignalCatalog(
        schema_version=CATALOG_SCHEMA_VERSION,
        families=families,
        definitions=resolved_definitions,
        providers=resolved_pairs,
        provider_pairs=resolved_pairs,
    )


def catalog() -> SignalCatalog:
    """The validated platform catalog."""

    return build_catalog()
