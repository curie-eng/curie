"""Team-scoped intake rules over code-defined signals (ADR 0312, #6381).

One evaluator serves admission and side-effect-free preview. It matches an
authorized normalized occurrence against enabled rules, applies the work type's
admission mode and effective autonomy, coalesces equivalent team/work-type/
co-worker routes, and reports a conflict instead of choosing by order.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from typing import Any, Literal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from .forges.config import ForgesConfig
from .models import (
    Agent,
    CoworkerIntakeRule,
    CoworkerTeam,
    CoworkerWorkType,
    WorkItem,
)
from .signal_catalog import SignalCatalog, SignalDefinition, build_catalog

TRACKER_SIGNAL_KEY = "tracker.issue_selected"
CI_SIGNAL_KEY = "ci.scheduled_test_failure"

SIGNAL_OPERATORS: Literal["ok"] = "ok"

_TRACKER_FIELDS = {
    "signal_key",
    "schema_version",
    "state",
    "source_system_kind",
    "source_host",
    "resource_native_id",
    "subject_native_id",
    "provider_event_id",
    "sub_result_key",
    "logical_work_key",
    "occurred_at",
    "actor",
    "label",
    "evidence_links",
    "source",
    "occurrence",
}

_ALLOWED_OPERATORS: dict[str, frozenset[str]] = {
    "string": frozenset(
        {"eq", "equals", "ne", "not_equals", "in", "not_in", "contains", "exists", "not_exists"}
    ),
    "string|null": frozenset(
        {"eq", "equals", "ne", "not_equals", "in", "not_in", "contains", "exists", "not_exists"}
    ),
    "integer": frozenset(
        {
            "eq",
            "equals",
            "ne",
            "not_equals",
            "in",
            "not_in",
            "gt",
            "gte",
            "lt",
            "lte",
            "exists",
            "not_exists",
        }
    ),
    "array<string>": frozenset(
        {"contains", "contains_any", "contains_all", "in", "not_in", "exists", "not_exists"}
    ),
    "object": frozenset({"exists", "not_exists"}),
}

_POSITIVE_OPS = frozenset(
    {"eq", "equals", "in", "contains", "contains_any", "contains_all", "gt", "gte", "lt", "lte"}
)
_NEGATIVE_OPS = frozenset({"ne", "not_equals", "not_in"})


class IntakeRuleError(ValueError):
    """A rule names an unsupported signal, field, operator, value or resource."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class IntakeCondition:
    field: str
    operator: str
    value: Any = None

    def as_dict(self) -> dict[str, Any]:
        return {"field": self.field, "operator": self.operator, "value": self.value}

    @classmethod
    def from_dict(cls, value: Any) -> IntakeCondition:
        if not isinstance(value, dict):
            raise IntakeRuleError("invalid_condition", "A condition must be an object.")
        field = value.get("field")
        operator = value.get("operator")
        if not isinstance(field, str) or not field.strip():
            raise IntakeRuleError("invalid_condition", "A condition needs a field.")
        if not isinstance(operator, str) or not operator.strip():
            raise IntakeRuleError("invalid_condition", "A condition needs an operator.")
        return cls(field=field.strip(), operator=operator.strip(), value=value.get("value"))


@dataclass(frozen=True)
class IntakeRuleSpec:
    work_type_id: uuid.UUID | None
    agent_id: uuid.UUID | None
    signal_key: str
    provider_kind: str
    source_host: str = ""
    connection_name: str = ""
    binding_name: str = ""
    resource_kind: str = "repository"
    resource_native_id: str = ""
    resource_path: str = ""
    resource_display_name: str = ""
    pickup_labels: tuple[str, ...] = ()
    conditions: tuple[IntakeCondition, ...] = ()
    notes: str = ""
    enabled: bool = True
    legacy_trigger_id: uuid.UUID | None = None


@dataclass(frozen=True)
class IntakeRuleReadback:
    id: uuid.UUID | None
    team_id: uuid.UUID
    team_name: str
    work_type_id: uuid.UUID
    work_type_slug: str
    work_type_name: str
    agent_id: uuid.UUID | None
    agent_name: str | None
    signal_key: str
    provider_kind: str
    source_host: str
    connection_name: str
    binding_name: str
    resource_kind: str
    resource_native_id: str
    resource_display_name: str
    pickup_labels: tuple[str, ...]
    conditions: tuple[IntakeCondition, ...]
    notes: str
    enabled: bool
    match_summary: str
    legacy_trigger_id: uuid.UUID | None = None


@dataclass(frozen=True)
class IntakeRuleMatch:
    rule: IntakeRuleReadback
    status: Literal["match", "disabled", "denied", "policy_off", "no_agent"]
    reason: str
    team_id: uuid.UUID
    work_type_id: uuid.UUID
    agent_id: uuid.UUID | None


@dataclass(frozen=True)
class IntakeEvaluation:
    outcome: Literal["match", "no_match", "denied", "conflict"]
    message: str
    matches: tuple[IntakeRuleMatch, ...]
    routes: tuple[tuple[uuid.UUID, uuid.UUID, uuid.UUID], ...]

    @property
    def selected(self) -> IntakeRuleMatch | None:
        if self.outcome == "match" and self.routes:
            for match in self.matches:
                if match.status == "match":
                    return match
        return None


def _catalog_fields(catalog: SignalCatalog, signal_key: str) -> SignalDefinition:
    definition = next((item for item in catalog.definitions if item.key == signal_key), None)
    if definition is None:
        raise IntakeRuleError("unsupported_signal", f"Signal {signal_key!r} is not in the catalog.")
    return definition


def _provider_implemented(catalog: SignalCatalog, provider_kind: str, signal_key: str) -> bool:
    return any(
        pair.provider_kind == provider_kind and pair.signal_key == signal_key
        for pair in catalog.provider_pairs
    )


def _validate_value(field_type: str, operator: str, value: Any, field: str) -> None:
    allowed = _ALLOWED_OPERATORS.get(field_type)
    if allowed is None or operator not in allowed:
        raise IntakeRuleError(
            "unsupported_operator",
            f"Operator {operator!r} is not supported for field {field!r} of type {field_type}.",
        )
    if operator in {"exists", "not_exists"}:
        return
    if operator in {"in", "not_in"}:
        if not isinstance(value, (list, tuple)) or not value:
            raise IntakeRuleError(
                "invalid_condition_value",
                f"Operator {operator} on {field!r} needs a non-empty list.",
            )
        items = list(value)
    elif operator in {"contains_any", "contains_all"}:
        if not isinstance(value, (list, tuple)) or not value:
            raise IntakeRuleError(
                "invalid_condition_value",
                f"Operator {operator} on {field!r} needs a non-empty list.",
            )
        items = list(value)
    else:
        items = [value]
    for item in items:
        if field_type in {"string", "string|null"}:
            if not isinstance(item, str) or (item.strip() == "" and field_type == "string"):
                raise IntakeRuleError(
                    "invalid_condition_value", f"Field {field!r} needs a text value."
                )
        elif field_type == "integer":
            if isinstance(item, bool) or not isinstance(item, int):
                raise IntakeRuleError(
                    "invalid_condition_value", f"Field {field!r} needs a whole number value."
                )
        elif field_type == "array<string>":
            if not isinstance(item, str) or not item:
                raise IntakeRuleError(
                    "invalid_condition_value", f"Field {field!r} needs text list values."
                )


def validate_rule_spec(
    spec: IntakeRuleSpec,
    *,
    forges: ForgesConfig,
    catalog: SignalCatalog | None = None,
) -> IntakeRuleSpec:
    catalog = catalog or build_catalog()
    definition = _catalog_fields(catalog, spec.signal_key)
    if not _provider_implemented(catalog, spec.provider_kind, spec.signal_key):
        raise IntakeRuleError(
            "unsupported_provider_pair",
            f"{spec.provider_kind!r} has no implemented {spec.signal_key!r} signal.",
        )
    if not spec.resource_native_id.strip():
        raise IntakeRuleError("resource_required", "A rule needs a configured resource.")
    if spec.agent_id is None:
        raise IntakeRuleError("agent_required", "A rule needs an assigned co-worker.")
    if spec.signal_key == "tracker.issue_selected":
        if not spec.pickup_labels:
            raise IntakeRuleError(
                "pickup_labels_required",
                "A tracker rule needs at least one pickup label.",
            )
        cleaned = tuple(label.strip() for label in spec.pickup_labels)
        if any(not label for label in cleaned):
            raise IntakeRuleError("invalid_pickup_label", "Pickup labels must not be blank.")
        spec = replace(spec, pickup_labels=tuple(dict.fromkeys(cleaned)))
    elif spec.pickup_labels:
        raise IntakeRuleError(
            "invalid_pickup_label", "Pickup labels belong to tracker selection rules only."
        )
    fields = {field.name: field for field in definition.fields}
    conditions: list[IntakeCondition] = []
    for condition in spec.conditions:
        field = fields.get(condition.field)
        if field is None:
            raise IntakeRuleError(
                "unsupported_field",
                f"Field {condition.field!r} is not published by {spec.signal_key!r}.",
            )
        _validate_value(field.type, condition.operator, condition.value, field.name)
        conditions.append(condition)
    spec = replace(spec, conditions=tuple(conditions))
    spec = _validate_connection_and_resource(spec, catalog=catalog, forges=forges)
    return spec


def _validate_connection_and_resource(
    spec: IntakeRuleSpec, *, catalog: SignalCatalog, forges: ForgesConfig
) -> IntakeRuleSpec:
    if spec.signal_key == "ci.scheduled_test_failure":
        hosts = [
            host
            for host in forges.code_hosts
            if host.kind == spec.provider_kind
            and (not spec.source_host or host.host == spec.source_host)
            and any(
                repo.code_host == host.name and repo.project_id == spec.resource_native_id
                for binding in forges.bindings
                for repo in binding.repos
            )
            and (not spec.connection_name or host.name == spec.connection_name)
        ]
        if len(hosts) != 1:
            if not hosts:
                raise IntakeRuleError(
                    "connection_not_found",
                    "The rule must name an existing code-host connection for this signal.",
                )
            raise IntakeRuleError(
                "connection_not_found",
                "The rule's connection is ambiguous; choose one configured code host.",
            )
        host = hosts[0]
        spec = replace(spec, connection_name=host.name, source_host=host.host)
        binding = next(
            (
                binding
                for binding in forges.bindings
                if any(
                    repo.code_host == host.name and repo.project_id == spec.resource_native_id
                    for repo in binding.repos
                )
            ),
            None,
        )
        if binding is None:
            raise IntakeRuleError(
                "resource_out_of_scope",
                "The selected repository is not part of an existing forge binding.",
            )
        spec = replace(spec, binding_name=binding.name)
        repo = next(
            (
                repo
                for repo in binding.repos
                if repo.project_id == spec.resource_native_id
            ),
            binding.repos[0],
        )
        return replace(spec, resource_path=repo.path)
    trackers = [
        tracker
        for tracker in forges.trackers
        if tracker.kind == spec.provider_kind
        and (not spec.source_host or tracker.host == spec.source_host)
        and (not spec.connection_name or tracker.name == spec.connection_name)
        and any(
            binding.tracker == tracker.name
            and (not spec.binding_name or binding.name == spec.binding_name)
            and (
                binding.tracker_scope_id == spec.resource_native_id
                or any(repo.project_id == spec.resource_native_id for repo in binding.repos)
                or any(repo.path == spec.resource_native_id for repo in binding.repos)
            )
            for binding in forges.bindings
        )
    ]
    if len(trackers) != 1:
        if not trackers:
            raise IntakeRuleError(
                "connection_not_found",
                "The rule must name an existing tracker connection for this signal.",
            )
        raise IntakeRuleError(
            "connection_not_found",
            "The rule's connection is ambiguous; choose one configured tracker.",
        )
    tracker = trackers[0]
    spec = replace(spec, connection_name=tracker.name, source_host=tracker.host)
    binding = next(
        (
            binding
            for binding in forges.bindings
            if binding.tracker == tracker.name
            and (not spec.binding_name or binding.name == spec.binding_name)
            and (
                binding.tracker_scope_id == spec.resource_native_id
                or any(repo.project_id == spec.resource_native_id for repo in binding.repos)
                or any(repo.path == spec.resource_native_id for repo in binding.repos)
            )
        ),
        None,
    )
    if binding is None:
        raise IntakeRuleError(
            "resource_out_of_scope",
            "The selected tracker resource is not part of an existing forge binding.",
        )
    if not spec.binding_name:
        spec = replace(spec, binding_name=binding.name)
    repo = next(
        (
            repo
            for repo in binding.repos
            if repo.project_id == spec.resource_native_id
            or repo.path == spec.resource_native_id
        ),
        binding.repos[0],
    )
    return replace(spec, resource_path=repo.path)


def derive_match_summary(
    spec: IntakeRuleSpec | IntakeRuleReadback, *, work_type_name: str, team_name: str = ""
) -> str:
    def condition_text(condition: IntakeCondition) -> str:
        op = condition.operator
        value = condition.value
        if op in {"exists", "not_exists"}:
            return f"{condition.field} {op.replace('_', ' ')}"
        if isinstance(value, (list, tuple)):
            rendered = " or ".join(str(item) for item in value)
        else:
            rendered = str(value)
        word = {
            "eq": "=",
            "equals": "=",
            "ne": "!=",
            "not_equals": "!=",
            "in": "is one of",
            "not_in": "is not one of",
            "contains": "contains",
            "contains_any": "contains any of",
            "contains_all": "contains all of",
            "gt": ">",
            "gte": ">=",
            "lt": "<",
            "lte": "<=",
        }.get(op, op)
        return f"{condition.field} {word} {rendered}"

    if spec.signal_key == "tracker.issue_selected":
        labels = ", ".join(spec.pickup_labels)
        where = spec.resource_display_name or spec.resource_native_id
        text = (
            f"Start {work_type_name} when an authorized person applies any of {labels} "
            f"to an issue in {where}."
        )
        if spec.conditions:
            text += (
                " Also require "
                + " and ".join(condition_text(condition) for condition in spec.conditions)
                + "."
            )
        return text
    where = spec.resource_display_name or spec.resource_native_id
    conditions = " and ".join(condition_text(condition) for condition in spec.conditions)
    detail = f" when {conditions}" if conditions else ""
    return f"Start {work_type_name}{detail} for scheduled CI failures in {where}."


def _path_value(envelope: dict[str, Any], field: str) -> Any:
    value: Any = envelope
    for part in field.split("."):
        if not isinstance(value, dict):
            return None
        value = value.get(part)
    return value


def _matches_operator(actual: Any, operator: str, expected: Any) -> bool:
    if operator == "exists":
        return actual is not None
    if operator == "not_exists":
        return actual is None
    if operator in {"eq", "equals"}:
        return bool(actual == expected)
    if operator in {"ne", "not_equals"}:
        return bool(actual != expected)
    if operator == "in":
        return bool(actual in (expected or ()))
    if operator == "not_in":
        return bool(actual not in (expected or ()))
    if operator == "contains":
        if isinstance(actual, (list, tuple, set)):
            return bool(expected in actual)
        return isinstance(actual, str) and str(expected) in actual
    if operator == "contains_any":
        values = actual if isinstance(actual, (list, tuple, set)) else [actual]
        return any(item in values for item in (expected or ()))
    if operator == "contains_all":
        values = actual if isinstance(actual, (list, tuple, set)) else [actual]
        return all(item in values for item in (expected or ()))
    if operator in {"gt", "gte", "lt", "lte"}:
        if actual is None or expected is None:
            return False
        try:
            if operator == "gt":
                return bool(actual > expected)
            if operator == "gte":
                return bool(actual >= expected)
            if operator == "lt":
                return bool(actual < expected)
            return bool(actual <= expected)
        except TypeError:
            return False
    return False

def _condition_matches(
    envelope: dict[str, Any], effective_labels: tuple[str, ...], condition: IntakeCondition
) -> bool:
    if condition.field == "label":
        values: list[Any] = list(effective_labels)
        if not values and isinstance(envelope.get("label"), str):
            values = [envelope["label"]]
        if condition.operator in _NEGATIVE_OPS:
            return all(
                _matches_operator(value, condition.operator, condition.value) for value in values
            )
        return any(
            _matches_operator(value, condition.operator, condition.value) for value in values
        )
    return _matches_operator(
        _path_value(envelope, condition.field), condition.operator, condition.value
    )


def _resource_matches(
    rule: IntakeRuleReadback,
    envelope: dict[str, Any],
    provenance: dict[str, Any],
    *,
    allow_missing_provenance: bool = False,
) -> bool:
    source_kind = str(envelope.get("source_system_kind") or "")
    source_host = str(envelope.get("source_host") or "")
    resource_id = str(envelope.get("resource_native_id") or "")
    if not provenance and not allow_missing_provenance:
        return False
    if rule.legacy_trigger_id is not None and rule.provider_kind in {"", "legacy"}:
        return True
    if rule.provider_kind != source_kind:
        return False
    if rule.source_host and rule.source_host != source_host:
        return False
    if rule.resource_native_id != resource_id:
        return False
    if rule.binding_name:
        provenance_binding = provenance.get("binding")
        if (
            isinstance(provenance_binding, str)
            and provenance_binding
            and provenance_binding != rule.binding_name
        ):
            return False
    if rule.connection_name:
        names = [
            provenance.get(key)
            for key in ("connection_name", "tracker_name", "code_host_name")
            if isinstance(provenance.get(key), str) and provenance.get(key)
        ]
        if names and rule.connection_name not in names:
            return False
    return True


def _rule_matches(
    rule: IntakeRuleReadback,
    envelope: dict[str, Any],
    effective_labels: tuple[str, ...],
    *,
    allow_missing_provenance: bool = False,
) -> bool:
    if rule.legacy_trigger_id is not None:
        # Migrated compatibility rows document the old route; the legacy
        # trigger itself remains authoritative for admission.
        return False
    provenance = envelope.get("connection_provenance")
    provenance = provenance if isinstance(provenance, dict) else {}
    if not _resource_matches(
        rule,
        envelope,
        provenance,
        allow_missing_provenance=allow_missing_provenance,
    ):
        return False
    if rule.signal_key == "tracker.issue_selected":
        fired = envelope.get("label")
        if not rule.pickup_labels:
            return False
        if not isinstance(fired, str) or fired not in rule.pickup_labels:
            return False
    if not all(
        _condition_matches(envelope, effective_labels, condition) for condition in rule.conditions
    ):
        return False
    return True


def _readback_from_row(
    row: CoworkerIntakeRule,
    *,
    team_name: str,
    work_type_slug: str,
    work_type_name: str,
    agent_name: str | None,
) -> IntakeRuleReadback:
    try:
        conditions = tuple(IntakeCondition.from_dict(item) for item in (row.conditions or []))
    except IntakeRuleError:
        conditions = ()
    labels = tuple(str(label) for label in (row.pickup_labels or []))
    spec = IntakeRuleSpec(
        work_type_id=row.work_type_id,
        agent_id=row.agent_id,
        signal_key=row.signal_key,
        provider_kind=row.provider_kind,
        source_host=row.source_host,
        connection_name=row.connection_name,
        binding_name=row.binding_name,
        resource_kind=row.resource_kind,
        resource_native_id=row.resource_native_id,
        resource_display_name=row.resource_display_name,
        pickup_labels=labels,
        conditions=conditions,
        notes=row.notes,
        enabled=bool(row.enabled),
        legacy_trigger_id=row.legacy_trigger_id,
    )
    return IntakeRuleReadback(
        id=row.id,
        team_id=row.team_id,
        team_name=team_name,
        work_type_id=row.work_type_id,
        work_type_slug=work_type_slug,
        work_type_name=work_type_name,
        agent_id=row.agent_id,
        agent_name=agent_name,
        signal_key=row.signal_key,
        provider_kind=row.provider_kind,
        source_host=row.source_host,
        connection_name=row.connection_name,
        binding_name=row.binding_name,
        resource_kind=row.resource_kind,
        resource_native_id=row.resource_native_id,
        resource_display_name=row.resource_display_name,
        pickup_labels=labels,
        conditions=conditions,
        notes=row.notes,
        enabled=bool(row.enabled),
        match_summary=derive_match_summary(
            spec, work_type_name=work_type_name, team_name=team_name
        ),
        legacy_trigger_id=row.legacy_trigger_id,
    )


async def rules_for_team_in(
    session: AsyncSession, team_ids: list[uuid.UUID]
) -> dict[uuid.UUID, tuple[IntakeRuleReadback, ...]]:
    if not team_ids:
        return {}
    rows = (
        await session.execute(
            select(
                CoworkerIntakeRule,
                CoworkerTeam.name,
                CoworkerWorkType.slug,
                CoworkerWorkType.name,
                Agent.name,
            )
            .join(CoworkerTeam, CoworkerTeam.id == CoworkerIntakeRule.team_id)
            .join(CoworkerWorkType, CoworkerWorkType.id == CoworkerIntakeRule.work_type_id)
            .outerjoin(Agent, Agent.id == CoworkerIntakeRule.agent_id)
            .where(CoworkerIntakeRule.team_id.in_(team_ids))
            .order_by(
                CoworkerIntakeRule.team_id,
                CoworkerWorkType.slug,
                CoworkerIntakeRule.created_at,
                CoworkerIntakeRule.id,
            )
            .execution_options(populate_existing=True)
        )
    ).all()
    grouped: dict[uuid.UUID, list[IntakeRuleReadback]] = {}
    for rule_row, team_name, slug, wt_name, agent_name in rows:
        grouped.setdefault(rule_row.team_id, []).append(
            _readback_from_row(
                rule_row,
                team_name=team_name,
                work_type_slug=slug,
                work_type_name=wt_name,
                agent_name=agent_name,
            )
        )
    return {team_id: tuple(items) for team_id, items in grouped.items()}


async def evaluate_rules_in(
    session: AsyncSession,
    envelope: dict[str, Any],
    *,
    labels: tuple[str, ...] = (),
    existing: WorkItem | None = None,
    tenant_id: uuid.UUID | None = None,
    team_id: uuid.UUID | None = None,
    include_disabled: bool = False,
    extra_rules: tuple[IntakeRuleReadback, ...] = (),
    allow_missing_provenance: bool = False,
) -> IntakeEvaluation:
    signal_key = str(envelope.get("signal_key") or "")
    provider_kind = str(envelope.get("source_system_kind") or "")
    resource_native_id = str(envelope.get("resource_native_id") or "")
    stmt = (
        select(
            CoworkerIntakeRule,
            CoworkerTeam.name,
            CoworkerWorkType.slug,
            CoworkerWorkType.name,
            Agent.name,
            CoworkerWorkType.admission_mode,
            CoworkerWorkType.autonomy_override,
            CoworkerTeam.default_autonomy_level,
        )
        .join(CoworkerTeam, CoworkerTeam.id == CoworkerIntakeRule.team_id)
        .join(CoworkerWorkType, CoworkerWorkType.id == CoworkerIntakeRule.work_type_id)
        .outerjoin(Agent, Agent.id == CoworkerIntakeRule.agent_id)
        .where(
            CoworkerIntakeRule.signal_key == signal_key,
            CoworkerIntakeRule.resource_native_id == resource_native_id,
        )
    )
    if tenant_id is not None:
        stmt = stmt.where(CoworkerIntakeRule.tenant_id == tenant_id)
    if team_id is not None:
        stmt = stmt.where(CoworkerIntakeRule.team_id == team_id)
    rows = (await session.execute(stmt.execution_options(populate_existing=True))).all()
    extra_ids = {rule.id for rule in extra_rules if rule.id is not None}
    rules_with_meta: list[tuple[IntakeRuleReadback, str, int | None, int]] = []
    for (
        rule_row,
        team_name,
        wt_slug,
        wt_name,
        agent_name,
        admission_mode,
        autonomy_override,
        default_level,
    ) in rows:
        if rule_row.id in extra_ids:
            continue
        if (
            rule_row.provider_kind not in {provider_kind, "legacy", ""}
            and rule_row.legacy_trigger_id is None
        ):
            continue
        readback = _readback_from_row(
            rule_row,
            team_name=team_name,
            work_type_slug=wt_slug,
            work_type_name=wt_name,
            agent_name=agent_name,
        )
        rules_with_meta.append((readback, admission_mode, autonomy_override, default_level))
    for extra in extra_rules:
        # Draft preview uses the work type's real admission mode and autonomy.
        extra_row = (
            await session.execute(
                select(
                    CoworkerWorkType.admission_mode,
                    CoworkerWorkType.autonomy_override,
                    CoworkerTeam.default_autonomy_level,
                )
                .join(CoworkerTeam, CoworkerTeam.id == CoworkerWorkType.team_id)
                .where(
                    CoworkerWorkType.id == extra.work_type_id,
                    CoworkerWorkType.team_id == extra.team_id,
                )
            )
        ).one_or_none()
        if extra_row is None:
            continue
        rules_with_meta.append(
            (
                extra,
                extra_row.admission_mode,
                extra_row.autonomy_override,
                extra_row.default_autonomy_level,
            )
        )

    effective_labels = tuple(
        dict.fromkeys(
            [label for label in labels if label]
            + (
                [str(envelope["label"])]
                if isinstance(envelope.get("label"), str) and envelope.get("label")
                else []
            )
        )
    )
    matched: list[IntakeRuleMatch] = []
    for rule, admission_mode, autonomy_override, default_level in rules_with_meta:
        if not rule.enabled:
            if include_disabled:
                matched.append(
                    IntakeRuleMatch(
                        rule, "disabled", "disabled", rule.team_id, rule.work_type_id, rule.agent_id
                    )
                )
            continue
        if not _rule_matches(
            rule,
            envelope,
            effective_labels,
            allow_missing_provenance=allow_missing_provenance,
        ):
            continue
        if rule.agent_id is None:
            matched.append(
                IntakeRuleMatch(
                    rule, "no_agent", "no assigned co-worker", rule.team_id, rule.work_type_id, None
                )
            )
            continue
        if admission_mode == "deny":
            matched.append(
                IntakeRuleMatch(
                    rule,
                    "denied",
                    "work type admission is denied",
                    rule.team_id,
                    rule.work_type_id,
                    rule.agent_id,
                )
            )
            continue
        effective = default_level if autonomy_override is None else autonomy_override
        if int(effective) == 0:
            matched.append(
                IntakeRuleMatch(
                    rule,
                    "policy_off",
                    "work type autonomy is Off",
                    rule.team_id,
                    rule.work_type_id,
                    rule.agent_id,
                )
            )
            continue
        matched.append(
            IntakeRuleMatch(
                rule, "match", "matched", rule.team_id, rule.work_type_id, rule.agent_id
            )
        )

    eligible = [match for match in matched if match.status == "match"]
    routes = tuple(
        dict.fromkeys(
            (match.team_id, match.work_type_id, match.agent_id)
            for match in eligible
            if match.agent_id is not None
        )
    )
    if existing is not None:
        if existing.team_id is not None and existing.work_type_id is not None:
            existing_route = (existing.team_id, existing.work_type_id, existing.agent_id)
            conflicting = [route for route in routes if route != existing_route]
            if conflicting:
                return IntakeEvaluation(
                    outcome="conflict",
                    message=(
                        "This issue already belongs to another work type or co-worker. "
                        "Resolve the matching rules or labels before trying again."
                    ),
                    matches=tuple(matched),
                    routes=routes,
                )
        elif routes and any(route[2] != existing.agent_id for route in routes):
            return IntakeEvaluation(
                outcome="conflict",
                message=(
                    "This issue already belongs to another co-worker. "
                    "Resolve the matching rules or labels before trying again."
                ),
                matches=tuple(matched),
                routes=routes,
            )
    if len(routes) > 1:
        names = ", ".join(
            sorted(
                {
                    f"{m.rule.work_type_name} → {m.rule.agent_name or m.rule.agent_id}"
                    for m in eligible
                }
            )
        )
        return IntakeEvaluation(
            outcome="conflict",
            message=(
                f"This issue matches conflicting intake routes: {names}. "
                "Choose one route or adjust the rules."
            ),
            matches=tuple(matched),
            routes=routes,
        )
    if len(routes) == 1:
        return IntakeEvaluation(
            outcome="match",
            message="The selected route matches.",
            matches=tuple(matched),
            routes=routes,
        )
    if matched:
        return IntakeEvaluation(
            outcome="denied",
            message=matched[0].reason if matched[0].status != "match" else "No route is eligible.",
            matches=tuple(matched),
            routes=(),
        )
    return IntakeEvaluation(
        outcome="no_match",
        message="No enabled intake rule matches this sample.",
        matches=(),
        routes=(),
    )


async def rules_supersede_legacy_trigger_in(
    session: AsyncSession,
    *,
    work_type_id: uuid.UUID,
    signal_key: str,
) -> bool:
    return (
        await session.scalar(
            select(CoworkerIntakeRule.id)
            .where(
                CoworkerIntakeRule.work_type_id == work_type_id,
                CoworkerIntakeRule.signal_key == signal_key,
            )
            .limit(1)
        )
        is not None
    )


__all__ = [
    "IntakeCondition",
    "IntakeEvaluation",
    "IntakeRuleError",
    "IntakeRuleMatch",
    "IntakeRuleReadback",
    "IntakeRuleSpec",
    "SIGNAL_OPERATORS",
    "derive_match_summary",
    "evaluate_rules_in",
    "rules_for_team_in",
    "rules_supersede_legacy_trigger_in",
    "validate_rule_spec",
]
