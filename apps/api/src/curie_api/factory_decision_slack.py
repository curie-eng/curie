"""A factory work-item decision answered in its run's mapped Slack thread (ADR 0299).

The Slack app receives only ``app_mention`` in channels, so the answer is a
threaded mention of the app in the WorkItem's mapped root, in the one reply
grammar `factory_decisions.parse_reply` owns:
``allow once D-xxxxxxxxvN level L|unknown`` or ``always allow D-xxxxxxxxvN level L``.

`decide` runs inside the steer route before steering. A mention that does not
parse is not a decision and steering runs as before. One that parses is
answered here and never steers:

1. The reference resolves on the WorkItem the thread is mapped to: an unmapped
   thread is ``not_mapped``, a reference of another WorkItem's decision (or
   none) is ``decision_not_found``.
2. The sender resolves to an active principal in the receiving workspace
   (``sender_unverified`` otherwise), a receipt that names its team names the
   receiving identity's installation (``receipt_mismatch``), and the principal has
   exactly one active link on the governed repository's code host
   (``code_host_identity_missing`` / ``code_host_identity_ambiguous``).
3. With no transaction open, the code host names the account's current login
   and `factory_decisions.decision_authority` decides. A provider error is
   ``decision_unavailable`` and the decision stays outstanding; an ineligible
   actor is ``decision_not_eligible``.
4. `factory_decisions.apply_decision` under a ``revalidate`` fence: the
   identity reader lock, the principal still active in its active tenant,
   the sender still resolving to it, the same sole link, and the thread still
   mapped to the WorkItem. A change refuses with nothing written.

Steering permission, channel membership and personal-mode ownership are not
consulted: decision authority is the binding's start authority alone. The
receipt source is the Slack delivery id, so a redelivery answers the recorded
outcome.
"""

from __future__ import annotations

import uuid
from typing import Literal

import httpx
from curie_internal.slack_mention_receipt import SlackMentionReceipt
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import factory_decisions as fd
from . import identity_fence
from .config import Settings
from .crud.console import principal_is_active
from .factory_autonomy import (
    AllowedOnce,
    AlwaysAllowed,
    Decision,
    DecisionReceipt,
    DecisionRefused,
    DecisionStale,
    DecisionSuperseded,
)
from .factory_slack import (
    SlackSource,
    code_host_links,
    linked_code_host,
    receiving_team,
    resolve_slack_principal,
    thread_mapping,
)
from .forges.errors import ForgeError
from .forges.registry import forges_registry
from .forges.types import Actor
from .github_app import GitHubAppError
from .identity.slack import SlackEvidence
from .models import DEFAULT_TENANT_ID, Principal
from .schemas.workitems import FactorySlackSteerOut, FactorySlackSteerOutcome

__all__ = ["decide", "governed_items"]


def governed_items(settings: Settings) -> fd.GovernedWorkItems:
    """The governed item port this surface reads (the composition seam)."""

    return fd.governed_work_items(settings)


def _answer(
    outcome: FactorySlackSteerOutcome,
    reference: str,
    *,
    reason: str | None = None,
    current: str | None = None,
) -> FactorySlackSteerOut:
    return FactorySlackSteerOut(
        outcome=outcome,
        reason=reason,
        decision_reference=reference,
        current_decision_reference=current,
    )


def _result(
    outcome: fd.ApplyOutcome, reference: str, decision_id: uuid.UUID
) -> FactorySlackSteerOut:
    result = outcome.result
    if isinstance(result, AllowedOnce | AlwaysAllowed):
        return _answer("decision_applied", reference, reason=result.decision.choice)
    if isinstance(result, DecisionSuperseded):
        return _answer("decision_already_decided", reference, reason=result.by.decision.choice)
    if isinstance(result, DecisionStale):
        current = fd.reference_for(decision_id, result.question_version)
        return _answer("decision_stale", reference, current=current)
    if isinstance(result, DecisionRefused):
        if result.reason == "authority_unavailable":
            return _answer("decision_unavailable", reference, reason=result.reason)
        return _answer("decision_not_eligible", reference, reason=result.reason)
    # DecisionClosed: the WorkItem was cancelled or the item is no longer governed.
    return _answer("decision_not_eligible", reference, reason=result.reason)


async def decide(
    session: AsyncSession,
    receipt: SlackMentionReceipt,
    source: SlackSource,
    *,
    settings: Settings,
    client: httpx.AsyncClient,
) -> FactorySlackSteerOut | None:
    """The answer to a decision reply, or None when ``receipt``'s body is not one."""

    parsed = fd.parse_reply(receipt.body)
    if parsed is None:
        return None
    reference = parsed.reference
    evidence = SlackEvidence.model_validate_json(source.evidence_json)
    governed = governed_items(settings)
    registry = forges_registry(settings)
    async with AsyncSession(bind=session.bind) as reader:
        mapping = await thread_mapping(reader, source)
        if mapping is None:
            return _answer("not_mapped", reference)
        work_item_id = mapping[0]
        decision_id = await fd.resolve_reference(reader, work_item_id, reference)
        if decision_id is None:
            return _answer("decision_not_found", reference)
        item = await governed.lookup(reader, work_item_id)
        if item is None:
            return _answer("decision_not_eligible", reference, reason="not_governed")
        resolution = await resolve_slack_principal(reader, source, evidence)
        if resolution.status != "resolved" or resolution.principal_id is None:
            return _answer("sender_unverified", reference)
        principal_id = resolution.principal_id
        # The receiving team, as steering requires it: a receipt that names
        # the team it arrived on must be this identity's installation.
        if (
            source.team_id is not None
            and await receiving_team(reader, resolution) != source.team_id
        ):
            return _answer("receipt_mismatch", reference)
        linked = await linked_code_host(
            reader, registry, client, principal_id, item.repository, item.installation_id
        )
        if isinstance(linked, FactorySlackSteerOut):
            return _answer(linked.outcome, reference)
        code_host, link = linked
    # No transaction is open across the provider reads.
    try:
        login = await code_host.account_login(item.repository, link.account_id)
        if login is None:
            return _answer("code_host_identity_missing", reference)
        actor = Actor(id=link.account_id, login=login)
        eligible = await fd.decision_authority(registry, client, item, actor)
    except (fd.AuthorityUnavailable, ForgeError, GitHubAppError, httpx.HTTPError):
        return _answer("decision_unavailable", reference, reason="authority_unavailable")
    if not eligible:
        return _answer("decision_not_eligible", reference, reason="actor_not_eligible")

    async def revalidate(fenced: AsyncSession) -> DecisionRefused | None:
        # The fence first, as every identity reader takes it before its row
        # locks; until commit no link can be revoked or changed.
        await identity_fence.lock_identity_reader(fenced)
        principal = await fenced.get(Principal, principal_id, populate_existing=True)
        if (
            principal is None
            or principal.tenant_id != DEFAULT_TENANT_ID
            or not await principal_is_active(fenced, principal)
            or await resolve_slack_principal(fenced, source, evidence) != resolution
            or await code_host_links(fenced, principal_id, item.repository) != [link]
            or await thread_mapping(fenced, source) != mapping
        ):
            return fd.refused("actor_not_eligible")
        return None

    choice: Literal["once", "always"] = parsed.choice
    decision = Decision(
        work_item_id=work_item_id,
        question_id=decision_id,
        question_version=parsed.version,
        choice=choice,
        displayed_level=parsed.level,
        actor=actor,
        receipt=DecisionReceipt(surface="slack", source_id=source.delivery_id),
    )
    sessions = async_sessionmaker(bind=session.bind, expire_on_commit=False)
    try:
        applied = await fd.apply_decision(
            sessions, decision, governed=governed, revalidate=revalidate
        )
    except fd.DecisionNotFound:
        return _answer("decision_not_found", reference)
    except fd.ContinuationUnavailable:
        return _answer("decision_unavailable", reference, reason="continuation_unavailable")
    return _result(applied, reference, decision_id)
