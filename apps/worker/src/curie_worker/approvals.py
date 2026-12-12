"""The worker's approval-record client (#244, ADR-0010).

When a run ends ``awaiting-approval`` the kernel persists a durable ``Approval``
record before suspending the session, so the pending human decision survives
every component restarting. The record lives server-side with the API (the
authorizer of #246 is enforced there, where it cannot be spoofed from inside a
sandbox); this module is the thin write client, mirroring the eval lane's
``EvalReporter`` (same base URL + shared API key).

Creation is idempotent: ``dedupe_key`` carries the triggering event id, so a
reclaimed/redelivered turn that re-requests the same approval adopts the
existing record (the API answers 200 instead of 201) rather than forking a
second pending record for one human decision.
"""

from __future__ import annotations

import base64
import json
import logging
import math
import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

import httpx
from aci_protocol import READER_CONTEXT, ApprovalRequest, PublicationContext, QueuedTurn
from channel_protocol import MessageField, OutboundMessage
from curie_channel_gateway.slack.approval_actions import parse_decision_time
from curie_internal.factory_scope import ChangedPath
from curie_internal.identity_approval import (
    ApprovalCardRegistrationRequestV1,
    ApprovalCardRegistrationResponseV1,
    ApprovalCreationIdentityV1,
    ApprovalCreationRequestV1,
    ApprovalCreationResponseV2,
    ApprovalDmDeliveryV1,
    creation_receipt,
)
from curie_telemetry import inject_trace_context

from .api_retry import DEFAULT_BUDGET_S, post_with_retry
from .identity_authority import TurnAuthorityUnavailable, exchange_identity_json
from .ui_evidence import UiEvidenceCapture, upload_capture
from .workspace import WorkspaceSelectionRefused

# Re-exported so this module stays the kernel-facing seam for the approval
# payload: ``ApprovalRequest`` is now the shared wire model (#492), not a
# lane-local mirror of the API's schema.
logger = logging.getLogger(__name__)


class ApprovalContinuityRefused(RuntimeError):
    """@spec HTTP-APPROVAL-CONTINUITY-3.

    ``code`` is the API's exact refusal detail when the refusal carried one, so
    a caller can tell a refused ticket from a refused person (ADR 0288
    decision 3). The message stays fixed and names no code.
    """

    def __init__(self, code: str | None = None) -> None:
        """@spec HTTP-APPROVAL-CONTINUITY-3."""
        super().__init__("identity_approval_refused")
        self.code = code


TICKET_RETRY_CODES = frozenset(
    {
        "approval_ticket_arguments_mismatch",
        "approval_ticket_invalid_ticket",
        "approval_ticket_preparation_expired",
        "approval_ticket_replayed",
    }
)
"""Creation refusals about the prepared ticket itself, not about any person.

ADR 0288 decision 3. Each one means the ticket the model sent was damaged,
stale, already used, or prepared for other details, and a fresh request makes a
fresh ticket. ``approval_ticket_arguments_unstable`` is deliberately absent: the
stored arguments changed form in the database, and asking again for the same
details would fail the same way. None of them says anything about who asked or who may approve, so
telling the requester does not disclose an identity refusal. Every other coded
refusal stays silent, as HTTP-APPROVAL-CONTINUITY-3 and invocation criterion 18
require.
"""

TICKET_RETRY_REPLY = (
    "The approval request for this action could not be created. "
    "Please ask again, and a new request will be prepared."
)

_PUBLICATION_REFUSAL_CODES = {
    "publication.github_unavailable",
    "publication.lineage_stale",
    "publication.lineage_terminal",
}
_TERMINAL_WORKSPACE_CONFLICT_DETAILS = {
    "conversation has no selected repository workspace",
    "publication repository differs from the thread workspace",
    "thread workspace repository is no longer allowed",
}
# Frozen with the API in tests/vectors/approval-reraise-refusal.json (#2885).
_REJECTED_IN_THREAD_CODE = "approval.rejected_in_thread"
_REVIEW_EVENT_ID_RE = re.compile(
    r"github-feedback-"
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
)
# The API owns a two-second overall reserve deadline. Leave it a small response
# margin while still bounding this worker-side HTTP hop independently of the
# much longer model/session client timeout.
_REVIEW_RESERVE_HTTP_TIMEOUT_S = 3.0
_PUBLICATION_CONTEXT_HTTP_TIMEOUT_S = 10.0


def _publication_refusal(response: httpx.Response) -> str | None:
    """Return a safe API-classified refusal instead of making it retryable."""

    if response.status_code not in (409, 502, 503):
        return None
    try:
        detail = response.json()["detail"]
    except (KeyError, TypeError, ValueError):
        return None
    if isinstance(detail, dict):
        code = detail.get("code")
        message = detail.get("message")
        if (
            isinstance(code, str)
            and code in _PUBLICATION_REFUSAL_CODES
            and isinstance(message, str)
            and message.strip()
        ):
            return message
        return None
    if isinstance(detail, str) and detail in _TERMINAL_WORKSPACE_CONFLICT_DETAILS:
        return detail
    return None


def _rejected_reraise_refusal(response: httpx.Response) -> str | None:
    """The thread message of an API re-raise refusal (#2885), or None.

    Only a 409 carrying the frozen code and a non-empty message counts, so an
    unrelated conflict is never reflected into a conversation.
    """

    if response.status_code != 409:
        return None
    try:
        detail = response.json()["detail"]
    except (KeyError, TypeError, ValueError):
        return None
    if not isinstance(detail, dict) or detail.get("code") != _REJECTED_IN_THREAD_CODE:
        return None
    message = detail.get("message")
    if isinstance(message, str) and message.strip():
        return message
    return None


__all__ = [
    "ApprovalBackendError",
    "ApprovalCardRegistrar",
    "ApprovalClient",
    "ApprovalCreator",
    "ApprovalReader",
    "ApprovalRefused",
    "ApprovalRequest",
    "CreatedApproval",
    "SettledApproval",
    "CreatedPublication",
    "PublicationCreateRequest",
    "PublicationCreator",
    "PublicationLineage",
    "PullRequestNotAdopted",
    "ReviewAuthorityUnavailable",
    "VerifiedReviewFeedback",
]


@dataclass(frozen=True)
class CreatedApproval:
    """Record identity plus display metadata; never an authorization principal.

    The stored fields come only from a V2 creation receipt (a dynamic
    approval, ADR 0271 decisions 4 and 8): the persisted grant, ticket
    included, and the selected people. The pause renders them instead of the
    run's own summary. Every other creation leaves them None and empty.
    ``delivery`` is the server-verified approver DM recipient (ADR 0272), set
    only from a V2 receipt whose route resolves to one selected approver's DM.
    ``duplicate`` is the API's own "this creation adopted an existing row"
    answer; a duplicate never posts a second DM card.
    """

    id: str
    status: str
    requested_by: str | None = None
    requester_known: bool = False
    granted_tool: str | None = None
    granted_arguments: dict[str, Any] | None = None
    selected_approvers: tuple[dict[str, str], ...] = ()
    delivery: ApprovalDmDeliveryV1 | None = None
    duplicate: bool = False


@dataclass(frozen=True)
class PublicationCreateRequest:
    """API-local atomic Approval+Publication write request."""

    deployment_id: uuid.UUID
    conversation_id: str
    repo_full_name: str
    author: str
    summary: str
    reply_kind: str
    reply_channel: str
    reply_placeholder: str | None
    reply_endpoint: str | None
    reply_adapter: str | None
    dedupe_key: str
    base_sha: str
    patch: bytes
    changed_paths: tuple[str, ...]
    expires_in_seconds: int
    title: str
    body: str
    reply_conversation_id: str | None = None
    reply_identity: str | None = None
    max_patch_bytes: int = 900_000
    review_origin_key: str | None = None
    route: str | None = None
    # The route's fixed Slack card channel (ADR 0177 decisions 1 and 2,
    # #5542). None keeps the card on the reply route.
    card_channel: str | None = None
    work_item_request_id: uuid.UUID | None = None
    work_item_runtime_epoch: int | None = None
    observed_title: str | None = None
    observed_body_sha256: str | None = None
    observed_lineage_id: uuid.UUID | None = None
    observed_lineage_version: int | None = None
    validated_changes: tuple[ChangedPath, ...] | None = None

    def to_json(self) -> dict[str, Any]:
        if len(self.patch) > self.max_patch_bytes:
            raise ApprovalBackendError(
                f"publication patch exceeds {self.max_patch_bytes} raw bytes"
            )
        payload: dict[str, Any] = {
            "deployment_id": str(self.deployment_id),
            "conversation_id": self.conversation_id,
            "repo_full_name": self.repo_full_name,
            "author": self.author,
            "summary": self.summary,
            "reply_kind": self.reply_kind,
            "reply_channel": self.reply_channel,
            "reply_placeholder": self.reply_placeholder,
            "reply_endpoint": self.reply_endpoint,
            "reply_adapter": self.reply_adapter,
            "dedupe_key": self.dedupe_key,
            "base_sha": self.base_sha,
            "patch_b64": base64.b64encode(self.patch).decode("ascii"),
            "changed_paths": list(self.changed_paths),
            "expires_in_seconds": self.expires_in_seconds,
            "title": self.title,
            "body": self.body,
        }
        if self.reply_conversation_id is not None:
            payload["reply_conversation_id"] = self.reply_conversation_id
        if self.reply_identity is not None:
            payload["reply_identity"] = self.reply_identity
        if self.review_origin_key is not None:
            payload["review_origin_key"] = self.review_origin_key
        if self.route is not None:
            payload["route"] = self.route
        if self.card_channel is not None:
            payload["card_channel"] = self.card_channel
        if self.work_item_request_id is not None:
            payload["work_item_request_id"] = str(self.work_item_request_id)
        if self.work_item_runtime_epoch is not None:
            payload["work_item_runtime_epoch"] = self.work_item_runtime_epoch
        if self.observed_title is not None:
            payload["observed_title"] = self.observed_title
        if self.observed_body_sha256 is not None:
            payload["observed_body_sha256"] = self.observed_body_sha256
        if self.observed_lineage_id is not None:
            payload["observed_lineage_id"] = str(self.observed_lineage_id)
        if self.observed_lineage_version is not None:
            payload["observed_lineage_version"] = self.observed_lineage_version
        if self.validated_changes is not None:
            payload["validated_changes"] = [
                {"path": change.path, "status": change.status}
                for change in self.validated_changes
            ]
        return payload


@dataclass(frozen=True)
class CreatedPublication:
    id: str
    approval_id: str
    status: str


@dataclass(frozen=True)
class PublicationLineage:
    id: uuid.UUID
    deployment_id: uuid.UUID
    conversation_id: str
    repo_full_name: str
    base_sha: str
    branch: str
    pr_number: int | None
    pr_url: str | None
    head_sha: str | None
    state: str
    version: int
    latest_revision: int
    has_pending_revision: bool
    has_pending_outcome: bool
    visible_outcome_revision: int


class ApprovalBackendError(Exception):
    """The approval record could not be created; the kernel escalates rather
    than suspending a session no resolution could ever wake.

    ``refusal`` is ``"<code>: <message>"`` when the API refused the request
    with a coded detail (#3617), or the plain message when the detail is a
    non-empty string, redacted and clipped, so the factory run can name the
    cause; ``None`` for any other failure.
    """

    refusal: str | None = None

    def __init__(self, message: str, *, refusal: str | None = None) -> None:
        super().__init__(message)
        self.refusal = refusal


class PullRequestNotAdopted(Exception):
    """An existing conversation PR cannot be continued; retrying cannot fix it."""


def _coded_refusal(response: httpx.Response) -> str | None:
    """``"<code>: <message>"`` from an API ``{"detail": {code, message}}`` body."""

    try:
        detail = response.json()["detail"]
    except (KeyError, TypeError, ValueError):
        return None
    if isinstance(detail, str):
        return detail if detail.strip() else None
    if not isinstance(detail, dict):
        return None
    code, message = detail.get("code"), detail.get("message")
    if not isinstance(code, str) or not code or not isinstance(message, str):
        return None
    # Unclipped: the kernel redacts the whole text before it clips, so a
    # secret's closing delimiter is never cut off ahead of redaction.
    return f"{code}: {message}"


class ApprovalRefused(Exception):
    """The API refused to raise this approval (#2885): a person rejected the
    same approval in this thread and nobody has asked for it since.

    Terminal, not a backend failure: the kernel posts ``public_detail`` (the
    API-authored message naming the rejected approval, who rejected it and
    when) to the thread and ends the turn, instead of escalating or pausing.
    """

    def __init__(self, detail: str) -> None:
        self.public_detail = detail
        super().__init__(detail)


class ReviewAuthorityUnavailable(Exception):
    """Fresh review authority was unavailable before a model turn started.

    The consumer leaves this delivery pending for its existing bounded
    reclaim/dead-letter path instead of spending the model retry budget on a
    turn the runner never accepted.
    """


@dataclass(frozen=True)
class SettledApproval:
    """A resolved record's outcome, for stamping its card (#1084).

    Read from the record rather than parsed out of the platform-authored resume
    turn. That turn does carry all three facts in prose, and the kernel already
    keys off its ``[approval expired]`` marker, but a marker is a stable literal
    while "was approved by X. Note: Y." is a sentence -- reconstructing a
    decision by regex over it would make the card's correctness depend on the
    wording of a string built for a language model to read.
    """

    status: str
    resolved_by: str | None
    resolution_note: str | None
    # When the decision was recorded, aware UTC; None when the record omits it.
    resolved_at: datetime | None = None
    expires_at: datetime | None = None
    id: str | None = None
    dedupe_key: str | None = None
    agent_id: str | None = None
    conversation_id: str | None = None
    reply_channel: str | None = None


class ApprovalMissing(Exception):
    """The API definitively reports that this approval no longer exists."""


# The settle message's decision time (ADR-0179). ``SettledOutcome`` is decoded
# strictly by out-of-process adapters, so the instant rides the message's
# existing ``fields`` list instead: this label, an RFC 3339 UTC value. The kernel
# and the publication loop write it; the Slack adapter reads it.
DECIDED_FIELD_LABEL = "Decided"


def decided_field(resolved_at: datetime) -> MessageField:
    """The settle message field carrying when an approval was decided."""

    instant = resolved_at.replace(tzinfo=UTC) if resolved_at.tzinfo is None else resolved_at
    return MessageField(label=DECIDED_FIELD_LABEL, value=instant.astimezone(UTC).isoformat())


# The addresses that may answer an email card (ADR-0177 amendment A5), one field
# per address, riding the card's ``fields`` for the same reason as
# ``DECIDED_FIELD_LABEL``: the card's models are decoded strictly out of
# process. The mail adapter reads them only to word the request email (who can
# approve, and whether any of them is on the thread). They decide nothing: the
# platform re-reads the route's list when an answer arrives.
APPROVER_FIELD_LABEL = "Approver"


def approver_fields(emails: Sequence[str]) -> list[MessageField]:
    """The card fields naming the route's listed approver addresses.

    Args:
        emails: the route's ``approvers.emails``, as the worker read them.

    Returns:
        One ``Approver`` field per address, lowercased, in list order, with
        repeats dropped.
    """

    seen: dict[str, None] = {}
    for email in emails:
        seen.setdefault(email.strip().lower(), None)
    return [MessageField(label=APPROVER_FIELD_LABEL, value=email) for email in seen if email]


def decided_at(message: OutboundMessage) -> datetime | None:
    """The decision time a settle message carries, or None when it has none."""

    for item in message.fields:
        if item.label == DECIDED_FIELD_LABEL:
            return parse_decision_time(item.value)
    return None


class ApprovalCreator(Protocol):
    """The kernel-facing seam; tests supply a recording fake."""

    async def create(
        self, request: ApprovalRequest, *, budget_s: float = DEFAULT_BUDGET_S,
        identity: ApprovalCreationIdentityV1 | None = None,
    ) -> CreatedApproval: ...


@dataclass(frozen=True)
class VerifiedReviewFeedback:
    """Credential-free authority for one exact persisted review queue row."""

    head_sha: str
    agent_id: uuid.UUID
    sender: str
    receipt: str
    origin_key: str
    lineage_version: int
    reservation_id: uuid.UUID | None


class PublicationCreator(Protocol):
    """Atomic trusted write seam used only for exact publish provenance."""

    async def create_publication(
        self, request: PublicationCreateRequest, *, budget_s: float = DEFAULT_BUDGET_S
    ) -> CreatedPublication: ...

    async def get_publication_lineage(
        self,
        deployment_id: uuid.UUID,
        conversation_id: str,
        repo_full_name: str,
    ) -> PublicationLineage | None: ...

    async def get_publication_precheck_context(
        self,
        *,
        deployment_id: uuid.UUID,
        work_item_id: uuid.UUID,
        execution_request_id: uuid.UUID,
        runtime_epoch: int,
        queued_event_id: str,
    ) -> PublicationContext | None: ...

    async def verify_review_feedback(
        self,
        turn: QueuedTurn,
        deployment_id: uuid.UUID,
    ) -> VerifiedReviewFeedback: ...

    async def reserve_review_feedback(
        self,
        turn: QueuedTurn,
        deployment_id: uuid.UUID,
        verified: VerifiedReviewFeedback,
    ) -> uuid.UUID: ...


class ApprovalCardRegistrar(Protocol):
    """Records an approver DM card's provider channel on its approval (ADR 0272).

    Separate from ``ApprovalCreator`` for the reason ``ApprovalReader`` is: only
    the DM pause needs it, and a creator fake should not have to grow it.
    """

    async def register_card(
        self,
        *,
        approval_id: str,
        dedupe_key: str,
        identity: ApprovalCreationIdentityV1,
        card_identity: str,
        recipient: str,
        channel: str,
        budget_s: float = DEFAULT_BUDGET_S,
    ) -> ApprovalCardRegistrationResponseV1: ...


class ApprovalReader(Protocol):
    """Read one settled record back. Separate from ``ApprovalCreator`` because
    the kernel's pause path needs only the create half, and a fake for it should
    not have to grow a method it never calls."""

    async def get(self, approval_id: str) -> SettledApproval | None: ...


class ApprovalClient:
    """HTTP implementation against the platform API's /approvals endpoint."""

    def __init__(
        self,
        *,
        api_base_url: str,
        api_key: str,
        client: httpx.AsyncClient,
        read_timeout_s: float,
        worker_token: str = "",
        review_timeout_s: float = 30.0,
    ) -> None:
        self._url = f"{api_base_url.rstrip('/')}/approvals"
        self._identity_url = f"{api_base_url.rstrip('/')}/v1/internal/identity/approvals"
        self._publication_url = f"{api_base_url.rstrip('/')}/v1/internal/publications"
        self._review_url = f"{api_base_url.rstrip('/')}/v1/internal/github/reviews"
        self._headers = {"X-API-Key": api_key} if api_key else {}
        self._worker_headers = {"X-Curie-Worker-Token": worker_token} if worker_token else {}
        self._client = client
        self._read_timeout_s = read_timeout_s
        self._review_timeout_s = review_timeout_s

    async def verify_review_feedback(
        self,
        turn: QueuedTurn,
        deployment_id: uuid.UUID,
    ) -> VerifiedReviewFeedback:
        """Ask the trusted API to match this complete turn to fresh authority."""

        refusal = (
            "GitHub feedback could not be verified for this conversation; no model turn started."
        )
        if not self._worker_headers or _REVIEW_EVENT_ID_RE.fullmatch(turn.event_id) is None:
            raise WorkspaceSelectionRefused(refusal)
        headers = {**self._worker_headers, "Content-Type": "application/json"}
        inject_trace_context(headers)
        try:
            response = await self._client.post(
                f"{self._review_url}/{turn.event_id}/verify",
                json={
                    "turn": turn.model_dump(mode="json"),
                    "deployment_id": str(deployment_id),
                },
                headers=headers,
                follow_redirects=False,
                timeout=self._review_timeout_s,
            )
        except httpx.HTTPError:
            raise ApprovalBackendError(
                "GitHub feedback verification transport unavailable"
            ) from None
        if response.status_code in {401, 403, 404, 429} or response.status_code >= 500:
            raise ApprovalBackendError("GitHub feedback verification temporarily unavailable")
        if response.status_code != 200:
            # Never reflect an API/provider body into the conversation. A 409 is
            # a definitive authority refusal; rollout/auth/availability statuses
            # above stay retryable.
            raise WorkspaceSelectionRefused(refusal)
        try:
            body = response.json()
            head_sha = body["head_sha"]
            sender = body["sender"]
            receipt = body["receipt"]
            origin_key = body["origin_key"]
            lineage_version = body["lineage_version"]
            reservation_value = body["reservation_id"]
            if (
                not isinstance(head_sha, str)
                or re.fullmatch(r"[0-9a-f]{40}", head_sha) is None
                or sender != turn.author
                or not isinstance(receipt, str)
                or not receipt.strip()
                or len(receipt) > 1024
                or origin_key != turn.event_id
                or type(lineage_version) is not int
                or lineage_version < 1
            ):
                raise ValueError("invalid verified feedback")
            return VerifiedReviewFeedback(
                head_sha=head_sha,
                agent_id=uuid.UUID(str(body["agent_id"])),
                sender=sender,
                receipt=receipt,
                origin_key=origin_key,
                lineage_version=lineage_version,
                reservation_id=(
                    uuid.UUID(str(reservation_value)) if reservation_value is not None else None
                ),
            )
        except (KeyError, TypeError, ValueError):
            raise WorkspaceSelectionRefused(refusal) from None

    async def reserve_review_feedback(
        self,
        turn: QueuedTurn,
        deployment_id: uuid.UUID,
        verified: VerifiedReviewFeedback,
    ) -> uuid.UUID:
        """Freshly verify and reserve this origin after the kernel observes idle."""

        refusal = "GitHub feedback revision identity was refused."
        if (
            not self._worker_headers
            or _REVIEW_EVENT_ID_RE.fullmatch(turn.event_id) is None
            or verified.origin_key != turn.event_id
            or verified.sender != turn.author
            or not isinstance(verified.head_sha, str)
            or re.fullmatch(r"[0-9a-f]{40}", verified.head_sha) is None
            or type(verified.lineage_version) is not int
            or verified.lineage_version < 1
        ):
            raise WorkspaceSelectionRefused(refusal)
        headers = {**self._worker_headers, "Content-Type": "application/json"}
        inject_trace_context(headers)
        try:
            response = await self._client.post(
                f"{self._review_url}/{turn.event_id}/reserve",
                json={
                    "turn": turn.model_dump(mode="json"),
                    "deployment_id": str(deployment_id),
                    "expected_lineage_version": verified.lineage_version,
                    "expected_head_sha": verified.head_sha,
                },
                headers=headers,
                follow_redirects=False,
                timeout=_REVIEW_RESERVE_HTTP_TIMEOUT_S,
            )
        except httpx.HTTPError:
            raise ApprovalBackendError("GitHub review reservation transport unavailable") from None
        if response.status_code in {401, 403, 404, 429} or response.status_code >= 500:
            raise ApprovalBackendError("GitHub review reservation temporarily unavailable")
        if response.status_code != 200:
            raise WorkspaceSelectionRefused("GitHub feedback revision is no longer executable.")
        try:
            body = response.json()
            if body["origin_key"] != turn.event_id:
                raise ValueError("wrong review origin")
            reservation_id = uuid.UUID(str(body["reservation_id"]))
            if verified.reservation_id is not None and reservation_id != verified.reservation_id:
                raise ValueError("wrong review reservation")
            return reservation_id
        except (KeyError, TypeError, ValueError):
            raise WorkspaceSelectionRefused(refusal) from None

    async def create(
        self, request: ApprovalRequest, *, budget_s: float = DEFAULT_BUDGET_S,
        identity: ApprovalCreationIdentityV1 | None = None,
    ) -> CreatedApproval:
        # @spec HTTP-APPROVAL-CONTINUITY-3: never retry selected transport via legacy.
        if identity is not None:
            return await self._create_with_identity(request, identity, budget_s=budget_s)
        headers = {**self._headers, "Content-Type": "application/json"}
        inject_trace_context(headers)
        try:
            response = await post_with_retry(
                self._client,
                self._url,
                content=request.model_dump_json(),
                headers=headers,
                budget_s=budget_s,
            )
        except httpx.HTTPError as exc:
            raise ApprovalBackendError(
                f"approval create failed: {type(exc).__name__}: {exc}"
            ) from exc
        refusal = _rejected_reraise_refusal(response)
        if refusal is not None:
            raise ApprovalRefused(refusal)
        # 201 is a fresh record; 200 is the idempotent dedupe_key replay.
        if response.status_code not in (200, 201):
            raise ApprovalBackendError(
                f"approval create failed: HTTP {response.status_code}: {response.text}"
            )
        body = response.json()
        return CreatedApproval(
            id=str(body["id"]),
            status=str(body["status"]),
            requested_by=body.get("requested_by"),
            requester_known="requested_by" in body,
        )

    async def _create_with_identity(
        self, request: ApprovalRequest, identity: ApprovalCreationIdentityV1, *, budget_s: float,
    ) -> CreatedApproval:
        """@spec HTTP-APPROVAL-CONTINUITY-3."""
        try:
            if (
                type(request) is not ApprovalRequest
                or type(identity) is not ApprovalCreationIdentityV1
                or type(budget_s) not in {int, float}
                or not math.isfinite(budget_s) or budget_s <= 0
            ):
                raise ValueError
            captured = ApprovalCreationRequestV1(
                schema_version=1, request_id=str(uuid.uuid4()),
                approval=ApprovalRequest.model_validate_json(
                    request.model_dump_json(), context=READER_CONTEXT,
                ),
                identity=ApprovalCreationIdentityV1.model_validate(identity),
            )
            payload = captured.model_dump_json().encode("utf-8")
            if len(payload) > 2_097_152:
                raise ValueError
            budget = min(5.0, budget_s)
        except (ValueError, TypeError, AttributeError, RecursionError, OverflowError):
            raise ValueError("invalid_approval_creation_request") from None
        try:
            if not self._worker_headers:
                raise ValueError
            headers = {**self._worker_headers, "Content-Type": "application/json"}
            inject_trace_context(headers)
            outgoing = httpx.Request(
                "POST", self._identity_url, content=payload, headers=headers,
                extensions={"timeout": httpx.Timeout(budget).as_dict()},
            )
            status, body = await exchange_identity_json(self._client, outgoing, budget_s=budget)
            denials = {
                403: {"caller_not_allowed"},
                409: {
                    "approval_provenance_conflict",
                    "approval_route_locked",
                    "approval_ticket_replayed",
                    "approval_ticket_required",
                    "approval_ticket_route_mismatch",
                    "approval_ticket_unregistered",
                    "approver_dm_receiver_missing",
                    "approver_dm_requires_dynamic",
                    "approver_ticket.bundle_gate_mismatch",
                    "approver_ticket_requires_requester_identity",
                    "approver_ticket_state_invalid",
                    "unsupported_approval",
                },
                413: {"body_too_large"},
                422: {
                    "approval deadline exceeds the supported timestamp range",
                    "approval_ticket_approver_inactive",
                    "approval_ticket_approvers_not_empty",
                    "approval_ticket_approvers_required",
                    "approval_ticket_arguments_mismatch",
                    "approval_ticket_arguments_unstable",
                    "approval_ticket_grant_too_large",
                    "approval_ticket_invalid_ticket",
                    "approval_ticket_key_mismatch",
                    "approval_ticket_outside_ceiling",
                    "approval_ticket_preparation_expired",
                    "approval_ticket_recipient_duplicate",
                    "approval_ticket_requester_mismatch",
                    "approval_ticket_scope_mismatch",
                    "approval_ticket_version_unsupported",
                    "approver_dm_account_missing",
                    "approver_dm_account_unresolved",
                    "approver_dm_recipient_count",
                    "approver_dm_wrong_installation",
                    "invalid_approval_context",
                },
            }
            if status in denials and set(body) == {"detail"} and body["detail"] in denials[status]:
                raise ApprovalContinuityRefused(body["detail"])
            if status not in {200, 201}:
                raise ValueError
            # @spec REQUEST-APPROVAL-4: exactly the version the receipt names.
            receipt = creation_receipt(body)
            if (
                receipt.request_id != captured.request_id
                or receipt.duplicate is not (status == 200)
                or status == 201 and receipt.status != "pending"
            ):
                raise ValueError
            if type(receipt) is not ApprovalCreationResponseV2:
                return CreatedApproval(
                    id=receipt.id, status=receipt.status, requested_by=receipt.requested_by,
                    requester_known=True, duplicate=receipt.duplicate,
                )
            # The V2 model admits only the canonical text of a JSON object.
            return CreatedApproval(
                id=receipt.id, status=receipt.status, requested_by=receipt.requested_by,
                requester_known=True, granted_tool=receipt.granted_tool,
                granted_arguments=json.loads(receipt.granted_arguments),
                selected_approvers=tuple(
                    person.model_dump(mode="json") for person in receipt.selected_approvers
                ),
                delivery=receipt.delivery, duplicate=receipt.duplicate,
            )
        except ApprovalContinuityRefused:
            raise
        except Exception:  # noqa: BLE001 - source, effect and credential data stay private.
            raise TurnAuthorityUnavailable() from None

    async def register_card(
        self,
        *,
        approval_id: str,
        dedupe_key: str,
        identity: ApprovalCreationIdentityV1,
        card_identity: str,
        recipient: str,
        channel: str,
        budget_s: float = DEFAULT_BUDGET_S,
    ) -> ApprovalCardRegistrationResponseV1:
        """Record the DM channel an approver card landed in (ADR 0272 decision 2).

        Worker token only, one attempt, the creation's own identity block. A
        coded refusal (a conflicting or mismatched registration, a provenance
        conflict) is definitive and raises ``ApprovalContinuityRefused``; any
        other outcome is unknown and raises ``TurnAuthorityUnavailable``.
        Neither is retried here: the caller owns what an unregistered card means.
        """
        try:
            if (
                type(identity) is not ApprovalCreationIdentityV1
                or type(budget_s) not in {int, float}
                or not math.isfinite(budget_s)
                or budget_s <= 0
            ):
                raise ValueError
            captured = ApprovalCardRegistrationRequestV1.model_validate(
                {
                    "schema_version": 1,
                    "request_id": str(uuid.uuid4()),
                    "approval_id": approval_id,
                    "dedupe_key": dedupe_key,
                    "identity": ApprovalCreationIdentityV1.model_validate(identity),
                    "card_identity": card_identity,
                    "recipient": recipient,
                    "channel": channel,
                }
            )
            payload = captured.model_dump_json().encode("utf-8")
            if len(payload) > 2_097_152:
                raise ValueError
            budget = min(5.0, budget_s)
        except (ValueError, TypeError, AttributeError, RecursionError, OverflowError):
            raise ValueError("invalid_approval_card_registration") from None
        try:
            if not self._worker_headers:
                raise ValueError
            headers = {**self._worker_headers, "Content-Type": "application/json"}
            inject_trace_context(headers)
            outgoing = httpx.Request(
                "POST",
                f"{self._identity_url}/{captured.approval_id}/card",
                content=payload,
                headers=headers,
                extensions={"timeout": httpx.Timeout(budget).as_dict()},
            )
            status, body = await exchange_identity_json(self._client, outgoing, budget_s=budget)
            denials = {
                403: {"caller_not_allowed"},
                409: {
                    "approval_card_conflict",
                    "approval_card_mismatch",
                    "approval_provenance_conflict",
                },
                413: {"body_too_large"},
                422: {"invalid_approval_context"},
            }
            if status in denials and set(body) == {"detail"} and body["detail"] in denials[status]:
                raise ApprovalContinuityRefused()
            if status != 200:
                raise ValueError
            receipt = ApprovalCardRegistrationResponseV1.model_validate(body)
            if (
                receipt.request_id != captured.request_id
                or receipt.approval_id != captured.approval_id
                or (receipt.status == "pending" and receipt.card_channel != captured.channel)
            ):
                raise ValueError
            return receipt
        except ApprovalContinuityRefused:
            raise
        except Exception:  # noqa: BLE001 - source, effect and credential data stay private.
            raise TurnAuthorityUnavailable() from None

    async def get(self, approval_id: str) -> SettledApproval | None:
        """The record's settled outcome, or None when it cannot be read (#1084).

        Raises ApprovalMissing only for the API's definitive missing-row reply.
        Unavailable or unusable reads return None and preserve references.
        """

        headers = dict(self._headers)
        inject_trace_context(headers)
        try:
            response = await self._client.get(
                f"{self._url}/{approval_id}",
                headers=headers,
                timeout=self._read_timeout_s,
            )
        except httpx.HTTPError as exc:
            logger.warning("approval read failed for %s: %s", approval_id, exc)
            return None
        if response.status_code == 404:
            try:
                if response.json() == {"detail": "approval not found"}:
                    raise ApprovalMissing(approval_id)
            except ValueError:
                pass
        if response.status_code != 200:
            logger.warning(
                "approval read failed for %s: HTTP %s", approval_id, response.status_code
            )
            return None
        try:
            body = response.json()
            return SettledApproval(
                status=str(body["status"]),
                resolved_by=body.get("resolved_by"),
                resolution_note=body.get("resolution_note"),
                resolved_at=parse_decision_time(body.get("resolved_at")),
                expires_at=parse_decision_time(body.get("expires_at")),
                id=body.get("id"),
                dedupe_key=body.get("dedupe_key"),
                agent_id=body.get("agent_id"),
                conversation_id=body.get("conversation_id"),
                reply_channel=body.get("reply_channel"),
            )
        except (ValueError, KeyError) as exc:
            logger.warning("approval read returned an unusable body for %s: %s", approval_id, exc)
            return None

    async def create_publication(
        self, request: PublicationCreateRequest, *, budget_s: float = DEFAULT_BUDGET_S
    ) -> CreatedPublication:
        """Atomically persist the approval and its private patch.

        The ordinary platform API key is intentionally not accepted on this
        route.  If the dedicated worker credential is absent, fail before any
        request so a local/non-cluster install cannot create a stranded card.

        The route is replay safe on ``dedupe_key`` (an exact replay answers
        200), so transient transport faults and 5xx are retried within
        ``budget_s``. A 4xx is never retried.
        """

        if not self._worker_headers:
            raise ApprovalBackendError(
                "repository publication is cluster-only and requires internal worker auth"
            )
        headers = {**self._worker_headers, "Content-Type": "application/json"}
        inject_trace_context(headers)
        try:
            response = await post_with_retry(
                self._client,
                self._publication_url,
                json=request.to_json(),
                headers=headers,
                budget_s=budget_s,
            )
        except httpx.HTTPError as exc:
            raise ApprovalBackendError(f"publication create failed: {exc}") from exc
        refusal = _publication_refusal(response)
        if refusal is not None:
            raise WorkspaceSelectionRefused(refusal)
        if response.status_code not in (200, 201):
            refusal = _coded_refusal(response)
            if (
                response.status_code == 409
                and refusal is not None
                and refusal.startswith("publication.issue_deleted:")
            ):
                refusal = "publication.work_item_cancelled:" + refusal.removeprefix(
                    "publication.issue_deleted:"
                )
            raise ApprovalBackendError(
                f"publication create failed: HTTP {response.status_code}: {response.text}",
                refusal=refusal,
            )
        try:
            body = response.json()
            return CreatedPublication(
                id=str(body["id"]),
                approval_id=str(body["approval_id"]),
                status=str(body["status"]),
            )
        except (ValueError, KeyError) as exc:
            raise ApprovalBackendError("publication create returned an unusable body") from exc

    async def upload_ui_evidence(
        self, publication_id: str, capture: UiEvidenceCapture, *, budget_s: float
    ) -> None:
        """Upload a created publication's optional UI evidence with the worker credential."""

        if not self._worker_headers:
            raise ApprovalBackendError("ui evidence upload requires internal worker auth")
        await upload_capture(
            self._client,
            self._publication_url,
            self._worker_headers,
            publication_id,
            capture,
            budget_s=budget_s,
        )

    async def get_publication_precheck_context(
        self,
        *,
        deployment_id: uuid.UUID,
        work_item_id: uuid.UUID,
        execution_request_id: uuid.UUID,
        runtime_epoch: int,
        queued_event_id: str,
    ) -> PublicationContext | None:
        """Obtain one execution's scoped read capability from the trusted API."""

        if not self._worker_headers:
            raise ApprovalBackendError("publication context requires internal worker auth")
        headers = {**self._worker_headers, "Content-Type": "application/json"}
        inject_trace_context(headers)
        try:
            response = await self._client.post(
                f"{self._publication_url}/precheck/context",
                json={
                    "deployment_id": str(deployment_id),
                    "work_item_id": str(work_item_id),
                    "execution_request_id": str(execution_request_id),
                    "runtime_epoch": runtime_epoch,
                    "queued_event_id": queued_event_id,
                },
                headers=headers,
                follow_redirects=False,
                timeout=_PUBLICATION_CONTEXT_HTTP_TIMEOUT_S,
            )
        except httpx.HTTPError:
            raise ApprovalBackendError("publication context transport unavailable") from None
        if response.status_code == 204:
            # Only the authenticated API can establish first publication
            # absence. Auth, provider and authority errors are never absence.
            return None
        if response.status_code == 409:
            try:
                detail = response.json()["detail"]
            except (KeyError, TypeError, ValueError):
                detail = None
            if isinstance(detail, dict) and detail.get("code") == "pull_request_not_adopted":
                raise PullRequestNotAdopted(
                    "an earlier pull request on this issue could not be continued"
                )
        if response.status_code != 200:
            raise ApprovalBackendError("publication context unavailable")
        try:
            context = PublicationContext.model_validate(response.json(), context=READER_CONTEXT)
        except (TypeError, ValueError):
            # Validation errors can contain the capability. Do not propagate
            # their body or chain into the worker's ordinary error logging.
            raise ApprovalBackendError("publication context returned an unusable body") from None
        if (
            context.deployment_id != deployment_id
            or context.work_item_id != work_item_id
            or context.execution_request_id != execution_request_id
            or context.runtime_epoch != runtime_epoch
            or context.queued_event_id != queued_event_id
        ):
            raise ApprovalBackendError("publication context identity was refused")
        return context

    async def get_publication_lineage(
        self,
        deployment_id: uuid.UUID,
        conversation_id: str,
        repo_full_name: str,
    ) -> PublicationLineage | None:
        """Read credential-free lineage before choosing a runner route."""

        if not self._worker_headers:
            return None
        try:
            response = await self._client.get(
                f"{self._publication_url}/lineage",
                params={
                    "deployment_id": str(deployment_id),
                    "conversation_id": conversation_id,
                    "repo_full_name": repo_full_name,
                },
                headers=self._worker_headers,
                follow_redirects=False,
            )
        except httpx.HTTPError as exc:
            raise ApprovalBackendError(f"publication lineage read failed: {exc}") from exc
        if response.status_code == 404:
            return None
        refusal = _publication_refusal(response)
        if refusal is not None:
            raise WorkspaceSelectionRefused(refusal)
        if response.status_code != 200:
            raise ApprovalBackendError(
                f"publication lineage read failed: HTTP {response.status_code}: {response.text}"
            )
        try:
            body = response.json()
            return PublicationLineage(
                id=uuid.UUID(str(body["id"])),
                deployment_id=uuid.UUID(str(body["deployment_id"])),
                conversation_id=str(body["conversation_id"]),
                repo_full_name=str(body["repo_full_name"]),
                base_sha=str(body["base_sha"]),
                branch=str(body["branch"]),
                pr_number=int(body["pr_number"]) if body.get("pr_number") is not None else None,
                pr_url=str(body["pr_url"]) if body.get("pr_url") is not None else None,
                head_sha=str(body["head_sha"]) if body.get("head_sha") is not None else None,
                state=str(body["state"]),
                version=int(body["version"]),
                latest_revision=int(body["latest_revision"]),
                has_pending_revision=bool(body["has_pending_revision"]),
                has_pending_outcome=bool(body["has_pending_outcome"]),
                visible_outcome_revision=int(body["visible_outcome_revision"]),
            )
        except (ValueError, KeyError, TypeError) as exc:
            raise ApprovalBackendError(
                "publication lineage read returned an unusable body"
            ) from exc
