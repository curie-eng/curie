"""Durable SKIP-LOCKED/CAS work queue for repository publications."""

from __future__ import annotations

import re
import uuid
from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit

from aci_protocol.turn import DEFAULT_IDENTITY, SLACK_KIND
from channel_protocol.reply import ApprovalStatusUpdate, ReplyTarget
from curie_internal.approval_status_outbox import record_approval_status
from curie_internal.memory_rules import settle_lineage_candidates
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from .publication_loop import PublicationWork
from .reply_sink import CLUSTER_MESSAGE_ADAPTER, TargetRoute

_SAFE_SCHEMA = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _policy_card_target(
    *,
    card_channel: str,
    reply_kind: str,
    reply_adapter: str | None,
    reply_identity: str | None,
) -> tuple[ReplyTarget, TargetRoute]:
    """Where a card on its route's fixed Slack channel posts (ADR 0177, #5542).

    The kernel's rule (``kernel/approval.py`` ``_pause_for_approval``) for a
    card that is not in the requesting channel: it posts top level in a fixed
    policy channel, so it belongs to no conversation, mints its own ref, and
    has no endpoint. A Slack reply lends its bot identity, selected as
    ``binding.binding_adapter_for_handle`` does (the relay's stored identity,
    else the default); any other reply kind gets the worker's default Slack
    identity. It does no lookups and has no refusal of its own, so the only
    failures are model validation of values the API already validated. A
    failure here happens after the claim committed.
    """

    if reply_kind != SLACK_KIND:
        adapter = None
    elif reply_adapter == CLUSTER_MESSAGE_ADAPTER:
        adapter = reply_identity or DEFAULT_IDENTITY
    else:
        adapter = reply_adapter
    return (
        ReplyTarget(kind=SLACK_KIND, address=card_channel, conversation_id=None, reply_ref=None),
        TargetRoute(endpoint=None, adapter=adapter),
    )


class PublicationStoreError(RuntimeError):
    """A durable publication transition lost its compare-and-swap."""


@dataclass(frozen=True)
class PublicationResult:
    """One leased terminal result awaiting delivery to its requesting thread."""

    publication_id: uuid.UUID
    approval_id: uuid.UUID
    agent_id: uuid.UUID
    workspace_conversation_id: str
    outcome: str
    pr_url: str | None
    error: str | None
    resolved_by: str | None
    resolution_note: str | None
    resolved_at: datetime | None
    target: ReplyTarget
    route: TargetRoute
    attempt: int
    version: int


@dataclass(frozen=True)
class PublicationCardWork:
    """One leased initial approval card awaiting durable delivery."""

    publication_id: uuid.UUID
    approval_id: uuid.UUID
    summary: str
    requested_by: str
    target: ReplyTarget
    route: TargetRoute
    attempt: int
    version: int


@dataclass(frozen=True)
class PublicationCleanupWork:
    """One terminal publication whose resources still must be removed."""

    publication_id: uuid.UUID
    version: int
    conflict_merge: bool


class PostgresPublicationStore:
    """Claims one approval decision at a time without cross-worker blocking."""

    def __init__(
        self,
        engine: AsyncEngine,
        *,
        schema: str,
        lease_owner: str,
        lease_seconds: int = 60,
        result_max_attempts: int = 5,
        reconcile_max_attempts: int = 10,
    ) -> None:
        if not _SAFE_SCHEMA.fullmatch(schema):
            raise ValueError("publication database schema is invalid")
        if not lease_owner:
            raise ValueError("publication lease owner is required")
        if lease_seconds <= 0:
            raise ValueError("publication lease seconds must be positive")
        if result_max_attempts <= 0 or reconcile_max_attempts <= 0:
            raise ValueError("publication attempt limits must be positive")
        self._engine = engine
        self._schema = schema
        self._table = f'"{schema}".publications'
        self._requests = f'"{schema}".execution_requests'
        self._approvals = f'"{schema}".approvals'
        self._lineages = f'"{schema}".thread_publication_lineages'
        self._lease_owner = lease_owner
        self._lease_seconds = lease_seconds
        self._result_max_attempts = result_max_attempts
        self._reconcile_max_attempts = reconcile_max_attempts
        self._versions: dict[uuid.UUID, int] = {}
        self._result_versions: dict[uuid.UUID, int] = {}
        self._result_attempts: dict[uuid.UUID, int] = {}
        self._card_versions: dict[uuid.UUID, int] = {}
        self._cleanup_versions: dict[uuid.UUID, int] = {}

    async def claim_pending_card(self) -> PublicationCardWork | None:
        """Lease one pending publication's initial approval card."""

        statement = text(
            f"""
            SELECT p.id, p.approval_id, p.reply_kind, p.reply_channel,
                   p.reply_placeholder, p.reply_endpoint, p.reply_adapter,
                   p.reply_identity,
                   p.approval_card_delivery_attempts,
                   p.approval_card_version,
                   p.approval_card_delivery_started_at,
                   a.conversation_id, a.summary, a.author, a.card_channel
              FROM {self._table} p
              JOIN {self._approvals} a ON a.id = p.approval_id
             WHERE (
                    (p.status IN ('pending', 'approved', 'launching', 'running')
                     AND a.status IN ('pending', 'approved'))
                    OR
                    (p.status IN ('denied', 'expired', 'succeeded', 'failed')
                     AND p.approval_card_delivery_started_at IS NOT NULL)
               )
               AND p.approval_card_reported_at IS NULL
               AND p.approval_card_delivery_dead_lettered_at IS NULL
               AND p.approval_card_delivery_attempts < :max_attempts
               AND (
                    p.approval_card_lease_expires_at IS NULL
                    OR p.approval_card_lease_expires_at < now()
               )
             ORDER BY p.created_at, p.id
             FOR UPDATE OF p SKIP LOCKED
             LIMIT 1
            """
        )
        async with self._engine.begin() as connection:
            row = (
                (await connection.execute(statement, {"max_attempts": self._result_max_attempts}))
                .mappings()
                .first()
            )
            if row is None:
                return None
            updated = (
                (
                    await connection.execute(
                        text(
                            f"""
                        UPDATE {self._table}
                           SET approval_card_delivery_started_at =
                                   COALESCE(approval_card_delivery_started_at, now()),
                               approval_card_version = approval_card_version + 1,
                               approval_card_lease_owner = :owner,
                               approval_card_lease_expires_at = now() + :lease,
                               updated_at = now()
                         WHERE id = :id
                           AND approval_card_reported_at IS NULL
                           AND approval_card_version = :version
                     RETURNING approval_card_delivery_attempts,
                               approval_card_version
                        """
                        ),
                        {
                            "owner": self._lease_owner,
                            "lease": timedelta(seconds=self._lease_seconds),
                            "id": row["id"],
                            "version": int(row["approval_card_version"]),
                        },
                    )
                )
                .mappings()
                .first()
            )
            if updated is None:
                raise PublicationStoreError("publication card claim was lost")
            publication_id = uuid.UUID(str(row["id"]))
            version = int(updated["approval_card_version"])
            self._card_versions[publication_id] = version
        card_channel = row["card_channel"]
        if card_channel is not None and str(card_channel) != str(row["reply_channel"]):
            target, route = _policy_card_target(
                card_channel=str(card_channel),
                reply_kind=str(row["reply_kind"]),
                reply_adapter=row["reply_adapter"],
                reply_identity=row["reply_identity"],
            )
        else:
            target = ReplyTarget(
                kind=str(row["reply_kind"]),
                address=str(row["reply_channel"]),
                conversation_id=str(row["conversation_id"]),
                # The cluster-message relay addresses its session bucket by the
                # stored ref, and email deliveries keep their per-delivery
                # reply handle; Slack posts a fresh card message.
                reply_ref=(
                    row["reply_placeholder"]
                    if row["reply_adapter"] == CLUSTER_MESSAGE_ADAPTER
                    or row["reply_kind"] == "email"
                    else None
                ),
            )
            route = TargetRoute(endpoint=row["reply_endpoint"], adapter=row["reply_adapter"])
        return PublicationCardWork(
            publication_id=publication_id,
            approval_id=uuid.UUID(str(row["approval_id"])),
            summary=str(row["summary"]),
            requested_by=str(row["author"]),
            target=target,
            route=route,
            attempt=int(updated["approval_card_delivery_attempts"]),
            version=version,
        )

    async def mark_card_delivered(self, publication_id: uuid.UUID) -> None:
        """Acknowledge the card only after its exact reply ref is durable."""

        version = self._card_versions.get(publication_id)
        if version is None:
            raise PublicationStoreError("publication card has no owned lease version")
        async with self._engine.begin() as connection:
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._table}
                           SET approval_card_reported_at = now(),
                               approval_card_delivery_error = NULL,
                               approval_card_version = approval_card_version + 1,
                               approval_card_lease_owner = NULL,
                               approval_card_lease_expires_at = NULL,
                               updated_at = now()
                         WHERE id = :id
                           AND approval_card_reported_at IS NULL
                           AND approval_card_lease_owner = :owner
                           AND approval_card_version = :version
                     RETURNING approval_card_version
                        """
                    ),
                    {
                        "id": publication_id,
                        "owner": self._lease_owner,
                        "version": version,
                    },
                )
            ).scalar_one_or_none()
        if updated is None:
            raise PublicationStoreError("publication card delivery acknowledgement was lost")
        self._card_versions.pop(publication_id, None)

    async def retry_card_delivery(
        self, publication_id: uuid.UUID, *, error: str, permanent: bool
    ) -> None:
        """Release a card lease or terminalize safely at the bounded cap.

        A ``permanent`` failure cannot succeed on retry, so it terminalizes on
        this attempt instead of spending the remaining cap in a hot loop.
        """

        version = self._card_versions.get(publication_id)
        if version is None:
            raise PublicationStoreError("publication card has no owned lease version")
        async with self._engine.begin() as connection:
            row = (
                (
                    await connection.execute(
                        text(
                            f"""
                        UPDATE {self._table}
                           SET approval_card_delivery_attempts =
                                   approval_card_delivery_attempts + 1,
                               approval_card_delivery_error = :error,
                               approval_card_delivery_dead_lettered_at = CASE
                                   WHEN approval_card_delivery_attempts + 1 >= :max_attempts
                                   THEN now()
                                   ELSE approval_card_delivery_dead_lettered_at
                               END,
                               status = CASE
                                   WHEN approval_card_delivery_attempts + 1 >= :max_attempts
                                    AND status IN ('pending', 'approved', 'launching', 'running')
                                   THEN 'failed'
                                   ELSE status
                               END,
                               error = CASE
                                   WHEN approval_card_delivery_attempts + 1 >= :max_attempts
                                    AND status IN ('pending', 'approved', 'launching', 'running')
                                   THEN :terminal_error
                                   ELSE error
                               END,
                               patch_bytes = CASE
                                   WHEN approval_card_delivery_attempts + 1 >= :max_attempts
                                    AND status IN ('pending', 'approved', 'launching', 'running')
                                   THEN NULL
                                   ELSE patch_bytes
                               END,
                               terminal_at = CASE
                                   WHEN approval_card_delivery_attempts + 1 >= :max_attempts
                                    AND status IN ('pending', 'approved', 'launching', 'running')
                                   THEN COALESCE(terminal_at, now())
                                   ELSE terminal_at
                               END,
                               approval_card_lease_owner = NULL,
                               approval_card_lease_expires_at = NULL,
                               approval_card_version = approval_card_version + 1,
                               version = CASE
                                   WHEN approval_card_delivery_attempts + 1 >= :max_attempts
                                    AND status IN ('pending', 'approved', 'launching', 'running')
                                   THEN version + 1
                                   ELSE version
                               END,
                               updated_at = now()
                         WHERE id = :id
                           AND approval_card_reported_at IS NULL
                           AND approval_card_lease_owner = :owner
                           AND approval_card_version = :version
                     RETURNING approval_id,
                               approval_card_version,
                               approval_card_delivery_attempts >= :max_attempts AS terminal,
                               status
                        """
                        ),
                        {
                            "id": publication_id,
                            "owner": self._lease_owner,
                            "version": version,
                            "max_attempts": 1 if permanent else self._result_max_attempts,
                            "error": error[:2000],
                            "terminal_error": (
                                f"publication approval card could not be delivered: {error[:1900]}"
                            ),
                        },
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                raise PublicationStoreError("publication card retry acknowledgement was lost")
            self._card_versions.pop(publication_id, None)
            if bool(row["terminal"]) and str(row["status"]) == "failed":
                expired = await connection.execute(
                    text(
                        f"""
                        UPDATE {self._approvals}
                           SET status = 'expired',
                               resolved_at = COALESCE(resolved_at, now()),
                               resumed_at = COALESCE(resumed_at, now())
                         WHERE id = :approval_id AND status = 'pending'
                        """
                    ),
                    {"approval_id": row["approval_id"]},
                )
                if expired.rowcount == 1:
                    # The expiry's owed reply wire 1.6 update, in the same
                    # transaction (ADR 0309).
                    approval_id = uuid.UUID(str(row["approval_id"]))
                    await record_approval_status(
                        connection,
                        approval_id,
                        payload_for=lambda sequence: ApprovalStatusUpdate(
                            approval_id=str(approval_id),
                            approval_state="expired",
                            sequence=sequence,
                        ).model_dump(mode="json"),
                        schema=self._schema,
                    )

    async def claim_next(self, *, exclude: Collection[uuid.UUID] = ()) -> PublicationWork | None:
        statement = text(
            f"""
            SELECT p.id, p.approval_id, p.repo_full_name, p.status, p.version,
                   p.lineage_id, p.revision_number, p.expected_prior_head,
                   p.adoptable_revision_ids, p.publication_mode, p.expected_merge_sha,
                   p.base_sha, p.patch_bytes,
                   p.changed_paths, p.title, p.body,
                   p.reply_kind, p.reply_channel, p.reply_placeholder,
                   p.reply_endpoint, p.reply_adapter,
                   l.version AS lineage_version, l.branch, l.pr_number,
                   l.pr_url, l.head_sha, l.base_sha AS lineage_base_sha,
                   a.conversation_id,
                   (
                     p.execution_request_id IS NULL
                     OR EXISTS (
                        SELECT 1 FROM {self._requests} e
                         WHERE e.id = p.execution_request_id
                           AND e.status = 'running'
                     )
                   ) AS owner_running,
                   p.branch_prefix
              FROM {self._table} p
              JOIN {self._approvals} a ON a.id = p.approval_id
              JOIN {self._lineages} l ON l.id = p.lineage_id
             WHERE p.patch_bytes IS NOT NULL
               AND p.status IN ('approved', 'launching', 'running')
               AND p.approval_card_reported_at IS NOT NULL
               AND p.reconcile_attempts < :max_attempts
               AND p.reconcile_dead_lettered_at IS NULL
               AND (p.lease_expires_at IS NULL OR p.lease_expires_at < now())
               AND NOT (p.id = ANY(CAST(:exclude AS uuid[])))
               AND (
                    p.execution_request_id IS NULL
                    OR EXISTS (
                        SELECT 1 FROM {self._requests} e
                         WHERE e.id = p.execution_request_id
                           AND e.status = 'running'
                    )
                    OR p.status IN ('launching', 'running')
               )
             ORDER BY p.created_at, p.id
             FOR UPDATE OF p SKIP LOCKED
             LIMIT 1
            """
        )
        async with self._engine.begin() as connection:
            row = (
                (
                    await connection.execute(
                        statement,
                        {
                            "max_attempts": self._reconcile_max_attempts,
                            "exclude": [str(item) for item in exclude],
                        },
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                return None
            publication_id = uuid.UUID(str(row["id"]))
            previous_version = int(row["version"])
            status = str(row["status"])
            next_status = "launching" if status == "approved" else status
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._table}
                           SET status = :status,
                               lease_owner = :owner,
                               lease_expires_at = now() + :lease,
                               version = version + 1,
                               updated_at = now()
                         WHERE id = :id AND version = :version
                     RETURNING version
                        """
                    ),
                    {
                        "status": next_status,
                        "owner": self._lease_owner,
                        "lease": timedelta(seconds=self._lease_seconds),
                        "id": publication_id,
                        "version": previous_version,
                    },
                )
            ).scalar_one_or_none()
            if updated is None:
                raise PublicationStoreError("publication claim CAS was lost")
            version = int(updated)
            self._versions[publication_id] = version

        patch = row["patch_bytes"]
        if not isinstance(patch, bytes):
            patch = bytes(patch)
        paths = row["changed_paths"] or []
        return PublicationWork(
            publication_id=publication_id,
            approval_id=uuid.UUID(str(row["approval_id"])),
            decision="approved",
            lineage_id=uuid.UUID(str(row["lineage_id"])),
            lineage_version=int(row["lineage_version"]),
            revision_id=publication_id,
            revision_number=int(row["revision_number"]),
            repo_full_name=str(row["repo_full_name"]),
            branch=str(row["branch"]),
            pr_number=int(row["pr_number"]) if row["pr_number"] is not None else None,
            pr_url=str(row["pr_url"]) if row["pr_url"] is not None else None,
            expected_prior_head=str(row["expected_prior_head"]),
            expected_remote_head=(
                str(row["head_sha"])
                if row["pr_number"] is not None and row["head_sha"] is not None
                else None
            ),
            base_sha=str(row["base_sha"]),
            publication_mode=row["publication_mode"],
            expected_merge_sha=row["expected_merge_sha"],
            lineage_base_sha=row["lineage_base_sha"],
            patch=patch,
            changed_paths=tuple(str(path) for path in paths),
            title=str(row["title"]),
            body=str(row["body"]),
            target=ReplyTarget(
                kind=str(row["reply_kind"]),
                address=str(row["reply_channel"]),
                conversation_id=str(row["conversation_id"]),
                reply_ref=row["reply_placeholder"],
            ),
            route=TargetRoute(
                endpoint=row["reply_endpoint"],
                adapter=row["reply_adapter"],
            ),
            version=version,
            lease_owner=self._lease_owner,
            adoptable_revision_ids=tuple(
                uuid.UUID(str(revision)) for revision in row["adoptable_revision_ids"]
            ),
            owner_running=bool(row["owner_running"]),
            branch_prefix=(str(row["branch_prefix"]) if row["branch_prefix"] is not None else None),
        )

    async def record_expected_merge_sha(
        self, publication_id: uuid.UUID, *, version: int, commit_sha: str
    ) -> None:
        """Commit the prepared SHA and release this lease before any push can start."""

        if re.fullmatch(r"[0-9a-f]{40,64}", commit_sha) is None:
            raise PublicationStoreError("prepared merge SHA is invalid")
        async with self._engine.begin() as connection:
            recorded = await connection.scalar(
                text(
                    f"""
                    UPDATE {self._table}
                       SET expected_merge_sha = :sha, version = version + 1,
                           lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
                     WHERE id = :id AND version = :version AND lease_owner = :owner
                       AND lease_expires_at > now() AND status IN ('launching', 'running')
                       AND publication_mode = 'base_conflict_merge' AND expected_merge_sha IS NULL
                       AND :sha <> base_sha AND :sha <> expected_prior_head
                 RETURNING version
                    """
                ),
                {
                    "id": publication_id,
                    "version": version,
                    "owner": self._lease_owner,
                    "sha": commit_sha,
                },
            )
        if recorded is None:
            raise PublicationStoreError("prepared merge publication CAS was lost")
        self._versions.pop(publication_id, None)

    async def is_terminal(self, publication_id: uuid.UUID) -> bool:
        async with self._engine.connect() as connection:
            row = (
                (
                    await connection.execute(
                        text(
                            f"""
                        SELECT status, patch_bytes IS NULL AS patch_cleared
                          FROM {self._table}
                         WHERE id = :id
                        """
                        ),
                        {"id": publication_id},
                    )
                )
                .mappings()
                .first()
            )
        if row is None:
            return True
        status = str(row["status"])
        return status in {"succeeded", "failed", "expired"} or (
            status == "denied" and bool(row["patch_cleared"])
        )

    async def mark_lineage_terminal(
        self,
        lineage_id: uuid.UUID,
        *,
        expected_version: int,
        expected_stored_head: str | None,
        state: str,
        pr_number: int,
        pr_url: str,
        head_sha: str,
        publication_id: uuid.UUID,
        expected_publication_version: int,
        lease_owner: str,
        first_parent_sha: str | None,
        second_parent_sha: str | None = None,
    ) -> None:
        """Persist exact terminal GitHub facts, accepting an identical replay."""

        if state not in {"merged", "closed"}:
            raise ValueError("publication lineage terminal state is invalid")
        if expected_stored_head is not None and (
            not isinstance(expected_stored_head, str)
            or re.fullmatch(r"[0-9a-f]{40,64}", expected_stored_head) is None
        ):
            raise ValueError("publication lineage expected head is invalid")
        if isinstance(pr_number, bool) or not isinstance(pr_number, int) or pr_number <= 0:
            raise ValueError("publication lineage pull request number is invalid")
        # The URL and number come from the API's code host read; they are
        # stored, not parsed, so any forge's pull request URL shape is valid.
        parsed_url = urlsplit(pr_url) if isinstance(pr_url, str) else None
        if (
            parsed_url is None
            or parsed_url.scheme != "https"
            or not parsed_url.hostname
            or parsed_url.username is not None
            or parsed_url.password is not None
            or len(pr_url) > 2048
            or any(char.isspace() for char in pr_url)
        ):
            raise ValueError("publication lineage pull request URL is invalid")
        if not isinstance(head_sha, str) or re.fullmatch(r"[0-9a-f]{40,64}", head_sha) is None:
            raise ValueError("publication lineage head is invalid")
        if first_parent_sha is not None and (
            not isinstance(first_parent_sha, str)
            or re.fullmatch(r"[0-9a-f]{40,64}", first_parent_sha) is None
        ):
            raise ValueError("publication lineage first parent is invalid")
        if (expected_stored_head is None) != (first_parent_sha is not None):
            raise PublicationStoreError("publication lineage terminal first parent is unproved")
        if not isinstance(lease_owner, str) or not lease_owner:
            raise ValueError("publication lineage lease owner is invalid")
        parameters = {
            "lineage_id": lineage_id,
            "expected_version": expected_version,
            "expected_stored_head": expected_stored_head,
            "state": state,
            "pr_number": pr_number,
            "pr_url": pr_url,
            "head_sha": head_sha,
            "publication_id": publication_id,
            "expected_publication_version": expected_publication_version,
            "lease_owner": lease_owner,
            "first_parent_sha": first_parent_sha,
            "second_parent_sha": second_parent_sha,
        }
        async with self._engine.begin() as connection:
            # The owning agent row first, the order agent deletion takes, so the
            # rule settlement below never deadlocks with it
            # (curie_internal.memory_rules lock order).
            await connection.execute(
                text(
                    f"""
                    SELECT a.id FROM "{self._schema}".agents a
                      JOIN {self._lineages} l ON l.agent_id = a.id
                     WHERE l.id = :lineage_id
                       FOR KEY SHARE OF a
                    """
                ),
                parameters,
            )
            publication = (
                await connection.execute(
                    text(
                        f"""
                        SELECT id FROM {self._table}
                         WHERE id = :publication_id
                           AND lineage_id = :lineage_id
                           AND version = :expected_publication_version
                           AND lease_owner = :lease_owner
                           AND lease_expires_at > now()
                           AND status IN ('approved', 'launching', 'running')
                           AND (
                             (publication_mode IS NULL AND CAST(:second_parent_sha AS text) IS NULL)
                             OR
                             (publication_mode = 'base_conflict_merge'
                              AND expected_prior_head = :expected_stored_head
                              AND (
                                (:head_sha = expected_prior_head
                                 AND CAST(:second_parent_sha AS text) IS NULL)
                                OR (:head_sha <> expected_prior_head
                                    AND expected_merge_sha = :head_sha
                                    AND base_sha = :second_parent_sha)
                              ))
                           )
                         FOR UPDATE
                        """
                    ),
                    parameters,
                )
            ).scalar_one_or_none()
            if publication is None:
                raise PublicationStoreError("publication lineage terminal CAS was lost")
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._lineages} l
                           SET status = :state,
                               pr_number = :pr_number,
                               pr_url = :pr_url,
                               head_sha = :head_sha,
                               base_sha = CASE WHEN l.head_sha IS NULL
                                           THEN :first_parent_sha ELSE l.base_sha END,
                               version = l.version + 1,
                               updated_at = now()
                          FROM {self._table} p
                         WHERE l.id = :lineage_id
                           AND l.status = 'open'
                           AND l.version = :expected_version
                           AND l.head_sha IS NOT DISTINCT FROM :expected_stored_head
                           AND p.id = :publication_id
                           AND p.lineage_id = l.id
                           AND p.version = :expected_publication_version
                           AND p.lease_owner = :lease_owner
                           AND p.lease_expires_at > now()
                           AND p.status IN ('approved', 'launching', 'running')
                           AND p.revision_number = l.latest_revision
                           AND (
                             (CAST(:first_parent_sha AS text) IS NOT NULL
                              AND l.head_sha IS NULL AND l.pr_number IS NULL
                              AND l.pr_url IS NULL AND l.base_sha = p.base_sha
                              AND p.expected_prior_head = p.base_sha)
                             OR
                             (CAST(:first_parent_sha AS text) IS NULL
                              AND l.head_sha IS NOT NULL AND l.pr_number = :pr_number
                              AND l.pr_url = :pr_url)
                           )
                     RETURNING l.version
                        """
                    ),
                    parameters,
                )
            ).scalar_one_or_none()
            if updated is not None:
                # Same transaction as the terminal write (ADR 0287 decision 5,
                # #5796): the merge promotes the lineage's newest rule
                # candidate, a close discards them. A replay never reaches here.
                await settle_lineage_candidates(
                    connection, lineage_id=lineage_id, terminal_state=state, schema=self._schema
                )
                return
            current = (
                (
                    await connection.execute(
                        text(
                            f"""
                        SELECT l.status, l.pr_number, l.pr_url, l.head_sha, l.base_sha,
                               l.latest_revision, p.revision_number
                          FROM {self._lineages} l
                          JOIN {self._table} p ON p.lineage_id = l.id
                         WHERE l.id = :lineage_id AND p.id = :publication_id
                         FOR UPDATE OF l
                        """
                        ),
                        parameters,
                    )
                )
                .mappings()
                .one_or_none()
            )
            if current is not None and (
                str(current["status"]) == state
                and current["pr_number"] == pr_number
                and current["pr_url"] == pr_url
                and current["head_sha"] == head_sha
                and current["latest_revision"] == current["revision_number"]
                and (first_parent_sha is None or current["base_sha"] == first_parent_sha)
            ):
                return
        raise PublicationStoreError("publication lineage terminal CAS was lost")

    async def complete(
        self, publication_id: uuid.UUID, *, outcome: str, pr_url: str | None
    ) -> None:
        await self.persist_result(
            publication_id,
            outcome=outcome,
            pr_url=pr_url,
            error=None,
            metadata_updated_at=None,
        )

    async def fail(self, publication_id: uuid.UUID, *, error: str) -> None:
        await self.persist_result(
            publication_id,
            outcome="failed",
            pr_url=None,
            error=error,
            metadata_updated_at=None,
        )

    async def persist_result(
        self,
        publication_id: uuid.UUID,
        *,
        outcome: str,
        pr_url: str | None,
        error: str | None,
        metadata_updated_at: datetime | None,
    ) -> None:
        """Persist the outcome and clear private work before any reply attempt.

        A published lineage head is never written here: the API advances it
        with verified GitHub identity first, so this CAS finds that outcome
        already terminal.
        """

        status = {
            "published": "succeeded",
            "succeeded": "succeeded",
            "denied": "denied",
            "expired": "expired",
            "failed": "failed",
        }.get(outcome)
        if status is None:
            raise ValueError(f"unsupported publication outcome {outcome!r}")
        await self._terminal_cas(
            publication_id,
            status=status,
            result_url=pr_url,
            error=error[:2000] if error else None,
            metadata_updated_at=metadata_updated_at,
        )

    async def pending_result(
        self, publication_id: uuid.UUID | None = None
    ) -> PublicationResult | None:
        """Lease one undelivered terminal result from the durable outbox."""

        id_filter = "AND p.id = :requested_id" if publication_id is not None else ""
        abandon_id_filter = "AND id = :requested_id" if publication_id is not None else ""
        statement = text(
            f"""
            SELECT p.id, p.approval_id, p.status, p.result_url, p.error, p.version,
                   p.result_delivery_attempts, p.reply_kind, p.reply_channel,
                   p.reply_placeholder, p.reply_endpoint, p.reply_adapter,
                   COALESCE(p.workspace_conversation_id, l.conversation_id)
                       AS workspace_conversation_id,
                   a.agent_id, a.conversation_id, a.resolved_by, a.resolution_note,
                   a.resolved_at
              FROM {self._table} p
              JOIN {self._approvals} a ON a.id = p.approval_id
              LEFT JOIN {self._lineages} l ON l.id = p.lineage_id
             WHERE p.status IN ('denied', 'expired', 'succeeded', 'failed')
               AND p.patch_bytes IS NULL
               AND (
                    p.approval_card_reported_at IS NOT NULL
                    OR p.approval_card_delivery_dead_lettered_at IS NOT NULL
               )
               AND (
                    p.status IN ('denied', 'expired')
                    OR p.resource_cleanup_completed_at IS NOT NULL
               )
               AND p.result_reported_at IS NULL
               AND p.result_delivery_dead_lettered_at IS NULL
               AND p.result_delivery_attempts < :max_attempts
               AND (p.lease_expires_at IS NULL OR p.lease_expires_at < now())
               {id_filter}
             ORDER BY p.terminal_at, p.id
             FOR UPDATE OF p SKIP LOCKED
             LIMIT 1
            """
        )
        params: dict[str, object] = {"max_attempts": self._result_max_attempts}
        if publication_id is not None:
            params["requested_id"] = publication_id
        async with self._engine.begin() as connection:
            # A terminal resolution that won before card delivery ever began
            # has no ambiguous external post to adopt. Abandon that card
            # atomically so the terminal result can proceed. Once delivery has
            # started, only the card outbox may report or dead-letter it.
            await connection.execute(
                text(
                    f"""
                    UPDATE {self._table}
                       SET approval_card_delivery_dead_lettered_at = now(),
                           approval_card_delivery_error =
                               'approval resolved before card delivery began',
                           approval_card_version = approval_card_version + 1,
                           updated_at = now()
                     WHERE status IN ('denied', 'expired', 'succeeded', 'failed')
                       AND approval_card_reported_at IS NULL
                       AND approval_card_delivery_dead_lettered_at IS NULL
                       AND approval_card_delivery_started_at IS NULL
                       {abandon_id_filter}
                    """
                ),
                params,
            )
            row = (await connection.execute(statement, params)).mappings().first()
            if row is None:
                return None
            result_id = uuid.UUID(str(row["id"]))
            updated = (
                (
                    await connection.execute(
                        text(
                            f"""
                        UPDATE {self._table}
                           SET lease_owner = :owner,
                               lease_expires_at = now() + :lease,
                               version = version + 1,
                               updated_at = now()
                         WHERE id = :id AND version = :version
                     RETURNING version, result_delivery_attempts
                        """
                        ),
                        {
                            "owner": self._lease_owner,
                            "lease": timedelta(seconds=self._lease_seconds),
                            "id": result_id,
                            "version": int(row["version"]),
                        },
                    )
                )
                .mappings()
                .first()
            )
            if updated is None:
                raise PublicationStoreError("publication result claim CAS was lost")
            version = int(updated["version"])
            self._result_versions[result_id] = version
            self._result_attempts[result_id] = int(updated["result_delivery_attempts"])
        status = str(row["status"])
        return PublicationResult(
            publication_id=result_id,
            approval_id=uuid.UUID(str(row["approval_id"])),
            agent_id=uuid.UUID(str(row["agent_id"])),
            workspace_conversation_id=str(row["workspace_conversation_id"]),
            outcome="published" if status == "succeeded" else status,
            pr_url=row["result_url"],
            error=row["error"],
            resolved_by=(str(row["resolved_by"]) if row["resolved_by"] is not None else None),
            resolution_note=(
                str(row["resolution_note"]) if row["resolution_note"] is not None else None
            ),
            # The row's naive UTC instant, made aware for the settled card.
            resolved_at=(
                row["resolved_at"].replace(tzinfo=UTC)
                if row["resolved_at"] is not None and row["resolved_at"].tzinfo is None
                else row["resolved_at"]
            ),
            target=ReplyTarget(
                kind=str(row["reply_kind"]),
                address=str(row["reply_channel"]),
                conversation_id=str(row["conversation_id"]),
                reply_ref=row["reply_placeholder"],
            ),
            route=TargetRoute(endpoint=row["reply_endpoint"], adapter=row["reply_adapter"]),
            attempt=int(updated["result_delivery_attempts"]),
            version=version,
        )

    async def mark_result_delivered(self, publication_id: uuid.UUID) -> None:
        """Acknowledge an outbox result only after the adapter accepted it."""

        await self._result_delivery_cas(publication_id, delivered=True, error=None)

    async def mark_outcome_history_ready(self, publication_id: uuid.UUID) -> None:
        """Release the thread fence only after transcript append succeeded."""

        version = self._result_versions.get(publication_id)
        if version is None:
            raise PublicationStoreError("publication result has no owned lease version")
        async with self._engine.begin() as connection:
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._table}
                           SET outcome_history_ready_at =
                                   COALESCE(outcome_history_ready_at, now()),
                               version = version + 1,
                               updated_at = now()
                         WHERE id = :id
                           AND status IN ('denied', 'expired', 'succeeded', 'failed')
                           AND lease_owner = :owner
                           AND version = :version
                     RETURNING version
                        """
                    ),
                    {
                        "id": publication_id,
                        "owner": self._lease_owner,
                        "version": version,
                    },
                )
            ).scalar_one_or_none()
        if updated is None:
            raise PublicationStoreError("publication outcome history acknowledgement CAS was lost")
        self._result_versions[publication_id] = int(updated)

    async def retry_result_delivery(self, publication_id: uuid.UUID, *, error: str) -> None:
        """Back off a failed result lease, dead-lettering at the delivery cap."""

        await self._result_delivery_cas(publication_id, delivered=False, error=error[:2000])

    async def _result_delivery_cas(
        self, publication_id: uuid.UUID, *, delivered: bool, error: str | None
    ) -> None:
        version = self._result_versions.get(publication_id)
        if version is None:
            raise PublicationStoreError("publication result has no owned lease version")
        attempt = self._result_attempts.get(publication_id)
        if attempt is None:
            raise PublicationStoreError("publication result has no owned lease attempt")
        retry_delay = timedelta(seconds=min(self._lease_seconds * (2 ** min(attempt, 6)), 3600))
        async with self._engine.begin() as connection:
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._table}
                           SET result_reported_at = CASE WHEN :delivered THEN now()
                                                        ELSE result_reported_at END,
                               result_delivery_attempts = CASE
                                   WHEN :delivered THEN result_delivery_attempts
                                   ELSE result_delivery_attempts + 1
                               END,
                               result_delivery_error = :error,
                               result_delivery_dead_lettered_at = CASE
                                   WHEN NOT :delivered
                                    AND result_delivery_attempts + 1 >= :max_attempts
                                   THEN now()
                                   ELSE result_delivery_dead_lettered_at
                               END,
                               lease_owner = NULL,
                               lease_expires_at = CASE
                                   WHEN :delivered THEN NULL
                                   ELSE now() + :retry_delay
                               END,
                               version = version + 1,
                               updated_at = now()
                         WHERE id = :id AND version = :version AND lease_owner = :owner
                           AND (NOT :delivered OR outcome_history_ready_at IS NOT NULL)
                     RETURNING version
                        """
                    ),
                    {
                        "delivered": delivered,
                        "error": error,
                        "max_attempts": self._result_max_attempts,
                        "retry_delay": retry_delay,
                        "id": publication_id,
                        "version": version,
                        "owner": self._lease_owner,
                    },
                )
            ).scalar_one_or_none()
        if updated is None:
            raise PublicationStoreError("publication result delivery CAS was lost")
        self._result_versions.pop(publication_id, None)
        self._result_attempts.pop(publication_id, None)

    async def claim_pending_cleanup(self) -> PublicationCleanupWork | None:
        """Lease one terminal publication resource cleanup without a retry cap."""

        async with self._engine.begin() as connection:
            row = (
                (
                    await connection.execute(
                        text(
                            f"""
                        SELECT id, resource_cleanup_version, publication_mode
                          FROM {self._table}
                         WHERE status IN ('succeeded', 'failed')
                           AND patch_bytes IS NULL
                           AND resource_cleanup_completed_at IS NULL
                           AND (
                                resource_cleanup_lease_expires_at IS NULL
                                OR resource_cleanup_lease_expires_at < now()
                           )
                         ORDER BY terminal_at, id
                         FOR UPDATE SKIP LOCKED
                         LIMIT 1
                        """
                        )
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                return None
            publication_id = uuid.UUID(str(row["id"]))
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._table}
                           SET resource_cleanup_lease_owner = :owner,
                               resource_cleanup_lease_expires_at = now() + :lease,
                               resource_cleanup_version = resource_cleanup_version + 1,
                               updated_at = now()
                         WHERE id = :id
                           AND resource_cleanup_completed_at IS NULL
                           AND resource_cleanup_version = :version
                     RETURNING resource_cleanup_version
                        """
                    ),
                    {
                        "owner": self._lease_owner,
                        "lease": timedelta(seconds=self._lease_seconds),
                        "id": publication_id,
                        "version": int(row["resource_cleanup_version"]),
                    },
                )
            ).scalar_one_or_none()
            if updated is None:
                raise PublicationStoreError("publication cleanup claim CAS was lost")
        version = int(updated)
        self._cleanup_versions[publication_id] = version
        return PublicationCleanupWork(
            publication_id=publication_id,
            version=version,
            conflict_merge=row["publication_mode"] == "base_conflict_merge",
        )

    async def mark_cleanup_completed(self, publication_id: uuid.UUID) -> None:
        """Acknowledge cleanup only after every deterministic resource is absent."""

        await self._cleanup_cas(publication_id, completed=True, error=None)

    async def retry_cleanup(self, publication_id: uuid.UUID, *, error: str) -> None:
        """Release failed cleanup for an unbounded future retry."""

        await self._cleanup_cas(publication_id, completed=False, error=error[:2000])

    async def _cleanup_cas(
        self, publication_id: uuid.UUID, *, completed: bool, error: str | None
    ) -> None:
        version = self._cleanup_versions.get(publication_id)
        if version is None:
            raise PublicationStoreError("publication cleanup has no owned lease version")
        async with self._engine.begin() as connection:
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._table}
                           SET resource_cleanup_completed_at = CASE
                                   WHEN :completed THEN now()
                                   ELSE resource_cleanup_completed_at
                               END,
                               resource_cleanup_error = :error,
                               resource_cleanup_lease_owner = NULL,
                               resource_cleanup_lease_expires_at = NULL,
                               resource_cleanup_version = resource_cleanup_version + 1,
                               updated_at = now()
                         WHERE id = :id
                           AND resource_cleanup_completed_at IS NULL
                           AND resource_cleanup_lease_owner = :owner
                           AND resource_cleanup_version = :version
                     RETURNING resource_cleanup_version
                        """
                    ),
                    {
                        "completed": completed,
                        "error": error,
                        "id": publication_id,
                        "owner": self._lease_owner,
                        "version": version,
                    },
                )
            ).scalar_one_or_none()
        if updated is None:
            raise PublicationStoreError("publication cleanup acknowledgement was lost")
        self._cleanup_versions.pop(publication_id, None)

    async def retry(self, publication_id: uuid.UUID, *, error: str) -> None:
        """Back off charged reconcile work, or dead-letter a reportable failure."""

        version = self._versions.get(publication_id)
        if version is None:
            raise PublicationStoreError("publication has no owned lease version")
        async with self._engine.begin() as connection:
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._table}
                           SET reconcile_attempts = reconcile_attempts + 1,
                               status = CASE WHEN reconcile_attempts + 1 >= :max_attempts
                                             THEN 'failed' ELSE status END,
                               error = :error,
                               patch_bytes = CASE WHEN reconcile_attempts + 1 >= :max_attempts
                                                  THEN NULL ELSE patch_bytes END,
                               terminal_at = CASE WHEN reconcile_attempts + 1 >= :max_attempts
                                                  THEN COALESCE(terminal_at, now())
                                                  ELSE terminal_at END,
                               reconcile_dead_lettered_at = CASE
                                   WHEN reconcile_attempts + 1 >= :max_attempts THEN now()
                                   ELSE reconcile_dead_lettered_at END,
                               lease_owner = NULL,
                               lease_expires_at = CASE
                                   WHEN reconcile_attempts + 1 >= :max_attempts THEN NULL
                                   ELSE now() + LEAST(
                                       make_interval(secs => 15 * power(2, reconcile_attempts)),
                                       make_interval(secs => 300)
                                   ) END,
                               version = version + 1,
                               updated_at = now()
                         WHERE id = :id AND version = :version AND lease_owner = :owner
                     RETURNING version
                        """
                    ),
                    {
                        "max_attempts": self._reconcile_max_attempts,
                        "error": error[:2000],
                        "id": publication_id,
                        "version": version,
                        "owner": self._lease_owner,
                    },
                )
            ).scalar_one_or_none()
        if updated is None:
            raise PublicationStoreError("publication retry CAS was lost")
        self._versions.pop(publication_id, None)

    async def release(self, publication_id: uuid.UUID) -> None:
        """Release an owned reconcile lease without charging an attempt.

        Used while the deterministic Job is still in flight, so the next pass
        observes it promptly instead of waiting out the lease.
        """

        version = self._versions.get(publication_id)
        if version is None:
            raise PublicationStoreError("publication has no owned lease version")
        async with self._engine.begin() as connection:
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._table}
                           SET lease_owner = NULL,
                               lease_expires_at = NULL,
                               version = version + 1,
                               updated_at = now()
                         WHERE id = :id AND version = :version AND lease_owner = :owner
                     RETURNING version
                        """
                    ),
                    {
                        "id": publication_id,
                        "version": version,
                        "owner": self._lease_owner,
                    },
                )
            ).scalar_one_or_none()
        if updated is None:
            raise PublicationStoreError("publication release CAS was lost")
        self._versions.pop(publication_id, None)

    async def _terminal_cas(
        self,
        publication_id: uuid.UUID,
        *,
        status: str,
        result_url: str | None,
        error: str | None,
        metadata_updated_at: datetime | None,
    ) -> None:
        version = self._versions.get(publication_id)
        if version is None:
            raise PublicationStoreError("publication has no owned lease version")
        async with self._engine.begin() as connection:
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._table}
                           SET status = :status,
                               result_url = :result_url,
                               error = :error,
                               metadata_updated_at = :metadata_updated_at,
                               patch_bytes = NULL,
                               lease_owner = NULL,
                               lease_expires_at = NULL,
                               terminal_at = COALESCE(terminal_at, now()),
                               version = version + 1,
                               updated_at = now()
                         WHERE id = :id
                           AND version = :version
                           AND lease_owner = :owner
                     RETURNING version
                        """
                    ),
                    {
                        "status": status,
                        "result_url": result_url,
                        "error": error,
                        "metadata_updated_at": metadata_updated_at,
                        "id": publication_id,
                        "version": version,
                        "owner": self._lease_owner,
                    },
                )
            ).scalar_one_or_none()
        if updated is None:
            if await self.is_terminal(publication_id):
                self._versions.pop(publication_id, None)
                return
            raise PublicationStoreError("publication terminal CAS was lost")
        self._versions.pop(publication_id, None)
