"""Snapshot ADR 0297 source provenance on approvals.

Expand only: existing releases ignore the new column. A row created from a
verified ``cat2`` preparation ticket stores its signed provenance; a flagged
row cannot be approved unless the stored acknowledgement names the exact
snapshotted revision, and a ticket nonce is single use per agent. The 0153
route lock also learns ``source_ticket_signer``: its owning route records the
registered tool only as an ordinary row carrying that signer's provenance, and
no other route records that tool.

Revision ID: 0201
Revises: 0200
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0201"
down_revision: str = "0200"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Frozen copy of ``models.APPROVAL_SOURCE_ACK_CHECK``.
_SOURCE_ACK_CHECK = (
    "(source_provenance IS NULL OR status <> 'approved' "
    "OR (source_provenance ->> 'ai_transcribed') = 'false' "
    "OR (proof_source_ack ->> 'source_revision') = (source_provenance ->> 'source_revision')"
    ") IS TRUE"
)

# 0153's ``enforce_approver_ticket_route_lock`` extended to a source signer route.
_ROUTE_LOCK_FUNCTION = """
CREATE OR REPLACE FUNCTION curie.enforce_approver_ticket_route_lock()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    stored_routes jsonb;
    entry record;
    registration jsonb;
    live text;
    owned boolean := false;
    signer boolean;
    created boolean;
BEGIN
    created := NEW.purpose = 'session';
    IF NEW.selection_mode = 'dynamic' AND NEW.status = 'approved' THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'dynamic_selection_unavailable: a dynamic approval cannot be approved '
                || 'until its selected approver set is enforced at answer time';
    END IF;
    SELECT approval_routes INTO stored_routes FROM curie.agents WHERE id = NEW.agent_id;
    IF jsonb_typeof(stored_routes) = 'object' THEN
        FOR entry IN SELECT key, value FROM jsonb_each(stored_routes) LOOP
            CONTINUE WHEN jsonb_typeof(entry.value) IS DISTINCT FROM 'object'
                OR ((entry.value -> 'approver_ticket') IS NULL
                    AND (entry.value -> 'source_ticket_signer') IS NULL);
            -- A route holding both keys keeps the selector rules, which no
            -- source provenance row satisfies: it fails closed.
            signer := (entry.value -> 'approver_ticket') IS NULL;
            registration := COALESCE(
                entry.value -> 'approver_ticket', entry.value -> 'source_ticket_signer'
            );
            IF jsonb_typeof(registration -> 'connector') IS DISTINCT FROM 'string'
               OR jsonb_typeof(registration -> 'tool') IS DISTINCT FROM 'string' THEN
                CONTINUE WHEN NOT created;
                RAISE EXCEPTION USING
                    ERRCODE = '23514',
                    MESSAGE = 'approver_ticket_state_invalid: a stored approver_ticket '
                        || 'registration of this agent has no connector or tool';
            END IF;
            live := 'mcp__' || (registration ->> 'connector') || '__' || (registration ->> 'tool');
            IF NEW.route <> '' AND NEW.route = entry.key THEN
                owned := true;
                CONTINUE WHEN NOT created;
                IF NEW.granted_tool IS DISTINCT FROM live THEN
                    RAISE EXCEPTION USING
                        ERRCODE = '23514',
                        MESSAGE = 'approval_ticket_route_mismatch: a route that registers an '
                            || 'approver_ticket records only its registered tool';
                END IF;
                IF signer THEN
                    IF NEW.selection_mode IS DISTINCT FROM 'ordinary'
                       OR jsonb_typeof(NEW.source_provenance) IS DISTINCT FROM 'object'
                       OR NEW.source_provenance ->> 'registration'
                           IS DISTINCT FROM 'source_ticket_signer'
                       OR NEW.source_provenance ->> 'connector'
                           IS DISTINCT FROM registration ->> 'connector'
                       OR NEW.source_provenance ->> 'tool'
                           IS DISTINCT FROM registration ->> 'tool' THEN
                        RAISE EXCEPTION USING
                            ERRCODE = '23514',
                            MESSAGE = 'approval_ticket_required: a registered '
                                || 'source_ticket_signer tool is recorded only with its '
                                || 'signed source provenance';
                    END IF;
                ELSIF NEW.selection_mode IS DISTINCT FROM 'dynamic'
                   OR NEW.selection_connector IS DISTINCT FROM registration ->> 'connector'
                   OR NEW.selection_tool IS DISTINCT FROM registration ->> 'tool' THEN
                    RAISE EXCEPTION USING
                        ERRCODE = '23514',
                        MESSAGE = 'approval_ticket_required: a registered approver_ticket tool '
                            || 'is recorded only as a dynamic approval for that tool';
                END IF;
            ELSIF created AND NEW.granted_tool = live THEN
                RAISE EXCEPTION USING
                    ERRCODE = '23514',
                    MESSAGE = 'approval_route_locked: a registered ticket tool is '
                        || 'recorded only on its owning route';
            END IF;
        END LOOP;
    END IF;
    IF NOT owned AND (
        NEW.selection_mode = 'dynamic'
        OR (created AND (NEW.granted_arguments -> 'approval_ticket') IS NOT NULL)
    ) THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'approval_ticket_unregistered: a ticket or dynamic approval needs a '
                || 'route that registers an approver_ticket or a source_ticket_signer';
    END IF;
    RETURN NEW;
END;
$$
"""
# Frozen copy of the 0153 function, restored on downgrade.
_ROUTE_LOCK_FUNCTION_0153 = """
CREATE OR REPLACE FUNCTION curie.enforce_approver_ticket_route_lock()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    stored_routes jsonb;
    entry record;
    registration jsonb;
    live text;
    owned boolean := false;
    created boolean;
BEGIN
    created := NEW.purpose = 'session';
    IF NEW.selection_mode = 'dynamic' AND NEW.status = 'approved' THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'dynamic_selection_unavailable: a dynamic approval cannot be approved '
                || 'until its selected approver set is enforced at answer time';
    END IF;
    SELECT approval_routes INTO stored_routes FROM curie.agents WHERE id = NEW.agent_id;
    IF jsonb_typeof(stored_routes) = 'object' THEN
        FOR entry IN SELECT key, value FROM jsonb_each(stored_routes) LOOP
            CONTINUE WHEN jsonb_typeof(entry.value) IS DISTINCT FROM 'object'
                OR (entry.value -> 'approver_ticket') IS NULL;
            registration := entry.value -> 'approver_ticket';
            IF jsonb_typeof(registration -> 'connector') IS DISTINCT FROM 'string'
               OR jsonb_typeof(registration -> 'tool') IS DISTINCT FROM 'string' THEN
                CONTINUE WHEN NOT created;
                RAISE EXCEPTION USING
                    ERRCODE = '23514',
                    MESSAGE = 'approver_ticket_state_invalid: a stored approver_ticket '
                        || 'registration of this agent has no connector or tool';
            END IF;
            live := 'mcp__' || (registration ->> 'connector') || '__' || (registration ->> 'tool');
            IF NEW.route <> '' AND NEW.route = entry.key THEN
                owned := true;
                CONTINUE WHEN NOT created;
                IF NEW.granted_tool IS DISTINCT FROM live THEN
                    RAISE EXCEPTION USING
                        ERRCODE = '23514',
                        MESSAGE = 'approval_ticket_route_mismatch: a route that registers an '
                            || 'approver_ticket records only its registered tool';
                END IF;
                IF NEW.selection_mode IS DISTINCT FROM 'dynamic'
                   OR NEW.selection_connector IS DISTINCT FROM registration ->> 'connector'
                   OR NEW.selection_tool IS DISTINCT FROM registration ->> 'tool' THEN
                    RAISE EXCEPTION USING
                        ERRCODE = '23514',
                        MESSAGE = 'approval_ticket_required: a registered approver_ticket tool '
                            || 'is recorded only as a dynamic approval for that tool';
                END IF;
            ELSIF created AND NEW.granted_tool = live THEN
                RAISE EXCEPTION USING
                    ERRCODE = '23514',
                    MESSAGE = 'approval_route_locked: a registered approver_ticket tool is '
                        || 'recorded only on its owning route';
            END IF;
        END LOOP;
    END IF;
    IF NOT owned AND (
        NEW.selection_mode = 'dynamic'
        OR (created AND (NEW.granted_arguments -> 'approval_ticket') IS NOT NULL)
    ) THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'approval_ticket_unregistered: a ticket or dynamic approval needs a '
                || 'route that registers an approver_ticket';
    END IF;
    RETURN NEW;
END;
$$
"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15s'")
    op.execute(
        "ALTER TABLE curie.approvals ADD COLUMN source_provenance jsonb, "
        "ADD CONSTRAINT approvals_source_ack_required_ck CHECK " + f"({_SOURCE_ACK_CHECK})"
    )
    op.execute(
        "CREATE UNIQUE INDEX approvals_source_nonce_key ON curie.approvals "
        "(agent_id, (source_provenance ->> 'nonce')) WHERE source_provenance IS NOT NULL"
    )
    op.execute(_ROUTE_LOCK_FUNCTION)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15s'")
    op.execute(_ROUTE_LOCK_FUNCTION_0153)
    op.execute("DROP INDEX curie.approvals_source_nonce_key")
    op.execute(
        "ALTER TABLE curie.approvals DROP CONSTRAINT approvals_source_ack_required_ck, "
        "DROP COLUMN source_provenance"
    )
