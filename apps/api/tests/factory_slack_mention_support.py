"""Database fixtures for both readers of the factory Slack mention vectors."""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from curie_api.models import DEFAULT_TENANT_ID

VECTORS = Path(__file__).resolve().parents[3] / "tests/vectors/factory_slack_mentions.json"
IDENTITY = "factory-mention-vectors"


def mention_cases() -> list[Any]:
    return [pytest.param(case, id=case["name"]) for case in json.loads(VECTORS.read_text())]


def seed_principal(execute: Callable[[str, dict[str, Any]], object], role: str) -> uuid.UUID:
    principal = uuid.uuid4()
    execute(
        "INSERT INTO curie.principals (id, tenant_id, idp_subject, type) "
        "VALUES (:principal, :tenant, :subject, 'human')",
        {
            "tenant": DEFAULT_TENANT_ID,
            "principal": principal,
            "subject": f"acme-{role}-{principal}",
        },
    )
    return principal


def seed_identity_graph(
    execute: Callable[[str, dict[str, Any]], object],
    work_item_id: uuid.UUID,
    case: dict[str, Any],
    *,
    identity: str = IDENTITY,
    owner: uuid.UUID | None = None,
) -> None:
    installation = uuid.uuid4()
    context = {
        "tenant": DEFAULT_TENANT_ID,
        "identity": identity,
        "installation": installation,
        "workspace": f"T{uuid.uuid4().hex.upper()}",
    }
    execute(
        "INSERT INTO curie.provider_installations (id, tenant_id, provider, external_account_id) "
        "VALUES (:installation, :tenant, 'slack', :workspace)",
        context,
    )
    execute(
        "INSERT INTO curie.channel_identities "
        "(id, tenant_id, provider, name, provider_installation_id) "
        "VALUES (:row, :tenant, 'slack', :identity, :installation) "
        "ON CONFLICT (tenant_id, provider, name) DO UPDATE "
        "SET provider_installation_id = EXCLUDED.provider_installation_id",
        {**context, "row": uuid.uuid4()},
    )
    namespace = uuid.uuid4()
    execute(
        "INSERT INTO curie.identity_namespaces (id, tenant_id, provider, kind, key, status) "
        "VALUES (:ns, :tenant, 'slack', 'slack_workspace', :workspace, :status)",
        {**context, "ns": namespace, "status": case.get("status", "active")},
    )
    requester = seed_principal(execute, "requester")
    execute(
        "UPDATE curie.work_items SET requester_principal_id = :requester WHERE id = :item",
        {"item": work_item_id, "requester": requester},
    )
    for role, user, revoked in case.get("links", []):
        principal = owner if role == "owner" else requester
        assert principal is not None
        execute(
            "INSERT INTO curie.identity_links (id, tenant_id, identity_namespace_id, "
            "provider_native_id, principal_id, verification_source, created_by_principal_id, "
            "revoked_at) VALUES (:row, :tenant, :ns, :user, :principal, 'admin_mapped', "
            ":principal, CASE WHEN :revoked THEN now() END)",
            {
                **context,
                "row": uuid.uuid4(),
                "ns": namespace,
                "user": user,
                "principal": principal,
                "revoked": revoked,
            },
        )
