"""Agents and their versions."""

import functools
import json
import re
import tempfile
import uuid
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, NoReturn

from aci_protocol.turn import route_identity
from curie_channel_gateway.read_transport import GatewayError
from curie_connector_auth import ProofRefused
from curie_protected_hooks.source_policy_sql import (
    SourceGate,
    SourceGateInvalid,
    SourceSnapshotUnavailable,
    ensure_source_gate_live,
)
from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from plugin_format import connector_lock, connector_render
from plugin_format.connector_render import AmbiguousObjectName, ConnectorProof
from plugin_format.deploy_targets import connectors_for_agent, restrict_connectors
from pydantic import BaseModel
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError, IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.concurrency import run_in_threadpool

from curie_api.crud import agents as crud_agents
from curie_api.crud import channels as crud_channels
from curie_api.crud import deployments as crud_deployments
from curie_api.crud import hosted_connectors as crud_hosted_connectors
from curie_api.crud import versions as crud_versions
from curie_api.forges.registry import ForgeRegistry, forges_registry
from curie_api.forges.surfaces import TRACKER_SURFACE_KINDS, SurfaceUnconfigured, resolve_surface
from curie_api.schemas.action_executions import DIGEST_PATTERN
from curie_api.schemas.agents import AgentCreate, AgentOut, AgentUpdate, enforce_behavior_packs_size
from curie_api.schemas.channels import (
    BUILTIN_CLUSTER_MESSAGE_ADAPTER,
    ChannelApproversWrite,
    ChannelBindingPatch,
    ChannelBindingWrite,
    ChannelCallersWrite,
    ChannelRouteWrite,
    validate_allowed_callers,
)
from curie_api.schemas.connectors import (
    ConnectorPeerCredentialRegister,
    ConnectorProxyIdentitySpec,
    ConnectorProxyKeyRegister,
    ConnectorStateTokenOut,
    ConnectorStateTokenRequest,
    ConnectorStateTokenRevokeOut,
    ConnectorStateTokenRevokeRequest,
    HostedConnectorProofUpdate,
    HostedConnectorRegistrationOut,
)
from curie_api.schemas.deployments import ConnectorManifests
from curie_api.schemas.versions import BundleFile, BundleFiles, VersionCreate, VersionOut

from .. import approver_tickets, bundles, deploy, hook_signing
from ..action_forward import RESTORE_TOOL
from ..approver_dm import dm_route
from ..auth import AdministrativeActor, CallerTenantDep, require_administrator
from ..config import Settings, get_settings
from ..connector_decisions import approval_proof_tools
from ..connector_proofs import (
    ConnectorProofSigner,
    agent_subject,
    connector_audience,
    exchange_audience,
)
from ..deps import SessionDep, StoreDep
from ..e2e_connector import prepare_connectors
from ..identities import gateway_client
from ..models import (
    Agent,
    AgentChannel,
    AgentVersion,
    ConnectorCapability,
    HostedConnectorRegistration,
)
from ..publication_policy import PublicationPolicyConflict
from ..runner_resources import RunnerResourcesError, quota_refusal
from ..storage import ObjectStore
from . import state as state_router


def _carries_secret_input(error: dict[str, Any]) -> bool:
    """Whether a validation error's ``input`` can hold connector secret values.

    The ``secrets`` field's own errors carry the whole submitted map; an error
    on the body itself carries the whole body, which may include that map. A
    body FastAPI cannot read as an object (``text/plain``, a JSON list or
    string, a form, no content type) arrives as raw text or a list, so every
    error located at the body itself is redacted, whatever its ``input`` is.
    """

    loc = tuple(error.get("loc", ()))
    if loc[:2] == ("body", "secrets") or loc == ("body",):
        return True
    value = error.get("input")
    return isinstance(value, dict) and "secrets" in value


class _SecretRedactingRoute(APIRoute):
    """Answer a body validation failure without echoing secret values.

    FastAPI's default 422 echoes pydantic's ``input``. For the agent
    ``secrets`` map that is every submitted value, so a refused create or
    update (a reserved name, an empty value, or a reserved snapshot sealing
    key, @spec ACTION-EXECUTOR-16) would print them into any client or proxy
    log of the error body. The same redaction the provider-installation and
    channel-identity routers apply, narrowed to the errors that can hold those
    values: every other error keeps FastAPI's default shape.
    """

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def redacting_handler(request: Request) -> Response:
            try:
                return await handler(request)
            except RequestValidationError as exc:
                errors = list(exc.errors())
                if not any(_carries_secret_input(error) for error in errors):
                    raise
                detail = [
                    {key: value for key, value in error.items() if key != "input"}
                    if _carries_secret_input(error)
                    else error
                    for error in errors
                ]
                return JSONResponse(
                    {"detail": jsonable_encoder(detail)},
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                )

        return redacting_handler


router = APIRouter(
    prefix="/agents",
    tags=["agents"],
    dependencies=[Depends(require_administrator)],
    route_class=_SecretRedactingRoute,
)


class HookSecretOut(BaseModel):
    secret: str

# Postgres SQLSTATE for a unique_violation. asyncpg exposes it (and the
# violated constraint's name) as plain attributes on the wrapped driver
# exception -- there is no psycopg-style `.diag` namespace.
_UNIQUE_VIOLATION = "23505"

# The real unique constraints an agent write can violate -- on `agents` and on
# its `agent_channels` binding (from the alembic migrations) -- mapped to the
# human message for each. Any other unique violation falls back to a generic
# message.
_UNIQUE_CONSTRAINT_MESSAGES = {
    "agents_name_key": "an agent with that name already exists",
    # ix_agents_repo_full_name stopped being unique in 0018 (ADR-0091): one
    # repository builds many agents now. The mapping is kept because a
    # pre-0018 database still has the unique index, and an operator hitting it
    # deserves the actionable message rather than the generic fallback. It
    # names the fix, since the constraint is no longer intended behaviour.
    "ix_agents_repo_full_name": (
        "an agent for that repository already exists. One repository may build "
        "several agents (ADR-0091) -- run `alembic upgrade head` to apply "
        "migration 0018, which drops this constraint"
    ),
    # #38: one agent per channel ROUTE, carried onto `agent_channels` by
    # migration 0021 and widened from the address alone to the `(kind, address)`
    # pair by 0023, once the worker's resolver started routing on the pair too
    # (ADR-0096 phase 2). Without this the create succeeded and the second agent
    # was silently shadowed by the resolver at runtime. Stated without the word
    # "Slack" since ADR-0096: the invariant, and the shadowing it prevents,
    # belong to every channel kind. 0070 replaced this key; kept for its wording
    # on a database that still has it.
    "agent_channels_kind_address_key": (
        "another agent is already bound to that channel kind and address; one "
        "agent per route (move or delete the other agent, or pick another "
        "address)"
    ),
    # Migration 0070's key: the route is the triple (ADR-0168 decision 3),
    # widened by the trigger label in 0105 (#4361).
    "agent_channels_route_key": (
        "another agent is already bound to that channel kind and address under that "
        "identity and trigger label; one agent per route (bind another identity or "
        "label, move or delete the other agent, or pick another address)"
    ),
    # No entry for `agent_channels_agent_id_key`: migration 0030 drops that
    # constraint (ADR-0118), so its message can never fire again, and it said
    # the opposite of what this API now does. A dead entry is worse than none --
    # it reads as a protection. The route keys above are the only binding
    # conflicts left.
}


def _driver_diag(exc: IntegrityError, attr: str) -> str | None:
    """Read an asyncpg diagnostic field, walking the `__cause__` chain.

    asyncpg surfaces `sqlstate` on SQLAlchemy's DBAPI wrapper (`exc.orig`) but
    exposes `constraint_name` only on the underlying `asyncpg` error one link
    down the `__cause__` chain. Walk both so either shape resolves; guard
    against a cyclic chain.
    """
    obj = getattr(exc, "orig", None)
    seen: set[int] = set()
    while obj is not None and id(obj) not in seen:
        seen.add(id(obj))
        value = getattr(obj, attr, None)
        if value is not None:
            return str(value)
        obj = getattr(obj, "__cause__", None)
    return None


def classify_integrity_error(exc: IntegrityError) -> tuple[int, str] | None:
    """Map a caller-caused constraint violation to a `(status, message)` pair.

    A genuine unique_violation (SQLSTATE 23505) is a caller conflict (409). A
    NOT NULL, FK or check violation is a server fault and must surface as a
    500, so this returns `None` for those (the caller re-raises): the write
    schemas refuse every shape `agent_channels_route_ck` covers before the
    database sees it. The human message is
    chosen by the violated constraint's name from asyncpg's structured fields,
    not by substring-matching the stringified driver error.
    """
    sqlstate = _driver_diag(exc, "sqlstate")
    constraint_name = _driver_diag(exc, "constraint_name")
    if sqlstate != _UNIQUE_VIOLATION:
        return None
    message = "agent violates a uniqueness constraint"
    if constraint_name is not None:
        message = _UNIQUE_CONSTRAINT_MESSAGES.get(constraint_name, message)
    return status.HTTP_409_CONFLICT, message


def _resolve_surface_or_422(registry: ForgeRegistry, kind: str, address: str) -> None:
    """Refuse a tracker surface no configured tracker serves (#4397 decision 3).

    A ``gitlab`` or ``jira`` location must be configured before it is bound; a
    ``github`` surface always resolves. Every other kind passes untouched.
    """

    if kind not in TRACKER_SURFACE_KINDS:
        return
    try:
        resolve_surface(registry, kind, address)
    except SurfaceUnconfigured as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc


@router.post("", response_model=AgentOut, status_code=status.HTTP_201_CREATED)
async def create_agent(
    data: AgentCreate, session: SessionDep, tenant_id: CallerTenantDep
) -> AgentOut:
    # Reject oversized behavior packs (#936) before we touch the DB.
    if data.behavior_packs is not None:
        enforce_behavior_packs_size(data.behavior_packs)
    # ADR 0271 decision 6: a route's separation is written only by the
    # versioned, audited route write, and enabling it needs one of the agent's
    # bindings in an operator receiver registration, which a binding created by
    # this request cannot be.
    if data.approval_routes is not None and any(
        binding.separation is not None for binding in data.approval_routes.values()
    ):
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "separation cannot be set when an agent is created: create the agent, then "
            "write it with PATCH approval_routes and approval_routes_expected_version",
        )
    # ADR 0272 decision 1: an approver_dm resolution needs the route's selector
    # registration and a registered receiver, both judged only by the
    # versioned PATCH route write.
    if data.approval_routes is not None and any(
        dm_route(binding) is not None for binding in data.approval_routes.values()
    ):
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            {
                "code": crud_agents.APPROVER_DM_STATIC_ROUTE,
                "message": "an approver_dm resolution cannot be set when an agent is created: "
                "create the agent, register its approver_ticket selector, then write the "
                "route with PATCH approval_routes and approval_routes_expected_version",
            },
        )
    # name and repo_full_name are unique. A collision is a caller conflict (409),
    # not a server fault: catch the DB IntegrityError and map it, rather than
    # letting it bubble as an opaque 500. A non-unique violation (NOT NULL, FK)
    # is a genuine server fault -- re-raise it so it surfaces as a 500.
    channel = data.channel
    registry = forges_registry(get_settings())
    _resolve_surface_or_422(registry, channel.kind, channel.address)
    try:
        await crud_channels.refuse_routeless_pair_sharing(
            session, None, channel.kind, channel.address, channel.adapter
        )
        # Under the pair lock, in the transaction the create commits (#4361).
        await crud_channels.refuse_label_overlap(
            session,
            registry,
            None,
            channel.kind,
            channel.address,
            channel.trigger_label,
            tenant_id=tenant_id,
        )
        agent = await crud_agents.create_agent(session, data, tenant_id=tenant_id)
    except (crud_channels.RoutelessPairShared, crud_channels.LabelOverlap) as exc:
        await session.rollback()
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
    except IntegrityError as exc:
        await session.rollback()
        classified = classify_integrity_error(exc)
        if classified is None:
            raise
        status_code, message = classified
        raise HTTPException(status_code, message) from exc
    return AgentOut.model_validate(agent)


@router.get("", response_model=list[AgentOut])
async def list_agents(session: SessionDep, tenant_id: CallerTenantDep) -> list[AgentOut]:
    agents = await crud_agents.list_agents(session, tenant_id=tenant_id)
    return [AgentOut.model_validate(a) for a in agents]


@router.get("/{agent_id}", response_model=AgentOut)
async def get_agent(
    agent_id: uuid.UUID, session: SessionDep, tenant_id: CallerTenantDep
) -> AgentOut:
    agent = await crud_agents.get_agent(session, agent_id, tenant_id=tenant_id)
    if agent is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
    return AgentOut.model_validate(agent)


@router.get("/{agent_id}/hook-secret", response_model=HookSecretOut)
async def get_hook_secret(
    agent_id: uuid.UUID,
    session: SessionDep,
    response: Response,
    request: Request,
    tenant_id: CallerTenantDep,
) -> HookSecretOut:
    # @spec PROTECTED-HOOK-SOURCE-2/5.
    try:
        tid = tenant_id
        if tid is not None:
            visible = await session.scalar(
                select(Agent.id).where(Agent.id == agent_id, Agent.tenant_id == tid)
            )
            await session.rollback()
            if visible is None:
                raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
        gate = getattr(request.app.state, "source_gate", None)
        if not isinstance(gate, SourceGate):
            raise SourceSnapshotUnavailable("source_gate_unavailable")
        async with gate.hold(agent_id) as held:
            agent = await crud_agents.get_agent(session, agent_id, tenant_id=tenant_id)
            if agent is None:
                raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
            counter = agent.hook_generation
            if type(counter) is not int or not 0 <= counter <= 2**31 - 1:
                raise SourceSnapshotUnavailable("invalid_source_state")
            await ensure_source_gate_live(held)
            response.headers["Cache-Control"] = "no-store"
            return HookSecretOut(
                secret=hook_signing.derive(
                    get_settings().api_key,
                    agent_id=str(agent.id),
                    generation=counter,
                )
            )
    except (SourceGateInvalid, SourceSnapshotUnavailable, SQLAlchemyError):
        raise HTTPException(503, "authority_unavailable") from None


@router.patch("/{agent_id}", response_model=AgentOut)
async def update_agent(
    agent_id: uuid.UUID,
    data: AgentUpdate,
    session: SessionDep,
    store: StoreDep,
    request: Request,
    tenant_id: CallerTenantDep,
) -> AgentOut:
    # No binding key here since ADR-0118: an agent may hold several bindings, so
    # "move the agent's channel" has no referent and the write surface is the
    # `/agents/{agent_id}/channels` subresource below. A caller still sending the
    # retired key is refused by the schema (422), never ignored.
    agent = await crud_agents.get_agent(session, agent_id, tenant_id=tenant_id)
    if agent is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
    # ADR 0270 decision 1 (@spec CONNECTOR-REQUESTER-1). The schema has already
    # refused a flag write sharing the request with any other field, so this
    # compare-and-set is the request's only write and returns before any other
    # field block runs.
    if "connector_requester_identity" in data.model_fields_set:
        assert data.connector_requester_identity is not None
        assert data.connector_requester_identity_expected_version is not None
        try:
            agent = await crud_agents.update_agent_connector_requester_identity(
                session,
                agent,
                enabled=data.connector_requester_identity,
                expected_version=data.connector_requester_identity_expected_version,
                runtime=getattr(request.app.state, "http_identity_runtime", None),
            )
        except crud_agents.RequesterIdentityRefused as exc:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_ENTITY, {"code": exc.code, "message": str(exc)}
            ) from exc
        except crud_agents.RequesterIdentityConflict as exc:
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                {"code": crud_agents.REQUESTER_IDENTITY_VERSION_CONFLICT, "message": str(exc)},
            ) from exc
        return AgentOut.model_validate(agent)
    # The declared/bound approval-route join, judged BEFORE the first mutation
    # (#2436). A write to `approval_routes` is a full replacement (`--route`,
    # `--routes-from` and `--clear-routes` all replace the whole map), so
    # dropping a route a live bundle declares strands the human its gate exists
    # to reach exactly as effectively as a bad deploy does; ADR-0050's bounded
    # residual has to hold on this side of the join too.
    #
    # It is a PREFLIGHT rather than a check beside the write further down
    # because the field blocks below commit through independently committing
    # helpers, so a refusal placed at the `approval_routes` block would leave
    # `model`, `thinking`, `memory` and `approval_required_tools` persisted from
    # a request this handler answered 422.
    #
    # EVERY active row is judged, in both environments: git-flow appends a new
    # active row per push without superseding older ones and `end_deployment`
    # stops exactly one row, so several coexist and the worker boots from an
    # ordering over all of them. Rows sharing a version share one bundle object,
    # so `list_active_deployment_versions` collapses them to one version each --
    # which turns the common case of repeated pushes of one version into a
    # single fetch.
    if data.approval_routes is not None:
        proposed = {name: b.model_dump() for name, b in data.approval_routes.items()}
        # ADR 0272 decision 1: refuse an undeliverable approver_dm resolution
        # early too, in the order the locked write judges it, which repeats the
        # check authoritatively under the agent row lock.
        try:
            await crud_agents.check_approver_dm_routes(
                session, agent, proposed,
                runtime=getattr(request.app.state, "http_identity_runtime", None),
            )
        except crud_agents.ApprovalRoutesRefused as exc:
            raise HTTPException(exc.status, {"code": exc.code, "message": str(exc)}) from exc
        # ADR 0271 decision 1: refuse a selector write early, before any field
        # commits; `update_agent_approval_routes` repeats the version checks
        # under the agent row lock, where they are authoritative.
        _preflight_selector_write(agent, data, proposed)
        versions = await crud_deployments.list_active_deployment_versions(session, agent_id)
        if not versions and approver_tickets.has_ticket_authority(proposed):
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_ENTITY,
                {
                    "code": approver_tickets.NO_SERVING_BUNDLE,
                    "message": "an approver_ticket registration needs at least one active "
                    "deployment whose bundle gates the registered connector tool on its route",
                },
            )
        for version in versions:
            try:
                await deploy.check_approval_route_bindings(store, version, proposed)
            except deploy.BundleTooLarge as exc:
                # Learning what a live bundle declares means extracting it, so
                # this preflight inherits the caps question even when the write
                # keeps every declared route bound. Unlike `POST /deployments`,
                # nothing here calls `revalidate_stored_bundle` first, so this is
                # where an over-cap stored bundle surfaces -- as the same
                # actionable 422 that endpoint returns (ADR-0059 decision 3),
                # never a 500.
                raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
            except deploy.ApprovalRoutesUnbound as exc:
                raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
            except approver_tickets.BundleGateMismatch as exc:
                raise HTTPException(
                    status.HTTP_422_UNPROCESSABLE_ENTITY, {"code": exc.code, "message": str(exc)}
                ) from exc
    # Same preflight shape (#3209). The helpers below each commit on their own,
    # so a quota refusal after `model` or `thinking` would persist those fields
    # on a request this handler answered 422.
    if "runner_resources" in data.model_fields_set and data.runner_resources is not None:
        settings = get_settings()
        try:
            refusal = quota_refusal(
                data.runner_resources,
                requests_cpu=settings.sandbox_quota_requests_cpu,
                requests_memory=settings.sandbox_quota_requests_memory,
                limits_cpu=settings.sandbox_quota_limits_cpu,
                limits_memory=settings.sandbox_quota_limits_memory,
            )
        except RunnerResourcesError as exc:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
        if refusal is not None:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, refusal)
    # Presence, not truthiness (#1310). `is not None` conflates "the client did
    # not mention this field" with "the client explicitly sent null", so setting
    # either override used to be a one-way door: nothing could put it back to the
    # platform default. `model_fields_set` carries exactly the keys the request
    # actually contained, which is the distinction the API's own semantics rest
    # on. Both nullable overrides get it -- they are the same seam, and fixing
    # one beside the other would leave the sibling broken on an adjacent line.
    sent = data.model_fields_set
    if {"factory_slack_channel", "factory_public_slack_channel"} & sent:
        public = "factory_public_slack_channel" in sent
        if public and "factory_slack_channel" in sent:
            raise HTTPException(422, {"code": "specify_one_factory_slack_destination"})
        channel = data.factory_public_slack_channel if public else data.factory_slack_channel
        identity = None
        try:
            if public and channel is not None:
                identity = await crud_agents.factory_slack_binding(session, agent.id, channel)
                gateway = gateway_client(get_settings(), request.app.state.http_client)
                if gateway is None:
                    raise HTTPException(503, {"code": "factory_slack_visibility_unavailable"})
                if not await gateway.verify_public_channel(identity, channel):
                    raise HTTPException(422, {"code": "factory_slack_channel_not_public"})
            agent = await crud_agents.update_agent_factory_slack_channel(
                session, agent, channel, public=public, verified_identity=identity
            )
        except GatewayError:
            raise HTTPException(503, {"code": "factory_slack_visibility_unavailable"}) from None
        except crud_agents.FactorySlackDestinationConflict:
            raise HTTPException(409, {"code": "factory_public_slack_channel_set"}) from None
        except crud_agents.FactorySlackChannelUnbound:
            raise HTTPException(
                status.HTTP_409_CONFLICT, {"code": "factory_slack_channel_unbound"}
            ) from None
    if "model" in sent:
        agent = await crud_agents.update_agent_model(session, agent, data.model)
    if "reviewer_model" in sent:
        agent = await crud_agents.update_agent_reviewer_model(session, agent, data.reviewer_model)
    if "thinking" in sent:
        agent = await crud_agents.update_agent_thinking(session, agent, data.thinking)
    if "execution_deadline_seconds" in sent:
        agent = await crud_agents.update_agent_execution_deadline(
            session, agent, data.execution_deadline_seconds
        )
    if "runner_resources" in sent:
        # Quota was judged above, before any field committed. Null clears.
        agent = await crud_agents.update_agent_runner_resources(
            session, agent, data.runner_resources
        )
    if data.memory is not None:
        # Omitted leaves it unchanged; unlike `model`/`thinking` there is no
        # separate "platform default" a null would clear back to, so this
        # follows the plain-None-check siblings below rather than the
        # model_fields_set pair above.
        agent = await crud_agents.update_agent_memory(session, agent, data.memory)
    if data.memory_writes is not None:
        # Same plain-None rule as `memory`: omitted (or null) is unchanged.
        agent = await crud_agents.update_agent_memory_writes(session, agent, data.memory_writes)
    if data.memory_rule_proposals is not None:
        # Same plain-None rule as `memory_writes` (#5796): omitted is unchanged.
        agent = await crud_agents.update_agent_memory_rule_proposals(
            session, agent, data.memory_rule_proposals
        )
    if data.approval_required_tools is not None:
        # Omitted leaves the gates unchanged; an explicit [] clears them (#245).
        agent = await crud_agents.update_agent_approval_tools(
            session, agent, data.approval_required_tools
        )
    if data.approval_routes is not None:
        # Omitted leaves the bindings unchanged; an explicit {} clears them (#247).
        # Only the write: the preflight at the top of this handler has already
        # judged this same map against every active deployment's declared routes
        # (#2436), because by here four other fields are already committed.
        try:
            agent = await crud_agents.update_agent_approval_routes(
                session,
                agent,
                {name: b.model_dump() for name, b in data.approval_routes.items()},
                expected_version=data.approval_routes_expected_version,
                runtime=getattr(request.app.state, "http_identity_runtime", None),
            )
        except crud_agents.ApprovalRoutesRefused as exc:
            raise HTTPException(exc.status, {"code": exc.code, "message": str(exc)}) from exc
    if data.repo_full_name is not None:
        # Binds this agent to a repository so git-flow can route pushes to it
        # (ADR-0091). Several agents may share one, so this cannot collide.
        agent = await crud_agents.update_agent_repo(session, agent, data.repo_full_name)
    if data.deploy_notifications is not None:
        agent = await crud_agents.update_agent_deploy_notifications(
            session, agent, data.deploy_notifications
        )
    if data.secrets is not None:
        # Omitted leaves the secrets unchanged; an explicit {} clears them (#429).
        agent = await crud_agents.update_agent_secrets(session, agent, data.secrets)
    if data.hook_partitions is not None:
        # Omitted leaves the partitions unchanged; an explicit {} clears them
        # (ADR-0134). Plain `is not None` like the siblings above rather than
        # `model_fields_set`: there is no platform default a null would clear
        # back to, which is the distinction `memory` already draws.
        agent = await crud_agents.update_agent_hook_partitions(session, agent, data.hook_partitions)
    if data.source_bindings is not None:
        agent = await crud_agents.update_agent_source_bindings(session, agent, data.source_bindings)
    if (
        "publication_policy" in sent
        or "publication_draft" in sent
        or "publication_branch_prefix" in sent
    ):
        try:
            agent = await crud_agents.update_agent_publication_policy(
                session,
                agent,
                policy=data.publication_policy if "publication_policy" in sent else None,
                draft=data.publication_draft if "publication_draft" in sent else None,
                branch_prefix=(
                    data.publication_branch_prefix if "publication_branch_prefix" in sent else None
                ),
                prefix_sent="publication_branch_prefix" in sent,
            )
        except PublicationPolicyConflict as exc:
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                {
                    "code": "publication.policy_version_conflict",
                    "message": "publication policy version changed; retry the read",
                },
            ) from exc
    return AgentOut.model_validate(agent)


def _preflight_selector_write(agent: Agent, data: AgentUpdate, proposed: dict[str, Any]) -> None:
    """The early half of the ADR 0271 route write checks, against the loaded row.

    Version presence and equality, then one owning route per connector tool,
    all before the bundle gate and before any sibling field could commit. A
    selector or a ``separation`` on either side makes the write versioned.
    """

    expected = data.approval_routes_expected_version
    versioned = approver_tickets.needs_configuration_version(agent.approval_routes) or (
        approver_tickets.needs_configuration_version(proposed)
    )
    if versioned and expected is None:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            {
                "code": approver_tickets.EXPECTED_VERSION_REQUIRED,
                "message": "this route map write involves an approver_ticket selector or a "
                "separation: send approval_routes_expected_version",
            },
        )
    if expected is not None and expected != agent.connector_requester_identity_version:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            {
                "code": approver_tickets.VERSION_CONFLICT,
                "message": f"approval_routes_expected_version {expected} is not the stored "
                f"configuration version {agent.connector_requester_identity_version}",
            },
        )
    assert data.approval_routes is not None
    try:
        approver_tickets.check_pair_conflicts(data.approval_routes)
    except approver_tickets.ApproverTicketRefusal as exc:
        raise HTTPException(exc.status, {"code": exc.code, "message": str(exc)}) from exc


@router.delete("/{agent_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_agent(
    agent_id: uuid.UUID, session: SessionDep, tenant_id: CallerTenantDep
) -> None:
    # Deleting an agent cascades its versions and deployments rows (bundle
    # objects in RustFS are left as-is, out of scope). Refuse while a deployment
    # is still active so a live agent cannot be pulled out from under Slack
    # traffic; the caller must stop it (kill/undeploy) first.
    agent = await crud_agents.get_agent(session, agent_id, tenant_id=tenant_id)
    if agent is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
    if await crud_deployments.agent_has_active_deployment(session, agent_id):
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            "agent has an active deployment; stop it before deleting",
        )
    try:
        deleted = await crud_agents.delete_agent(session, agent_id, tenant_id=tenant_id)
    except crud_agents.RecoveryRetained:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            {"code": "workspace_recovery.retained_objects"},
        ) from None
    except crud_agents.PublicationCandidatesRetained:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            {"code": "publication_candidates.retained_objects"},
        ) from None
    if not deleted:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")


# --- the channel-binding subresource (ADR-0118, #1525) ------------------------
#
# One agent holds one or more `(kind, address, adapter)` bindings, so add, move
# and remove are three verbs here instead of one overloaded
# `AgentUpdate.channel` field, each with exactly one meaning. The route selects
# the binding on PATCH and DELETE, passed as QUERY parameters: it is the
# routing key every other layer already uses (`binding._RESOLVE_SQL` narrowed
# by `matching_routes`, `agent_channels_route_key`) and an `address` is opaque
# per kind, so a `/` in one would have to survive as `%2F` in a path segment --
# a proxy hazard the query string does not have.


async def _agent_or_404(
    session: AsyncSession, agent_id: uuid.UUID, *, tenant_id: uuid.UUID | None
) -> Agent:
    agent = await crud_agents.get_agent(session, agent_id, tenant_id=tenant_id)
    if agent is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
    return agent


def _binding_for(
    bindings: list[AgentChannel], kind: str, address: str, adapter: str | None
) -> AgentChannel:
    """Pick the route's row out of THIS agent's locked set, or 404 or 409.

    The matching RULE lives in `crud.channels.matching_bindings`, shared with every
    other reader of a route including `add_agent_channel`'s idempotence check
    below, so the two surfaces here agree on what counts as "the same
    binding". `agent_channels_route_key` lets several routes share one pair,
    so an omitted non-Slack adapter can select more than one row: the 409
    below, never a pick.

    Selecting from the locked list rather than issuing a second, unlocked query
    is what makes the lock load-bearing. It is also the authorization boundary:
    a route belonging to a DIFFERENT agent names no row here, so it reads as
    404 rather than becoming a cross-agent write the caller sees a 200 for.
    """

    matches = crud_channels.matching_bindings(bindings, kind, address, adapter)
    if len(matches) > 1:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"several identities are bound to {kind}:{address}; pass adapter to name one",
        )
    if matches:
        return matches[0]
    if adapter is not None:
        # Names the identity that found nothing, not only the pair, so a
        # caller who passed the right pair but the wrong identity does not
        # read the same 404 as one who mistyped the address itself.
        identity = route_identity(kind, adapter)
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"this agent has no {kind}:{address} binding as {identity!r}",
        )
    raise HTTPException(
        status.HTTP_404_NOT_FOUND,
        f"this agent has no {kind}:{address} binding",
    )


def _conflict_message(
    route_owner: uuid.UUID | None,
    agent_id: uuid.UUID,
    kind: str,
    adapter: str | None,
    address: str,
) -> str:
    """The 409 sentence for a taken route, accurate about WHO holds it.

    The generic map message says "another agent is already bound", which is
    false -- and actively misleading -- when the duplicate is this agent's
    own: `route_owner == agent_id` means the EXACT route this write asked for
    (kind, resolved identity, address) already exists. Otherwise (None, or
    naming a different agent) the generic map message: None means the
    winning row was deleted between the failed insert and this lookup -- the
    route is free again -- and the generic sentence is the safe answer
    either way, since the caller retries.
    """

    if route_owner is not None and route_owner == agent_id:
        identity = route_identity(kind, adapter)
        route = f"{kind}:{identity}:{address}" if identity is not None else f"{kind}:{address}"
        return (
            f"this agent is already bound to {route}; the binding you "
            "asked for already exists, so nothing was changed"
        )
    return _UNIQUE_CONSTRAINT_MESSAGES["agent_channels_route_key"]


# Postgres SQLSTATE for `deadlock_detected`. asyncpg surfaces it as `sqlstate`
# on the driver exception SQLAlchemy wraps in `DBAPIError` -- and NOT as an
# `IntegrityError`, so the unique-violation recovery below never sees it.
_DEADLOCK_DETECTED = "40P01"

# The 409 a broken deadlock earns. Deliberately the same STATUS as a taken
# route: from the caller's side both mean "the binding set moved under you, the
# write did not land, retry" -- and a deadlock victim is the one caller for
# whom a retry is near-certain to succeed, since its opponent has by then
# committed. Left as a 500 it reads as a server fault and an operator stops
# retrying the one request that would work.
_DEADLOCK_MESSAGE = (
    "the binding set changed concurrently: another binding write was moving "
    "the same channel pairs and the database broke the tie by aborting this "
    "request. Nothing was changed -- retry it."
)


def _is_deadlock(exc: DBAPIError) -> bool:
    """Whether this wrapped driver error is Postgres breaking a lock cycle."""

    return getattr(exc.orig, "sqlstate", None) == _DEADLOCK_DETECTED


@asynccontextmanager
async def _deadlock_as_conflict() -> AsyncIterator[None]:
    """Turn a broken lock cycle into a retryable 409 instead of a 500.

    `lock_agent_bindings` locks ONE agent's rows, but a route is globally
    unique (`agent_channels_route_key`): two callers swapping their agents'
    routes in opposite directions each hold their own agent's rows and then
    wait on the other's uncommitted index entry. That is a genuine cycle,
    Postgres aborts one side with `40P01`, and without this the victim gets an
    unexplained 500 for a race it can simply retry.

    Wraps the WHOLE handler body rather than the savepoint alone: the cycle can
    close on the locking read, on the flush, or on the commit, and all three are
    the same answer to the caller. A non-deadlock `DBAPIError` (`IntegrityError`
    included, since it is a subclass) is re-raised untouched -- the unique
    violation still belongs to the owner-accurate recovery below.
    """

    try:
        yield
    except DBAPIError as exc:
        if not _is_deadlock(exc):
            raise
        raise HTTPException(status.HTTP_409_CONFLICT, _DEADLOCK_MESSAGE) from exc


async def _raise_binding_conflict(
    exc: IntegrityError, session: AsyncSession, agent_id: uuid.UUID, channel: ChannelRouteWrite
) -> NoReturn:
    """Turn a binding write's `IntegrityError` into an owner-accurate 409.

    Runs after the SAVEPOINT rolled back -- and only the savepoint, so the outer
    transaction and the row locks `lock_agent_bindings` took are still live and
    the owner lookup reads the same serialized snapshot the guard above did. A
    `session.rollback()` here would discard those locks and answer about a world
    that may have moved again; no rollback would leave the session failed and
    answer 500 `PendingRollbackError` on the lookup itself.

    A non-unique violation (NOT NULL, FK, check) is a server fault, so it is
    re-raised rather than dressed up as a conflict.
    """

    if classify_integrity_error(exc) is None:
        raise exc
    route_owner = await crud_channels.agent_id_for_route(
        session, channel.kind, channel.adapter, channel.address
    )
    raise HTTPException(
        status.HTTP_409_CONFLICT,
        _conflict_message(route_owner, agent_id, channel.kind, channel.adapter, channel.address),
    ) from exc


@router.post("/{agent_id}/channels", response_model=AgentOut, status_code=status.HTTP_201_CREATED)
async def add_agent_channel(
    agent_id: uuid.UUID,
    data: ChannelBindingWrite,
    session: SessionDep,
    tenant_id: CallerTenantDep,
) -> AgentOut:
    """Bind this agent to one more channel. Appends; never moves."""

    registry = forges_registry(get_settings())
    async with _deadlock_as_conflict():
        agent = await _agent_or_404(session, agent_id, tenant_id=tenant_id)
        _resolve_surface_or_422(registry, data.kind, data.address)
        # Taken before the insert even though nothing is read from the set: it
        # serializes this add against a concurrent move or delete of the same
        # agent's bindings, which is what keeps the last-binding guard sound.
        bindings = await crud_channels.lock_agent_bindings(session, agent_id)
        tracker_surface = data.kind in TRACKER_SURFACE_KINDS
        if tracker_surface:
            # After the agent's rows and before the idempotence check, so a
            # concurrent add, move or create onto this location by any agent
            # is decided by one order (#4361 decision 5).
            await crud_channels.lock_pair(session, data.kind, data.address)
        # A re-POST of a route this agent already holds is an idempotent
        # success that changes nothing. `crud.channels.matching_bindings` is the same
        # rule `_binding_for` selects by, so "the same binding" means the same
        # thing to add, move and delete. A POST naming another identity or
        # adapter on a pair this agent holds is a second route
        # (`agent_channels_route_key` is the triple), and is inserted. A
        # tracker surface is the same binding only under the same trigger
        # label; under another one `refuse_label_overlap` answers 409 below.
        held = crud_channels.matching_bindings(bindings, data.kind, data.address, data.adapter)
        if any(not tracker_surface or row.trigger_label == data.trigger_label for row in held):
            return AgentOut.model_validate(await crud_agents.refresh_with_channels(session, agent))
        try:
            await crud_channels.refuse_label_overlap(
                session,
                registry,
                agent_id,
                data.kind,
                data.address,
                data.trigger_label,
                tenant_id=tenant_id,
            )
            async with session.begin_nested():  # SAVEPOINT
                await crud_channels.add_channel_binding(session, agent_id, data)
                await crud_channels.refuse_routeless_pair_sharing(
                    session, agent_id, data.kind, data.address, data.adapter
                )
        except (crud_channels.RoutelessPairShared, crud_channels.LabelOverlap) as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
        except IntegrityError as exc:
            if classify_integrity_error(exc) is None:
                raise
            # Two concurrent idempotent adds can both observe the route absent;
            # the winner inserts and the loser reaches the unique constraint.
            # Once the savepoint has rolled back, treat that winner as the same
            # successful desired state when it belongs to this agent. Asked of
            # the ROUTE, the key the violated constraint enforces.
            owner = await crud_channels.agent_id_for_route(
                session, data.kind, data.adapter, data.address
            )
            if owner == agent_id:
                return AgentOut.model_validate(
                    await crud_agents.refresh_with_channels(session, agent)
                )
            await _raise_binding_conflict(exc, session, agent_id, data)
        return AgentOut.model_validate(await crud_agents.refresh_with_channels(session, agent))


@router.patch("/{agent_id}/channels", response_model=AgentOut)
async def move_agent_channel(
    agent_id: uuid.UUID,
    kind: str,
    address: str,
    data: ChannelBindingPatch,
    session: SessionDep,
    tenant_id: CallerTenantDep,
    adapter: str | None = None,
    expected_generation: int | None = None,
) -> AgentOut:
    """Move (or re-assert) the binding the `(kind, adapter, address)` route names.

    `adapter` selects the IDENTITY (ADR-0168 decision 3): omitted, it means
    Slack's default identity, and for any other kind it selects the only row
    on `(kind, address)` -- see `_binding_for`.

    `expected_generation` is an OPTIONAL compare-and-set, in the shape
    `routers/state.py` uses for its versioned rows, so the two CAS surfaces read
    alike. Optional because an operator moving a binding from the CLI has no
    generation to quote; a channel adapter holding a token minted against
    generation N does, and it is exactly the caller that must not overwrite a
    rebind it never saw.
    """

    registry = forges_registry(get_settings())
    async with _deadlock_as_conflict():
        agent = await _agent_or_404(session, agent_id, tenant_id=tenant_id)
        _resolve_surface_or_422(registry, data.kind, data.address)
        bindings = await crud_channels.lock_agent_bindings(session, agent_id)
        binding = _binding_for(bindings, kind, address, adapter)
        if expected_generation is not None and expected_generation != binding.generation:
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"generation mismatch: expected {expected_generation}, stored {binding.generation}",
            )
        if binding.allowed_approvers is not None and data.kind != binding.kind:
            raise HTTPException(409, "Clear the approver restriction before changing channel kind.")
        if binding.allowed_callers is not None and data.kind != binding.kind:
            # ADR 0175: the list's entries were checked against THIS kind's id
            # shape (a Slack user id is not an email address), so carrying it
            # onto another kind would store ids the new kind can never match
            # and silently lock everyone out. Refused rather than cleared, so
            # dropping the protection is always a deliberate write.
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"{kind}:{address} carries a caller list checked for kind {kind!r}; "
                "moving it to another kind would keep ids that kind cannot match. "
                "Clear the list with PUT /agents/{agent_id}/channels/callers "
                "(allowed_callers: null) first, then move the binding and set a "
                "new list.",
            )
        if binding.trigger_label is not None and data.kind not in TRACKER_SURFACE_KINDS:
            # #4361 decision 7: a move keeps the stored label, and only a
            # tracker surface may carry one.
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"{kind}:{address} carries trigger label {binding.trigger_label!r}, which "
                f"only a tracker surface may carry, so it cannot move to a {data.kind} "
                "surface. Remove it and add the new surface instead.",
            )
        try:
            # The destination is judged with the label the row keeps, never
            # counting the row against itself (#4361 decision 7).
            await crud_channels.refuse_label_overlap(
                session,
                registry,
                agent_id,
                data.kind,
                data.address,
                binding.trigger_label,
                exclude_binding_id=binding.id,
                tenant_id=tenant_id,
            )
            async with session.begin_nested():  # SAVEPOINT
                await crud_channels.update_channel_binding(session, binding, data)
                # The moved row's route, not the request's: an omitted route
                # keeps the stored one within a kind.
                await crud_channels.refuse_routeless_pair_sharing(
                    session, agent_id, binding.kind, binding.address, binding.adapter
                )
        except (crud_channels.RoutelessPairShared, crud_channels.LabelOverlap) as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
        except IntegrityError as exc:
            # The same recovery as the add: a move onto a route another agent (or
            # this one) already holds raises the identical violation and needs the
            # identical owner recheck, inside the same still-live transaction.
            await _raise_binding_conflict(exc, session, agent_id, data)
        return AgentOut.model_validate(await crud_agents.refresh_with_channels(session, agent))


@router.put("/{agent_id}/channels/approvers", response_model=AgentOut)
async def set_agent_channel_approvers(
    agent_id: uuid.UUID, kind: str, address: str, data: ChannelApproversWrite,
    actor: Annotated[AdministrativeActor, Depends(require_administrator)],
    session: SessionDep, tenant_id: CallerTenantDep, adapter: str | None = None,
) -> AgentOut:
    """Change only the additional binding restriction for HTTP version 2 answers."""
    async with _deadlock_as_conflict():
        agent = await _agent_or_404(session, agent_id, tenant_id=tenant_id)
        bindings = await crud_channels.lock_agent_bindings(session, agent_id)
        binding = _binding_for(bindings, kind, address, adapter)
        try:
            stored = validate_allowed_callers(binding.kind, data.allowed_approvers)
        except ValueError as exc:
            message = str(exc).replace("allowed_callers", "allowed_approvers")
            raise RequestValidationError([{
                "type": "value_error", "loc": ("body", "allowed_approvers"),
                "msg": f"Value error, {message}", "input": data.allowed_approvers,
            }]) from exc
        await session.execute(
            text("""
                INSERT INTO curie.approver_policy_history
                    (binding_id, action, previous, restriction, actor_kind, actor_subject)
                VALUES (:binding, 'edit', CAST(:previous AS jsonb), CAST(:stored AS jsonb),
                        :kind, :subject)
            """),
            {
                "binding": binding.id, "kind": actor.kind, "subject": actor.subject,
                "previous": None if binding.allowed_approvers is None else
                json.dumps(binding.allowed_approvers),
                "stored": None if stored is None else json.dumps(stored),
            },
        )
        binding.allowed_approvers = stored
        await session.flush()
        return AgentOut.model_validate(await crud_agents.refresh_with_channels(session, agent))


@router.get("/{agent_id}/channels/approvers")
async def agent_channel_approvers(
    agent_id: uuid.UUID, session: SessionDep, tenant_id: CallerTenantDep
) -> dict[str, Any]:
    """Report upgrade copies and effective restrictions by binding."""
    agent = await _agent_or_404(session, agent_id, tenant_id=tenant_id)
    version = await session.scalar(text("SELECT version FROM curie.http_answer_policy"))
    if version != 2:
        raise HTTPException(503, "HTTP answer migration incomplete")
    fixed_slack = any(
        (route.get("resolution") or {}).get("kind") == "slack"
        for route in (agent.approval_routes or {}).values()
    )
    reports = await session.execute(text("""
        SELECT b.id, b.kind, b.address, b.adapter, b.allowed_approvers,
               h.restriction AS copied_restriction,
               (SELECT count(*) FROM curie.approvals a
                WHERE a.agent_id = b.agent_id AND a.status = 'pending'
                  AND a.identity_context IS NOT NULL AND a.answer_policy_version = 1
                  AND a.reply_kind = b.kind AND a.reply_channel = b.address
                  AND CASE WHEN b.kind = 'slack' THEN
                      coalesce(CASE WHEN a.reply_adapter = :relay THEN a.reply_identity
                                    ELSE a.reply_adapter END, 'default')
                          = coalesce(b.adapter, 'default')
                      ELSE a.reply_adapter IS NOT DISTINCT FROM b.adapter
                  END) AS pending_version_1
        FROM curie.agent_channels b LEFT JOIN curie.approver_policy_history h
          ON h.binding_id = b.id AND h.action = 'migration'
        WHERE b.agent_id = :agent ORDER BY b.id
    """), {"agent": agent_id, "relay": BUILTIN_CLUSTER_MESSAGE_ADAPTER})
    bindings = []
    for row in reports.mappings():
        warning = None
        if fixed_slack and row["kind"] == "email" and row["allowed_approvers"] is not None:
            warning = (
                "A fixed Slack card cannot be answered with this email restriction. "
                "Correct the card destination. Clearing the restriction widens access."
            )
        bindings.append({**row, "warning": warning})
    return {
        "answer_policy_version": version, "bindings": bindings,
        "guidance": (
            "Caller edits affect invocation independently. Clearing a copied restriction "
            "widens version 2 answer eligibility. Version 1 still requires live caller access."
        ),
    }


@router.put("/{agent_id}/channels/callers", response_model=AgentOut)
async def set_agent_channel_callers(
    agent_id: uuid.UUID,
    kind: str,
    address: str,
    data: ChannelCallersWrite,
    session: SessionDep,
    tenant_id: CallerTenantDep,
    adapter: str | None = None,
) -> AgentOut:
    """Set or clear who may talk to the bot through one binding (ADR 0175).

    The route is selected exactly as the move and delete endpoints select it:
    `(kind, address)` as query parameters plus the optional `adapter` identity
    (ADR-0168 decision 3). `allowed_callers: null` clears the list so everyone
    may talk to the bot again; a list replaces the stored one whole.

    Its own endpoint, apart from `PATCH /agents/{agent_id}/channels`, because
    that write bumps the binding's generation and so revokes the adapter's
    token (#2379). Who may use a route is a separate question from the route
    itself (decision 4), so this write leaves the generation alone and an
    inbox keeps receiving mail while its list is edited.

    The entries are checked against the SELECTED binding's kind, under the same
    per-agent lock every binding write takes, so a concurrent move cannot
    change the kind between the check and the store. A refused list is a 422
    in FastAPI's own shape, like any other body error.
    """

    async with _deadlock_as_conflict():
        agent = await _agent_or_404(session, agent_id, tenant_id=tenant_id)
        bindings = await crud_channels.lock_agent_bindings(session, agent_id)
        binding = _binding_for(bindings, kind, address, adapter)
        try:
            stored = validate_allowed_callers(binding.kind, data.allowed_callers)
        except ValueError as exc:
            raise RequestValidationError(
                [
                    {
                        "type": "value_error",
                        "loc": ("body", "allowed_callers"),
                        "msg": f"Value error, {exc}",
                        "input": data.allowed_callers,
                    }
                ]
            ) from exc
        await crud_channels.set_allowed_callers(session, binding, stored)
        return AgentOut.model_validate(await crud_agents.refresh_with_channels(session, agent))


@router.delete("/{agent_id}/channels", status_code=status.HTTP_204_NO_CONTENT)
async def remove_agent_channel(
    agent_id: uuid.UUID,
    kind: str,
    address: str,
    session: SessionDep,
    tenant_id: CallerTenantDep,
    adapter: str | None = None,
) -> None:
    """Unbind the route, unless it is this agent's last binding.

    `adapter` selects the IDENTITY (ADR-0168 decision 3), the same as on the
    move endpoint above -- see `_binding_for`.

    The last one is refused: an agent with zero bindings is deployed,
    healthy-looking and unable to receive a turn -- #38's silent-shadow state,
    and the same reason `AgentCreate.channel` is required rather than optional.
    The count comes from the locked set, so two concurrent deletes of different
    pairs cannot both read "two left" and leave the agent at zero.
    """

    async with _deadlock_as_conflict():
        await _agent_or_404(session, agent_id, tenant_id=tenant_id)
        bindings = await crud_channels.lock_agent_bindings(session, agent_id)
        binding = _binding_for(bindings, kind, address, adapter)
        if len(bindings) <= 1:
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"{kind}:{address} is this agent's last binding; an agent with no "
                "binding cannot receive a turn. Add another binding first, or "
                "delete the agent.",
            )
        await crud_channels.delete_channel_binding(session, binding)
        await session.commit()


@router.post(
    "/{agent_id}/versions",
    response_model=VersionOut,
    status_code=status.HTTP_201_CREATED,
)
async def create_version(
    agent_id: uuid.UUID,
    data: VersionCreate,
    session: SessionDep,
    tenant_id: CallerTenantDep,
) -> VersionOut:
    if await crud_agents.get_agent(session, agent_id, tenant_id=tenant_id) is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
    try:
        version = await crud_versions.create_version(
            session, agent_id, data, tenant_id=tenant_id
        )
    except crud_versions.BundleRefForbidden as exc:
        raise HTTPException(status.HTTP_403_FORBIDDEN, str(exc)) from None
    except LookupError as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from None
    return VersionOut.model_validate(version)


@router.get("/{agent_id}/versions", response_model=list[VersionOut])
async def list_versions(
    agent_id: uuid.UUID, session: SessionDep, tenant_id: CallerTenantDep
) -> list[VersionOut]:
    if await crud_agents.get_agent(session, agent_id, tenant_id=tenant_id) is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
    versions = await crud_versions.list_versions(session, agent_id)
    return [VersionOut.model_validate(v) for v in versions]


_LOCKED_DIGEST = re.compile(DIGEST_PATTERN)


async def _restore_capable_digests(
    session: AsyncSession, agent_id: uuid.UUID
) -> frozenset[tuple[str, str]]:
    """``(connector, digest)`` pairs whose probe recorded the paired verbs."""

    rows = await session.execute(
        select(ConnectorCapability.connector, ConnectorCapability.digest).where(
            ConnectorCapability.agent_id == agent_id,
            ConnectorCapability.restore_capable.is_(True),
        )
    )
    return frozenset((connector, digest) for connector, digest in rows.tuples())


def _with_probed_restore(
    connector: str,
    gated: tuple[str, ...],
    image: str | None,
    capable: frozenset[tuple[str, str]],
) -> tuple[str, ...]:
    """The connector's gated set, plus ``restore`` once its digest is capable.

    @spec ACTION-EXECUTOR-8 @spec ACTION-EXECUTOR-13: once the probe records the
    paired verbs for the digest this version's lock pins, the proxy must refuse
    ``restore`` without a grant, so the executor never calls an ungated restore.
    The bundle's own approval patterns are kept. A lone ``restore`` (a row that
    is not capable), no row, a row for another digest, or an image not pinned by
    digest adds nothing, and ``observe_version`` is never gated.
    """

    if not image or "@" not in image:
        return gated
    digest = image.rsplit("@", 1)[1]
    if not _LOCKED_DIGEST.fullmatch(digest) or (connector, digest) not in capable:
        return gated
    restore = f"{connector}/{RESTORE_TOOL}"
    return gated if restore in gated else (*gated, restore)


_CONNECTOR_NAME_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")


def _registration_out(
    row: HostedConnectorRegistration, settings: Settings
) -> HostedConnectorRegistrationOut:
    return HostedConnectorRegistrationOut(
        id=row.id,
        tenant_id=row.tenant_id,
        agent_id=row.agent_id,
        connector=row.connector,
        audience=connector_audience(row.tenant_id, row.id),
        proof_required=row.proof_required,
        effective_proof_required=bool(settings.connector_proof_required or row.proof_required),
        proxy_key_generation=row.proxy_key_generation,
        has_proxy_public_key=bool(row.proxy_public_key),
        admitted_agents=row.admitted_agents,
        peer_callers=(
            [
                connector_audience(row.tenant_id, caller)
                for caller in sorted(crud_hosted_connectors.peer_caller_ids(row), key=str)
            ]
            if row.peer_callers is not None
            else None
        ),
        peer_mcp_url=row.peer_mcp_url,
        peer_upload_url=row.peer_upload_url,
        has_peer_credential=bool(row.peer_credential_sha256),
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


@router.get("/{agent_id}/connectors", response_model=list[HostedConnectorRegistrationOut])
async def list_agent_connectors(
    agent_id: uuid.UUID, session: SessionDep, tenant_id: CallerTenantDep
) -> list[HostedConnectorRegistrationOut]:
    """List this agent's persistent hosted connector registrations and proof status."""
    await _agent_or_404(session, agent_id, tenant_id=tenant_id)
    settings = get_settings()
    rows = await crud_hosted_connectors.list_registrations(session, agent_id)
    return [_registration_out(row, settings) for row in rows]


@router.put("/{agent_id}/connectors/{connector}", response_model=HostedConnectorRegistrationOut)
async def configure_agent_connector(
    agent_id: uuid.UUID,
    connector: str,
    data: HostedConnectorProofUpdate,
    session: SessionDep,
    tenant_id: CallerTenantDep,
) -> HostedConnectorRegistrationOut:
    """Operator-owned connector proof configuration (ADR 0297 Run 2a).

    Allocates the connector's immutable UUID on first reference and preserves it
    across updates and upgrades. Setting ``rotate_proxy_key`` increments
    ``proxy_key_generation`` and clears ``proxy_public_key`` (unless an explicit
    replacement public key is provided in the same request) so the reconciler
    provisions a fresh keypair locally and registers only the new public key.
    """
    if _CONNECTOR_NAME_RE.fullmatch(connector) is None:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "connector name must be 1 to 63 lowercase letters, digits or hyphens",
        )
    agent = await _agent_or_404(session, agent_id, tenant_id=tenant_id)
    settings = get_settings()
    fields = data.model_fields_set
    peer_callers: list[uuid.UUID] | None = None
    if data.peer_callers is not None:
        peer_callers = []
        for ref in data.peer_callers:
            caller_agent = await crud_agents.get_agent_by_name(
                session, ref.agent, tenant_id=agent.tenant_id
            )
            if caller_agent is None or caller_agent.tenant_id != agent.tenant_id:
                raise HTTPException(
                    status.HTTP_422_UNPROCESSABLE_ENTITY,
                    f"peer caller agent {ref.agent!r} is not an agent in this tenant",
                )
            if caller_agent.id == agent.id and ref.connector == connector:
                raise HTTPException(
                    status.HTTP_422_UNPROCESSABLE_ENTITY,
                    "a connector cannot be its own peer caller",
                )
            caller_row = await crud_hosted_connectors.ensure_registration(
                session,
                tenant_id=caller_agent.tenant_id,
                agent_id=caller_agent.id,
                connector=ref.connector,
                commit=False,
            )
            peer_callers.append(caller_row.id)
    row = await crud_hosted_connectors.set_connector_proof_config(
        session,
        tenant_id=agent.tenant_id,
        agent_id=agent.id,
        connector=connector,
        proof_required=data.proof_required,
        proxy_public_key=data.proxy_public_key,
        proxy_public_key_provided="proxy_public_key" in fields,
        rotate_proxy_key=data.rotate_proxy_key,
        admitted_agents=data.admitted_agents,
        admitted_agents_provided="admitted_agents" in fields,
        peer_callers=peer_callers,
        peer_callers_provided="peer_callers" in fields,
        peer_upload_url=data.peer_upload_url,
        peer_upload_url_provided="peer_upload_url" in fields,
    )
    if not (settings.connector_proof_required or row.proof_required):
        # Without proof the connector is no peer: re-enabling proof starts from a new render.
        row = await crud_hosted_connectors.clear_proof_state(session, row, keep_proxy_key=True)
    return _registration_out(row, settings)


@router.put(
    "/{agent_id}/connectors/{connector}/proxy-key",
    response_model=HostedConnectorRegistrationOut,
)
async def register_agent_connector_proxy_key(
    agent_id: uuid.UUID,
    connector: str,
    data: ConnectorProxyKeyRegister,
    session: SessionDep,
    tenant_id: CallerTenantDep,
) -> HostedConnectorRegistrationOut:
    """Register ONLY the public half of a locally generated connector proxy keypair."""
    if _CONNECTOR_NAME_RE.fullmatch(connector) is None:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "connector name must be 1 to 63 lowercase letters, digits or hyphens",
        )
    await _agent_or_404(session, agent_id, tenant_id=tenant_id)
    try:
        row = await crud_hosted_connectors.register_proxy_public_key(
            session,
            agent_id=agent_id,
            connector=connector,
            key_generation=data.key_generation,
            proxy_public_key=data.proxy_public_key,
        )
    except crud_hosted_connectors.ProxyKeyConflictError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "connector registration not found")
    return _registration_out(row, get_settings())


@router.put(
    "/{agent_id}/connectors/{connector}/peer-credential",
    response_model=HostedConnectorRegistrationOut,
)
async def register_agent_connector_peer_credential(
    agent_id: uuid.UUID,
    connector: str,
    data: ConnectorPeerCredentialRegister,
    session: SessionDep,
    tenant_id: CallerTenantDep,
) -> HostedConnectorRegistrationOut:
    """Register ONLY the SHA-256 of a locally generated peer-exchange credential.

    ADR 0297 hosted peer calls: the credential bytes stay in the connector's
    Secret; a new digest replaces the old one and revokes the old credential.
    """
    if _CONNECTOR_NAME_RE.fullmatch(connector) is None:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "connector name must be 1 to 63 lowercase letters, digits or hyphens",
        )
    await _agent_or_404(session, agent_id, tenant_id=tenant_id)
    try:
        row = await crud_hosted_connectors.register_peer_credential(
            session,
            agent_id=agent_id,
            connector=connector,
            credential_sha256=data.credential_sha256,
        )
    except crud_hosted_connectors.PeerCredentialConflictError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "connector registration not found")
    return _registration_out(row, get_settings())


@router.post(
    "/{agent_id}/connectors/{connector}/state-token",
    response_model=ConnectorStateTokenOut,
)
async def mint_agent_connector_state_token(
    agent_id: uuid.UUID,
    connector: str,
    data: ConnectorStateTokenRequest,
    session: SessionDep,
    response: Response,
    tenant_id: CallerTenantDep,
) -> ConnectorStateTokenOut:
    """Mint one ``state.connector`` token scoped to an actively hosted connector (ADR 0311)."""
    if _CONNECTOR_NAME_RE.fullmatch(connector) is None:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "connector name must be 1 to 63 lowercase letters, digits or hyphens",
        )
    await _agent_or_404(session, agent_id, tenant_id=tenant_id)
    row = await crud_hosted_connectors.lock_registration(
        session, agent_id=agent_id, connector=connector
    )
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "connector registration not found")
    if row.admitted_agents is None:
        raise HTTPException(status.HTTP_409_CONFLICT, "connector is not actively hosted")
    settings = get_settings()
    token, credential_id, exp = state_router.mint_connector_state_token(
        api_key=settings.api_key,
        agent_id=agent_id,
        connector=connector,
        registration_id=row.id,
        generation=row.state_token_generation,
        ttl_s=data.ttl_s,
    )
    out = ConnectorStateTokenOut(
        token=token,
        credential_id=credential_id,
        agent_id=agent_id,
        connector=connector,
        registration_id=row.id,
        namespace=state_router.connector_namespace(connector),
        generation=row.state_token_generation,
        expires_at=datetime.fromtimestamp(exp, tz=UTC),
    )
    await session.commit()
    response.headers["Cache-Control"] = "no-store"
    return out


@router.post(
    "/{agent_id}/connectors/{connector}/state-token/revoke",
    response_model=ConnectorStateTokenRevokeOut,
)
async def revoke_agent_connector_state_tokens(
    agent_id: uuid.UUID,
    connector: str,
    data: ConnectorStateTokenRevokeRequest,
    request: Request,
    session: SessionDep,
    response: Response,
    tenant_id: CallerTenantDep,
) -> ConnectorStateTokenRevokeOut:
    """Revoke one connector state token or all tokens via generation bump (ADR 0311)."""
    if _CONNECTOR_NAME_RE.fullmatch(connector) is None:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "connector name must be 1 to 63 lowercase letters, digits or hyphens",
        )
    await _agent_or_404(session, agent_id, tenant_id=tenant_id)
    response.headers["Cache-Control"] = "no-store"
    if data.all:
        generation = await crud_hosted_connectors.bump_state_token_generation(
            session, agent_id=agent_id, connector=connector
        )
        if generation is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "connector registration not found")
        return ConnectorStateTokenRevokeOut(
            revoked="all",
            credential_id=None,
            generation=generation,
        )
    assert data.credential_id is not None
    row = await crud_hosted_connectors.get_registration(
        session, agent_id=agent_id, connector=connector
    )
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "connector registration not found")
    await state_router.release_connector_credential(request, agent_id, data.credential_id)
    return ConnectorStateTokenRevokeOut(
        revoked="credential",
        credential_id=data.credential_id,
        generation=row.state_token_generation,
    )


async def _peer_render_facts(
    session: AsyncSession,
    settings: Settings,
    row: HostedConnectorRegistration,
    admitted: list[str],
) -> tuple[
    tuple[connector_render.PeerTarget, ...],
    tuple[connector_render.PeerCaller, ...],
    tuple[str, ...],
]:
    """What ADR 0297 hosted peer calls render for one proof-required connector.

    Targets are the proof-required registrations in this tenant that admit
    ``row`` as a peer caller and have rendered a peer MCP URL. Callers are the
    registrations ``row`` admits, by audience and object labels. Peer admits
    are ``row``'s admitted agents as agent URNs, for the proxy to match a peer
    token's originating agent against.
    """

    targets: list[connector_render.PeerTarget] = []
    for target in await crud_hosted_connectors.list_peer_targets(
        session, tenant_id=row.tenant_id, caller_id=row.id
    ):
        if not (settings.connector_proof_required or target.proof_required):
            continue
        if not target.peer_mcp_url:
            continue
        owner = await crud_agents.get_agent(session, target.agent_id, tenant_id=row.tenant_id)
        if owner is None:
            continue
        targets.append(
            connector_render.PeerTarget(
                name=f"{owner.name}/{target.connector}",
                audience=connector_audience(target.tenant_id, target.id),
                mcp_url=target.peer_mcp_url,
                upload_url=target.peer_upload_url,
            )
        )
    callers: list[connector_render.PeerCaller] = []
    for caller in await crud_hosted_connectors.list_registrations_by_ids(
        session, row.tenant_id, sorted(crud_hosted_connectors.peer_caller_ids(row), key=str)
    ):
        owner = await crud_agents.get_agent(session, caller.agent_id, tenant_id=row.tenant_id)
        if owner is None:
            continue
        callers.append(
            connector_render.PeerCaller(
                audience=connector_audience(caller.tenant_id, caller.id),
                agent=owner.name,
                connector=caller.connector,
            )
        )
    admits: list[str] = []
    if callers:
        for name in admitted:
            admitted_agent = await crud_agents.get_agent_by_name(
                session, name, tenant_id=row.tenant_id
            )
            if admitted_agent is not None and admitted_agent.tenant_id == row.tenant_id:
                admits.append(agent_subject(row.tenant_id, admitted_agent.id))
    return (
        tuple(sorted(targets, key=lambda item: item.name)),
        tuple(sorted(callers, key=lambda item: item.audience)),
        tuple(sorted(set(admits))),
    )


async def _declared_connector_names(
    store: ObjectStore, version: AgentVersion, settings: Settings, agent_name: str
) -> set[str] | None:
    """Connector names another active version declares for this agent.

    None when the bundle cannot be read: the caller then clears nothing, so
    no peer state is cleared on a guess.
    """

    if version.bundle_ref is None:
        return set()
    data = await store.get(version.bundle_ref)

    def _names() -> set[str] | None:
        with tempfile.TemporaryDirectory() as tmp:
            try:
                bundles.extract_and_validate(
                    data,
                    Path(tmp),
                    max_uncompressed_bytes=settings.bundle_max_uncompressed_bytes,
                    max_compression_ratio=settings.bundle_max_compression_ratio,
                    max_members=settings.bundle_max_members,
                )
                declared = restrict_connectors(
                    bundles.read_connectors(Path(tmp)),
                    connectors_for_agent(bundles.read_deploy_targets(Path(tmp)), agent_name),
                )
            except Exception:  # noqa: BLE001 - unreadable means keep, never clear
                return None
            return set(declared.connectors)

    return await run_in_threadpool(_names)


@router.get("/{agent_id}/versions/{version_id}/connectors", response_model=ConnectorManifests)
async def read_version_connectors(
    agent_id: uuid.UUID,
    version_id: uuid.UUID,
    session: SessionDep,
    store: StoreDep,
    release: str,
    namespace: str,
    app_name: str,
    tenant_id: CallerTenantDep,
) -> ConnectorManifests:
    """Render this version's declared connectors into Kubernetes objects.

    Read-only with respect to Kubernetes: the API computes the manifests and
    returns them; the CALLER applies them with its own cluster credentials.
    Each hosted connector allocates one immutable UUID in Postgres so workload
    proof audiences stay stable across upgrades (ADR 0297).
    """

    version = await crud_versions.get_version(session, version_id, tenant_id=tenant_id)
    if version is None or version.agent_id != agent_id:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "version not found")
    if version.bundle_ref is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "no bundle stored for this version")
    agent = await crud_agents.get_agent(session, agent_id, tenant_id=tenant_id)
    if agent is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
    data = await store.get(version.bundle_ref)
    settings = get_settings()
    agent_name = agent.name
    capable = await _restore_capable_digests(session, agent_id)
    e2e_install = settings.e2e_install()

    def _extract() -> tuple[Any, tuple[str, ...], list[Any]]:
        with tempfile.TemporaryDirectory() as tmp:
            bundles.extract_and_validate(
                data,
                Path(tmp),
                max_uncompressed_bytes=settings.bundle_max_uncompressed_bytes,
                max_compression_ratio=settings.bundle_max_compression_ratio,
                max_members=settings.bundle_max_members,
            )
            try:
                declared = connector_lock.apply_lock(
                    bundles.read_connectors(Path(tmp)),
                    bundles.read_connector_lock(Path(tmp)),
                    portable=True,
                )
            except ValueError as exc:
                raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
            declared = restrict_connectors(
                declared,
                connectors_for_agent(bundles.read_deploy_targets(Path(tmp)), agent_name),
            )
            try:
                declared = prepare_connectors(declared, e2e_install)
            except ValueError as exc:
                raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
            patterns = bundles.approval_tool_patterns(Path(tmp), agent.approval_required_tools)
            triggers = bundles.read_manifest_triggers(Path(tmp))
            return declared, patterns, triggers

    declared, patterns, triggers = await run_in_threadpool(_extract)
    proxy = settings.connector_proxy()
    existing_regs = {
        row.connector: row
        for row in await crud_hosted_connectors.list_registrations(session, agent.id)
    }
    proofs: dict[str, ConnectorProof] = {}
    proxy_identities: list[ConnectorProxyIdentitySpec] = []
    signer_cache: tuple[str, str, str, str] | None = None
    # ADR 0297 run 4: a route's proof_required_tools need connector-level proof.
    approval_tools = approval_proof_tools(agent.approval_routes)

    # Every proof-required connector's peer MCP URL is recorded before any peer
    # facts are read, so a caller sees a same-agent target on the first render.
    proof_rows: list[tuple[str, HostedConnectorRegistration, list[str]]] = []
    for name, spec in sorted(declared.connectors.items()):
        if not spec.is_hosted:
            if (name in existing_regs and existing_regs[name].proof_required) or (
                name in approval_tools
            ):
                raise HTTPException(
                    status.HTTP_422_UNPROCESSABLE_ENTITY,
                    f"connector {name!r} is a remote connector and cannot enforce workload proof",
                )
            # A hosted connector turned remote keeps none of its hosted render state.
            if name in existing_regs:
                await crud_hosted_connectors.forget_hosted_state(session, existing_regs[name])
            continue
        row = await crud_hosted_connectors.ensure_registration(
            session,
            tenant_id=agent.tenant_id,
            agent_id=agent.id,
            connector=name,
        )
        admitted = connector_render.resolved_admits(spec, agent_name)
        effective_proof = bool(settings.connector_proof_required or row.proof_required)
        if not effective_proof and name in approval_tools:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_ENTITY,
                f"connector_approval_proof_unenforceable: proof_required_tools on connector "
                f"{name!r} requires the connector's proof_required",
            )
        if not effective_proof:
            await crud_hosted_connectors.sync_registration_render_state(
                session, row, admitted_agents=admitted, peer_mcp_url=None
            )
            await crud_hosted_connectors.clear_proof_state(session, row)
            continue
        if proxy is None:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_ENTITY,
                "workload proof requires the connector caller proxy to be configured",
            )
        if not spec.workload_proof_verification:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_ENTITY,
                f"connector_proof_receiver_unsupported: connector {name!r} must declare "
                "workload_proof_verification: true in connectors.yaml before proof_required "
                "can be enabled",
            )
        if signer_cache is None:
            try:
                signer = ConnectorProofSigner(settings)
                issuer = signer.issuer
                signer.jwks("workload")
                jwks_origin = settings.validated_connector_proof_origin()
                ca_cm = settings.connector_proof_ca_configmap_name.strip()
                if not ca_cm:
                    raise ValueError(
                        "CURIE_CONNECTOR_PROOF_CA_CONFIGMAP_NAME must be configured "
                        "when workload proof is required"
                    )
                ca_key = settings.connector_proof_ca_configmap_key.strip() or "ca.crt"
            except (ProofRefused, ValueError) as exc:
                raise HTTPException(
                    status.HTTP_422_UNPROCESSABLE_ENTITY,
                    f"workload proof authority is not ready to render connector {name!r}: {exc}",
                ) from exc
            signer_cache = (issuer, jwks_origin, ca_cm, ca_key)
        peer_mcp_url = (
            f"http://{connector_render.service_dns(release, agent_name, name, namespace)}"
            f":{spec.port}/mcp"
        )
        await crud_hosted_connectors.sync_registration_render_state(
            session, row, admitted_agents=admitted, peer_mcp_url=peer_mcp_url
        )
        proof_rows.append((name, row, admitted))

    # A registration this version no longer declares keeps its hosted render
    # state only while some active deployment still declares it; rendering an
    # old version changes nothing.
    dropped = [
        row
        for name, row in sorted(existing_regs.items())
        if name not in declared.connectors
        and (
            row.admitted_agents is not None
            or row.proxy_public_key is not None
            or row.peer_mcp_url is not None
            or row.peer_credential_sha256 is not None
        )
    ]
    if dropped:
        active = await crud_deployments.list_active_deployment_versions(session, agent.id)
        if any(item.id == version.id for item in active):
            still_declared: set[str] | None = set()
            for other in active:
                if other.id == version.id or still_declared is None:
                    continue
                names = await _declared_connector_names(store, other, settings, agent_name)
                still_declared = None if names is None else still_declared | names
            for row in dropped:
                if still_declared is not None and row.connector not in still_declared:
                    await crud_hosted_connectors.forget_hosted_state(session, row)

    for name, row, admitted in proof_rows:
        assert signer_cache is not None
        issuer, jwks_origin, ca_cm, ca_key = signer_cache
        aud = connector_audience(row.tenant_id, row.id)
        secret_name = connector_render.proxy_identity_secret_name(release, agent_name, name)
        peer_targets, peer_callers, peer_admits = await _peer_render_facts(
            session, settings, row, admitted
        )
        peer_secret = (
            connector_render.peer_credential_secret_name(release, agent_name, name)
            if peer_targets
            else None
        )
        if peer_secret is None:
            row = await crud_hosted_connectors.revoke_peer_credential(session, row)
        proofs[name] = ConnectorProof(
            issuer=issuer,
            audience=aud,
            jwks_origin=jwks_origin,
            ca_configmap_name=ca_cm,
            ca_configmap_key=ca_key,
            proxy_identity_secret_name=secret_name,
            proxy_key_generation=row.proxy_key_generation,
            approval_tools=approval_tools.get(name, ()),
            peer_targets=peer_targets,
            peer_credential_secret_name=peer_secret,
            peer_callers=peer_callers,
            peer_admits=peer_admits,
        )
        proxy_identities.append(
            ConnectorProxyIdentitySpec(
                connector=name,
                registration_id=row.id,
                tenant_id=row.tenant_id,
                audience=aud,
                issuer=issuer,
                exchange_audience=exchange_audience(issuer),
                secret_name=secret_name,
                labels={
                    "app.kubernetes.io/name": connector_render.object_name(
                        release, agent_name, name
                    ),
                    "app.kubernetes.io/part-of": release,
                    "app.kubernetes.io/component": "mcp-connector",
                },
                key_generation=row.proxy_key_generation,
                registered_public_key=row.proxy_public_key,
                peer_credential_secret_name=peer_secret,
                registered_peer_credential_sha256=(
                    row.peer_credential_sha256 if peer_secret is not None else None
                ),
            )
        )


    def _render() -> ConnectorManifests:
        secret_name = f"{release}-{agent_name}-connector-secrets"
        gated = {
            name: _with_probed_restore(
                name,
                bundles.gated_tools_for_connector(name, patterns),
                spec.image if spec.is_hosted else None,
                capable,
            )
            for name, spec in declared.connectors.items()
        }
        try:
            grant_store = settings.connector_grant_store() if proxy is not None else None
            manifests = bundles.render_connector_manifests(
                declared,
                release=release,
                agent=agent_name,
                namespace=namespace,
                app_name=app_name,
                secret_name=secret_name,
                proxy=proxy,
                grant_store=grant_store,
                gated_tools=gated,
                e2e=e2e_install,
                service_accounts=settings.connector_service_accounts_for(agent_name),
                priority_class=settings.connector_priority_class.strip() or None,
                proofs=proofs,
            )
        except ValueError as exc:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
        return ConnectorManifests(
            manifests=manifests,
            mcp_entries=bundles.connector_mcp_entries(
                declared, release=release, agent=agent_name, namespace=namespace
            ),
            owned_secret_name=secret_name,
            owned_secret_keys=bundles.owned_secret_keys(declared),
            version_id=version.id,
            triggers=triggers,
            proxy_identities=proxy_identities,
        )

    try:
        return await run_in_threadpool(_render)
    except AmbiguousObjectName as exc:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            f"the stored name of agent {agent_name!r} cannot produce an "
            f"unambiguous connector object name ({exc}). Connector objects are named "
            "'{release}-{agent}-mcp-{connector}', so this name makes two "
            "different agents render the same Kubernetes objects and share one "
            "connector's credential (#1446). Recreate the agent under a name "
            "that neither contains '-mcp-' nor ends in '-mcp'; an agent's name "
            "cannot be changed in place.",
        ) from exc


@router.get("/{agent_id}/versions/{version_id}/files", response_model=BundleFiles)
async def read_version_files(
    agent_id: uuid.UUID,
    version_id: uuid.UUID,
    session: SessionDep,
    store: StoreDep,
    tenant_id: CallerTenantDep,
) -> BundleFiles:
    # The UI reads a version's authored text (skills, manifest, eval cases) to
    # render the bundle without pulling the raw archive. 404 covers a missing
    # agent, a version that is not this agent's, and a version with no bundle
    # stored yet -- there is nothing to read in any of those cases.
    version = await crud_versions.get_version(session, version_id, tenant_id=tenant_id)
    if version is None or version.agent_id != agent_id:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "version not found")
    if version.bundle_ref is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "no bundle stored for this version")
    data = await store.get(version.bundle_ref)
    settings = get_settings()
    read = functools.partial(
        bundles.read_bundle_text_files,
        max_uncompressed_bytes=settings.bundle_max_uncompressed_bytes,
        max_compression_ratio=settings.bundle_max_compression_ratio,
        max_members=settings.bundle_max_members,
    )
    files = await run_in_threadpool(read, data)
    return BundleFiles(files=[BundleFile(path=p, content=c) for p, c in files])
