"""Deployments of a version to an environment."""

import uuid

from fastapi import APIRouter, Depends, HTTPException, status

from curie_api.crud import agents as crud_agents
from curie_api.crud import deployments as crud_deployments
from curie_api.crud import versions as crud_versions
from curie_api.schemas.deployments import DeploymentCreate, DeploymentOut

from .. import approver_tickets, deploy
from ..auth import CallerTenantDep, require_administrator
from ..deps import SessionDep, StoreDep

router = APIRouter(
    prefix="/deployments",
    tags=["deployments"],
    dependencies=[Depends(require_administrator)],
)


@router.post("", response_model=DeploymentOut, status_code=status.HTTP_201_CREATED)
async def create_deployment(
    data: DeploymentCreate,
    session: SessionDep,
    store: StoreDep,
    tenant_id: CallerTenantDep,
) -> DeploymentOut:
    agent = await crud_agents.get_agent(session, data.agent_id, tenant_id=tenant_id)
    if agent is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
    if (
        "workspace_enabled" in data.model_fields_set
        and data.workspace_enabled is None
    ):
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "workspace_enabled must be true or false when provided",
        )
    version = await crud_versions.get_version(session, data.version_id, tenant_id=tenant_id)
    if version is None or version.agent_id != data.agent_id:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "version not found")
    # Revalidate the stored bundle against current size/ratio caps (ADR-0059
    # decision 3), intake rules (@spec ACTION-EXECUTOR-16 sealing key custody
    # and retired result declarations), and the declared/bound approval-route
    # join + ADR 0271 gate ownership (#2436) in a single fetch and extraction.
    try:
        await deploy.check_stored_bundle_for_deploy(store, version, agent.approval_routes)
    except (
        deploy.BundleTooLarge,
        deploy.SealingKeyCustody,
        deploy.ApprovalRoutesUnbound,
    ) as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
    except deploy.BundleInvalid as exc:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            {"detail": "bundle failed validation", "errors": exc.errors},
        ) from exc
    except approver_tickets.BundleGateMismatch as exc:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY, {"code": exc.code, "message": str(exc)}
        ) from exc
    try:
        deployment = await crud_deployments.create_deployment(session, data)
    except crud_deployments.DeployedVersionChanged as exc:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            "the version this change started from is no longer the deployed version in "
            f"{data.environment}; start again from the deployed one",
        ) from exc
    return DeploymentOut.model_validate(deployment)


@router.get("", response_model=list[DeploymentOut])
async def list_deployments(
    session: SessionDep,
    tenant_id: CallerTenantDep,
    agent_id: uuid.UUID | None = None,
) -> list[DeploymentOut]:
    deployments = await crud_deployments.list_deployments(session, agent_id, tenant_id=tenant_id)
    return [DeploymentOut.model_validate(d) for d in deployments]


@router.get("/{deployment_id}", response_model=DeploymentOut)
async def get_deployment(
    deployment_id: uuid.UUID, session: SessionDep, tenant_id: CallerTenantDep
) -> DeploymentOut:
    deployment = await crud_deployments.get_deployment(session, deployment_id, tenant_id=tenant_id)
    if deployment is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "deployment not found")
    return DeploymentOut.model_validate(deployment)


@router.delete("/{deployment_id}", status_code=status.HTTP_204_NO_CONTENT)
async def end_deployment(
    deployment_id: uuid.UUID, session: SessionDep, tenant_id: CallerTenantDep
) -> None:
    deployment = await crud_deployments.get_deployment(session, deployment_id, tenant_id=tenant_id)
    if deployment is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "deployment not found")
    await crud_deployments.end_deployment(session, deployment)
