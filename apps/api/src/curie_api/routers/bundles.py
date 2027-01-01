"""Plugin bundle upload and fetch-by-version.

Upload validates the archive via the frozen plugin_format validator, then stores
the original bytes immutably (write-once per version). Fetch returns those exact
bytes so a runner can pull a bundle by version. An edit builds a new version from
the deployed one's stored bytes, so the console never repacks a bundle it can only
partly read.
"""

import functools
import uuid
from collections.abc import Callable, Coroutine
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request, Response, UploadFile, status
from fastapi.routing import APIRoute
from starlette.concurrency import run_in_threadpool

from curie_api.crud import agents as crud_agents
from curie_api.crud import deployments as crud_deployments
from curie_api.crud import versions as crud_versions
from curie_api.schemas.versions import BundleEdits, BundleOut, VersionOut

from .. import approver_tickets, bundles, deploy
from ..auth import CallerTenantDep, require_administrator
from ..config import get_settings
from ..deps import SessionDep, StoreDep
from ..models import AgentVersion
from ..wirebody import read_bounded_body

# Chunk size for the bounded read below; arbitrary, just small enough that a
# rejected oversized upload never holds more than one chunk's worth of the
# file in memory at once.
_UPLOAD_READ_CHUNK_BYTES = 1024 * 1024

router = APIRouter(
    prefix="/agents/{agent_id}/versions/{version_id}/bundle",
    tags=["bundles"],
    dependencies=[Depends(require_administrator)],
)

# Stored key extension -> content type, longest suffix first.
_CONTENT_TYPES = (
    (".tar.gz", "application/gzip"),
    (".tar", "application/x-tar"),
    (".zip", "application/zip"),
)


async def _load_version(
    session: SessionDep,
    agent_id: uuid.UUID,
    version_id: uuid.UUID,
    *,
    tenant_id: uuid.UUID | None,
) -> AgentVersion:
    version = await crud_versions.get_version(session, version_id, tenant_id=tenant_id)
    if version is None or version.agent_id != agent_id:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "version not found")
    return version


def _content_type_for(key: str) -> str:
    for suffix, content_type in _CONTENT_TYPES:
        if key.endswith(suffix):
            return content_type
    return "application/octet-stream"


async def _read_bounded_upload(file: UploadFile, max_bytes: int) -> bytes:
    """Read the uploaded file's bytes, rejecting an oversized upload before it
    is buffered into memory.

    Mirrors ``_read_bounded_body`` (``routers/github.py``): the bound is
    enforced by rejecting the moment the accumulated size crosses it, rather
    than via a single ``await file.read()`` that materializes the whole upload
    into one contiguous bytes object first and only then lets a caller reject
    it -- exactly the unbounded-memory defect this closes (ADR-0059
    decision 3). Starlette's multipart parser tracks the exact number of bytes
    written for this part as ``file.size``, so that is checked first as a fast
    path with no read at all; the chunked loop below is the enforcement when a
    parser leaves ``size`` unset, and is itself bounded (never accumulates past
    ``max_bytes`` before raising). Raises 413 on an oversized upload.
    """

    if file.size is not None:
        if file.size > max_bytes:
            raise HTTPException(
                status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
                "bundle upload exceeds the maximum size",
            )
        return await file.read()

    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = await file.read(_UPLOAD_READ_CHUNK_BYTES)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise HTTPException(
                status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
                "bundle upload exceeds the maximum size",
            )
        chunks.append(chunk)
    return b"".join(chunks)


async def _validate_or_refuse(data: bytes) -> tuple[str, str]:
    """Validate an archive, answering 400 or 422 when it is not a valid bundle."""

    try:
        return await run_in_threadpool(deploy.validate_archive, data)
    except bundles.UnsupportedArchive as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    except deploy.BundleInvalid as exc:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            {"detail": "bundle failed validation", "errors": exc.errors},
        ) from exc


@router.put("", response_model=BundleOut, status_code=status.HTTP_201_CREATED)
async def upload_bundle(
    agent_id: uuid.UUID,
    version_id: uuid.UUID,
    session: SessionDep,
    store: StoreDep,
    file: UploadFile,
    tenant_id: CallerTenantDep,
) -> BundleOut:
    # Enforced before touching the DB or anything else: an oversized upload is
    # rejected on the size gate alone, not after a wasted version lookup.
    data = await _read_bounded_upload(file, get_settings().bundle_upload_max_bytes)

    version = await _load_version(session, agent_id, version_id, tenant_id=tenant_id)
    if version.bundle_ref is not None:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            "bundle already stored for this version (bundles are immutable)",
        )

    extension, content_type = await _validate_or_refuse(data)

    agent = await crud_agents.get_agent(session, agent_id, tenant_id=tenant_id)
    if agent is None:  # pragma: no cover -- the version lookup above proves it
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")

    # The declared/bound approval-route join, CONDITIONAL on this version already
    # being live (#2436). `DeploymentCreate` carries no bundle and
    # `revalidate_stored_bundle` no-ops on a null `bundle_ref`, so a version can
    # be deployed bundleless and only THEN receive its bundle -- and the worker's
    # resolve query joins `deployments.status = 'active'` to
    # `agent_versions.bundle_ref` (`curie_worker.binding`), so that attachment
    # puts a gated bundle live with no deployment gate ever having run. It is the
    # same "a bundle becomes the thing that boots" moment, arriving from the
    # other side.
    #
    # Unconditional here would refuse the documented onboarding order instead:
    # the CLI's `prepare_deploy` uploads the bundle BEFORE `curie <tier>
    # approvals` binds the route, and a bundle that is never deployed strands
    # nobody. The incoming bytes are read directly rather than through the store,
    # because the object is not stored yet at this point. Placed after
    # `validate_archive` so a malformed bundle still reports its own validation
    # errors first, and before `store_bundle` so a refusal writes no object and
    # leaves `bundle_ref` null -- `crud.versions.attach_bundle` commits immediately, so a
    # check placed after it would already be live.
    if await crud_deployments.version_has_active_deployment(session, version_id):
        try:
            await deploy.check_routes_from_bytes(
                data, agent.approval_routes, version_id, get_settings()
            )
        except deploy.ApprovalRoutesUnbound as exc:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
        except approver_tickets.BundleGateMismatch as exc:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_ENTITY, {"code": exc.code, "message": str(exc)}
            ) from exc

    return await deploy.store_bundle(
        store, session, agent_id, version, data, extension, content_type
    )


class _BoundedEditRoute(APIRoute):
    """Bounds the edit body at the upload cap before it is buffered or parsed."""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def bounded(request: Request) -> Response:
            # Starlette's cached Request forwards these bytes to the body parser.
            request._body = await read_bounded_body(
                request, get_settings().bundle_upload_max_bytes, subject="bundle edit"
            )
            return await handler(request)

        return bounded


async def create_version_from_edits(
    agent_id: uuid.UUID,
    version_id: uuid.UUID,
    edits: BundleEdits,
    session: SessionDep,
    store: StoreDep,
    tenant_id: CallerTenantDep,
) -> VersionOut:
    """Create a version from this one with some of its skill docs replaced.

    Every other file is carried over byte for byte. This version must be the one
    deployed in the edit's environment, and the result must pass upload validation;
    otherwise nothing is created. The caller deploys the new version like any other,
    naming this one as the expected version so that the answer still holds then.
    """

    base = await _load_version(session, agent_id, version_id, tenant_id=tenant_id)
    if base.bundle_ref is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND, "no bundle stored for this version"
        )
    deployed = await crud_deployments.get_deployed_version_id(
        session, agent_id, edits.environment
    )
    # An agent that runs nothing has no newer version to lose.
    if deployed not in (None, version_id):
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"version {base.version_label!r} is no longer the deployed version in "
            f"{edits.environment}; apply the edit to the deployed one",
        )
    settings = get_settings()
    apply = functools.partial(
        bundles.apply_skill_edits,
        max_uncompressed_bytes=settings.bundle_max_uncompressed_bytes,
        max_compression_ratio=settings.bundle_max_compression_ratio,
        max_members=settings.bundle_max_members,
    )
    try:
        data = await run_in_threadpool(apply, await store.get(base.bundle_ref), edits.files)
    except bundles.BundleEditRefused as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
    except bundles.UnsupportedArchive as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    if len(data) > settings.bundle_upload_max_bytes:
        raise HTTPException(
            status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            "the edited bundle exceeds the maximum size",
        )
    extension, content_type = await _validate_or_refuse(data)

    agent = await crud_agents.get_agent(session, agent_id, tenant_id=tenant_id)
    if agent is None:  # pragma: no cover -- the version lookup above proves it
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
    version = await deploy.create_bundled_version(
        store,
        session,
        agent,
        data,
        extension,
        content_type,
        version_label=edits.version_label,
        created_by=edits.created_by,
    )
    return VersionOut.model_validate(version)


router.add_api_route(
    "/edits",
    create_version_from_edits,
    methods=["POST"],
    response_model=VersionOut,
    status_code=status.HTTP_201_CREATED,
    route_class_override=_BoundedEditRoute,
)


@router.get("")
async def download_bundle(
    agent_id: uuid.UUID,
    version_id: uuid.UUID,
    session: SessionDep,
    store: StoreDep,
    tenant_id: CallerTenantDep,
) -> Response:
    version = await _load_version(session, agent_id, version_id, tenant_id=tenant_id)
    if version.bundle_ref is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND, "no bundle stored for this version"
        )
    data = await store.get(version.bundle_ref)
    return Response(content=data, media_type=_content_type_for(version.bundle_ref))
