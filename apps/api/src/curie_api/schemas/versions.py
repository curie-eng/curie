import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict, field_validator

from ..models import GIT_FLOW_CREATED_BY, Environment
from .common import validate_optional_commit_sha


def _reject_internal_provenance(value: str) -> str:
    if value == GIT_FLOW_CREATED_BY:
        raise ValueError("created_by is reserved for internal Git flow versions")
    return value


class VersionCreate(BaseModel):
    version_label: str
    bundle_ref: str | None = None
    commit_sha: str | None = None
    created_by: str

    _check_commit_sha = field_validator("commit_sha")(validate_optional_commit_sha)
    _check_created_by = field_validator("created_by")(_reject_internal_provenance)


class VersionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    agent_id: uuid.UUID
    version_label: str
    bundle_ref: str | None
    bundle_sha256: str | None
    commit_sha: str | None
    created_by: str
    created_at: datetime


class BundleOut(BaseModel):
    """Result of storing a bundle for a version."""

    version_id: uuid.UUID
    bundle_ref: str
    bundle_sha256: str
    size_bytes: int


class BundleEdits(BaseModel):
    """A new version made from a deployed one by replacing some of its skill docs."""

    version_label: str
    created_by: str
    # Where the new version will be deployed: the base must be what runs there.
    environment: Environment
    # Path relative to the bundle root -> the file's whole new text.
    files: dict[str, str]

    _check_created_by = field_validator("created_by")(_reject_internal_provenance)


class BundleFile(BaseModel):
    """One text file inside a stored bundle (path relative to the bundle root)."""

    path: str
    content: str


class BundleFiles(BaseModel):
    """The readable text surfaces of a version's stored bundle, not all its files."""

    files: list[BundleFile]
