"""Public keys for the two connector proof purposes."""

from curie_connector_auth import ProofRefused
from curie_connector_auth._wire import PATHS, Profile
from fastapi import APIRouter, HTTPException, Response

from ..config import get_settings
from ..connector_proofs import ConnectorProofSigner

router = APIRouter(tags=["connector proof keys"])


def _jwks(profile: Profile, response: Response) -> dict[str, list[dict[str, str]]]:
    try:
        keys = ConnectorProofSigner(get_settings()).jwks(profile)
    except ProofRefused:
        raise HTTPException(
            status_code=503,
            detail="authority_unavailable",
            headers={"Cache-Control": "no-store"},
        ) from None
    response.headers["Cache-Control"] = "no-store"
    return keys


@router.get(PATHS["workload"])
def get_workload_jwks(response: Response) -> dict[str, list[dict[str, str]]]:
    return _jwks("workload", response)


@router.get(PATHS["approval"])
def get_approval_jwks(response: Response) -> dict[str, list[dict[str, str]]]:
    return _jwks("approval", response)
