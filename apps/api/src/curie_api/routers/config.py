"""The open `/config` endpoint: it exposes display configuration.

Like `/health`, this route carries no `require_api_key` dependency so the UI can
read the workspace name and runner default before the user has supplied a key.
The values come from `get_settings()`, which reads the environment at first-call time
(env vars are fixed at pod start in practice).
"""

from fastapi import APIRouter

from curie_api.schemas.agents import AppConfig

from ..config import get_settings

router = APIRouter(tags=["config"])


@router.get("/config", response_model=AppConfig)
async def get_config() -> AppConfig:
    settings = get_settings()
    return AppConfig(
        org_name=settings.org_name,
        default_model=settings.default_model or None,
        default_max_usd_per_run=settings.default_max_usd_per_run,
        default_max_output_tokens_per_run=settings.default_max_output_tokens_per_run,
    )
