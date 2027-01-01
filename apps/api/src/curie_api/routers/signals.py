"""Read-only code-defined signal catalog (ADR 0312, #6380).

The route reports only implemented provider/signal pairs. It stores nothing
and takes only the administrator credential, like the other console reads.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Response

from ..auth import require_administrator
from ..signal_catalog import SignalCatalog, build_catalog

router = APIRouter(
    prefix="/signals",
    tags=["signals"],
    dependencies=[Depends(require_administrator)],
)


@router.get("/catalog", response_model=SignalCatalog)
async def get_signal_catalog(response: Response) -> SignalCatalog:
    """Return the platform-owned catalog of implemented signals and providers."""

    response.headers["Cache-Control"] = "no-store"
    return build_catalog()
