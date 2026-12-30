"""Shared fixtures of the Linear tracker adapter tests (#6111)."""

from __future__ import annotations

import pytest
from forge_fakes.linear import LinearFake


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def fake() -> LinearFake:
    return LinearFake(page_cap=2)
