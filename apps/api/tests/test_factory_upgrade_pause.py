"""#3127 AC2: a queued factory status comment says the install is paused.

When the worker upgrade quiesce marker exists, queued work is not stuck, it is
paused for an upgrade. The status comment says so while the request waits, and
the reconciler decides from the marker itself (fail-open on a read error).
"""

from __future__ import annotations

import importlib
import uuid
from typing import Any

import pytest
from curie_api import factory_notices, workitem_reconciler
from curie_api.config import Settings, get_settings
from curie_api.workitem_reconciler import WorkItemReconciler
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

PAUSED_LINE = (
    "Paused: this Curie installation is paused for an upgrade. "
    "Queued work starts when the upgrade finishes."
)


def _body(pill: str, paused: bool) -> str:
    return factory_notices.status_body(
        final=False, pr_url=None, awaiting_answer=False,
        request_id=uuid.uuid4(),
        card_url=None,
        pill_label=pill,
        phase_view=None,
        result=None,
        paused_for_upgrade=paused,
    )


def test_a_queued_status_names_the_upgrade_pause() -> None:
    assert PAUSED_LINE in _body("QUEUED", True)


def test_the_pause_line_is_absent_when_not_paused_or_not_queued() -> None:
    assert PAUSED_LINE not in _body("QUEUED", False)
    assert "paused for an upgrade" not in _body("RUNNING", True)


@pytest.fixture
def fresh_settings(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.delenv("CURIE_INSTALLATION_ID", raising=False)
    monkeypatch.delenv("KEY_PREFIX", raising=False)
    get_settings.cache_clear()
    yield monkeypatch
    get_settings.cache_clear()


def test_upgrade_quiesce_key_mirrors_the_worker(fresh_settings: Any) -> None:
    assert Settings().upgrade_quiesce_key() == "curie:worker:upgrade:quiesce"
    fresh_settings.setenv("CURIE_INSTALLATION_ID", "install-a")
    assert (
        Settings().upgrade_quiesce_key() == "curie:worker:upgrade:quiesce:install-a"
    )


@pytest.mark.parametrize("installation", ("", "acme-test"))
@pytest.mark.parametrize("prefix", ("curie:worker", "test:private:worker"))
@pytest.mark.parametrize("bridge", (False, True))
def test_api_worker_and_drain_share_the_key_authority(
    fresh_settings: Any, installation: str, prefix: str, bridge: bool
) -> None:
    from curie_worker.config import WorkerConfig
    from curie_worker.upgrade_drain import UpgradeDrainGate

    pause = importlib.import_module("curie_upgrade_pause")
    fresh_settings.setenv("CURIE_INSTALLATION_ID", installation)
    fresh_settings.setenv("KEY_PREFIX", prefix)
    api = Settings()
    worker = WorkerConfig(
        installation_id=installation,
        key_prefix=prefix,
        upgrade_legacy_quiesce=bridge,
    )
    expected = pause.authoritative_key(prefix, installation)
    assert api.upgrade_quiesce_key() == worker.upgrade_quiesce_key() == expected
    assert worker.upgrade_legacy_quiesce_key() == pause.legacy_key(prefix)
    # Key selection never contacts Valkey; this is the actual drain reader.
    gate = UpgradeDrainGate(None, worker)  # type: ignore[arg-type]
    assert gate._marker_keys() == pause.marker_keys(prefix, installation, bridge)


class _Valkey:
    def __init__(self, present: set[str], *, fail: bool = False) -> None:
        self.present = present
        self.fail = fail
        self.asked: list[str] = []

    async def exists(self, *keys: str) -> int:
        self.asked.extend(keys)
        if self.fail:
            raise ConnectionError("valkey down")
        return sum(1 for key in keys if key in self.present)


async def _flag_passed(
    monkeypatch: pytest.MonkeyPatch, valkey: _Valkey, settings: Settings
) -> Any:
    captured: list[dict[str, Any]] = []

    async def fake_sync(_session: Any, _settings: Any, **kwargs: Any) -> int:
        captured.append(kwargs)
        return 0

    monkeypatch.setattr(factory_notices, "sync_status_comments", fake_sync)
    monkeypatch.setattr(
        workitem_reconciler.factory_notices, "sync_status_comments", fake_sync
    )
    engine = create_async_engine(settings.database_url)
    try:
        reconciler = WorkItemReconciler(
            async_sessionmaker(engine, expire_on_commit=False), valkey, settings
        )  # type: ignore[arg-type]
        await reconciler._sync_status_comments()
    finally:
        await engine.dispose()
    assert len(captured) == 1
    return captured[0].get("paused_for_upgrade")


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("present", "fail", "expected"),
    [(True, False, True), (False, False, False), (True, True, False)],
)
async def test_reconciler_passes_the_pause_flag_from_the_marker(
    fresh_settings: Any, clean_db: None, present: bool, fail: bool, expected: bool
) -> None:
    fresh_settings.setenv("CURIE_INSTALLATION_ID", "install-a")
    settings = Settings()
    key = settings.upgrade_quiesce_key()
    valkey = _Valkey({key} if present else set(), fail=fail)
    assert await _flag_passed(fresh_settings, valkey, settings) is expected
    assert key in valkey.asked
