"""Lookup slot admission is a separate bound from the two second exchange.

A burst larger than the two slot cap must still be admitted when each lookup
is fast enough to finish once it holds a slot. Exceeding the configured wait
returns a capacity result and does not open another exchange.
"""

from __future__ import annotations

import asyncio
import importlib.util
from pathlib import Path
from typing import Any

from curie_api.config import Settings
from curie_api.identity.http_transport import ADMISSION_WAIT_SECONDS
from curie_internal.identity_authority import IDENTITY_CALLER_WAIT_SECONDS

# The turn composition budget: caller wait minus its one second margin.
_COMPOSITION_BUDGET_SECONDS = IDENTITY_CALLER_WAIT_SECONDS - 1.0
# Long enough that three waves of two slots exceed the old combined budget,
# and short enough that a separate admission wait still finishes inside it.
_LOOKUP_DELAY_SECONDS = 1.05


def _support() -> Any:
    path = Path(__file__).resolve().parents[3] / "tests/http_identity/conftest.py"
    spec = importlib.util.spec_from_file_location("identity_lookup_admission_support", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _run(tmp_path: Path, scenario: Any) -> None:
    support = _support()

    async def guarded() -> None:
        rig = support.Rig(tmp_path)
        try:
            async with asyncio.timeout(14):
                await scenario(support, rig)
        finally:
            await rig.cleanup()

    asyncio.run(guarded())


def test_admission_wait_default_matches_the_settings_field() -> None:
    """The documented default is the transport constant the API setting uses."""
    field = Settings.model_fields["http_identity_admission_wait_seconds"]
    assert field.default == ADMISSION_WAIT_SECONDS == 3.0


def test_burst_above_the_slot_cap_admits_every_lookup(tmp_path: Path) -> None:
    """Six fast lookups against two slots all finish inside the composition budget."""

    async def scenario(support: Any, rig: Any) -> None:
        module = support.transport_api()

        async def paced(reader: Any, writer: Any) -> None:
            # Hold the exchange long enough that a slot wait inside the two
            # second budget cannot finish the third wave of a six lookup burst.
            try:
                await asyncio.wait_for(asyncio.Event().wait(), _LOOKUP_DELAY_SECONDS)
            except TimeoutError:
                pass
            writer.write(support.wire(support.response()))
            await writer.drain()

        listener = await rig.listen(paced)
        client = rig.client(
            module,
            allow_loopback_http=True,
            admission_wait_seconds=ADMISSION_WAIT_SECONDS,
        )
        kwargs = {
            "target": support.target(module, listener.url),
            "bearer": module.ProviderBearer(support.TOKEN),
            "request": support.request(),
            "limits": support.limits(),
        }
        loop = asyncio.get_running_loop()

        async def one() -> str:
            deadline = loop.time() + _COMPOSITION_BUDGET_SECONDS
            for _attempt in range(3):
                if loop.time() >= deadline:
                    return "budget"
                result = await client.lookup(**kwargs, deadline=deadline)
                if isinstance(result, module.HttpIdentityObservation):
                    return "ok"
                if isinstance(result, module.AdmissionUnavailable):
                    return "admission"
                if getattr(result, "code", None) == "unavailable" and loop.time() < deadline:
                    continue
                return "unavailable"
            return "attempts"

        kinds = await asyncio.gather(*[one() for _ in range(6)])
        assert kinds == ["ok"] * 6
        assert listener.connections == 6

    _run(tmp_path, scenario)


def test_expired_exchange_budget_does_not_keep_the_slot(tmp_path: Path) -> None:
    """A lookup that reserves a slot and then misses the exchange deadline releases it."""

    async def scenario(support: Any, rig: Any) -> None:
        module = support.transport_api()

        async def paced(reader: Any, writer: Any) -> None:
            writer.write(support.wire(support.response()))
            await writer.drain()

        listener = await rig.listen(paced)
        client = rig.client(
            module, allow_loopback_http=True, admission_wait_seconds=3.0,
        )
        loop = asyncio.get_running_loop()
        real_time = loop.time
        armed = {"on": False, "once": False}

        def jumped() -> float:
            return real_time() + (100.0 if armed["on"] else 0.0)

        class _Slots(set):
            def add(self, operation: Any) -> None:
                super().add(operation)
                if not armed["once"]:
                    armed["on"] = True
                    armed["once"] = True

        client._operations = _Slots()
        loop.time = jumped
        kwargs = {
            "target": support.target(module, listener.url),
            "bearer": module.ProviderBearer(support.TOKEN),
            "request": support.request(),
            "limits": support.limits(),
        }
        try:
            missed = await client.lookup(**kwargs, deadline=real_time() + 2.0)
            assert not isinstance(missed, module.HttpIdentityObservation)
            armed["on"] = False
            follow = await client.lookup(
                **kwargs, deadline=real_time() + 2.0,
            )
        finally:
            loop.time = real_time
        assert isinstance(follow, module.HttpIdentityObservation)
        assert listener.connections == 1
        report = await client.aclose()
        assert report.state == "closed"

    _run(tmp_path, scenario)


def test_slot_wait_past_the_caller_deadline_is_capacity_not_access(tmp_path: Path) -> None:
    """A 5s admission wait that hits the caller deadline is not an access refusal."""

    async def scenario(support: Any, rig: Any) -> None:
        module = support.transport_api()
        release = rig.event()

        async def hold(reader: Any, writer: Any) -> None:
            await release.wait()

        listener = await rig.listen(hold)
        client = rig.client(
            module, allow_loopback_http=True, admission_wait_seconds=5.0,
        )
        kwargs = {
            "target": support.target(module, listener.url),
            "bearer": module.ProviderBearer(support.TOKEN),
            "request": support.request(),
            "limits": support.limits(),
        }
        holders = [rig.task(client.lookup(**kwargs)) for _ in range(2)]
        async with asyncio.timeout(1):
            while listener.connections != 2:
                await asyncio.sleep(0)
        loop = asyncio.get_running_loop()
        # Shorter than the holders' exchange so the slots are still occupied
        # when the caller's capacity budget expires. The outer timeout is the
        # composition budget's stand-in and is registered first.
        deadline = loop.time() + 0.3
        try:
            async with asyncio.timeout_at(deadline):
                overflow = await client.lookup(**kwargs, deadline=deadline)
        except TimeoutError:
            overflow = None
        finally:
            release.set()
            for task in holders:
                task.cancel()
        assert isinstance(overflow, module.AdmissionUnavailable)

    _run(tmp_path, scenario)


def test_exceeding_the_admission_bound_starts_no_exchange(tmp_path: Path) -> None:
    """A lookup that cannot get a slot within the bound does not call the provider."""

    async def scenario(support: Any, rig: Any) -> None:
        module = support.transport_api()
        release = rig.event()

        async def hold(reader: Any, writer: Any) -> None:
            await release.wait()
            writer.write(support.wire(support.response()))
            await writer.drain()

        listener = await rig.listen(hold)
        client = rig.client(
            module, allow_loopback_http=True, admission_wait_seconds=0.05,
        )
        kwargs = {
            "target": support.target(module, listener.url),
            "bearer": module.ProviderBearer(support.TOKEN),
            "request": support.request(),
            "limits": support.limits(),
        }
        holders = [rig.task(client.lookup(**kwargs)) for _ in range(2)]
        async with asyncio.timeout(1):
            while listener.connections != 2:
                await asyncio.sleep(0)
        overflow = await client.lookup(**kwargs)
        assert isinstance(overflow, module.AdmissionUnavailable)
        assert listener.connections == 2
        release.set()
        for task in holders:
            assert isinstance(await task, module.HttpIdentityObservation)

    _run(tmp_path, scenario)
