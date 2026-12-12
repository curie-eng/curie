"""Lookup slot admission is a separate bound from the two second exchange.

A burst larger than the two slot cap must still be admitted when each lookup
is fast enough to finish once it holds a slot. Exceeding the configured wait
returns a capacity result and does not open another exchange.
"""

from __future__ import annotations

import asyncio
from typing import Any

from curie_api.config import Settings
from curie_api.identity.http_transport import ADMISSION_WAIT_SECONDS
from curie_internal.identity_authority import IDENTITY_CALLER_WAIT_SECONDS

# The turn composition budget: caller wait minus its one second margin.
_COMPOSITION_BUDGET_SECONDS = IDENTITY_CALLER_WAIT_SECONDS - 1.0
# Long enough that three waves of two slots exceed the old combined budget,
# and short enough that a separate admission wait still finishes inside it.
_LOOKUP_DELAY_SECONDS = 1.05


def test_admission_wait_default_matches_the_settings_field() -> None:
    """The documented default is the transport constant the API setting uses."""
    field = Settings.model_fields["http_identity_admission_wait_seconds"]
    assert field.default == ADMISSION_WAIT_SECONDS == 3.0


def test_burst_above_the_slot_cap_admits_every_lookup(
    support: Any, run_transport: Any,
) -> None:
    """Six fast lookups against two slots all finish inside the composition budget."""
    module = support.api()

    async def scenario(rig: Any) -> None:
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
            module, allow_loopback_http=True, admission_wait_seconds=ADMISSION_WAIT_SECONDS,
        )
        kwargs = {
            "target": support.target(module, listener.url),
            "bearer": module.ProviderBearer(support.token),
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

    run_transport(scenario)


def test_exceeding_the_admission_bound_starts_no_exchange(
    support: Any, run_transport: Any,
) -> None:
    """A lookup that cannot get a slot within the bound does not call the provider."""
    module = support.api()

    async def scenario(rig: Any) -> None:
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
            "bearer": module.ProviderBearer(support.token),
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

    run_transport(scenario)
