"""Shared per-test Valkey fixtures for the worker test suite.

``sync_redis`` and ``names`` are used by ``tests/kernel`` (via
``kernel/conftest.py``'s ``make_harness``) and by ``tests/test_delivery_lease.py``,
which drives the lease store directly against the same real Valkey without a
full kernel harness. Living here at the package root makes pytest resolve ONE
definition for both -- and for anything else under ``tests/`` that wants a
throwaway, collision-free Valkey namespace -- rather than two copies that can
quietly diverge, which is exactly what had already happened between them.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any

import pytest

# Deferred to first redis fixture use: pure unit tests here (heartbeat,
# slack sink) must not pay the redis/valkey import graph at collection.
redis: Any = None
connect_or_skip: Any = None
_lazy_done = False


def _lazy_imports() -> None:
    global _lazy_done, redis, connect_or_skip
    if _lazy_done:
        return
    import redis as _redis
    from curie_test_support.valkey import connect_or_skip as _connect

    redis = _redis
    connect_or_skip = _connect
    _lazy_done = True


@pytest.fixture
def sync_redis() -> Iterator[Any]:
    _lazy_imports()
    client = connect_or_skip(decode_responses=True)
    yield client
    client.close()


@pytest.fixture
def names(sync_redis: Any) -> Iterator[dict[str, str]]:
    """Per-test-unique stream / group / key prefixes on the shared Valkey.

    ``sandbox_prefix`` is written to by the kernel harness's sandbox substrate
    (its affinity store); ``test_delivery_lease.py`` never creates keys under
    it, so cleaning that pattern there is simply a no-op scan rather than a
    narrower override. The glob list below is the union of the two formerly
    separate copies, not a pick between them -- a dropped glob here silently
    leaks Valkey keys between tests.
    """
    token = uuid.uuid4().hex
    ns = {
        "stream": f"test:curie:runs:{token}",
        "group": f"g-{token}",
        "prefix": f"test:curie:worker:{token}",
        "sandbox_prefix": f"test:curie:sandbox:{token}",
    }
    _purge_names(sync_redis, ns)
    yield ns
    _purge_names(sync_redis, ns)


def _purge_names(sync_redis: Any, ns: dict[str, str]) -> None:
    """Remove every key under one test's names, on a clean start and at the end.

    A test killed before its teardown leaves its stream, consumer group, pending
    entries, dead-letter stream and prefixed keys behind (#6266). Clearing them
    at the start as well means no test begins from a predecessor's leftovers,
    whatever ended that predecessor. ``{stream}*`` takes the stream and its
    ``:dead`` graveyard; deleting the stream takes its consumer groups with it.
    """

    for pat in (f"{ns['prefix']}*", f"{ns['sandbox_prefix']}*", f"{ns['stream']}*"):
        keys = list(sync_redis.scan_iter(match=pat))
        if keys:
            sync_redis.delete(*keys)
