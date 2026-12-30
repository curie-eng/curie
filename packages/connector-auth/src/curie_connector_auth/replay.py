"""Reference replay stores for single-process and multi-replica receivers."""

import hashlib
import time
from threading import Lock
from typing import Protocol
from uuid import UUID


class ReplayStore(Protocol):
    def reserve(self, issuer: str, audience: str, nonce: UUID, retain_until: int) -> bool: ...


class InMemoryReplayStore:
    """Reserve across threads in one process."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._reserved: dict[tuple[str, str, UUID], int] = {}

    def reserve(self, issuer: str, audience: str, nonce: UUID, retain_until: int) -> bool:
        key = (issuer, audience, nonce)
        with self._lock:
            now = time.time()
            for expired, expires_at in tuple(self._reserved.items()):
                if expires_at <= now:
                    del self._reserved[expired]
            if key in self._reserved:
                return False
            self._reserved[key] = retain_until
            return True


class _RedisClient(Protocol):
    def set(self, name: str, value: bytes, *, nx: bool, exat: int) -> bool | None: ...


class RedisReplayStore:
    """Reserve on a shared Redis 6.2+ or Valkey instance via a synchronous client."""

    def __init__(self, client: _RedisClient) -> None:
        self._client = client

    def reserve(self, issuer: str, audience: str, nonce: UUID, retain_until: int) -> bool:
        binding = f"{issuer}\0{audience}\0{nonce}".encode()
        key = "curie:connector-approval:" + hashlib.sha256(binding).hexdigest()
        return self._client.set(key, b"1", nx=True, exat=retain_until) is True
