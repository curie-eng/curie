import hashlib
import socket
from uuid import uuid4

import pytest
import redis
from curie_connector_auth import ProofRefused
from curie_connector_auth.replay import InMemoryReplayStore, RedisReplayStore
from curie_test_support.valkey import NO_RETRY, connect_or_skip


def test_memory_store_refuses_replay_until_expiry(proofs):
    store = InMemoryReplayStore()
    nonce = uuid4()
    expires = proofs.now + 6
    assert store.reserve(proofs.issuer, proofs.audience, nonce, expires)
    proofs.now = expires - 1
    assert not store.reserve(proofs.issuer, proofs.audience, nonce, expires)
    assert store.reserve(proofs.issuer, f"{proofs.audience}-other", nonce, expires)
    proofs.now = expires
    assert store.reserve(proofs.issuer, proofs.audience, nonce, expires + 6)


def test_redis_reservations_are_shared_and_expired_by_the_store(proofs):
    nonce = uuid4()
    binding = f"{proofs.issuer}\0{proofs.audience}\0{nonce}".encode()
    key = "curie:connector-approval:" + hashlib.sha256(binding).hexdigest()
    with connect_or_skip() as client, connect_or_skip() as replica:
        primary_store = RedisReplayStore(client)
        replica_store = RedisReplayStore(replica)
        expires = client.time()[0] + 60
        try:
            assert primary_store.reserve(proofs.issuer, proofs.audience, nonce, expires)
            assert not replica_store.reserve(proofs.issuer, proofs.audience, nonce, expires)
            assert client.expiretime(key) == expires

            assert client.expireat(key, client.time()[0] - 1)
            assert replica_store.reserve(proofs.issuer, proofs.audience, nonce, expires)
        finally:
            client.delete(key)


def test_redis_store_failure_fails_closed(proofs):
    verifier = proofs.verifier()
    approval = proofs.headers("approval")
    with socket.socket() as closed_endpoint:
        closed_endpoint.bind(("127.0.0.1", 0))
        host, port = closed_endpoint.getsockname()
        with redis.Redis(host=host, port=port, retry=NO_RETRY, socket_connect_timeout=1) as client:
            with pytest.raises(ProofRefused, match="^authority_unavailable$"):
                proofs.consume(verifier, approval, store=RedisReplayStore(client))
    assert proofs.consume(verifier, approval).tool == "write"
