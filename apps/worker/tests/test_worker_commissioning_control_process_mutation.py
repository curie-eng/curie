"""Mutation-focused assertions for the commissioning control composition.

Each test pins one branch, constant, message or call argument of
``curie_worker.commissioning_control_process`` that the primary suite leaves
unasserted, so a small source mutation changes an observable value.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import importlib
import os
import stat
import uuid
from typing import Any

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from curie_protected_hooks.authority_records import parse_manifest
from curie_protected_hooks.commissioning_producers import (
    ACL_PRINCIPALS,
    OBSERVATION_FACTS,
    AclBaseline,
    AclPrincipalState,
    AclPrincipalStateProducer,
)
from curie_protected_hooks.commissioning_records import parse_commissioning_permit
from curie_worker.commissioning_observation_channel import ObservationRequester
from curie_worker.commissioning_supervisor import CloseReport
from curie_worker.protected_launch_documents import LaunchControlUnavailable
from curie_worker.protected_launch_kubernetes import KubernetesLaunchAPI
from curie_worker.protected_launch_registry import RegistryUnavailable

from .protected_configuration_vectors import canonical
from .test_commissioning_control_profile import profile, projection
from .test_commissioning_probe_runtime import ASSIGNMENT, Api, Primitive, pod_name
from .test_commissioning_worker_entry import _name

vectors = importlib.import_module(_name + ".test_commissioning_provisioner")
records = importlib.import_module(_name + ".test_commissioning_records")

PRIMITIVE_FACT = "primitive_completions"


def product():
    from curie_worker import commissioning_control_process

    return commissioning_control_process


def binding():
    p = projection()
    built = vectors.built(admission_policy_sha256=profile().digest)
    m = built.manifest.as_dict()
    m["substrate"].update(
        authority_domain_id=p.as_dict()["authority_domain_id"],
        launch_identity=p.as_dict()["launch_identity"],
        launch_config_sha256=p.digest,
    )
    m["bundle_digest"] = {k: v for k, v in p.as_dict()["embedded_bundle"].items() if k != "path"}
    return product().ControlBinding(
        bootstrap=built.bootstrap,
        manifest=parse_manifest(canonical(m)),
        guard_config=built.guard_config,
        profile=profile(),
        projection=p,
    )


def permit_for(bound, *, manifest_digest=None, bootstrap_digest=None):
    value = records.permit_value()
    m, b = bound.manifest.as_dict(), bound.bootstrap.as_dict()
    for member in (
        "runtime_id",
        "runtime_generation",
        "execution_config_digest",
        "broker_identity",
        "guard_identity",
    ):
        value[member] = copy.deepcopy(m[member])
    value.update(
        manifest_digest=bound.manifest.digest if manifest_digest is None else manifest_digest,
        bootstrap_digest=(bound.bootstrap.digest if bootstrap_digest is None else bootstrap_digest),
        issuer_identity=copy.deepcopy(b["issuer_identity"]),
        control_identity=copy.deepcopy(b["control_identity"]),
        candidate_credentials=copy.deepcopy(b["candidate_credentials"]),
    )
    return parse_commissioning_permit(canonical(value))


class Producer:
    def __init__(self, fact: str) -> None:
        self._fact = fact

    @property
    def fact(self) -> str:
        return self._fact

    async def observe(self) -> str:
        return "b" * 64


class _Reader:
    async def getuser(self, username: str) -> object:
        raise AssertionError("never observed")

    async def key_read_denied(self, key: str) -> bool:
        raise AssertionError("never observed")


class _State:
    state = "running"
    exhausted = None
    broker_time_ms = 0


class FixedCampaign:
    def __init__(self, *, expires_at_ms: int = 10**15) -> None:
        self.expires_at_ms = expires_at_ms
        self.closes = 0

    async def status(self) -> _State:
        return _State()

    async def begin_close(self) -> None:
        self.closes += 1


class FixedLaunches:
    def __init__(self, unsettled: tuple[str, ...] = ()) -> None:
        self.unsettled = unsettled
        self.fences = 0
        self.closes = 0

    def fence(self) -> None:
        self.fences += 1

    async def close_campaign(self) -> tuple[str, ...]:
        self.closes += 1
        return self.unsettled


def guard_parts(bound):
    states = {name: AclPrincipalState(frozenset(), True) for name in ACL_PRINCIPALS}
    baseline = AclBaseline(bound.bootstrap, states)
    acl = AclPrincipalStateProducer(
        reader=_Reader(),
        baseline=baseline,
        observer_username="observer",
        provisioner_username="provisioner",
    )
    key = Ed25519PrivateKey.generate()
    pin = hashlib.sha256(
        key.public_key().public_bytes(
            serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    ).hexdigest()
    requester = ObservationRequester(
        api=object.__new__(KubernetesLaunchAPI),
        namespace="acme-control",
        channel=str(uuid.uuid4()),
        key=key.public_key(),
        pinned_spki_sha256=pin,
    )
    producers = tuple(Producer(fact) for fact in OBSERVATION_FACTS if fact != PRIMITIVE_FACT)
    return acl, requester, producers


def premeasured(bound, record, **changes):
    value = {name: "a" * 64 for name in OBSERVATION_FACTS}
    value.update(
        manifest=bound.manifest.digest,
        bootstrap=bound.bootstrap.digest,
        permit=record.digest,
        projection=bound.projection.digest,
    )
    value.update(changes)
    return value


async def opened(tmp_path, *, count=1, kubernetes=None, bound=None):
    api = product()
    root = tmp_path / "probes"
    root.mkdir(mode=0o700)
    return await api.ProbeBoot.open(
        root,
        binding=binding() if bound is None else bound,
        kubernetes=Api() if kubernetes is None else kubernetes,
        count=count,
    )


# --- Primitives and refusal diagnostics -----------------------------------------------------


def test_deadline_is_the_producer_constant_in_seconds(monkeypatch):
    api = product()
    monkeypatch.setitem(api.PRODUCER_CONSTANTS, "per_call_deadline_ms", 2500)
    value = api._deadline()
    assert value == 2.5
    assert type(value) is float
    monkeypatch.setitem(api.PRODUCER_CONSTANTS, "per_call_deadline_ms", 4000)
    assert api._deadline() == 4.0


def test_refusal_message_is_fixed_and_context_detached():
    api = product()
    try:
        try:
            raise ValueError("private producer detail")
        except ValueError:
            api._require(False)
    except api.ControlProcessRefused as error:
        assert str(error) == "Commissioning control process refused"
        assert error.args == ("Commissioning control process refused",)
        assert error.__cause__ is None
        assert error.__suppress_context__ is True
    else:  # pragma: no cover - the refusal must raise
        raise AssertionError("expected refusal")


def test_require_accepts_truthy_and_refuses_falsey():
    api = product()
    api._require(True)
    api._require(1)
    api._require("value")
    for value in (False, 0, "", None, [], {}):
        with pytest.raises(api.ControlProcessRefused):
            api._require(value)


# --- ControlBinding ---------------------------------------------------------------------------


def test_binding_keeps_the_supplied_members():
    api = product()
    bound = binding()
    rebuilt = api.ControlBinding(
        bootstrap=bound.bootstrap,
        manifest=bound.manifest,
        guard_config=bound.guard_config,
        profile=bound.profile,
        projection=bound.projection,
    )
    assert rebuilt.bootstrap is bound.bootstrap
    assert rebuilt.manifest is bound.manifest
    assert rebuilt.guard_config is bound.guard_config
    assert rebuilt.profile is bound.profile
    assert rebuilt.projection is bound.projection
    assert rebuilt.manifest.digest == bound.manifest.digest


@pytest.mark.parametrize(
    "mutate",
    [
        lambda m: m["substrate"].__setitem__("kind", "docker"),
        lambda m: m["substrate"].__setitem__(
            "authority_domain_id", "11111111-1111-4111-8111-111111111111"
        ),
        lambda m: m["substrate"].__setitem__("launch_identity", "launch/other"),
        lambda m: m["substrate"].__setitem__("launch_config_sha256", "a" * 64),
        lambda m: m.__setitem__("runner_image_digest", "sha256:" + "a" * 64),
        lambda m: m["bundle_digest"].__setitem__("object_identity", "bundle/other"),
        lambda m: m["bundle_digest"].__setitem__("sha256", "a" * 64),
    ],
)
def test_binding_refuses_each_substrate_or_digest_disagreement(mutate):
    api = product()
    bound = binding()
    m = bound.manifest.as_dict()
    mutate(m)
    with pytest.raises(api.ControlProcessRefused) as caught:
        api.ControlBinding(
            bootstrap=bound.bootstrap,
            manifest=parse_manifest(canonical(m)),
            guard_config=bound.guard_config,
            profile=bound.profile,
            projection=bound.projection,
        )
    assert caught.value.__cause__ is None


# --- BoundedProducer --------------------------------------------------------------------------


@pytest.mark.parametrize("fact", ["artifact", "network", "cni"])
def test_bounded_producer_exposes_the_inner_fact(fact):
    api = product()
    assert api.BoundedProducer(Producer(fact)).fact == fact


def test_bounded_producer_returns_the_fresh_value():
    async def scenario():
        api = product()
        assert await api.BoundedProducer(Producer("artifact")).observe() == "b" * 64

    asyncio.run(scenario())


def test_bounded_producer_refuses_an_inner_error_without_context():
    async def scenario():
        api = product()

        class Broken:
            fact = "artifact"

            async def observe(self):
                raise ValueError("private detail")

        with pytest.raises(api.ControlProcessRefused) as caught:
            await api.BoundedProducer(Broken()).observe()
        assert caught.value.__cause__ is None
        assert caught.value.__suppress_context__ is True

    asyncio.run(scenario())


def test_bounded_producer_does_not_swallow_cancellation():
    async def scenario():
        api = product()

        class Cancelled:
            fact = "artifact"

            async def observe(self):
                raise asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await api.BoundedProducer(Cancelled()).observe()

    asyncio.run(scenario())


# --- ProbeBoot.open ---------------------------------------------------------------------------


def test_probe_boot_constructor_records_the_runtime_identity(tmp_path):
    async def scenario():
        boot = await opened(tmp_path)
        try:
            assert boot.boot_id == boot.runtime.registry.boot_id
            assert boot.probe_ids == tuple(sorted(boot.probe_ids))
            assert len(boot.probe_ids) == 1
            assert boot.completions.fact == PRIMITIVE_FACT
            assert boot._released is False
            assert boot.registry_root == tmp_path / "probes" / boot.boot_id
        finally:
            assert await boot.close()

    asyncio.run(scenario())


def test_probe_boot_open_creates_a_private_lock_and_boot_directory(tmp_path, monkeypatch):
    api = product()
    root = tmp_path / "probes"
    root.mkdir(mode=0o700)
    synced: list[int] = []
    real_fsync = os.fsync

    def record(fd):
        synced.append(fd)
        real_fsync(fd)

    monkeypatch.setattr(api.os, "fsync", record)

    async def scenario():
        boot = await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)
        try:
            lock = root / "control.lock"
            info = lock.stat()
            assert stat.S_ISREG(info.st_mode)
            assert info.st_mode & 0o777 == 0o600
            assert info.st_nlink == 1
            assert info.st_uid == os.getuid()
            assert boot.registry_root.parent == root
            assert boot.registry_root.name == boot.boot_id
            assert boot.registry_root.stat().st_mode & 0o777 == 0o700
            assert boot._root_fd in synced
        finally:
            assert await boot.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("count,accepted", [(1, True), (64, True), (0, False), (65, False)])
def test_probe_boot_open_enforces_the_probe_count_bounds(tmp_path, count, accepted):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        if not accepted:
            with pytest.raises(api.ControlProcessRefused):
                await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=count)
            return
        boot = await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=count)
        try:
            assert len(boot.probe_ids) == count
            assert boot.probe_ids == tuple(sorted(boot.probe_ids))
        finally:
            assert await boot.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("count", [True, 1.0, "1", None])
def test_probe_boot_open_refuses_non_integer_counts(tmp_path, count):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        with pytest.raises(api.ControlProcessRefused):
            await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=count)

    asyncio.run(scenario())


def test_probe_boot_open_refuses_a_non_binding(tmp_path):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        with pytest.raises(api.ControlProcessRefused):
            await api.ProbeBoot.open(root, binding=object(), kubernetes=Api(), count=1)

        class Sub(api.ControlBinding):
            pass

        bound = binding()
        subclass = Sub(
            bootstrap=bound.bootstrap,
            manifest=bound.manifest,
            guard_config=bound.guard_config,
            profile=bound.profile,
            projection=bound.projection,
        )
        with pytest.raises(api.ControlProcessRefused):
            await api.ProbeBoot.open(root, binding=subclass, kubernetes=Api(), count=1)

    asyncio.run(scenario())


@pytest.mark.parametrize("kind", ["uppercase", "no-sqlite", "symlink", "dot-dot"])
def test_probe_boot_open_refuses_unrecognized_entries(tmp_path, kind):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        name = str(uuid.uuid4())
        if kind == "uppercase":
            (root / name.upper()).mkdir()
        elif kind == "no-sqlite":
            (root / name).mkdir()
        elif kind == "symlink":
            os.symlink(str(root / "missing"), str(root / name))
        else:
            os.symlink("../escape", str(root / name))
        with pytest.raises(api.ControlProcessRefused):
            await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)

    asyncio.run(scenario())


def test_probe_boot_open_refuses_an_empty_uuid_like_name(tmp_path):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        # A leading dash is not a UUID, whatever a permissive parser might accept.
        (root / "-1000000-0000-4000-8000-000000000001").mkdir()
        with pytest.raises(api.ControlProcessRefused):
            await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)

    asyncio.run(scenario())


@pytest.mark.parametrize("mode", [0o640, 0o660, 0o604])
def test_probe_boot_open_refuses_a_lock_with_any_other_permission(tmp_path, mode):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        lock = root / "control.lock"
        lock.write_bytes(b"")
        lock.chmod(mode)
        with pytest.raises(api.ControlProcessRefused):
            await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)

    asyncio.run(scenario())


def test_probe_boot_open_refuses_a_linked_or_directory_lock(tmp_path):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        lock = root / "control.lock"
        lock.write_bytes(b"")
        os.link(lock, tmp_path / "second-link")
        with pytest.raises(api.ControlProcessRefused):
            await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)
        os.unlink(tmp_path / "second-link")
        lock.unlink()
        lock.mkdir()
        with pytest.raises(api.ControlProcessRefused):
            await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)

    asyncio.run(scenario())


def test_probe_boot_open_retires_prior_rows_and_never_reuses_its_ids(tmp_path):
    api = product()
    old_boot = "10000000-0000-4000-8000-000000000001"
    old_probe = "10000000-0000-4000-8000-000000000002"
    new_boot = "10000000-0000-4000-8000-000000000003"
    new_probe = "10000000-0000-4000-8000-000000000004"

    class Sequence:
        def __init__(self, values):
            self._values = list(values)
            self._index = 0

        def __call__(self):
            value = self._values[self._index]
            self._index += 1
            return uuid.UUID(value)

    async def scenario():
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        kube = Api()
        old_original = api.uuid4
        api.uuid4 = Sequence([old_boot, old_probe])
        try:
            first = await api.ProbeBoot.open(root, binding=binding(), kubernetes=kube, count=1)
        finally:
            api.uuid4 = old_original
        try:
            assert first.boot_id == old_boot
            assert first.probe_ids == (old_probe,)
            await first.runtime.launch(old_probe, ASSIGNMENT)
            kube.run(pod_name(old_probe))
            await first.runtime.exercise(old_probe, Primitive())
        finally:
            first.release()

        api.uuid4 = Sequence([new_boot, old_probe, new_probe])
        try:
            second = await api.ProbeBoot.open(root, binding=binding(), kubernetes=kube, count=1)
        finally:
            api.uuid4 = old_original
        try:
            assert second.boot_id == new_boot
            assert second.probe_ids == (new_probe,)
            assert old_probe not in second.probe_ids
            assert not kube.objects
            previous = importlib.import_module(
                "curie_worker.commissioning_probe_registry"
            ).ProbeRegistry.open(
                str(root / old_boot),
                boot_id=second.boot_id,
                scope_digest=binding().profile.digest,
            )
            try:
                assert previous.get(old_probe).state == "retired"
            finally:
                previous.close()
        finally:
            assert await second.close()

    asyncio.run(scenario())


def test_probe_boot_open_releases_the_lock_after_a_failed_attempt(tmp_path):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        kube = Api()
        first = await api.ProbeBoot.open(root, binding=binding(), kubernetes=kube, count=1)
        probe_id = first.probe_ids[0]
        await first.runtime.launch(probe_id, ASSIGNMENT)
        kube.run(pod_name(probe_id))
        await first.runtime.exercise(probe_id, Primitive())
        assert await first.runtime.retire_all()
        first.release()

        class Unreadable(Api):
            async def read(self, *args):
                raise RuntimeError("private read detail")

        with pytest.raises(api.ControlProcessRefused):
            await api.ProbeBoot.open(root, binding=binding(), kubernetes=Unreadable(), count=1)

        # The failed attempt must not keep the lock or descriptors.
        reopened = await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)
        assert await reopened.close()

    asyncio.run(scenario())


def test_probe_boot_open_refuses_a_prior_probe_that_is_not_absent(tmp_path):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        kube = Api()
        first = await api.ProbeBoot.open(root, binding=binding(), kubernetes=kube, count=1)
        probe_id = first.probe_ids[0]
        await first.runtime.launch(probe_id, ASSIGNMENT)
        kube.run(pod_name(probe_id))
        await first.runtime.exercise(probe_id, Primitive())
        assert await first.runtime.retire_all()
        kube.objects[("services", "pl-s-" + probe_id.replace("-", ""))] = {"metadata": {}}
        first.release()
        with pytest.raises(api.ControlProcessRefused):
            await api.ProbeBoot.open(root, binding=binding(), kubernetes=kube, count=1)

    asyncio.run(scenario())


def test_probe_boot_open_propagates_base_exceptions(tmp_path, monkeypatch):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        real = api._open_root

        def interrupt(path):
            raise KeyboardInterrupt

        monkeypatch.setattr(api, "_open_root", interrupt)
        try:
            with pytest.raises(KeyboardInterrupt):
                await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)
        finally:
            monkeypatch.setattr(api, "_open_root", real)

    asyncio.run(scenario())


# --- ProbeBoot.release and close --------------------------------------------------------------


def test_probe_boot_release_closes_the_registry_and_both_descriptors(tmp_path):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        boot = await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)
        boot.release()
        assert boot._released is True
        with pytest.raises(RegistryUnavailable):
            boot.runtime.registry.probes()
        boot.release()  # idempotent, no second close
        reopened = await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)
        assert await reopened.close()

    asyncio.run(scenario())


def test_probe_boot_release_closes_descriptors_even_when_the_registry_raises(tmp_path):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        boot = await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)

        class BadRegistry:
            def __init__(self, real):
                self._real = real

            def close(self):
                self._real.close()
                raise RuntimeError("private registry detail")

        class BadRuntime:
            def __init__(self, real):
                self.registry = BadRegistry(real.registry)

            async def retire_all(self):
                raise AssertionError("not reached")

        boot.runtime = BadRuntime(boot.runtime)
        with pytest.raises(RuntimeError):
            boot.release()
        assert boot._released is True
        reopened = await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)
        assert await reopened.close()

    asyncio.run(scenario())


def test_probe_boot_close_outcomes(tmp_path):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)

        empty = await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)
        assert await empty.close() is True
        assert empty._released is True
        assert await empty.close() is False

        uncertain_root = tmp_path / "uncertain"
        uncertain_root.mkdir(mode=0o700)
        kube = Api()
        kube.answer_create = False
        uncertain = await api.ProbeBoot.open(
            uncertain_root, binding=binding(), kubernetes=kube, count=1
        )
        with pytest.raises(LaunchControlUnavailable):
            await uncertain.runtime.launch(uncertain.probe_ids[0], ASSIGNMENT)
        assert await uncertain.close() is False
        assert uncertain._released is True

        absent_root = tmp_path / "absent"
        absent_root.mkdir(mode=0o700)
        kube = Api()
        absent = await api.ProbeBoot.open(absent_root, binding=binding(), kubernetes=kube, count=1)
        probe_id = absent.probe_ids[0]
        await absent.runtime.launch(probe_id, ASSIGNMENT)
        kube.run(pod_name(probe_id))
        await absent.runtime.exercise(probe_id, Primitive())
        assert await absent.runtime.retire_all() is True
        kube.objects[("services", "pl-s-" + probe_id.replace("-", ""))] = {"metadata": {}}
        assert await absent.close() is False
        assert absent._released is True

    asyncio.run(scenario())


def test_probe_boot_close_turns_an_exception_into_incomplete_and_releases(tmp_path):
    async def scenario():
        api = product()
        root = tmp_path / "probes"
        root.mkdir(mode=0o700)
        boot = await api.ProbeBoot.open(root, binding=binding(), kubernetes=Api(), count=1)

        class Registry:
            @staticmethod
            def probes():
                return ()

            @staticmethod
            def close():
                return None

        class BrokenRuntime:
            registry = Registry()

            @staticmethod
            async def retire_all():
                raise RuntimeError("private retirement detail")

        boot.runtime = BrokenRuntime()
        assert await boot.close() is False
        assert boot._released is True

    asyncio.run(scenario())


# --- campaign_guard ---------------------------------------------------------------------------


def test_campaign_guard_composes_the_boot_and_signed_requester(tmp_path, monkeypatch):
    async def scenario():
        api = product()
        monkeypatch.setitem(api.PRODUCER_CONSTANTS, "per_call_deadline_ms", 2000)
        bound = binding()
        boot = await opened(tmp_path, bound=bound)
        try:
            permit = permit_for(bound)
            acl, requester, producers = guard_parts(bound)

            def phase():
                return None

            pre = premeasured(bound, permit)
            guard = api.campaign_guard(
                bound,
                permit=permit,
                probes=boot,
                premeasured=pre,
                producers=producers,
                acl=acl,
                phase=phase,
                requester=requester,
            )
            assert type(guard).__name__ == "ChannelCampaignGuard"
            assert guard.premeasured == pre
            assert guard._acl is acl
            assert guard._transport is requester
            assert guard._phase is phase
            assert guard._deadline == 30.0
            assert guard._acl_deadline == 2.0
            assert sorted(guard._control._producers) == sorted(OBSERVATION_FACTS)
            wrapped = guard._control._producers
            assert type(wrapped[PRIMITIVE_FACT]).__name__ == "BoundedProducer"
            assert wrapped[PRIMITIVE_FACT]._producer is boot.completions
            assert all(type(value).__name__ == "BoundedProducer" for value in wrapped.values())

            fresh = guard.premeasured
            fresh["manifest"] = "c" * 64
            assert guard.premeasured["manifest"] == bound.manifest.digest
        finally:
            assert await boot.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("name", ["manifest", "bootstrap", "permit", "projection"])
def test_campaign_guard_refuses_each_premeasured_mismatch(tmp_path, name):
    async def scenario():
        api = product()
        bound = binding()
        boot = await opened(tmp_path, bound=bound)
        try:
            permit = permit_for(bound)
            acl, requester, producers = guard_parts(bound)
            pre = premeasured(bound, permit, **{name: "c" * 64})
            with pytest.raises(api.ControlProcessRefused):
                api.campaign_guard(
                    bound,
                    permit=permit,
                    probes=boot,
                    premeasured=pre,
                    producers=producers,
                    acl=acl,
                    phase=lambda: None,
                    requester=requester,
                )
        finally:
            assert await boot.close()

    asyncio.run(scenario())


def test_campaign_guard_refuses_a_permit_bound_to_another_tuple(tmp_path):
    async def scenario():
        api = product()
        bound = binding()
        boot = await opened(tmp_path, bound=bound)
        try:
            acl, requester, producers = guard_parts(bound)
            for permit in (
                permit_for(bound, manifest_digest="0" * 64),
                permit_for(bound, bootstrap_digest="0" * 64),
            ):
                with pytest.raises(api.ControlProcessRefused):
                    api.campaign_guard(
                        bound,
                        permit=permit,
                        probes=boot,
                        premeasured=premeasured(bound, permit),
                        producers=producers,
                        acl=acl,
                        phase=lambda: None,
                        requester=requester,
                    )
        finally:
            assert await boot.close()

    asyncio.run(scenario())


def test_campaign_guard_refuses_a_scope_digest_foreign_to_the_binding(tmp_path):
    async def scenario():
        api = product()
        bound = binding()
        boot = await opened(tmp_path, bound=bound)
        try:
            permit = permit_for(bound)
            acl, requester, producers = guard_parts(bound)
            boot.runtime.registry._scope = "0" * 64
            with pytest.raises(api.ControlProcessRefused):
                api.campaign_guard(
                    bound,
                    permit=permit,
                    probes=boot,
                    premeasured=premeasured(bound, permit),
                    producers=producers,
                    acl=acl,
                    phase=lambda: None,
                    requester=requester,
                )
        finally:
            assert await boot.close()

    asyncio.run(scenario())


def test_campaign_guard_refuses_released_probes_and_wrong_types(tmp_path):
    async def scenario():
        api = product()
        bound = binding()
        boot = await opened(tmp_path, bound=bound)
        permit = permit_for(bound)
        acl, requester, producers = guard_parts(bound)
        pre = premeasured(bound, permit)

        cases = [
            dict(binding_value=object()),
            dict(permit=object()),
            dict(probes=object()),
            dict(producers=list(producers)),
            dict(requester=object()),
        ]
        for case in cases:
            arguments = dict(
                binding_value=bound,
                permit=permit,
                probes=boot,
                premeasured=pre,
                producers=producers,
                acl=acl,
                phase=lambda: None,
                requester=requester,
            )
            arguments.update(case)
            with pytest.raises(api.ControlProcessRefused):
                api.campaign_guard(
                    arguments["binding_value"],
                    permit=arguments["permit"],
                    probes=arguments["probes"],
                    premeasured=arguments["premeasured"],
                    producers=arguments["producers"],
                    acl=arguments["acl"],
                    phase=arguments["phase"],
                    requester=arguments["requester"],
                )

        # A caller's producer may never impersonate the boot's completion fact.
        with pytest.raises(api.ControlProcessRefused):
            api.campaign_guard(
                bound,
                permit=permit,
                probes=boot,
                premeasured=pre,
                producers=producers + (Producer(PRIMITIVE_FACT),),
                acl=acl,
                phase=lambda: None,
                requester=requester,
            )

        boot.release()
        with pytest.raises(api.ControlProcessRefused):
            api.campaign_guard(
                bound,
                permit=permit,
                probes=boot,
                premeasured=pre,
                producers=producers,
                acl=acl,
                phase=lambda: None,
                requester=requester,
            )

    asyncio.run(scenario())


def test_campaign_guard_refuses_runtime_subclasses_for_each_bound_type(tmp_path):
    async def scenario():
        api = product()
        bound = binding()
        boot = await opened(tmp_path, bound=bound)
        permit = permit_for(bound)
        acl, requester, producers = guard_parts(bound)
        pre = premeasured(bound, permit)

        class SubPermit(type(permit)):
            pass

        subclass_permit = SubPermit(permit.canonical_bytes)
        with pytest.raises(api.ControlProcessRefused):
            api.campaign_guard(
                bound,
                permit=subclass_permit,
                probes=boot,
                premeasured=premeasured(bound, permit),
                producers=producers,
                acl=acl,
                phase=lambda: None,
                requester=requester,
            )

        class SubBoot(api.ProbeBoot):
            pass

        root = tmp_path / "sub"
        root.mkdir(mode=0o700)
        subboot = await SubBoot.open(root, binding=bound, kubernetes=Api(), count=1)
        try:
            with pytest.raises(api.ControlProcessRefused):
                api.campaign_guard(
                    bound,
                    permit=permit,
                    probes=subboot,
                    premeasured=pre,
                    producers=producers,
                    acl=acl,
                    phase=lambda: None,
                    requester=requester,
                )
        finally:
            assert await subboot.close()

        class SubRequester(type(requester)):
            pass

        # A genuine subclass instance; __init__'s exact-type guard is not the point here.
        subclass_requester = object.__new__(SubRequester)
        subclass_requester._api = requester._api
        subclass_requester.channel = requester.channel
        subclass_requester._key = requester._key
        subclass_requester._timeout = requester._timeout
        subclass_requester._prefix = requester._prefix
        subclass_requester._gate = requester._gate
        subclass_requester._failed = requester._failed
        subclass_requester.calls = requester.calls
        assert type(subclass_requester) is not type(requester)
        assert isinstance(subclass_requester, type(requester))
        with pytest.raises(api.ControlProcessRefused):
            api.campaign_guard(
                bound,
                permit=permit,
                probes=boot,
                premeasured=pre,
                producers=producers,
                acl=acl,
                phase=lambda: None,
                requester=subclass_requester,
            )

        class SubTuple(tuple):
            pass

        with pytest.raises(api.ControlProcessRefused):
            api.campaign_guard(
                bound,
                permit=permit,
                probes=boot,
                premeasured=pre,
                producers=SubTuple(producers),
                acl=acl,
                phase=lambda: None,
                requester=requester,
            )
        assert await boot.close()

    asyncio.run(scenario())


# --- ControlClose -----------------------------------------------------------------------------


@pytest.mark.parametrize("joined", [True, False])
@pytest.mark.parametrize("unsettled", [(), ("launch-a",), None])
@pytest.mark.parametrize("retired", [True, False])
def test_control_close_requires_both_a_complete_campaign_and_retired_probes(
    joined, unsettled, retired
):
    api = product()
    report = CloseReport("revoked", joined, unsettled)
    close = api.ControlClose(report, retired)
    assert close.campaign is report
    assert close.probes_retired is retired
    assert close.complete is (joined and unsettled == () and retired)


# --- Bounded campaign wrappers ----------------------------------------------------------------


def test_bounded_view_passes_through_expiry_and_status():
    async def scenario():
        api = product()
        campaign = FixedCampaign(expires_at_ms=9876)
        view = api._BoundedCampaignView(campaign)
        assert view.expires_at_ms == 9876
        assert view.uncertain is False
        state = await view.status()
        assert type(state) is _State
        assert view.uncertain is False

    asyncio.run(scenario())


def test_bounded_view_marks_uncertain_on_error_or_timeout(monkeypatch):
    async def scenario():
        api = product()

        class Failing:
            expires_at_ms = 1

            async def status(self):
                raise ValueError("private journal detail")

            async def begin_close(self):
                raise ValueError("private journal detail")

        for method in ("status", "begin_close"):
            view = api._BoundedCampaignView(Failing())
            with pytest.raises(ValueError):
                await getattr(view, method)()
            assert view.uncertain is True

        class Cancelled:
            expires_at_ms = 1

            async def status(self):
                raise asyncio.CancelledError

        cancelled = api._BoundedCampaignView(Cancelled())
        with pytest.raises(asyncio.CancelledError):
            await cancelled.status()
        assert cancelled.uncertain is True

        monkeypatch.setitem(api.PRODUCER_CONSTANTS, "per_call_deadline_ms", 20)

        class Late:
            expires_at_ms = 1

            async def status(self):
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    return _State()

            async def begin_close(self):
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    return None

        for method in ("status", "begin_close"):
            late = api._BoundedCampaignView(Late())
            with pytest.raises(api.ControlProcessRefused):
                await getattr(late, method)()
            assert late.uncertain is True

    asyncio.run(scenario())


def test_bounded_launches_forwards_fence_and_result(monkeypatch):
    async def scenario():
        api = product()
        launches = FixedLaunches(("launch-a", "launch-b"))
        wrapped = api._BoundedCampaignLaunches(launches)
        assert wrapped.uncertain is False
        wrapped.fence()
        assert launches.fences == 1
        assert await wrapped.close_campaign() == ("launch-a", "launch-b")
        assert launches.closes == 1

        class Failing:
            async def close_campaign(self):
                raise RuntimeError("private launch detail")

        failing = api._BoundedCampaignLaunches(Failing())
        with pytest.raises(RuntimeError):
            await failing.close_campaign()
        assert failing.uncertain is True

        monkeypatch.setitem(api.PRODUCER_CONSTANTS, "per_call_deadline_ms", 20)

        class Late:
            async def close_campaign(self):
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    return ("late",)

        late = api._BoundedCampaignLaunches(Late())
        with pytest.raises(api.ControlProcessRefused):
            await late.close_campaign()
        assert late.uncertain is True

    asyncio.run(scenario())


# --- ControlProcess init ----------------------------------------------------------------------


def test_control_process_defaults_and_supervisor_composition(tmp_path):
    async def scenario():
        api = product()
        boot = await opened(tmp_path)
        try:
            process = api.ControlProcess(
                campaign=FixedCampaign(), launches=FixedLaunches(), probes=boot
            )
            assert process.supervisor._interval_s == 1.0
            assert process.supervisor._join_s == 10.0
            assert process.supervisor._close_s == 120.0
            assert process.supervisor._campaign is process._campaign
            assert process.supervisor._launches is process._launches
            assert process.probes is boot
            assert process._ran is False
            assert process.close_report is None
            assert type(process._campaign).__name__ == "_BoundedCampaignView"
            assert type(process._launches).__name__ == "_BoundedCampaignLaunches"
        finally:
            assert await boot.close()

        custom_parent = tmp_path / "custom"
        custom_parent.mkdir(mode=0o700)
        custom = await opened(custom_parent)
        try:
            process = api.ControlProcess(
                campaign=FixedCampaign(),
                launches=FixedLaunches(),
                probes=custom,
                interval_s=0.5,
                join_s=2.0,
                close_s=3.0,
            )
            assert process.supervisor._interval_s == 0.5
            assert process.supervisor._join_s == 2.0
            assert process.supervisor._close_s == 3.0
        finally:
            assert await custom.close()

    asyncio.run(scenario())


def test_control_process_refuses_released_or_foreign_probes(tmp_path):
    async def scenario():
        api = product()
        boot = await opened(tmp_path)
        boot.release()
        for probes in (boot, object()):
            with pytest.raises(api.ControlProcessRefused):
                api.ControlProcess(
                    campaign=FixedCampaign(), launches=FixedLaunches(), probes=probes
                )

        class SubBoot(api.ProbeBoot):
            pass

        root = tmp_path / "sub"
        root.mkdir(mode=0o700)
        sub = await SubBoot.open(root, binding=binding(), kubernetes=Api(), count=1)
        try:
            with pytest.raises(api.ControlProcessRefused):
                api.ControlProcess(campaign=FixedCampaign(), launches=FixedLaunches(), probes=sub)
        finally:
            assert await sub.close()

    asyncio.run(scenario())


# --- ControlProcess.run -----------------------------------------------------------------------


class FakeSupervisor:
    """Joins, ignores or cancels the owned session exactly as told."""

    def __init__(self, report: CloseReport, *, behaviour: str = "join") -> None:
        self.report = report
        self.behaviour = behaviour
        self.registered: list[Any] = []
        self.work: asyncio.Task[Any] | None = None
        self.revocations = 0
        self.watch_name: str | None = None

    def own(self, work):
        self.registered.append(work)
        self.work = asyncio.create_task(work, name="commissioning-owned-session")
        return self.work

    def revoke(self) -> None:
        self.revocations += 1

    async def run(self) -> CloseReport:
        self.watch_name = asyncio.current_task().get_name()
        assert self.work is not None
        if self.behaviour == "join":
            await asyncio.gather(self.work, return_exceptions=True)
        elif self.behaviour == "cancel":
            self.work.cancel()
            await asyncio.gather(self.work, return_exceptions=True)
        return self.report


def install(process, supervisor: FakeSupervisor):
    process.supervisor = supervisor
    return supervisor


def test_run_returns_the_clean_report_and_names_the_supervisor_task(tmp_path):
    async def scenario():
        api = product()
        boot = await opened(tmp_path)
        process = api.ControlProcess(
            campaign=FixedCampaign(), launches=FixedLaunches(), probes=boot
        )
        supervisor = install(process, FakeSupervisor(CloseReport("revoked", True, ())))
        ran: list[bool] = []

        async def driver():
            ran.append(True)

        result = await process.run(driver)
        try:
            assert result.complete is True
            assert result.campaign == CloseReport("revoked", True, ())
            assert result.probes_retired is True
            assert process.close_report is result
            assert supervisor.revocations == 1
            assert supervisor.watch_name == "commissioning-supervisor"
            assert supervisor.registered and ran == [True]
            with pytest.raises(api.ControlProcessRefused):
                await process.run(driver)
        finally:
            boot.release()

    asyncio.run(scenario())


def test_run_refuses_a_non_callable_without_consuming_the_single_use(tmp_path):
    async def scenario():
        api = product()
        boot = await opened(tmp_path)
        process = api.ControlProcess(
            campaign=FixedCampaign(), launches=FixedLaunches(), probes=boot
        )
        install(process, FakeSupervisor(CloseReport("revoked", True, ())))
        for value in (None, 1, object()):
            with pytest.raises(api.ControlProcessRefused):
                await process.run(value)
            assert process._ran is False
            assert process.close_report is None
        boot.release()

    asyncio.run(scenario())


def test_run_refuses_when_the_driver_has_not_joined(tmp_path):
    async def scenario():
        api = product()
        boot = await opened(tmp_path)
        process = api.ControlProcess(
            campaign=FixedCampaign(), launches=FixedLaunches(), probes=boot
        )
        supervisor = install(
            process, FakeSupervisor(CloseReport("revoked", True, ()), behaviour="ignore")
        )
        release = asyncio.Event()

        async def driver():
            await release.wait()

        try:
            with pytest.raises(api.ControlProcessRefused):
                await process.run(driver)
            assert supervisor.revocations == 1
            assert boot._released is True
            assert supervisor.work is not None and not supervisor.work.done()
        finally:
            release.set()
            assert supervisor.work is not None
            await asyncio.gather(supervisor.work, return_exceptions=True)
            boot.release()

    asyncio.run(scenario())


def test_run_refuses_when_the_owned_session_was_cancelled(tmp_path):
    async def scenario():
        api = product()
        boot = await opened(tmp_path)
        process = api.ControlProcess(
            campaign=FixedCampaign(), launches=FixedLaunches(), probes=boot
        )
        install(process, FakeSupervisor(CloseReport("expired", True, ()), behaviour="cancel"))

        async def driver():
            await asyncio.Event().wait()

        try:
            with pytest.raises(api.ControlProcessRefused):
                await process.run(driver)
        finally:
            boot.release()

    asyncio.run(scenario())


def test_run_hides_a_driver_failure_behind_the_fixed_refusal(tmp_path):
    async def scenario():
        api = product()
        boot = await opened(tmp_path)
        process = api.ControlProcess(
            campaign=FixedCampaign(), launches=FixedLaunches(), probes=boot
        )
        supervisor = install(process, FakeSupervisor(CloseReport("revoked", True, ())))

        async def driver():
            raise RuntimeError("private driver detail")

        try:
            with pytest.raises(
                api.ControlProcessRefused, match="^Commissioning control process refused$"
            ):
                await process.run(driver)
            assert supervisor.revocations == 1
            assert process.close_report is not None
            assert process.close_report.complete is True
        finally:
            boot.release()

    asyncio.run(scenario())


@pytest.mark.parametrize("member", ["campaign", "launches"])
def test_run_drops_a_report_from_an_uncertain_bounded_member(tmp_path, member):
    async def scenario():
        api = product()
        boot = await opened(tmp_path)
        process = api.ControlProcess(
            campaign=FixedCampaign(), launches=FixedLaunches(), probes=boot
        )
        install(process, FakeSupervisor(CloseReport("expired", True, ())))
        getattr(process, "_" + member).uncertain = True

        async def driver():
            return

        try:
            with pytest.raises(api.ControlProcessRefused):
                await process.run(driver)
            report = process.close_report
            assert report is not None
            assert report.campaign == CloseReport("expired", True, None)
            assert report.campaign.unsettled is None
            assert report.campaign.joined is True
            assert report.campaign.reason == "expired"
            assert report.probes_retired is True
            assert report.complete is False
        finally:
            boot.release()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "report",
    [
        CloseReport("revoked", False, ()),
        CloseReport("revoked", True, ("launch-a",)),
        CloseReport("revoked", False, None),
    ],
)
def test_run_refuses_an_incomplete_clean_report(tmp_path, report):
    async def scenario():
        api = product()
        boot = await opened(tmp_path)
        process = api.ControlProcess(
            campaign=FixedCampaign(), launches=FixedLaunches(), probes=boot
        )
        install(process, FakeSupervisor(report))

        async def driver():
            return

        try:
            with pytest.raises(api.ControlProcessRefused):
                await process.run(driver)
            assert process.close_report is not None
            assert process.close_report.complete is False
        finally:
            boot.release()

    asyncio.run(scenario())


def test_repeated_cancellation_still_settles_and_reports(tmp_path):
    async def scenario():
        api = product()
        boot = await opened(tmp_path)
        process = api.ControlProcess(
            campaign=FixedCampaign(), launches=FixedLaunches(), probes=boot
        )
        install(process, FakeSupervisor(CloseReport("revoked", True, ())))
        entered, allow = asyncio.Event(), asyncio.Event()
        cleanup_names: list[str] = []

        async def slow_close():
            cleanup_names.append(asyncio.current_task().get_name())
            entered.set()
            await allow.wait()
            return True

        boot.close = slow_close

        async def driver():
            return

        task = asyncio.create_task(process.run(driver))
        await asyncio.wait_for(entered.wait(), 5)
        task.cancel()
        allow.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        assert cleanup_names == ["commissioning-control-cleanup"]
        assert process.close_report is not None
        assert process.close_report.complete is True
        boot.release()

    asyncio.run(scenario())
