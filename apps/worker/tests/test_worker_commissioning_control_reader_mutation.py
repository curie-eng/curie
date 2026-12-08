"""Mutation tests for the provisioner-side control reader."""

from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest
from curie_protected_hooks.commissioning_local_installation import OWNER_LABEL, LocalCluster
from curie_protected_hooks.commissioning_local_ownership import OwnershipLedger
from curie_worker import commissioning_control_reader as api
from curie_worker.commissioning_control_installation import (
    ControlInstallationRefused,
)
from curie_worker.managed_cni_probe_kit import PRODUCER_CONSTANTS

from .test_commissioning_control_observer import INSTALLED, ROSTER

OWNER = ROSTER[0]["metadata"]["labels"][OWNER_LABEL]
FOREIGN_OWNER = "curie-commission-ffffffffffff"
# The five argv members ClusterCommands prepends to every kubectl invocation.


class Commands:
    """Recording command boundary: one canned stdout or one raised error."""

    def __init__(self) -> None:
        self.calls: list[tuple[list[str], float]] = []
        self.stdout: bytes = b"{}"
        self.error: BaseException | None = None

    def run(self, argv: Any, *, stdin: bytes | None = None, timeout: float) -> bytes:
        self.calls.append((list(argv), timeout))
        if self.error is not None:
            raise self.error
        return self.stdout


def make_ledger(tmp_path: Any, *, owner: str = OWNER, name: str = "ledger") -> OwnershipLedger:
    return OwnershipLedger.create(tmp_path / name, owner=owner)


def make_reader(
    tmp_path: Any, *, owner: str = OWNER
) -> tuple[api.KubernetesControlReader, Commands, OwnershipLedger]:
    ledger = make_ledger(tmp_path, owner=owner)
    commands = Commands()
    return api.KubernetesControlReader(LocalCluster(ledger, runner=commands)), commands, ledger


def bind(ledger: OwnershipLedger, pairs: Any) -> None:
    for key, uid in pairs:
        ledger.bind(ledger.intend("kubernetes", key), owner=ledger.owner, uid=uid)


def roster(owner: str = OWNER) -> tuple[dict[str, Any], ...]:
    documents = deepcopy(ROSTER)
    for document in documents:
        document["metadata"]["labels"] = {OWNER_LABEL: owner}
    return tuple(documents)


def assert_refused(call: Any) -> None:
    with pytest.raises(ControlInstallationRefused) as caught:
        call()
    assert str(caught.value) == "Protected control installation refused"
    assert caught.value.__cause__ is None
    assert caught.value.__suppress_context__ is True


def object_of_size(size: int) -> bytes:
    head, tail = b'{"k": "', b'"}'
    return head + b"a" * (size - len(head) - len(tail)) + tail


@pytest.mark.parametrize("value", [5])
def test_name_requires_a_real_string(value):
    assert_refused(lambda: api._name(value))


def test_reader_requires_the_exact_local_cluster_type(tmp_path):
    ledger = make_ledger(tmp_path)
    commands = Commands()
    cluster = LocalCluster(ledger, runner=commands)

    class Child(LocalCluster):
        pass

    child = Child(ledger, runner=commands)
    assert_refused(lambda: api.KubernetesControlReader(object()))
    assert_refused(lambda: api.KubernetesControlReader(child))
    assert api.KubernetesControlReader(cluster).request_timeout == 4.0


def test_request_timeout_is_the_producer_deadline_capped_at_four_seconds(tmp_path, monkeypatch):
    reader, commands, _ = make_reader(tmp_path)
    assert reader.request_timeout == 4.0
    assert isinstance(reader.request_timeout, float)

    monkeypatch.setitem(PRODUCER_CONSTANTS, "per_call_deadline_ms", 2500)
    assert reader.request_timeout == 2.5
    commands.stdout = b'{"metadata": {}}'
    assert reader.read("v1/Secret/acme-control/x") == {"metadata": {}}
    argv, timeout = commands.calls[-1]
    assert argv[-2:] == ["--request-timeout=2.5s", "--output=json"]
    assert timeout == 2.5

    monkeypatch.setitem(PRODUCER_CONSTANTS, "per_call_deadline_ms", 9000)
    assert reader.request_timeout == 4.0

    monkeypatch.setitem(PRODUCER_CONSTANTS, "per_call_deadline_ms", 1)
    assert reader.request_timeout == 0.001


@pytest.mark.parametrize(
    "key",
    [
        "apps/v1/Deployment//guard-object",
        "admissionregistration.k8s.io/v1/ValidatingWebhookConfiguration/acme-control/x",
    ],
)
def test_read_requires_a_namespace_exactly_when_the_kind_is_namespaced(tmp_path, key):
    reader, commands, _ = make_reader(tmp_path)
    assert_refused(lambda: reader.read(key))
    assert commands.calls == []


@pytest.mark.parametrize("blank", [b" \n\t"])
def test_read_treats_a_blank_absence_as_no_object(tmp_path, blank):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = blank
    assert reader.read("v1/Secret/acme-control/gone") is None
    assert len(commands.calls) == 1


def test_absent_only_maps_a_blank_reply_to_none_when_requested(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = b"   \n"
    assert reader._read("get", "pods", absent=True) is None
    assert_refused(lambda: reader._read("get", "pods"))
    assert_refused(lambda: reader._read("get", "pods", absent=False))
    commands.stdout = b'{"items": []}'
    assert reader._read("get", "pods") == {"items": []}


def test_read_accepts_the_largest_object_and_refuses_one_byte_more(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = object_of_size(1048576)
    assert set(reader.read("v1/Secret/acme-control/big")) == {"k"}
    commands.stdout = object_of_size(1048577)
    assert_refused(lambda: reader.read("v1/Secret/acme-control/big"))


@pytest.mark.parametrize(
    "reply",
    [
        b'{"serverVersion": "v1.35.1"}',
    ],
)
def test_version_requires_a_server_version_object(tmp_path, reply):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = reply
    assert_refused(lambda: reader.version())


@pytest.mark.parametrize(
    "labels",
    [
        {"": "1"},
    ],
)
def test_pods_refuses_an_empty_or_unselectorable_label_set(tmp_path, labels):
    reader, commands, _ = make_reader(tmp_path)
    assert_refused(lambda: reader.pods("acme-control", labels))
    assert commands.calls == []


def test_installed_control_bounds_the_recorded_uid_length(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, [(key, "u" * 128) for key, _ in INSTALLED.uids])
    assert api.installed_control(ledger, roster()).uids[0][1] == "u" * 128

    long_ledger = make_ledger(tmp_path, name="long")
    bind(long_ledger, [(key, "u" * 129) for key, _ in INSTALLED.uids])
    assert_refused(lambda: api.installed_control(long_ledger, roster()))


def test_installed_control_refuses_a_document_labelled_for_another_owner(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids)
    assert_refused(lambda: api.installed_control(ledger, roster(FOREIGN_OWNER)))


def test_installed_control_ignores_a_created_row_of_another_kind(tmp_path):
    ledger = make_ledger(tmp_path)
    for key, uid in INSTALLED.uids:
        ledger.bind(ledger.intend("docker-volume", key), owner=OWNER, uid=uid)
    assert_refused(lambda: api.installed_control(ledger, roster()))


def test_installed_control_refuses_a_duplicate_object_key(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids)
    documents = roster()
    assert_refused(lambda: api.installed_control(ledger, (documents[0], *documents)))


def test_installed_control_requires_a_non_empty_tuple_roster(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids)
    assert_refused(lambda: api.installed_control(ledger, ()))
    assert_refused(lambda: api.installed_control(ledger, list(roster())))


def ledger_with(tmp_path: Any, identity: dict[str, Any], name: str) -> OwnershipLedger:
    entries = [
        {
            "kind": "kubernetes",
            "key": key,
            "state": "created",
            "identity": dict(identity, uid=identity.get("uid", uid)),
        }
        for key, uid in INSTALLED.uids
    ]
    return OwnershipLedger(tmp_path / name, OWNER, entries)


@pytest.mark.parametrize(
    "identity",
    [
        {"owner": OWNER, "uid": ""},
    ],
)
def test_installed_control_refuses_a_bad_recorded_identity(tmp_path, identity):
    ledger = ledger_with(tmp_path, identity, "ledger")
    assert_refused(lambda: api.installed_control(ledger, roster()))
