"""Mutation-killing coverage for the provisioner-side control reader.

Every case here pins one branch, constant, message, argument list or error path
of ``curie_worker.commissioning_control_reader`` that the shipped tests leave
unasserted, so a flipped operator, shifted boundary or changed call argument
fails a test instead of passing silently.
"""

from __future__ import annotations

import json
from copy import deepcopy
from typing import Any

import pytest
from curie_protected_hooks.commissioning_local_installation import OWNER_LABEL, LocalCluster
from curie_protected_hooks.commissioning_local_ownership import OwnershipLedger
from curie_worker import commissioning_control_reader as api
from curie_worker.commissioning_control_installation import (
    ControlInstallationRefused,
    InstalledControl,
)
from curie_worker.commissioning_control_observer import ControlObserver
from curie_worker.managed_cni_probe_kit import PRODUCER_CONSTANTS

from .test_commissioning_control_observer import INSTALLED, PROFILE, ROSTER
from .test_commissioning_control_profile import projection

OWNER = ROSTER[0]["metadata"]["labels"][OWNER_LABEL]
FOREIGN_OWNER = "curie-commission-ffffffffffff"
# The five argv members ClusterCommands prepends to every kubectl invocation.
PREFIX = 5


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


def make_cluster(
    tmp_path: Any, *, owner: str = OWNER
) -> tuple[LocalCluster, Commands, OwnershipLedger]:
    ledger = make_ledger(tmp_path, owner=owner)
    commands = Commands()
    return LocalCluster(ledger, runner=commands), commands, ledger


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


def test_the_refusal_is_a_fixed_message_with_no_cause_or_context():
    with pytest.raises(ControlInstallationRefused) as caught:
        api._refuse()
    assert str(caught.value) == "Protected control installation refused"
    assert caught.value.__cause__ is None
    assert caught.value.__suppress_context__ is True
    assert api._require(True) is None
    assert_refused(lambda: api._require(False))


@pytest.mark.parametrize(
    "value",
    ["a", "ab", "0", "9", "a-b", "a.b", "a..b", "a" * 253, "acme-guard-config"],
)
def test_name_accepts_the_admitted_dns_shape(value):
    assert api._name(value) == value


def test_name_returns_its_argument_unchanged():
    value = "acme-guard"
    assert api._name(value) is value


@pytest.mark.parametrize(
    "value",
    ["", "A", "Acme", "-a", "a-", ".a", "a.", "a_b", "a b", "a/b", "a" * 254, "a-b-"],
)
def test_name_refuses_every_other_shape(value):
    assert_refused(lambda: api._name(value))


@pytest.mark.parametrize("value", [None, 5, b"acme", ["acme"]])
def test_name_requires_a_real_string(value):
    assert_refused(lambda: api._name(value))


def test_name_refuses_a_string_subclass():
    class Text(str):
        pass

    assert_refused(lambda: api._name(Text("acme")))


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


def test_reader_requires_the_exact_local_cluster_type(tmp_path):
    cluster, commands, _ = make_cluster(tmp_path)

    class Child(LocalCluster):
        pass

    child = Child(cluster.ledger, runner=commands)
    assert_refused(lambda: api.KubernetesControlReader(object()))
    assert_refused(lambda: api.KubernetesControlReader(child))
    assert api.KubernetesControlReader(cluster).request_timeout == 4.0


@pytest.mark.parametrize(
    ("api_version", "kind", "namespace", "resource"),
    [
        ("v1", "Namespace", "", "namespaces"),
        ("v1", "Secret", "acme-control", "secrets"),
        ("v1", "Service", "acme-control", "services"),
        ("apps/v1", "Deployment", "acme-control", "deployments.apps"),
        ("apps/v1", "ReplicaSet", "acme-control", "replicasets.apps"),
        (
            "admissionregistration.k8s.io/v1",
            "ValidatingWebhookConfiguration",
            "",
            "validatingwebhookconfigurations.admissionregistration.k8s.io",
        ),
    ],
)
def test_read_uses_the_admitted_resource_and_namespace(
    tmp_path, api_version, kind, namespace, resource
):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = b'{"metadata": {}}'
    key = "/".join((api_version, kind, namespace, "guard-object"))
    assert reader.read(key) == {"metadata": {}}
    expected = ["get", resource + "/guard-object"]
    if namespace:
        expected += ["--namespace", namespace]
    expected += ["--ignore-not-found", "--request-timeout=4.0s", "--output=json"]
    argv, timeout = commands.calls[-1]
    assert argv[PREFIX:] == expected
    assert timeout == 4.0


@pytest.mark.parametrize(
    "key",
    [
        "v1/Secret//guard-object",
        "v1/Service//guard-object",
        "apps/v1/Deployment//guard-object",
        "v1/Namespace/acme-control/guard-object",
        "admissionregistration.k8s.io/v1/ValidatingWebhookConfiguration/acme-control/x",
    ],
)
def test_read_requires_a_namespace_exactly_when_the_kind_is_namespaced(tmp_path, key):
    reader, commands, _ = make_reader(tmp_path)
    assert_refused(lambda: reader.read(key))
    assert commands.calls == []


@pytest.mark.parametrize(
    "key",
    [
        "v1/ConfigMap/acme-control/x",
        "v1/Secret/acme-control",
        "",
        "v1/Secret/acme-control/Guard",
        "v1/Secret/acme-control/guard_object",
        "v1/Secret/Acme-control/x",
        "a/b/v1/Secret/acme-control/x",
    ],
)
def test_read_refuses_an_unknown_kind_or_malformed_key_without_a_command(tmp_path, key):
    reader, commands, _ = make_reader(tmp_path)
    assert_refused(lambda: reader.read(key))
    assert commands.calls == []


@pytest.mark.parametrize("blank", [b"", b" ", b" \n\t", b"\r\n"])
def test_read_treats_a_blank_absence_as_no_object(tmp_path, blank):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = blank
    assert reader.read("v1/Secret/acme-control/gone") is None
    assert len(commands.calls) == 1


def test_read_parses_a_present_object(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = b'{"metadata": {"name": "gone"}, "items": []}'
    assert reader.read("v1/Secret/acme-control/gone") == {
        "metadata": {"name": "gone"},
        "items": [],
    }


def test_absent_only_maps_a_blank_reply_to_none_when_requested(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = b"   \n"
    assert reader._read("get", "pods", absent=True) is None
    assert_refused(lambda: reader._read("get", "pods"))
    assert_refused(lambda: reader._read("get", "pods", absent=False))
    commands.stdout = b'{"items": []}'
    assert reader._read("get", "pods") == {"items": []}


@pytest.mark.parametrize(
    "reply",
    [b"null", b"[]", b'"text"', b"5", b"true", b"{", b"not json"],
)
def test_read_refuses_anything_that_is_not_a_json_object(tmp_path, reply):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = reply
    assert_refused(lambda: reader.read("v1/Secret/acme-control/x"))


def test_read_accepts_the_largest_object_and_refuses_one_byte_more(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = object_of_size(1048576)
    assert set(reader.read("v1/Secret/acme-control/big")) == {"k"}
    commands.stdout = object_of_size(1048577)
    assert_refused(lambda: reader.read("v1/Secret/acme-control/big"))


def test_read_refuses_every_transport_error_without_echoing_it(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    for error in (TimeoutError("secret-text"), OSError("secret-text"), ValueError("secret-text")):
        commands.error = error
        with pytest.raises(ControlInstallationRefused) as caught:
            reader.read("v1/Secret/acme-control/x")
        assert str(caught.value) == "Protected control installation refused"
        assert "secret-text" not in str(caught.value)


def test_read_lets_a_base_exception_propagate(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    commands.error = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        reader.read("v1/Secret/acme-control/x")
    commands.error = SystemExit(1)
    with pytest.raises(SystemExit):
        reader.version()


def test_version_reads_the_version_subcommand_and_returns_the_server_version(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = b'{"serverVersion": {"major": "1", "minor": "35"}, "other": 1}'
    assert reader.version() == {"major": "1", "minor": "35"}
    argv, timeout = commands.calls[-1]
    assert argv[PREFIX:] == ["version", "--request-timeout=4.0s", "--output=json"]
    assert timeout == 4.0


@pytest.mark.parametrize(
    "reply",
    [
        b"{}",
        b'{"serverVersion": null}',
        b'{"serverVersion": []}',
        b'{"serverVersion": "v1.35.1"}',
        b'{"serverVersion": true}',
        b"",
        b"  ",
    ],
)
def test_version_requires_a_server_version_object(tmp_path, reply):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = reply
    assert_refused(lambda: reader.version())


def test_pods_sorts_the_selector_and_reads_the_pods_resource(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = b'{"items": [{"metadata": {"name": "guard"}}]}'
    assert reader.pods("acme-control", {"z": "9", "a": "1"}) == [{"metadata": {"name": "guard"}}]
    argv, timeout = commands.calls[-1]
    assert argv[PREFIX:] == [
        "get",
        "pods",
        "--namespace",
        "acme-control",
        "--selector",
        "a=1,z=9",
        "--request-timeout=4.0s",
        "--output=json",
    ]
    assert timeout == 4.0


def test_pods_admits_slash_dot_underscore_and_dash_in_keys_and_values(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = b'{"items": []}'
    labels = {"example.com/key": "v-1_a.b", "app": "guard"}
    assert reader.pods("acme-control", labels) == []
    assert commands.calls[-1][0][PREFIX + 5] == "app=guard,example.com/key=v-1_a.b"


@pytest.mark.parametrize(
    "labels",
    [
        {},
        None,
        {"": "1"},
        {"a": ""},
        {"a b": "1"},
        {"a:b": "1"},
        {"a=b": "1"},
        {"a": "a/b"},
        {"a": "a b"},
        {"a": "a:b"},
    ],
)
def test_pods_refuses_an_empty_or_unselectorable_label_set(tmp_path, labels):
    reader, commands, _ = make_reader(tmp_path)
    assert_refused(lambda: reader.pods("acme-control", labels))
    assert commands.calls == []


def test_endpoint_slices_targets_the_service_name_selector(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = b'{"items": []}'
    assert reader.endpoint_slices("acme-control", "acme-guard") == []
    argv, timeout = commands.calls[-1]
    assert argv[PREFIX:] == [
        "get",
        "endpointslices.discovery.k8s.io",
        "--namespace",
        "acme-control",
        "--selector",
        "kubernetes.io/service-name=acme-guard",
        "--request-timeout=4.0s",
        "--output=json",
    ]
    assert timeout == 4.0


def test_endpoint_slices_validates_the_service_and_namespace_names(tmp_path):
    reader, commands, _ = make_reader(tmp_path)
    assert_refused(lambda: reader.endpoint_slices("acme-control", "Acme-guard"))
    assert_refused(lambda: reader.endpoint_slices("acme_control", "acme-guard"))
    assert commands.calls == []


@pytest.mark.parametrize(
    "reply",
    [
        b'{"items": []}',
        b'{"items": [], "metadata": null}',
        b'{"items": [], "metadata": {}}',
        b'{"items": [], "metadata": {"continue": ""}}',
        b'{"items": [], "metadata": {"resourceVersion": "1"}}',
        b'{"items": [{}]}',
    ],
)
def test_list_accepts_a_complete_roster(tmp_path, reply):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = reply
    assert reader.endpoint_slices("acme-control", "acme-guard") == json.loads(reply).get(
        "items", []
    )


@pytest.mark.parametrize(
    "reply",
    [
        b'{"items": [], "metadata": {"continue": "more"}}',
        b'{"items": null}',
        b'{"items": [null]}',
        b'{"items": [1]}',
        b'{"items": {"a": 1}}',
        b'{"items": "x"}',
        b"{}",
    ],
)
def test_list_refuses_a_partial_or_malformed_roster(tmp_path, reply):
    reader, commands, _ = make_reader(tmp_path)
    commands.stdout = reply
    assert_refused(lambda: reader.endpoint_slices("acme-control", "acme-guard"))


def test_installed_control_returns_each_created_row_in_roster_order(tmp_path):
    ledger = make_ledger(tmp_path)
    pairs = tuple((key, f"uid-{index}") for index, (key, _) in enumerate(INSTALLED.uids))
    bind(ledger, pairs)
    installed = api.installed_control(ledger, roster())
    assert isinstance(installed, InstalledControl)
    assert isinstance(installed.uids, tuple)
    assert installed.uids == pairs
    assert installed.uid(pairs[0][0]) == "uid-0"
    assert installed.uid(pairs[-1][0]) == f"uid-{len(pairs) - 1}"


def test_installed_control_bounds_the_recorded_uid_length(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, [(key, "u" * 128) for key, _ in INSTALLED.uids])
    assert api.installed_control(ledger, roster()).uids[0][1] == "u" * 128

    long_ledger = make_ledger(tmp_path, name="long")
    bind(long_ledger, [(key, "u" * 129) for key, _ in INSTALLED.uids])
    assert_refused(lambda: api.installed_control(long_ledger, roster()))


def test_installed_control_requires_a_created_kubernetes_row_for_every_document(tmp_path):
    ledger = make_ledger(tmp_path)
    first, *rest = INSTALLED.uids
    bind(ledger, rest)
    ledger.intend("kubernetes", first[0])
    assert_refused(lambda: api.installed_control(ledger, roster()))

    uncertain = make_ledger(tmp_path, name="uncertain")
    bind(uncertain, rest)
    uncertain.intend("kubernetes", first[0])
    uncertain.uncertain("kubernetes", first[0])
    assert_refused(lambda: api.installed_control(uncertain, roster()))

    removed = make_ledger(tmp_path, name="removed")
    bind(removed, rest)
    removed.bind(removed.intend("kubernetes", first[0]), owner=OWNER, uid=first[1])
    removed.removed("kubernetes", first[0])
    assert_refused(lambda: api.installed_control(removed, roster()))


def test_installed_control_refuses_a_missing_row(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids[1:])
    assert_refused(lambda: api.installed_control(ledger, roster()))


def test_installed_control_refuses_a_row_bound_to_another_owner(tmp_path):
    ledger = make_ledger(tmp_path)
    first, *rest = INSTALLED.uids
    bind(ledger, rest)
    ledger.bind(ledger.intend("kubernetes", first[0]), owner=FOREIGN_OWNER, uid=first[1])
    assert_refused(lambda: api.installed_control(ledger, roster()))


def test_installed_control_refuses_a_document_labelled_for_another_owner(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids)
    assert_refused(lambda: api.installed_control(ledger, roster(FOREIGN_OWNER)))


def test_installed_control_refuses_a_document_without_the_owner_label(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids)
    documents = roster()
    del documents[0]["metadata"]["labels"]
    assert_refused(lambda: api.installed_control(ledger, documents))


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


def test_installed_control_refuses_a_document_with_no_ledger_row(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids)
    documents = list(roster())
    intruder = deepcopy(documents[0])
    intruder["metadata"]["name"] = "intruder"
    documents.append(intruder)
    assert_refused(lambda: api.installed_control(ledger, tuple(documents)))


def test_installed_control_requires_a_non_empty_tuple_roster(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids)
    assert_refused(lambda: api.installed_control(ledger, ()))
    assert_refused(lambda: api.installed_control(ledger, list(roster())))


def test_installed_control_requires_a_real_ledger(tmp_path):
    assert_refused(lambda: api.installed_control(object(), roster()))

    class Derived(OwnershipLedger):
        pass

    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids)
    derived = Derived(ledger.root, ledger.owner, list(ledger._entries))
    assert_refused(lambda: api.installed_control(derived, roster()))


def test_installed_control_requires_a_plain_tuple_roster(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids)

    class Roster(tuple):
        pass

    assert_refused(lambda: api.installed_control(ledger, Roster(roster())))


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
        {"owner": OWNER, "uid": 5},
        {"owner": OWNER, "uid": True},
        {"owner": FOREIGN_OWNER},
        {"owner": OWNER, "uid": "u" * 129},
    ],
)
def test_installed_control_refuses_a_bad_recorded_identity(tmp_path, identity):
    ledger = ledger_with(tmp_path, identity, "ledger")
    assert_refused(lambda: api.installed_control(ledger, roster()))


def test_installed_control_refuses_a_user_namespace_document_with_a_foreign_label(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids)
    documents = roster()
    documents[0]["metadata"]["labels"] = {OWNER_LABEL: FOREIGN_OWNER}
    assert_refused(lambda: api.installed_control(ledger, documents))


def test_installed_control_refuses_a_label_that_is_not_the_owner_value(tmp_path):
    ledger = make_ledger(tmp_path)
    bind(ledger, INSTALLED.uids)
    documents = roster()
    documents[1]["metadata"]["labels"] = {OWNER_LABEL: OWNER + "x"}
    assert_refused(lambda: api.installed_control(ledger, documents))


def test_control_observer_composes_the_reader_from_the_cluster_ledger(tmp_path):
    cluster, _, ledger = make_cluster(tmp_path)
    bind(ledger, INSTALLED.uids)
    observer = api.control_observer(
        cluster, profile=PROFILE, projection=projection(), roster=roster()
    )
    assert isinstance(observer, ControlObserver)
    assert observer.fact == "control_profile"
    assert isinstance(observer._reader, api.KubernetesControlReader)
    assert observer._reader.request_timeout == 4.0


def test_control_observer_refuses_without_created_ledger_rows(tmp_path):
    cluster, _, ledger = make_cluster(tmp_path)
    for key, _ in INSTALLED.uids:
        ledger.intend("kubernetes", key)
    assert_refused(
        lambda: api.control_observer(
            cluster, profile=PROFILE, projection=projection(), roster=roster()
        )
    )


def test_control_observer_refuses_an_empty_or_foreign_roster(tmp_path):
    cluster, _, ledger = make_cluster(tmp_path)
    bind(ledger, INSTALLED.uids)
    assert_refused(
        lambda: api.control_observer(cluster, profile=PROFILE, projection=projection(), roster=())
    )
    assert_refused(
        lambda: api.control_observer(
            cluster, profile=PROFILE, projection=projection(), roster=roster(FOREIGN_OWNER)
        )
    )
