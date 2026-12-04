"""Mutation-killing tests for the measuring identity's Kubernetes client.

@spec MANAGED-CNI-5. These pin the closed request shapes, the exact status
handling, the error mapping and the constants; the sibling module-level tests
cover the happy path only.
"""

from __future__ import annotations

import asyncio
import json
import ssl
from typing import Any

import certifi
import curie_worker.managed_cni_kubernetes as kubernetes_module
import httpx
import pytest
from curie_worker.managed_cni_cases import ResourceAttributes
from curie_worker.managed_cni_kubernetes import MeasuringCredentials, MeasuringIdentityAPI
from curie_worker.managed_cni_probe_kit import ProbeKitRefused

ORIGIN = "https://k8s.example:6443"
CA_FILE = certifi.where()


def api(
    handler: Any,
    *,
    namespaces: tuple[str, ...] = ("probe-a", "prot"),
    policies: tuple[str, ...] = ("probe-a", "prot"),
) -> MeasuringIdentityAPI:
    client = MeasuringIdentityAPI.__new__(MeasuringIdentityAPI)
    client._namespaces = frozenset(namespaces)
    client._policy_namespaces = frozenset(policies)
    client._origin = ORIGIN
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return client


def test_credentials_accept_only_a_bare_https_origin() -> None:
    assert MeasuringCredentials("https://k8s:6443/", CA_FILE, "t").context() is not None
    rejected = (
        "",
        "http://k8s:6443",
        "https://",
        "https://u@k8s:6443",
        "https://u:p@k8s:6443",
        "https://k8s:6443/x",
        "https://k8s:6443?x=1",
        "https://k8s:6443#f",
    )
    for origin in rejected:
        with pytest.raises(ProbeKitRefused):
            MeasuringCredentials(origin, CA_FILE, "t").context()


def test_credentials_context_is_at_least_tls_1_2() -> None:
    context = MeasuringCredentials(ORIGIN, CA_FILE, "t").context()
    assert context.minimum_version == ssl.TLSVersion.TLSv1_2


def test_credentials_refuse_a_missing_or_multiline_token() -> None:
    for token in ("", "a\rb", "a\nb", "\r", "\n"):
        with pytest.raises(ProbeKitRefused):
            MeasuringCredentials(ORIGIN, CA_FILE, token).context()
    assert MeasuringCredentials(ORIGIN, CA_FILE, "no-newline").context() is not None


def test_constructor_wires_a_closed_http_client(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}
    original_client = httpx.AsyncClient

    def fake_client(**kwargs: Any) -> httpx.AsyncClient:
        captured.update(kwargs)
        return original_client(transport=httpx.MockTransport(lambda request: httpx.Response(200)))

    monkeypatch.setattr(httpx, "AsyncClient", fake_client)
    client = MeasuringIdentityAPI(
        MeasuringCredentials(ORIGIN + "/", CA_FILE, "synthetic-token"),
        namespaces=["probe-a"],
        policy_namespaces=["probe-a"],
    )
    assert captured["trust_env"] is False
    assert captured["follow_redirects"] is False
    assert captured["timeout"] == 15
    assert captured["headers"] == {"Authorization": "Bearer synthetic-token"}
    assert isinstance(captured["verify"], ssl.SSLContext)
    assert client._origin == ORIGIN
    assert client._namespaces == frozenset({"probe-a"})
    assert client._policy_namespaces == frozenset({"probe-a"})

    captured.clear()
    default_policy = MeasuringIdentityAPI(
        MeasuringCredentials(ORIGIN, CA_FILE, "synthetic-token"), namespaces=["probe-a"]
    )
    assert default_policy._policy_namespaces == frozenset()

    for namespaces, policies in (
        (["Probe"], []),
        (["probe_a"], []),
        (["probe-a"], ["Probe"]),
        (["probe-a"], ["probe_a"]),
    ):
        with pytest.raises(ProbeKitRefused):
            MeasuringIdentityAPI(
                MeasuringCredentials(ORIGIN, CA_FILE, "synthetic-token"),
                namespaces=namespaces,
                policy_namespaces=policies,
            )


def test_close_closes_the_underlying_client() -> None:
    client = api(lambda request: httpx.Response(200))
    assert client._client.is_closed is False
    asyncio.run(client.close())
    assert client._client.is_closed is True


def test_send_encodes_the_json_body_and_per_request_headers() -> None:
    seen: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["content"] = request.content
        seen["content_type"] = request.headers.get("content-type")
        return httpx.Response(202, content=b"abc")

    client = api(handler)
    result = asyncio.run(client._send("PUT", "/api/v1/nodes/n1", {"a": 1}))
    assert result == (202, b"abc")
    assert seen["method"] == "PUT"
    assert seen["path"] == "/api/v1/nodes/n1"
    assert json.loads(seen["content"]) == {"a": 1}
    assert seen["content_type"] == "application/json"


def test_send_sends_no_body_for_a_none_value() -> None:
    seen: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.content)
        return httpx.Response(200, content=b"")

    asyncio.run(api(handler)._send("GET", "/api/v1/nodes"))
    assert seen == [b""]


def test_send_turns_transport_and_serialization_errors_into_refusal() -> None:
    def failing(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("unreachable")

    with pytest.raises(ProbeKitRefused):
        asyncio.run(api(failing)._send("GET", "/api/v1/nodes"))
    with pytest.raises(ProbeKitRefused):
        asyncio.run(api(lambda request: httpx.Response(200))._send("POST", "/x", object()))


def test_send_refuses_a_body_past_the_log_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(kubernetes_module, "LOG_CAP", 4)
    at_cap = api(lambda request: httpx.Response(200, content=b"abcd"))
    assert asyncio.run(at_cap._send("GET", "/x")) == (200, b"abcd")
    over_cap = api(lambda request: httpx.Response(200, content=b"abcde"))
    with pytest.raises(ProbeKitRefused):
        asyncio.run(over_cap._send("GET", "/x"))


def test_json_maps_404_to_none_and_requires_a_2xx_object_document() -> None:
    assert asyncio.run(api(lambda request: httpx.Response(404))._json("GET", "/x")) is None
    assert asyncio.run(
        api(lambda request: httpx.Response(201, json={"k": "v"}))._json("GET", "/x")
    ) == {"k": "v"}
    for response in (
        httpx.Response(500, json={"k": "v"}),
        httpx.Response(300, json={"k": "v"}),
        httpx.Response(200, content=b"not json"),
        httpx.Response(200, json=["a"]),
    ):
        with pytest.raises(ProbeKitRefused):
            asyncio.run(api(lambda request, response=response: response)._json("GET", "/x"))


def test_pods_path_and_name_validation() -> None:
    client = api(lambda request: httpx.Response(200, json={}))
    assert client._pods("probe-a") == "/api/v1/namespaces/probe-a/pods"
    assert client._pods("probe-a", "p1") == "/api/v1/namespaces/probe-a/pods/p1"
    assert client._pods("probe-a", "a" * 63).endswith("/" + "a" * 63)
    for name in ("", "Probe", "probe_a", "-probe", "probe-", "a" * 64, "probe-a\n"):
        with pytest.raises(ProbeKitRefused):
            client._pods("probe-a", name)
    with pytest.raises(ProbeKitRefused):
        client._pods("kube-system")
    with pytest.raises(ProbeKitRefused):
        client._pods("probe-a", "../secrets")


def test_create_pod_posts_the_document_and_refuses_a_missing_result() -> None:
    seen: list[tuple[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.url.path, json.loads(request.content)))
        return httpx.Response(201, json={"metadata": {"uid": "u1"}})

    created = asyncio.run(api(handler).create_pod("prot", {"kind": "Pod"}))
    assert created == {"metadata": {"uid": "u1"}}
    assert seen == [("/api/v1/namespaces/prot/pods", {"kind": "Pod"})]
    with pytest.raises(ProbeKitRefused):
        asyncio.run(api(lambda request: httpx.Response(404)).create_pod("prot", {"kind": "Pod"}))


def test_read_pod_maps_404_to_none_and_uses_the_name_path() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(404)

    assert asyncio.run(api(handler).read_pod("prot", "p9")) is None
    assert seen == ["/api/v1/namespaces/prot/pods/p9"]


def test_pod_log_requires_exactly_200_and_replaces_bad_bytes() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, content=b"a\xffb")

    assert asyncio.run(api(handler).pod_log("prot", "p9")) == "a�b"
    assert seen == ["/api/v1/namespaces/prot/pods/p9/log"]
    for status in (201, 206, 404, 500):
        with pytest.raises(ProbeKitRefused):
            asyncio.run(
                api(lambda request, status=status: httpx.Response(status)).pod_log("prot", "p9")
            )


def test_delete_pod_body_and_accepted_statuses() -> None:
    bodies: list[dict[str, Any]] = []
    statuses = iter([204, 404, 409, 300, 500])

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "DELETE"
        assert request.url.path == "/api/v1/namespaces/prot/pods/p9"
        bodies.append(json.loads(request.content))
        return httpx.Response(next(statuses))

    client = api(handler)
    for _ in range(3):
        asyncio.run(client.delete_pod("prot", "p9", "uid-1"))
    assert bodies[0] == {
        "apiVersion": "v1",
        "kind": "DeleteOptions",
        "preconditions": {"uid": "uid-1"},
        "gracePeriodSeconds": 0,
    }
    for _ in range(2):
        with pytest.raises(ProbeKitRefused):
            asyncio.run(client.delete_pod("prot", "p9", "uid-1"))


def test_dry_run_only_reads_a_message_on_a_failure_status() -> None:
    seen: list[bytes] = []

    def make(status: int, body: bytes) -> Any:
        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.url.query)
            return httpx.Response(status, content=body)

        return handler

    client = api(make(400, b'{"message": "denied"}'))
    assert asyncio.run(client.dry_run_create_pod("prot", {"kind": "Pod"})) == (400, "denied")
    assert seen[-1] == b"dryRun=All"
    assert asyncio.run(
        api(make(299, b'{"message": "ignored"}')).dry_run_create_pod("prot", {"kind": "Pod"})
    ) == (299, "")
    assert asyncio.run(
        api(make(300, b'{"message": "redirect"}')).dry_run_create_pod("prot", {"kind": "Pod"})
    ) == (300, "redirect")
    assert asyncio.run(api(make(400, b"not json")).dry_run_create_pod("prot", {"kind": "Pod"})) == (
        400,
        "",
    )
    assert asyncio.run(api(make(400, b'["a"]')).dry_run_create_pod("prot", {"kind": "Pod"})) == (
        400,
        "",
    )
    assert asyncio.run(
        api(make(400, b'{"message": 7}')).dry_run_create_pod("prot", {"kind": "Pod"})
    ) == (400, "7")


def test_access_review_request_shape_and_answer_coercion() -> None:
    bodies: list[dict[str, Any]] = []
    answers = iter(
        [
            {"status": {"allowed": True}},
            {"status": {"allowed": 1}},
            {"status": {"allowed": "yes"}},
            {"status": {}},
            {"status": {"allowed": False, "evaluationError": "boom"}},
            {"status": {"allowed": True, "evaluationError": ""}},
            {"status": []},
            {"status": "allowed"},
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == "/apis/authorization.k8s.io/v1/subjectaccessreviews"
        bodies.append(json.loads(request.content))
        return httpx.Response(201, json=next(answers))

    client = api(handler)
    attributes = ResourceAttributes("create", "", "pods", "prot", "ephemeralcontainers")
    results = [
        asyncio.run(client.access_review("alice", ("g1", "g2"), attributes)) for _ in range(8)
    ]
    assert results == [True, None, None, None, None, True, None, None]
    assert bodies[0] == {
        "apiVersion": "authorization.k8s.io/v1",
        "kind": "SubjectAccessReview",
        "spec": {
            "user": "alice",
            "groups": ["g1", "g2"],
            "resourceAttributes": {
                "verb": "create",
                "group": "",
                "resource": "pods",
                "namespace": "prot",
                "subresource": "ephemeralcontainers",
            },
        },
    }


def test_access_review_maps_a_404_to_none() -> None:
    assert (
        asyncio.run(
            api(lambda request: httpx.Response(404)).access_review(
                "u", ["g"], ResourceAttributes("get", "", "pods")
            )
        )
        is None
    )


def test_policies_path_and_namespace_allowlist() -> None:
    client = api(lambda request: httpx.Response(200, json={}), policies=("probe-a",))
    assert client._policies("probe-a") == (
        "/apis/networking.k8s.io/v1/namespaces/probe-a/networkpolicies"
    )
    assert client._policies("probe-a", "np1") == (
        "/apis/networking.k8s.io/v1/namespaces/probe-a/networkpolicies/np1"
    )
    with pytest.raises(ProbeKitRefused):
        client._policies("prot")
    with pytest.raises(ProbeKitRefused):
        client._policies("probe-a", "np 1")


def test_create_network_policy_posts_and_refuses_a_missing_result() -> None:
    seen: list[tuple[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.url.path, json.loads(request.content)))
        return httpx.Response(201, json={"metadata": {"uid": "u2"}})

    created = asyncio.run(api(handler).create_network_policy("probe-a", {"kind": "NetworkPolicy"}))
    assert created == {"metadata": {"uid": "u2"}}
    assert seen == [
        ("/apis/networking.k8s.io/v1/namespaces/probe-a/networkpolicies", {"kind": "NetworkPolicy"})
    ]
    with pytest.raises(ProbeKitRefused):
        asyncio.run(
            api(lambda request: httpx.Response(404)).create_network_policy(
                "probe-a", {"kind": "NetworkPolicy"}
            )
        )


def test_delete_network_policy_requires_a_real_uid_and_omits_grace_period() -> None:
    client = api(lambda request: httpx.Response(200, json={}))
    for uid in ("", 1, None):
        with pytest.raises(ProbeKitRefused):
            asyncio.run(client.delete_network_policy("probe-a", "np1", uid))  # type: ignore[arg-type]

    bodies: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "DELETE"
        assert request.url.path == (
            "/apis/networking.k8s.io/v1/namespaces/probe-a/networkpolicies/np1"
        )
        bodies.append(json.loads(request.content))
        return httpx.Response(204)

    asyncio.run(api(handler).delete_network_policy("probe-a", "np1", "uid-3"))
    assert bodies == [
        {"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": "uid-3"}}
    ]


def test_delete_network_policy_accepted_statuses() -> None:
    statuses = iter([204, 404, 409, 300, 500])
    client = api(lambda request: httpx.Response(next(statuses)))
    for _ in range(3):
        asyncio.run(client.delete_network_policy("probe-a", "np1", "uid-3"))
    for _ in range(2):
        with pytest.raises(ProbeKitRefused):
            asyncio.run(client.delete_network_policy("probe-a", "np1", "uid-3"))


@pytest.mark.parametrize(
    ("collection", "path"),
    [
        ("nodes", "/api/v1/nodes"),
        ("namespaces", "/api/v1/namespaces"),
        ("pods", "/api/v1/pods"),
        ("rolebindings", "/apis/rbac.authorization.k8s.io/v1/rolebindings"),
        ("clusterrolebindings", "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings"),
    ],
)
def test_known_collections_map_to_their_cluster_paths(collection: str, path: str) -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, json={"items": [], "metadata": {}})

    assert asyncio.run(api(handler).list_items(collection)) == []
    assert seen == [path]


def test_network_policy_collection_uses_the_namespace_path() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, json={"items": [], "metadata": {}})

    client = api(handler, policies=())
    assert asyncio.run(client.list_items("networkpolicies:any-ns")) == []
    assert seen == ["/apis/networking.k8s.io/v1/namespaces/any-ns/networkpolicies"]
    for collection in (
        "networkpolicies:",
        "networkpolicies:../secrets",
        "networkpolicies:any-ns:extra",
    ):
        with pytest.raises(ProbeKitRefused):
            asyncio.run(client.list_items(collection))


def test_provider_collections_must_match_the_provider_pattern() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"items": [], "metadata": {}})

    client = api(handler)
    for collection in (
        "/apis/crd.projectcalico.org/v1/networkpolicies",
        "/apis/crd.projectcalico.org/v2beta1/ippools",
    ):
        assert asyncio.run(client.list_items(collection)) == []
    for collection in (
        "/apis/crd.projectcalico.org/v1/networkpolicies/",
        "/apis/crd.projectcalico.org/v1/",
        "/apis/CRD.projectcalico.org/v1/networkpolicies",
        "/apis/crd.projectcalico.org/v1/network-policies",
        "/api/v1/secrets",
        "secrets",
        "nodes:extra",
    ):
        with pytest.raises(ProbeKitRefused):
            asyncio.run(client.list_items(collection))


def test_list_items_paginates_with_the_limit_and_a_quoted_continue_token() -> None:
    queries: list[str] = []
    pages = iter(
        [
            {"items": [{"n": 1}], "metadata": {"continue": "c/1"}},
            {"items": [{"n": 2}], "metadata": {"continue": ""}},
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        queries.append(request.url.query.decode())
        return httpx.Response(200, json=next(pages))

    assert asyncio.run(api(handler).list_items("nodes")) == [{"n": 1}, {"n": 2}]
    assert queries == ["limit=500", "limit=500&continue=c%2F1"]


def test_list_items_unavailable_shapes_read_as_none() -> None:
    for response in (
        httpx.Response(404),
        httpx.Response(403, json={"message": "forbidden"}),
        httpx.Response(500, json={"message": "boom"}),
        httpx.Response(200, json={"metadata": {}}),
        httpx.Response(200, json={"items": {}, "metadata": {}}),
        httpx.Response(200, json={"items": "nope"}),
    ):
        assert (
            asyncio.run(api(lambda request, response=response: response).list_items("nodes"))
            is None
        )


def test_list_items_returns_items_when_metadata_is_absent() -> None:
    client = api(lambda request: httpx.Response(200, json={"items": [{"n": 1}]}))
    assert asyncio.run(client.list_items("nodes")) == [{"n": 1}]


def test_module_constants_are_pinned() -> None:
    assert kubernetes_module._TIMEOUT_S == 15
    assert kubernetes_module._LISTS == {
        "nodes": "/api/v1/nodes",
        "namespaces": "/api/v1/namespaces",
        "pods": "/api/v1/pods",
        "rolebindings": "/apis/rbac.authorization.k8s.io/v1/rolebindings",
        "clusterrolebindings": "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings",
    }


def test_name_validation_requires_a_plain_str() -> None:
    class Sneaky(str):
        pass

    client = api(lambda request: httpx.Response(200, json={}))
    with pytest.raises(ProbeKitRefused):
        client._pods(Sneaky("probe-a"))
    with pytest.raises(ProbeKitRefused):
        client._pods("probe-a", Sneaky("p1"))


def test_send_encodes_non_ascii_json_as_utf8() -> None:
    seen: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.content)
        return httpx.Response(200, content=b"")

    asyncio.run(api(handler)._send("POST", "/x", {"label": "café"}))
    assert seen == [json.dumps({"label": "café"}).encode("utf-8")]
