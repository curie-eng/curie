"""Hosted renderer tests for ADR 0297 workload proof configuration."""

from __future__ import annotations

import base64
from typing import Any

import pytest
from plugin_format import connector_render as r
from plugin_format.connectors import ConnectorScratch, ConnectorSpec, validate_connectors

_CALLER_PUBLIC = base64.b64encode(bytes(range(32))).decode("ascii")
_PROXY_IMAGE = "ghcr.io/curie-eng/curie-worker:0.1.0"
_ISSUER = "urn:curie:installation:11111111-1111-4111-8111-111111111111"
_TENANT = "22222222-2222-4222-8222-222222222222"
_CONNECTOR_ID = "33333333-3333-4333-8333-333333333333"
_AUDIENCE = f"urn:curie:connector:{_TENANT}:{_CONNECTOR_ID}"
_JWKS_ORIGIN = "https://curie-api.curie.svc.cluster.local:8443"

_HOSTED = ConnectorSpec(
    image="ghcr.io/example/connector:1.0.0", port=8000, workload_proof_verification=True
)
_HOSTED_NO_CAPABILITY = ConnectorSpec(image="ghcr.io/example/connector:1.0.0", port=8000)


def _proxy() -> r.ConnectorProxy:
    return r.ConnectorProxy(image=_PROXY_IMAGE, public_keys=(_CALLER_PUBLIC,))


def _proof(**overrides: Any) -> Any:
    fields: dict[str, Any] = {
        "issuer": _ISSUER,
        "audience": _AUDIENCE,
        "jwks_origin": _JWKS_ORIGIN,
        "ca_configmap_name": "curie-connector-proof-ca",
        "ca_configmap_key": "ca.crt",
        "proxy_identity_secret_name": "curie-acme-mcp-billing-proxy-identity",
        "proxy_key_generation": 1,
    }
    fields.update(overrides)
    return r.ConnectorProof(**fields)


def _env_map(container: dict[str, Any]) -> dict[str, Any]:
    return {entry["name"]: entry.get("value") for entry in container.get("env", [])}


def test_render_without_proof_is_unchanged() -> None:
    objects = r.render(
        release="curie",
        agent="acme",
        namespace="curie",
        app_name="curie",
        connector="billing",
        spec=_HOSTED,
        secret_name="curie-acme-connector-secrets",
        proxy=_proxy(),
    )
    assert [obj["kind"] for obj in objects] == [
        "Service",
        "Service",
        "Deployment",
        "NetworkPolicy",
        "NetworkPolicy",
    ]
    deployment = next(obj for obj in objects if obj["kind"] == "Deployment")
    pod = deployment["spec"]["template"]["spec"]
    assert "fsGroup" not in pod["securityContext"]
    assert "volumes" not in pod
    for container in pod["containers"]:
        assert not any("PROOF" in entry["name"] for entry in container.get("env", []))


def test_render_with_proof_configures_both_receiver_and_proxy_with_isolated_identity() -> None:
    proof = _proof(proxy_key_generation=2)
    objects = r.render(
        release="curie",
        agent="acme",
        namespace="curie",
        app_name="curie",
        connector="billing",
        spec=_HOSTED,
        secret_name="curie-acme-connector-secrets",
        proxy=_proxy(),
        proof=proof,
    )
    kinds = [obj["kind"] for obj in objects]
    # No Secret carrying private key material is rendered by the platform renderer.
    assert kinds == [
        "Service",
        "Service",
        "Deployment",
        "NetworkPolicy",
        "NetworkPolicy",
    ]
    deployment = next(obj for obj in objects if obj["kind"] == "Deployment")
    assert deployment["spec"]["template"]["metadata"]["annotations"] == {
        r.PROXY_KEY_GENERATION_ANNOTATION: "2"
    }

    pod = deployment["spec"]["template"]["spec"]
    assert pod["securityContext"]["fsGroup"] == 65532
    volumes = {vol["name"]: vol for vol in pod["volumes"]}
    assert volumes["connector-proof-ca"] == {
        "name": "connector-proof-ca",
        "configMap": {
            "name": "curie-connector-proof-ca",
            "items": [{"key": "ca.crt", "path": "ca.crt"}],
            "optional": False,
        },
    }
    assert volumes["connector-proxy-identity"] == {
        "name": "connector-proxy-identity",
        "secret": {
            "secretName": proof.proxy_identity_secret_name,
            "items": [{"key": "identity.json", "path": "identity.json"}],
            "defaultMode": 0o440,
            "optional": False,
        },
    }

    containers = {c["name"]: c for c in pod["containers"]}
    server = containers["server"]
    proxy = containers[r.CALLER_PROXY_CONTAINER]

    server_env = _env_map(server)
    assert server_env["CURIE_CONNECTOR_PROOF_REQUIRED"] == "true"
    assert server_env["CURIE_CONNECTOR_PROOF_ISSUER"] == _ISSUER
    assert server_env["CURIE_CONNECTOR_PROOF_AUDIENCE"] == _AUDIENCE
    assert server_env["CURIE_CONNECTOR_PROOF_JWKS_ORIGIN"] == _JWKS_ORIGIN
    assert server_env["CURIE_CONNECTOR_PROOF_CA_FILE"] == "/var/run/curie/connector-proof-ca/ca.crt"
    assert not any(name.startswith("CURIE_CALLER_PROXY_PROOF_") for name in server_env)

    server_mounts = {m["name"]: m for m in server["volumeMounts"]}
    assert set(server_mounts) == {"connector-proof-ca"}
    assert server_mounts["connector-proof-ca"] == {
        "name": "connector-proof-ca",
        "mountPath": "/var/run/curie/connector-proof-ca/ca.crt",
        "subPath": "ca.crt",
        "readOnly": True,
    }

    proxy_env = _env_map(proxy)
    assert proxy_env["CURIE_CALLER_PROXY_PROOF_REQUIRED"] == "true"
    assert proxy_env["CURIE_CALLER_PROXY_PROOF_ISSUER"] == _ISSUER
    assert proxy_env["CURIE_CALLER_PROXY_PROOF_AUDIENCE"] == _AUDIENCE
    assert (
        proxy_env["CURIE_CALLER_PROXY_PROOF_EXCHANGE_URL"]
        == f"{_JWKS_ORIGIN}/v1/connector-proofs/exchange"
    )
    assert (
        proxy_env["CURIE_CALLER_PROXY_PROOF_CA_FILE"] == "/var/run/curie/connector-proof-ca/ca.crt"
    )
    assert (
        proxy_env["CURIE_CALLER_PROXY_PROOF_IDENTITY_FILE"]
        == "/var/run/curie/connector-proxy-identity/identity.json"
    )

    proxy_mounts = {m["name"]: m for m in proxy["volumeMounts"]}
    assert set(proxy_mounts) == {"connector-proof-ca", "connector-proxy-identity"}
    assert proxy_mounts["connector-proxy-identity"] == {
        "name": "connector-proxy-identity",
        "mountPath": "/var/run/curie/connector-proxy-identity/identity.json",
        "subPath": "identity.json",
        "readOnly": True,
    }


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("issuer", "https://example.com"),
        ("issuer", "urn:curie:installation:not-a-uuid"),
        ("audience", f"urn:curie:agent:{_TENANT}:{_CONNECTOR_ID}"),
        ("audience", "urn:curie:connector:bad:id"),
        ("jwks_origin", "http://curie-api.curie.svc.cluster.local:8000"),
        ("jwks_origin", "https://curie-api.curie.svc.cluster.local:8443/path"),
        ("jwks_origin", "https://curie-api.curie.svc.cluster.local:8443?a=1"),
        ("ca_configmap_name", "INVALID_NAME"),
        ("ca_configmap_key", "sub/ca.crt"),
        ("proxy_identity_secret_name", "INVALID_SECRET"),
        ("proxy_key_generation", 0),
        ("proxy_key_generation", -1),
        ("proxy_key_generation", True),
    ],
)
def test_connector_proof_rejects_malformed_config(field: str, value: Any) -> None:
    with pytest.raises(ValueError):
        _proof(**{field: value})


def test_render_fails_closed_when_proof_cannot_be_enforced() -> None:
    proof = _proof()
    with pytest.raises(ValueError, match="hosted_connector_requires_caller_key"):
        r.render(
            release="curie",
            agent="acme",
            namespace="curie",
            app_name="curie",
            connector="billing",
            spec=_HOSTED,
            secret_name="curie-acme-connector-secrets",
            proxy=None,
            proof=proof,
        )

    # Receiver that does not declare workload_proof_verification: true is refused in both
    # render() and direct render_deployment() calls.
    with pytest.raises(ValueError, match="connector_proof_receiver_unsupported"):
        r.render(
            release="curie",
            agent="acme",
            namespace="curie",
            app_name="curie",
            connector="billing",
            spec=_HOSTED_NO_CAPABILITY,
            secret_name="curie-acme-connector-secrets",
            proxy=_proxy(),
            proof=proof,
        )
    with pytest.raises(ValueError, match="connector_proof_receiver_unsupported"):
        r.render_deployment(
            release="curie",
            agent="acme",
            namespace="curie",
            connector="billing",
            spec=_HOSTED_NO_CAPABILITY,
            secret_name="curie-acme-connector-secrets",
            proxy=_proxy(),
            proof=proof,
        )

    remote = ConnectorSpec(url="https://remote.example.com/mcp")
    with pytest.raises(ValueError, match="proof_required_requires_hosted_connector"):
        r.render(
            release="curie",
            agent="acme",
            namespace="curie",
            app_name="curie",
            connector="remote",
            spec=remote,
            secret_name="curie-acme-connector-secrets",
            proxy=_proxy(),
            proof=proof,
        )


def test_validate_connectors_checks_workload_proof_verification_capability() -> None:
    parsed, errors = validate_connectors(
        {
            "connectors": {
                "billing": {
                    "image": "ghcr.io/example/connector:1.0.0",
                    "workload_proof_verification": True,
                }
            }
        }
    )
    assert errors == []
    assert parsed is not None
    assert parsed.connectors["billing"].workload_proof_verification is True

    parsed_default, errors_default = validate_connectors(
        {"connectors": {"billing": {"image": "ghcr.io/example/connector:1.0.0"}}}
    )
    assert errors_default == []
    assert parsed_default is not None
    assert parsed_default.connectors["billing"].workload_proof_verification is False

    _, remote_errors = validate_connectors(
        {
            "connectors": {
                "ext": {
                    "url": "https://remote.example.com/mcp",
                    "workload_proof_verification": True,
                }
            }
        }
    )
    assert any(
        code == "connectors.remote_has_workload_proof_verification" for code, _ in remote_errors
    )

    _, non_bool_errors = validate_connectors(
        {
            "connectors": {
                "billing": {
                    "image": "ghcr.io/example/connector:1.0.0",
                    "workload_proof_verification": "true",
                }
            }
        }
    )
    assert any(code == "connectors.invalid" for code, _ in non_bool_errors)


@pytest.mark.parametrize(
    "spec",
    [
        ConnectorSpec(
            image="ghcr.io/example/connector:1.0.0",
            workload_proof_verification=True,
            env={"CURIE_CONNECTOR_PROOF_REQUIRED": "false"},
        ),
        ConnectorSpec(
            image="ghcr.io/example/connector:1.0.0",
            workload_proof_verification=True,
            secrets=["CURIE_CONNECTOR_PROOF_AUDIENCE"],
        ),
        ConnectorSpec(
            image="ghcr.io/example/connector:1.0.0",
            workload_proof_verification=True,
            config=["CURIE_CONNECTOR_PROOF_ISSUER"],
        ),
        ConnectorSpec(
            image="ghcr.io/example/connector:1.0.0",
            workload_proof_verification=True,
            secret_files={"CA": "/var/run/curie/connector-proof-ca/ca.crt"},
        ),
        ConnectorSpec(
            image="ghcr.io/example/connector:1.0.0",
            workload_proof_verification=True,
            scratch=ConnectorScratch(path="/var/run/curie/connector-proof-ca", size_limit="10Mi"),
        ),
    ],
)
def test_render_fails_closed_when_bundle_shadows_proof_config(spec: ConnectorSpec) -> None:
    with pytest.raises(ValueError, match="connector_proof_config_conflict"):
        r.render(
            release="curie",
            agent="acme",
            namespace="curie",
            app_name="curie",
            connector="billing",
            spec=spec,
            secret_name="curie-acme-connector-secrets",
            proxy=_proxy(),
            proof=_proof(),
        )


def _render_with(proof: Any, gated_tools: tuple[str, ...]) -> list[dict[str, Any]]:
    return r.render(
        release="curie",
        agent="acme",
        namespace="curie",
        app_name="curie",
        connector="billing",
        spec=_HOSTED,
        secret_name="curie-acme-connector-secrets",
        proxy=_proxy(),
        gated_tools=gated_tools,
        proof=proof,
    )


def test_render_carries_approval_tools_to_both_proxy_and_receiver() -> None:
    """ADR 0297 run 4: the same approval requirement at the proxy and the receiver."""
    objects = _render_with(
        _proof(approval_tools=("void_invoice", "pay")),
        ("mcp__billing__void_invoice", "billing/pay"),
    )
    deployment = next(obj for obj in objects if obj["kind"] == "Deployment")
    containers = {c["name"]: c for c in deployment["spec"]["template"]["spec"]["containers"]}
    proxy_env = _env_map(containers[r.CALLER_PROXY_CONTAINER])
    server_env = _env_map(next(c for n, c in containers.items() if n != r.CALLER_PROXY_CONTAINER))
    assert proxy_env["CURIE_CALLER_PROXY_PROOF_APPROVAL_TOOLS"] == '["pay","void_invoice"]'
    assert server_env["CURIE_CONNECTOR_PROOF_APPROVAL_TOOLS"] == '["pay","void_invoice"]'
    plain = _render_with(_proof(), ("billing/pay",))
    plain_deployment = next(obj for obj in plain if obj["kind"] == "Deployment")
    for container in plain_deployment["spec"]["template"]["spec"]["containers"]:
        assert not any("APPROVAL_TOOLS" in name for name in _env_map(container))


def test_render_refuses_an_approval_tool_no_gate_covers() -> None:
    with pytest.raises(ValueError, match="connector_approval_proof_ungated"):
        _render_with(_proof(approval_tools=("pay",)), ("billing/void_invoice",))
    with pytest.raises(ValueError, match="distinct tool names"):
        _proof(approval_tools=("pay", "pay"))
