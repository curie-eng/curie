"""Mutation-killing coverage for the e2e connector gate.

These tests pin the constants, defaults, refusal text, branch bounds and
call arguments that the render-level tests in ``test_e2e_connector.py`` leave
implicit.
"""

from __future__ import annotations

import dataclasses

import pytest
from curie_api import e2e_connector as mod
from curie_api.e2e_connector import (
    E2EInstall,
    declared_e2e,
    pin_server_command,
    prepare_connectors,
)
from plugin_format.connectors import ConnectorsFile, SecretRef

INSTALL = E2EInstall(
    enabled=True,
    image="ghcr.io/curie-eng/curie-worker:test",
    namespace_prefix="curie-e2e-",
    owner_label_key="curietech.ai/e2e-owner",
    owner_label_value="acme",
    service_account="curie-e2e-connector",
    service_account_namespace="test-system",
    worker_cluster_role="curie-e2e-connector-namespace",
)

_BEARER_REF = "SOME_TOKEN"
_PUSH_REF = "push-secret"
_SOME_REF = "some-secret"
_KUBE_REF = "kube-secret"

PUSH = "E2E_REGISTRY_PUSH_CONFIG"
CACHE = "E2E_BUILD_CACHE_CONFIG"
KUBECONFIG = "E2E_CLUSTER_KUBECONFIG"


def _e2e_spec(**overrides: object) -> dict[str, object]:
    spec: dict[str, object] = {
        "image": "curie-e2e-connector",
        "secrets": [KUBECONFIG],
        "secret_files": {KUBECONFIG: "/secrets/kubeconfig"},
        "env": {"NOTE": "not-a-credential"},
    }
    spec.update(overrides)
    return spec


def _file(e2e: dict[str, object] | None = None) -> ConnectorsFile:
    connectors: dict[str, object] = {}
    if e2e is not None:
        connectors["e2e"] = e2e
    connectors["grafana"] = {
        "image": "grafana/mcp-grafana:0.17.2",
        "secrets": ["GRAFANA_TOKEN"],
    }
    return ConnectorsFile.model_validate({"connectors": connectors})


def _deployment(name: str, containers: list[object]) -> dict[str, object]:
    return {
        "kind": "Deployment",
        "metadata": {"name": name},
        "spec": {"template": {"spec": {"containers": containers}}},
    }


SERVER_COMMAND = ["python", "-m", "curie_e2e_connector"]


# -- constants ------------------------------------------------------------


def test_module_constants_are_pinned_exactly() -> None:
    assert mod.CONNECTOR_NAME == "e2e"
    assert mod.SENTINEL_IMAGE == "curie-e2e-connector"
    assert mod.KUBECONFIG_SECRET == "E2E_CLUSTER_KUBECONFIG"
    assert mod.KUBECONFIG_MOUNT == "/secrets/kubeconfig"
    assert mod.REGISTRY_PUSH_SECRET == "E2E_REGISTRY_PUSH_CONFIG"
    assert mod.REGISTRY_PUSH_MOUNT == "/secrets/registry/config.json"
    assert mod.BUILD_CACHE_SECRET == "E2E_BUILD_CACHE_CONFIG"
    assert mod.BUILD_CACHE_MOUNT == "/secrets/registry-cache/config.json"
    assert mod.SERVER_MODULE == "curie_e2e_connector"
    assert mod.REFUSAL_NOT_CONFIGURED == "e2e_connector_not_configured"
    assert mod.REFUSAL_MISCONFIGURED == "e2e_connector_misconfigured"
    assert mod.WITHHELD_FROM_SANDBOX == (
        mod.KUBECONFIG_SECRET,
        mod.REGISTRY_PUSH_SECRET,
        mod.BUILD_CACHE_SECRET,
    )
    assert isinstance(mod.WITHHELD_FROM_SANDBOX, tuple)


def test_platform_env_order_and_names_are_pinned_exactly() -> None:
    assert mod.PLATFORM_ENV == (
        "E2E_KUBECONFIG",
        "E2E_NAMESPACE_PREFIX",
        "E2E_OWNER_LABEL_KEY",
        "E2E_OWNER_LABEL_VALUE",
        "E2E_SERVICE_ACCOUNT",
        "E2E_SERVICE_ACCOUNT_NAMESPACE",
        "E2E_WORKER_CLUSTER_ROLE",
        "E2E_TTL_SECONDS",
        "E2E_POD_SECURITY",
        "E2E_REGISTRY",
        "E2E_BUILD_CACHE_REPO",
        "E2E_REGISTRY_INSECURE",
        "E2E_REGISTRY_TOKEN_HOSTS",
        "E2E_BUILDER_IMAGE",
        "E2E_GIT_IMAGE",
        "E2E_PUSH_IMAGE",
        "E2E_BUILD_TIMEOUT_SECONDS",
        "E2E_SOURCE_HOSTS",
        "PORT",
    )


# -- E2EInstall defaults and platform_env --------------------------------


def test_install_defaults_are_pinned_exactly() -> None:
    install = E2EInstall()
    assert install.enabled is False
    assert install.image == ""
    assert install.namespace_prefix == "curie-e2e-"
    assert install.owner_label_key == "curietech.ai/e2e-owner"
    assert install.owner_label_value == ""
    assert install.service_account == ""
    assert install.service_account_namespace == ""
    assert install.worker_cluster_role == ""
    assert install.ttl_seconds == 3600
    assert install.pod_security == "baseline"
    assert install.registry == ""
    assert install.build_cache_repo == ""
    assert install.registry_insecure is False
    assert install.registry_token_hosts == ""
    assert install.builder_image == ""
    assert install.git_image == ""
    assert install.push_image == ""
    assert install.build_timeout_seconds == 1200
    assert install.source_hosts == "github.com"
    assert install.port == 8000


def test_install_is_frozen() -> None:
    with pytest.raises(dataclasses.FrozenInstanceError):
        E2EInstall().image = "x"  # type: ignore[misc]


def test_platform_env_for_defaults_is_the_exact_mapping() -> None:
    assert E2EInstall().platform_env() == {
        "E2E_KUBECONFIG": "/secrets/kubeconfig",
        "E2E_NAMESPACE_PREFIX": "curie-e2e-",
        "E2E_OWNER_LABEL_KEY": "curietech.ai/e2e-owner",
        "E2E_OWNER_LABEL_VALUE": "",
        "E2E_SERVICE_ACCOUNT": "",
        "E2E_SERVICE_ACCOUNT_NAMESPACE": "",
        "E2E_WORKER_CLUSTER_ROLE": "",
        "E2E_TTL_SECONDS": "3600",
        "E2E_POD_SECURITY": "baseline",
        "E2E_REGISTRY": "",
        "E2E_BUILD_CACHE_REPO": "",
        "E2E_REGISTRY_INSECURE": "false",
        "E2E_REGISTRY_TOKEN_HOSTS": "",
        "E2E_BUILDER_IMAGE": "",
        "E2E_GIT_IMAGE": "",
        "E2E_PUSH_IMAGE": "",
        "E2E_BUILD_TIMEOUT_SECONDS": "1200",
        "E2E_SOURCE_HOSTS": "github.com",
        "PORT": "8000",
    }


def test_platform_env_coerces_numbers_and_flags_every_field() -> None:
    install = dataclasses.replace(
        INSTALL,
        ttl_seconds=90,
        registry_insecure=True,
        registry="r.test/x",
        build_cache_repo="r.test/x/cache",
        registry_token_hosts="a.test,b.test:1",
        builder_image="b.test/img",
        git_image="g.test/img",
        push_image="p.test/img",
        build_timeout_seconds=61,
        source_hosts="github.com,g.test",
        port=9123,
    )
    env = install.platform_env()
    assert list(env) == list(mod.PLATFORM_ENV)
    assert env["E2E_TTL_SECONDS"] == "90"
    assert env["E2E_BUILD_TIMEOUT_SECONDS"] == "61"
    assert env["PORT"] == "9123"
    assert env["E2E_REGISTRY_INSECURE"] == "true"
    assert env["E2E_REGISTRY"] == "r.test/x"
    assert env["E2E_BUILD_CACHE_REPO"] == "r.test/x/cache"
    assert env["E2E_REGISTRY_TOKEN_HOSTS"] == "a.test,b.test:1"
    assert env["E2E_BUILDER_IMAGE"] == "b.test/img"
    assert env["E2E_GIT_IMAGE"] == "g.test/img"
    assert env["E2E_PUSH_IMAGE"] == "p.test/img"
    assert env["E2E_SOURCE_HOSTS"] == "github.com,g.test"
    assert env["E2E_SERVICE_ACCOUNT"] == "curie-e2e-connector"
    assert env["E2E_SERVICE_ACCOUNT_NAMESPACE"] == "test-system"
    assert env["E2E_WORKER_CLUSTER_ROLE"] == "curie-e2e-connector-namespace"
    assert env["E2E_OWNER_LABEL_VALUE"] == "acme"


# -- prepare_connectors: presence and refusal branches --------------------


def test_an_absent_e2e_connector_returns_the_same_file() -> None:
    connectors = _file(None)
    result = prepare_connectors(connectors, E2EInstall())
    assert result is connectors
    assert result == connectors


def test_disabled_install_refuses_with_the_full_message() -> None:
    with pytest.raises(ValueError) as excinfo:
        prepare_connectors(_file(_e2e_spec()), E2EInstall())
    assert str(excinfo.value) == (
        "e2e_connector_not_configured: this installation has no test cluster configured, "
        "so it renders no end to end connector. Remove the e2e connector from "
        "connectors.yaml, or enable e2eConnector on the factory release and store "
        "E2E_CLUSTER_KUBECONFIG with `curie secrets`."
    )


def test_disabled_install_with_no_e2e_spec_does_not_refuse() -> None:
    connectors = _file(None)
    assert prepare_connectors(connectors, E2EInstall()) is connectors


def test_every_blank_field_is_named_in_declaration_order() -> None:
    install = dataclasses.replace(
        INSTALL,
        image="",
        namespace_prefix="",
        owner_label_key="",
        owner_label_value="",
        service_account="",
        service_account_namespace="",
        worker_cluster_role="",
    )
    with pytest.raises(ValueError) as excinfo:
        prepare_connectors(_file(_e2e_spec()), install)
    assert str(excinfo.value) == (
        "e2e_connector_misconfigured: image, namespace prefix, owner label key, "
        "owner label value, service account, service account namespace, "
        "worker cluster role"
    )


@pytest.mark.parametrize(
    ("field", "label"),
    [
        ("image", "image"),
        ("namespace_prefix", "namespace prefix"),
        ("owner_label_key", "owner label key"),
        ("owner_label_value", "owner label value"),
        ("service_account", "service account"),
        ("service_account_namespace", "service account namespace"),
        ("worker_cluster_role", "worker cluster role"),
    ],
)
def test_a_single_blank_field_names_only_that_label(field: str, label: str) -> None:
    with pytest.raises(ValueError) as excinfo:
        prepare_connectors(_file(_e2e_spec()), dataclasses.replace(INSTALL, **{field: ""}))
    assert str(excinfo.value) == f"e2e_connector_misconfigured: {label}"


def test_a_whitespace_only_field_counts_as_missing() -> None:
    with pytest.raises(ValueError) as excinfo:
        prepare_connectors(_file(_e2e_spec()), dataclasses.replace(INSTALL, service_account="   "))
    assert str(excinfo.value) == "e2e_connector_misconfigured: service account"


def test_bad_bounds_with_no_missing_field_use_the_generic_detail() -> None:
    with pytest.raises(ValueError) as excinfo:
        prepare_connectors(_file(_e2e_spec()), dataclasses.replace(INSTALL, ttl_seconds=59))
    assert str(excinfo.value) == "e2e_connector_misconfigured: ttl or pod security"


def test_missing_fields_take_precedence_over_bad_bounds_in_the_detail() -> None:
    with pytest.raises(ValueError) as excinfo:
        prepare_connectors(
            _file(_e2e_spec()),
            dataclasses.replace(INSTALL, image="", ttl_seconds=1),
        )
    assert str(excinfo.value) == "e2e_connector_misconfigured: image"


@pytest.mark.parametrize("ttl", [0, 1, 58, 59])
def test_ttl_below_sixty_is_refused(ttl: int) -> None:
    with pytest.raises(ValueError, match="e2e_connector_misconfigured"):
        prepare_connectors(_file(_e2e_spec()), dataclasses.replace(INSTALL, ttl_seconds=ttl))


@pytest.mark.parametrize("ttl", [60, 61, 86400])
def test_ttl_at_or_above_sixty_is_accepted(ttl: int) -> None:
    prepared = prepare_connectors(_file(_e2e_spec()), dataclasses.replace(INSTALL, ttl_seconds=ttl))
    assert prepared.connectors["e2e"].env["E2E_TTL_SECONDS"] == str(ttl)


@pytest.mark.parametrize("security", ["baseline", "restricted"])
def test_known_pod_security_values_are_accepted(security: str) -> None:
    prepared = prepare_connectors(
        _file(_e2e_spec()), dataclasses.replace(INSTALL, pod_security=security)
    )
    assert prepared.connectors["e2e"].env["E2E_POD_SECURITY"] == security


@pytest.mark.parametrize("security", ["", "Baseline", "privileged", "RESTRICTED"])
def test_unknown_pod_security_values_are_refused(security: str) -> None:
    with pytest.raises(ValueError) as excinfo:
        prepare_connectors(_file(_e2e_spec()), dataclasses.replace(INSTALL, pod_security=security))
    assert str(excinfo.value) == "e2e_connector_misconfigured: ttl or pod security"


@pytest.mark.parametrize("seconds", [59, 3601])
def test_build_timeout_bounds_are_inclusive_in_every_direction(seconds: int) -> None:
    with pytest.raises(ValueError, match="e2e_connector_misconfigured"):
        prepare_connectors(
            _file(_e2e_spec()),
            dataclasses.replace(INSTALL, build_timeout_seconds=seconds),
        )


def test_a_remote_only_connector_is_refused_as_not_hosted() -> None:
    spec = _e2e_spec()
    del spec["image"]
    spec["url"] = "http://elsewhere:8000/mcp"
    spec["secrets"] = []
    spec["secret_files"] = {}
    spec["env"] = {}
    with pytest.raises(ValueError) as excinfo:
        prepare_connectors(_file(spec), INSTALL)
    assert str(excinfo.value) == (
        "e2e_connector_not_configured: the e2e connector must be a hosted connector "
        "with image curie-e2e-connector"
    )


# -- prepare_connectors: the prepared spec --------------------------------


def test_prepared_spec_sets_image_args_port_and_clears_unhosted_url() -> None:
    spec = _e2e_spec(
        args=["--flag", "value"],
        port=7777,
        unhosted_url="http://localhost:8765/mcp",
        headers={"X-Static": "1"},
        bearer_secret=_BEARER_REF,
    )
    prepared = prepare_connectors(_file(spec), INSTALL).connectors["e2e"]
    assert prepared.image == INSTALL.image
    assert prepared.args == []
    assert prepared.port == INSTALL.port
    assert prepared.unhosted_url is None
    assert prepared.headers == {"X-Static": "1"}
    assert prepared.bearer_secret == "SOME_TOKEN"


def test_prepared_port_comes_from_the_install() -> None:
    prepared = prepare_connectors(
        _file(_e2e_spec()), dataclasses.replace(INSTALL, port=9123)
    ).connectors["e2e"]
    assert prepared.port == 9123


def test_kubeconfig_mount_overrides_a_bundle_chosen_path() -> None:
    spec = _e2e_spec(secret_files={KUBECONFIG: "/elsewhere/kc", "OTHER_FILE": "/secrets/other"})
    prepared = prepare_connectors(_file(spec), INSTALL).connectors["e2e"]
    assert prepared.secret_files[KUBECONFIG] == "/secrets/kubeconfig"
    assert prepared.secret_files["OTHER_FILE"] == "/secrets/other"


def test_registry_configs_are_pinned_to_the_fixed_mounts() -> None:
    spec = _e2e_spec(
        secrets=[KUBECONFIG, PUSH, CACHE],
        secret_files={KUBECONFIG: "/x", PUSH: "/elsewhere/p.json", CACHE: "/elsewhere/c.json"},
    )
    prepared = prepare_connectors(_file(spec), INSTALL).connectors["e2e"]
    assert prepared.secret_files[PUSH] == "/secrets/registry/config.json"
    assert prepared.secret_files[CACHE] == "/secrets/registry-cache/config.json"


def test_a_registry_config_declared_only_as_a_secret_ref_still_mounts() -> None:
    spec = _e2e_spec(secrets=[KUBECONFIG, SecretRef(name=PUSH, from_secret=_PUSH_REF)])
    prepared = prepare_connectors(_file(spec), INSTALL).connectors["e2e"]
    assert prepared.secret_files[PUSH] == "/secrets/registry/config.json"
    assert CACHE not in prepared.secret_files


def test_undeclared_registry_configs_add_no_mount() -> None:
    prepared = prepare_connectors(_file(_e2e_spec()), INSTALL).connectors["e2e"]
    assert PUSH not in prepared.secret_files
    assert CACHE not in prepared.secret_files
    assert set(prepared.secret_files) == {KUBECONFIG}


def test_withheld_secrets_are_stripped_and_order_is_kept() -> None:
    spec = _e2e_spec(
        secrets=["KEEP_A", KUBECONFIG, PUSH, "KEEP_B", CACHE, "KEEP_C"],
    )
    prepared = prepare_connectors(_file(spec), INSTALL).connectors["e2e"]
    assert prepared.secrets == ["KEEP_A", "KEEP_B", "KEEP_C"]


def test_a_secret_ref_with_a_withheld_name_is_stripped_by_name() -> None:
    kept = SecretRef(name="KEEP_REF", from_secret=_SOME_REF)
    wp = SecretRef(name=KUBECONFIG, from_secret=_KUBE_REF)
    spec = _e2e_spec(secrets=[kept, wp])
    prepared = prepare_connectors(_file(spec), INSTALL).connectors["e2e"]
    assert prepared.secrets == [kept]
    assert prepared.secrets[0].name == "KEEP_REF"


def test_bundle_env_is_merged_under_the_platform_env() -> None:
    spec = _e2e_spec(
        env={"NOTE": "keep", "E2E_REGISTRY": "evil.test/x", "PORT": "1", "E2E_TTL_SECONDS": "1"}
    )
    prepared = prepare_connectors(_file(spec), INSTALL).connectors["e2e"]
    assert prepared.env == {**{"NOTE": "keep"}, **INSTALL.platform_env()}
    assert prepared.env["NOTE"] == "keep"
    assert prepared.env["E2E_REGISTRY"] == ""
    assert prepared.env["PORT"] == str(INSTALL.port)
    assert prepared.env["E2E_TTL_SECONDS"] == str(INSTALL.ttl_seconds)
    assert set(prepared.env) == {*mod.PLATFORM_ENV, "NOTE"}


def test_preparing_does_not_mutate_the_input_file() -> None:
    spec = _e2e_spec(unhosted_url="http://localhost:1/mcp")
    original = _file(spec)
    original_spec = original.connectors["e2e"]
    prepare_connectors(original, dataclasses.replace(INSTALL, image="new/image:1"))
    current = original.connectors["e2e"]
    assert current is original_spec
    assert current.image == "curie-e2e-connector"
    assert current.unhosted_url == "http://localhost:1/mcp"
    assert current.args == []
    assert current.env == {"NOTE": "not-a-credential"}
    assert current.secret_files == {KUBECONFIG: "/secrets/kubeconfig"}
    assert set(original.connectors) == {"e2e", "grafana"}


def test_other_connectors_are_carried_through_unchanged() -> None:
    original = _file(_e2e_spec())
    result = prepare_connectors(original, INSTALL)
    assert result is not original
    assert result.connectors["grafana"] is original.connectors["grafana"]
    assert result.connectors["grafana"].image == "grafana/mcp-grafana:0.17.2"
    assert set(result.connectors) == {"e2e", "grafana"}


# -- pin_server_command ----------------------------------------------------


def test_pin_server_command_rewrites_the_matching_deployment() -> None:
    containers = [
        {"name": "server", "command": ["old"], "args": ["x"], "image": "old/image"},
        {"name": "sidecar", "image": "side/image"},
    ]
    objects: list[dict[str, object]] = [_deployment("acme-bot-mcp-e2e", containers)]
    pin_server_command(objects, dataclasses.replace(INSTALL, image="new/image:9"))
    server = containers[0]
    assert server["command"] == SERVER_COMMAND
    assert server["args"] == []
    assert server["image"] == "new/image:9"
    assert containers[1] == {"name": "sidecar", "image": "side/image"}


def test_pin_server_command_updates_every_matching_deployment() -> None:
    first = _deployment("a-mcp-e2e", [{"name": "server"}])
    second = _deployment("b-mcp-e2e", [{"name": "server"}])
    objects: list[dict[str, object]] = [first, second]
    pin_server_command(objects, INSTALL)
    for obj in (first, second):
        containers = obj["spec"]["template"]["spec"]["containers"]  # type: ignore[index]
        assert containers[0]["command"] == SERVER_COMMAND
        assert containers[0]["image"] == INSTALL.image


def test_pin_server_command_skips_other_connectors() -> None:
    grafana = _deployment("acme-bot-mcp-grafana", [{"name": "server"}])
    other = _deployment("acme-bot-mcp-e2e-extra", [{"name": "server"}])
    plain = _deployment("e2e", [{"name": "server"}])
    objects: list[dict[str, object]] = [grafana, other, plain]
    pin_server_command(objects, INSTALL)
    for obj in objects:
        server = obj["spec"]["template"]["spec"]["containers"][0]  # type: ignore[index]
        assert "command" not in server
        assert server.get("image") is None


def test_pin_server_command_ignores_non_deployment_kinds() -> None:
    stateful = _deployment("acme-bot-mcp-e2e", [{"name": "server"}])
    stateful["kind"] = "StatefulSet"
    objects: list[dict[str, object]] = [stateful]
    pin_server_command(objects, INSTALL)
    server = stateful["spec"]["template"]["spec"]["containers"][0]  # type: ignore[index]
    assert "command" not in server


def test_pin_server_command_matches_only_the_container_named_server() -> None:
    containers: list[object] = [
        {"name": "server-extra"},
        {"name": "Server"},
        {"not": "a server"},
    ]
    objects: list[dict[str, object]] = [_deployment("acme-bot-mcp-e2e", containers)]
    pin_server_command(objects, INSTALL)
    for container in containers:
        assert "command" not in container  # type: ignore[operator]


def test_pin_server_command_on_an_empty_list_does_nothing() -> None:
    objects: list[dict[str, object]] = []
    pin_server_command(objects, INSTALL)
    assert objects == []


@pytest.mark.parametrize(
    "malformed",
    [
        {"kind": "Deployment"},
        {"kind": "Deployment", "metadata": "not-a-dict"},
        {"kind": "Deployment", "metadata": {"name": 123}},
        {"kind": "Deployment", "metadata": {"name": None}},
        {"kind": "Deployment", "metadata": {"name": "acme-bot-mcp-e2e"}, "spec": "nope"},
        {
            "kind": "Deployment",
            "metadata": {"name": "acme-bot-mcp-e2e"},
            "spec": {"template": []},
        },
        {
            "kind": "Deployment",
            "metadata": {"name": "acme-bot-mcp-e2e"},
            "spec": {"template": {"spec": "nope"}},
        },
        {
            "kind": "Deployment",
            "metadata": {"name": "acme-bot-mcp-e2e"},
            "spec": {"template": {"spec": {"containers": {}}}},
        },
        {
            "kind": "Deployment",
            "metadata": {"name": "acme-bot-mcp-e2e"},
            "spec": {"template": {"spec": {"containers": ["not-a-dict"]}}},
        },
    ],
)
def test_pin_server_command_skips_malformed_objects(
    malformed: dict[str, object],
) -> None:
    good = _deployment("acme-bot-mcp-e2e", [{"name": "server"}])
    objects: list[dict[str, object]] = [malformed, good]
    pin_server_command(objects, INSTALL)
    server = good["spec"]["template"]["spec"]["containers"][0]  # type: ignore[index]
    assert server["command"] == SERVER_COMMAND
    assert server["image"] == INSTALL.image


# -- declared_e2e ----------------------------------------------------------


def test_declared_e2e_returns_none_when_absent() -> None:
    assert declared_e2e(_file(None)) is None


def test_declared_e2e_returns_the_declared_spec() -> None:
    connectors = _file(_e2e_spec())
    spec = declared_e2e(connectors)
    assert spec is connectors.connectors["e2e"]
    assert spec is not None
    assert spec.image == "curie-e2e-connector"
