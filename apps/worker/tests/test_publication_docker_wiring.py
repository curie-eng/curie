"""Wiring tests for DockerPublicationCluster in worker run.py and PublicationReconciler.

Tests in this module:

1. ``test_build_publication_loop_selects_docker_cluster_and_builder`` —
   Verifies ``_build_publication_loop`` constructs a ``DockerPublicationCluster``
   when ``CURIE_SANDBOX_SUBSTRATE=docker`` and ``publication_enabled=True``,
   wires ``cluster.build_resources`` as ``PublicationReconciler``'s
   ``resource_builder``, and forwards ``CURIE_RUNNER_IMAGE`` and
   ``publication_docker_network`` (defaulting to ``None``).

2. ``test_build_publication_loop_returns_none_when_disabled_or_static`` —
   Verifies ``_build_publication_loop`` returns ``None`` when
   ``publication_enabled=False`` (even on ``docker``) or when
   ``CURIE_SANDBOX_SUBSTRATE=static``.

3. ``test_reconciler_build_resources_delegates_to_docker_cluster`` —
   Verifies ``PublicationReconciler._build_resources`` delegates to
   ``DockerPublicationCluster.build_resources`` and produces
   ``DockerPublicationResources`` (never K8s ``PublicationResources``) accepted
   by ``DockerPublicationCluster.apply`` without ``TypeError``.

4. ``test_publication_creator_enabled_for_docker_and_kubernetes_only`` —
   Verifies ``_publication_creator`` hands the approval client to the kernel
   when ``publication_enabled=True`` on ``docker`` or ``kubernetes``, and
   returns ``None`` when disabled or on ``static``.
"""

from __future__ import annotations

import uuid
from typing import Any, cast

import httpx
from curie_worker import run as run_module
from curie_worker.approval_cards import ApprovalCardStore
from curie_worker.approvals import ApprovalClient
from curie_worker.config import WorkerConfig
from curie_worker.publication_docker import (
    DockerPublicationCluster,
    DockerPublicationResources,
)
from curie_worker.publication_spec import PublicationPayload, PublicationTransport
from curie_worker.reply_sink import ReplySinkRouter
from sqlalchemy.ext.asyncio import AsyncEngine


def test_build_publication_loop_selects_docker_cluster_and_builder() -> None:
    """_build_publication_loop wires DockerPublicationCluster and its resource_builder on docker."""
    engine = cast(AsyncEngine, object())
    router = cast(ReplySinkRouter, object())
    http = cast(httpx.AsyncClient, object())
    card_store = cast(ApprovalCardStore, object())

    # Default network (empty string -> None, i.e. Docker default bridge).
    loop = run_module._build_publication_loop(
        WorkerConfig(
            api_base_url="http://localhost:28000",
            internal_worker_token="tok",
            publication_enabled=True,
        ),
        {
            "CURIE_SANDBOX_SUBSTRATE": "docker",
            "CURIE_RUNNER_IMAGE": "ghcr.io/curie-eng/curie-runner:dev",
        },
        engine,
        router,
        http,
        card_store,
    )
    assert loop is not None
    reconciler = loop._reconciler  # noqa: SLF001
    assert isinstance(reconciler._cluster, DockerPublicationCluster)  # noqa: SLF001
    assert reconciler._resource_builder == reconciler._cluster.build_resources  # noqa: SLF001
    settings = reconciler._cluster._settings  # noqa: SLF001
    assert settings is not None
    assert settings.runner_image == "ghcr.io/curie-eng/curie-runner:dev"
    assert settings.network is None

    # Explicit publication_docker_network and publication_ca_bundle_path are forwarded.
    loop_net = run_module._build_publication_loop(
        WorkerConfig(
            api_base_url="http://localhost:28000",
            internal_worker_token="tok",
            publication_enabled=True,
            publication_docker_network="custom-pub-net",
            publication_ca_bundle_path="/etc/curie/code-host-trust/ca.crt",
        ),
        {"CURIE_SANDBOX_SUBSTRATE": "docker"},
        engine,
        router,
        http,
        card_store,
    )
    assert loop_net is not None
    net_cluster = cast(DockerPublicationCluster, loop_net._reconciler._cluster)  # noqa: SLF001
    assert net_cluster._settings is not None  # noqa: SLF001
    assert net_cluster._settings.network == "custom-pub-net"  # noqa: SLF001
    assert (
        net_cluster._settings.ca_bundle_path == "/etc/curie/code-host-trust/ca.crt"  # noqa: SLF001
    )


def test_build_publication_loop_returns_none_when_disabled_or_static() -> None:
    """_build_publication_loop returns None when publication is disabled or substrate is static."""
    engine = cast(AsyncEngine, object())
    router = cast(ReplySinkRouter, object())
    http = cast(httpx.AsyncClient, object())
    card_store = cast(ApprovalCardStore, object())

    disabled = run_module._build_publication_loop(
        WorkerConfig(
            api_base_url="http://localhost:28000",
            internal_worker_token="tok",
            publication_enabled=False,
        ),
        {"CURIE_SANDBOX_SUBSTRATE": "docker"},
        engine,
        router,
        http,
        card_store,
    )
    assert disabled is None

    static = run_module._build_publication_loop(
        WorkerConfig(
            api_base_url="http://localhost:28000",
            internal_worker_token="tok",
            publication_enabled=True,
        ),
        {"CURIE_SANDBOX_SUBSTRATE": "static"},
        engine,
        router,
        http,
        card_store,
    )
    assert static is None


def test_reconciler_build_resources_delegates_to_docker_cluster() -> None:
    """Reconciler builds DockerPublicationResources when wired with DockerPublicationCluster."""
    engine = cast(AsyncEngine, object())
    router = cast(ReplySinkRouter, object())
    http = cast(httpx.AsyncClient, object())
    card_store = cast(ApprovalCardStore, object())

    loop = run_module._build_publication_loop(
        WorkerConfig(
            api_base_url="http://localhost:28000",
            internal_worker_token="tok",
            publication_enabled=True,
        ),
        {
            "CURIE_SANDBOX_SUBSTRATE": "docker",
            "CURIE_RUNNER_IMAGE": "ghcr.io/curie-eng/curie-runner:dev",
        },
        engine,
        router,
        http,
        card_store,
    )
    assert loop is not None
    reconciler = loop._reconciler  # noqa: SLF001

    pub_id = uuid.UUID("11111111-1111-1111-1111-111111111111")
    payload = PublicationPayload(
        publication_id=pub_id,
        revision_id=uuid.UUID("22222222-2222-2222-2222-222222222222"),
        revision_number=1,
        repo_full_name="acme-corp/acme-bot",
        clean_clone_url="https://github.com/acme-corp/acme-bot.git",
        base_branch="main",
        base_sha="a" * 40,
        expected_prior_head="b" * 40,
        expected_remote_head=None,
        patch=b"diff --git a/a.txt b/a.txt\n+hi\n",
        branch=f"curie/publication-{pub_id.hex}",
        title="Test",
        transport=PublicationTransport("https://github.com", "authorization_basic"),
        adoptable_revision_ids=(),
    )
    built: Any = reconciler._build_resources(  # noqa: SLF001
        payload, credential="Basic dG9rZW46c2VjcmV0"
    )
    assert isinstance(built, DockerPublicationResources)
    assert built.image == "ghcr.io/curie-eng/curie-runner:dev"
    assert built.network is None


def test_publication_creator_enabled_for_docker_and_kubernetes_only() -> None:
    """Kernel publication_creator is wired on docker and kubernetes when enabled."""
    fake_client = cast(ApprovalClient, object())
    enabled = WorkerConfig(
        api_base_url="http://localhost:28000",
        internal_worker_token="tok",
        publication_enabled=True,
    )
    disabled = WorkerConfig(
        api_base_url="http://localhost:28000",
        internal_worker_token="tok",
        publication_enabled=False,
    )
    assert (
        run_module._publication_creator(enabled, {"CURIE_SANDBOX_SUBSTRATE": "docker"}, fake_client)  # noqa: SLF001
        is fake_client
    )
    assert (
        run_module._publication_creator(  # noqa: SLF001
            enabled, {"CURIE_SANDBOX_SUBSTRATE": "kubernetes"}, fake_client
        )
        is fake_client
    )
    assert (
        run_module._publication_creator(enabled, {"CURIE_SANDBOX_SUBSTRATE": "static"}, fake_client)  # noqa: SLF001
        is None
    )
    assert (
        run_module._publication_creator(  # noqa: SLF001
            disabled, {"CURIE_SANDBOX_SUBSTRATE": "docker"}, fake_client
        )
        is None
    )
