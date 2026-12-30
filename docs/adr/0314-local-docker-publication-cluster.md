# 314. Local Docker publication cluster for single-user development

Date: 2026-12-25

Status: Proposed

**Partially amends [ADR 0125](0125-managed-repository-workspaces-and-approval-gated-publication.md)**
for the publication execution substrate only. The approval gate, privately
held base archive, git-object overlay validation ([ADR 0256](0256-publication-validates-and-pushes-a-git-object-overlay.md)),
push-only credential scope ([ADR 0197](0197-two-ports-for-code-hosts.md)), and
every other clause of ADR 0125 remain unchanged.

## Context

ADR 0125 places repository publication in an ephemeral Kubernetes Job outside
the sandbox NetworkPolicy selector. The worker's publication lane
(`PublicationReconciler`, `PostgresPublicationStore`,
`PublicationCredentialClient`, `PublicationCodeHostClient`, and
`PublicationLineageClient`) is already substrate-agnostic behind the six-method
`PublicationCluster` protocol in `apps/worker/src/curie_worker/publication_loop.py`.

Today `_build_publication_loop` in `apps/worker/src/curie_worker/run.py` only
constructs `KubernetesPublicationCluster` when
`CURIE_SANDBOX_SUBSTRATE=kubernetes`. Developers running `curie local up`
(`CURIE_SANDBOX_SUBSTRATE=docker`) can execute turns and mount local
filesystem workspaces, but cannot verify or exercise approval-gated pull request
publication without spinning up a local Kubernetes cluster (`kind`, `k3d`, or
`k3s`).

## Decision

1. **Scope is strictly single-user local development and laptop trials.**
   `DockerPublicationCluster` is not a production or multi-tenant publication
   substrate. Kubernetes remains the sole supported substrate for production
   and multi-tenant deployments.
2. **Isolate write credentials from the agent sandbox.**
   The agent sandbox container continues to receive no write-scoped forge
   credentials. Publication runs in a separate, ephemeral `curie-runner`
   container started directly by the worker on demand, and the container is
   cleaned up after credential use and terminal completion.
3. **Share the exact push contract with Kubernetes.**
   The push scripts (`_PUBLISH_SCRIPT`, `_CONFLICT_PREPARE_SCRIPT`,
   `_CONFLICT_PUBLISH_SCRIPT`), marker contract (`CURIE_COMMIT_SHA=`,
   `CURIE_ADOPTED_REVISION=`, `CURIE_PREPARED_MERGE_SHA=`), transport/branch
   validators, and `PublicationPayload` / `PublicationTransport` /
   `PublicationResourceNames` live in a substrate-neutral module
   (`apps/worker/src/curie_worker/publication_spec.py`) reused by both
   `KubernetesPublicationCluster` and `DockerPublicationCluster`.
4. **Mount secrets as read-only files, never env or argv.**
   The patch and short-lived credential are mounted into the ephemeral
   publication container as read-only mode-`0600` files under the same paths
   the shared push script already expects (`CURIE_CREDENTIAL_PATH` and
   `CURIE_PATCH_PATH`). Neither value appears in container environment
   variables, command arguments, labels, or logs.
5. **Deterministic container naming for restart adoption.**
   Container names and labels derive from `publication_resource_names(...)` so a
   restarting worker can adopt, validate, observe, and clean up in-flight
   publication containers using the same six-method `PublicationCluster`
   protocol as Kubernetes Jobs.
6. **Acknowledge reduced isolation compared to Kubernetes.**
   Docker Compose lacks Kubernetes namespaces, NetworkPolicy, RBAC, and Pod
   Security Standards. This trade-off is accepted solely for single-user local
   development where the operator already trusts the local Docker daemon.

## Consequences

1. `curie local up` can execute the full approval-gated issue-to-PR publication
   loop without requiring `kind`, `k3d`, or `k3s`.
2. Kubernetes publication behavior and security guarantees are unchanged; both
   substrates share one push script and one marker contract.
3. Multi-tenant and production deployments must continue running
   `CURIE_SANDBOX_SUBSTRATE=kubernetes`.
