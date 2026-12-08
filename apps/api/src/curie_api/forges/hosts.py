"""Build the code host a caller talks to (ADR 0197, "Two ports").

Named constructors, and none falls back to another (#4397).
``factory_code_host`` is the factory's: the GitHub code host entry of the forge
registry, minting with that entry's App. ``code_host_for`` is the install's own
GitHub settings, so publication works with no factory config at all: the
publication and workspace paths use it for a GitHub repository, and so does
factory rediscovery (#4629), because the identity that lists an issue's
earlier publications must be the one that opened them.
``forge_code_host`` is the forge registry entry a non-GitHub repository names,
which the same publication and rediscovery paths use for those repositories.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import httpx

from curie_api.config import ScheduledPilot, Settings
from curie_api.forges import types
from curie_api.forges.errors import NotFound, Unavailable
from curie_api.forges.github.code_host import PATH_ID_PREFIX, GitHubCodeHost
from curie_api.forges.github.comments import static_token
from curie_api.forges.github.connection import GitHubCodeHostConnection, GitHubTrackerConnection
from curie_api.forges.github.transport import Unavailable as TransportUnavailable
from curie_api.forges.ports import CodeHost
from curie_api.forges.registry import ForgeRegistry, forges_registry
from curie_api.forges.types import PullRequest, PullRequestRef, RepositoryRef, TrackerIssueRef
from curie_api.github_app import GitHubAuth, GitHubCredentials, credentials_for_auth

if TYPE_CHECKING:
    from curie_api.factory_scope import BaseFilesAt
    from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns
    from curie_api.forges.github.tracker import GitHubTracker


def code_host_for(
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    installations: Mapping[str, int] | None = None,
) -> CodeHost:
    """The install's own GitHub as a code host, for the publication and
    workspace paths and factory rediscovery on a GitHub repository. It mints
    with the install's GitHub settings.

    ``installations`` maps a repository path to the App installation stored for
    it, which fences the reads that mint for that repository.
    """

    auth = GitHubAuth.from_settings(settings)
    return GitHubCodeHost(
        client,
        api_url=auth.api_url,
        html_base=settings.github_html_base,
        timeout_s=auth.timeout_s,
        credentials=credentials_for_auth(auth),
        installations=installations,
    )


def factory_code_host(
    registry: ForgeRegistry,
    client: httpx.AsyncClient,
    *,
    installations: Mapping[str, int] | None = None,
) -> GitHubCodeHost:
    """The factory's code host: the forge registry's GitHub code host entry.

    Refused ``unavailable`` when no GitHub code host is configured.
    """

    return factory_code_host_entry(registry).adapter(client, installations=installations)


def factory_credentials(registry: ForgeRegistry) -> GitHubCredentials:
    """The factory's GitHub App resolver: the GitHub code host entry's, which
    every factory mint uses (tracker reads included; both entries name one App)."""

    return factory_code_host_entry(registry).credentials.credentials


async def resolve_factory_repository(
    registry: ForgeRegistry, client: httpx.AsyncClient, path: str
) -> RepositoryRef:
    """Resolve a factory repository through its code host's configured credentials."""
    code_host: CodeHost = factory_code_host(registry, client)
    return await code_host.resolve_repository(f"{PATH_ID_PREFIX}{path}")


async def factory_app_slug(registry: ForgeRegistry) -> str | None:
    """The factory App login, or None when it cannot be read.

    A missing slug never hides the configured mention. Callers still match that
    mention on its own.
    """

    from starlette.concurrency import run_in_threadpool

    from curie_api.github_app import GitHubAppError

    try:
        slug = await run_in_threadpool(factory_credentials(registry).app_slug)
    except (GitHubAppError, Unavailable):
        return None
    if not isinstance(slug, str) or not slug.strip():
        return None
    return slug


def factory_tracker(registry: ForgeRegistry) -> GitHubTrackerConnection:
    """The factory's GitHub tracker entry. Refused ``unavailable`` when none."""

    connection = registry.github_tracker()
    if connection is None:
        raise Unavailable("tracker_unconfigured")
    return connection


def factory_scheduled_tracker(
    registry: ForgeRegistry,
    client: httpx.AsyncClient,
    *,
    repo: str,
    repository_id: int,
    token: str,
) -> GitHubTracker:
    """The factory's tracker on one repository, writing with an installation
    token the caller already minted (scheduled intake)."""

    return factory_tracker(registry).for_repository(
        client, repo_full_name=repo, repository_id=repository_id, token=static_token(token)
    )


def factory_scheduled_runs(
    client: httpx.AsyncClient,
    *,
    api: str,
    token: str,
    repository: RepositoryRef,
    pilot: ScheduledPilot,
) -> GitHubScheduledRuns:
    """The scheduled CI resolver on one repository's GitHub Actions."""

    from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns

    return GitHubScheduledRuns(client, api=api, token=token, repository=repository, pilot=pilot)


async def factory_repair_runs(
    registry: ForgeRegistry,
    client: httpx.AsyncClient,
    *,
    repository: RepositoryRef,
    installation_id: int,
    pilot: ScheduledPilot,
) -> GitHubScheduledRuns:
    entry = factory_code_host_entry(registry)
    if repository.kind != types.GITHUB or repository.host != entry.config.host:
        raise Unavailable("scheduled_repository_unavailable")
    token = await entry.installation_token(repository, installation_id)
    return factory_scheduled_runs(
        client, api=entry.config.api_url, token=token, repository=repository, pilot=pilot
    )


def github_actions_run_id(url: str | None) -> int | None:
    from curie_api.forges.github.ci import run_id_from_details

    try:
        return run_id_from_details(urlsplit(url).path) if url else None
    except ValueError:
        return None


# The GitHub transport failures a factory caller retries on its next pass.
FACTORY_TRANSPORT_RETRYABLE: tuple[type[BaseException], ...] = (TransportUnavailable,)


def factory_repository(
    registry: ForgeRegistry, *, path: str, project_id: int | str
) -> RepositoryRef:
    """A repository on the factory's GitHub code host, by its stored id and path."""

    host = factory_code_host_entry(registry).config.host
    return RepositoryRef(types.GITHUB, host, str(project_id), path)


def factory_code_host_entry(registry: ForgeRegistry) -> GitHubCodeHostConnection:
    """The factory's GitHub code host entry. Refused ``unavailable`` when none."""

    connection = registry.github_code_host()
    if connection is None:
        raise Unavailable("code_host_unconfigured")
    return connection


def github_host(settings: Settings) -> str:
    """The identity host of the configured GitHub: its HTML base's authority.

    Migration 0103 backfills stored rows with the same derivation.
    """

    return urlsplit(settings.github_html_base).netloc.lower() or "github.com"


def repository_ref(settings: Settings, *, path: str, project_id: int | str | None) -> RepositoryRef:
    """A reference to a stored repository without a remote read.

    A stored row that predates its captured immutable id is addressed by path:
    its ``project_id`` is ``path:<owner/name>``, which `resolve_repository`
    accepts and which never equals a captured id.
    """

    identity = str(project_id) if project_id is not None else f"{PATH_ID_PREFIX}{path}"
    return RepositoryRef(types.GITHUB, github_host(settings), identity, path)


def github_issue_ref(
    settings: Settings, *, repository_id: int, issue_number: int
) -> TrackerIssueRef:
    """A GitHub issue: scoped by its repository's immutable id (ADR 0197)."""

    return TrackerIssueRef(
        types.GITHUB, github_host(settings), str(repository_id), str(issue_number)
    )


def issue_url(settings: Settings, issue: TrackerIssueRef, repository: RepositoryRef) -> str:
    """The tracker's link to one issue. Makes no request.

    A GitHub issue is on its own repository, so ``repository`` supplies the path.
    Any other tracker links it through `forges.trackers.issue_link`.
    """

    if issue.kind != types.GITHUB:
        from curie_api.forges.trackers import issue_link

        return issue_link(forges_registry(settings), issue, repository)
    from curie_api.forges.github.tracker import issue_url as github_issue_url

    return github_issue_url(settings.github_html_base, repository.path, issue)


def pull_request_ref(
    settings: Settings, *, path: str, project_id: int | str | None, number: int
) -> PullRequestRef:
    return PullRequestRef(repository_ref(settings, path=path, project_id=project_id), str(number))


def forge_code_host(
    settings: Settings,
    client: httpx.AsyncClient,
    repository: RepositoryRef,
    *,
    installations: Mapping[str, int] | None = None,
) -> CodeHost:
    """The forge registry's code host entry a stored non-GitHub repository
    names, by its kind and host (`trackers.code_host_for_repository`)."""

    from curie_api.forges import trackers

    return trackers.code_host_for_repository(
        forges_registry(settings), client, repository, installations=installations
    )


def pull_request_url(settings: Settings, pull: PullRequest) -> str:
    """The canonical web link of a pull request just read from its code host.

    A GitHub pull request is linked under the install's HTML base, the exact
    text a GitHub lineage has always stored. Any other code host names its
    pull requests itself, so the link is the one its read answered.
    """

    ref = pull.ref
    if ref.repository.kind == types.GITHUB:
        return f"{settings.github_html_base}/{ref.repository.path}/pull/{ref.number}"
    return pull.url


async def resolve_stored(code_host: CodeHost, repository: RepositoryRef) -> RepositoryRef:
    """Read a stored repository now, refusing one whose identity changed.

    A stored GitHub row carries its path, so it resolves through that path and
    the answer's id must equal the stored one (ADR 0197 identity rule 2). A
    row without a captured id takes the id GitHub reports. Any other code host
    names a project by its immutable id alone, so the row resolves by that id
    and a project whose path moved since is refused.
    """

    if repository.kind != types.GITHUB:
        resolved = await code_host.resolve_repository(repository.project_id)
        if resolved.project_id != repository.project_id or resolved.path != repository.path:
            raise NotFound("repository_mismatch")
        return resolved
    resolved = await code_host.resolve_repository(f"{PATH_ID_PREFIX}{repository.path}")
    stored = repository.project_id
    if not stored.startswith(PATH_ID_PREFIX) and resolved.project_id != stored:
        raise NotFound("repository_mismatch")
    return resolved


def governed_base_files(
    settings: Settings,
    client: httpx.AsyncClient,
    repository: RepositoryRef,
    installation_id: int | None,
    *,
    timeout_s: float,
) -> BaseFilesAt:
    """A governed repair's base reader (ADR 0299): the repository's contents
    at a commit, with a token minted only for the recorded installation.

    Only a GitHub repository with a recorded installation can be read; any
    other is `Unavailable`.
    """

    from curie_api.forges.github.base_files import github_base_files_at

    if repository.kind != "github" or installation_id is None:
        raise Unavailable("base_files")
    connection = forges_registry(settings).code_host_for(repository.kind, repository.host)

    async def token(target: RepositoryRef) -> str:
        return await connection.installation_token(target, installation_id, timeout_s=timeout_s)

    return github_base_files_at(client, api_url=connection.config.api_url, installation_token=token)
