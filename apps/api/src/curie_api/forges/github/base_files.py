"""The factory scope catalog's base reads on GitHub (ADR 0299).

`GitHubBaseFiles` is the ``TrustedBaseFiles`` port for one repository at one
commit: it reads a file through the repository contents API, addressed by the
repository's immutable numeric id and the exact base commit, so a rename, a
transfer or a later push cannot change what the catalog is built from. The
token is minted only for the installation the work item recorded, once per
opened reader.

A missing path (404) or anything that is not a regular file is None, which the
catalog treats as a missing base source (so every change classifies unknown and
asks a person). Every other failure raises `Unavailable`: a transport error,
401, 403, 429, a 5xx or an unreadable body never reads as "missing".

The contents API answer shape:
https://docs.github.com/en/rest/repos/contents#get-repository-content
(``type`` ``file``, ``encoding`` ``base64``, ``content`` with line breaks).
"""

from __future__ import annotations

import base64
import binascii
from collections.abc import Awaitable, Callable
from urllib.parse import quote

import httpx

from curie_api.factory_scope import BaseFilesAt, TrustedBaseFiles
from curie_api.forges.errors import Unavailable
from curie_api.forges.github.transport import github_headers
from curie_api.forges.types import RepositoryRef

__all__ = ["GitHubBaseFiles", "github_base_files_at"]

type TokenSource = Callable[[], Awaitable[str]]


class GitHubBaseFiles:
    """Reads files of ``repository`` at ``base_sha`` through the contents API."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        api_url: str,
        repository: RepositoryRef,
        base_sha: str,
        token: TokenSource,
    ) -> None:
        self._client = client
        self._api = api_url.rstrip("/")
        self._repository = repository
        self._base_sha = base_sha
        self._token_source = token
        self._token: str | None = None

    async def _bearer(self) -> str:
        if self._token is None:
            self._token = await self._token_source()
        return self._token

    async def read(self, path: str) -> str | None:
        if not path or path.startswith("/") or ".." in path.split("/"):
            return None
        url = (
            f"{self._api}/repositories/{quote(self._repository.project_id, safe='')}"
            f"/contents/{quote(path, safe='/')}"
        )
        try:
            response = await self._client.get(
                url,
                params={"ref": self._base_sha},
                headers=github_headers(await self._bearer()),
                follow_redirects=False,
            )
        except httpx.HTTPError:
            raise Unavailable("base_files") from None
        if response.status_code == 404:
            return None
        if response.status_code != 200:
            raise Unavailable("base_files")
        try:
            payload = response.json()
        except ValueError:
            raise Unavailable("base_files") from None
        if not isinstance(payload, dict) or payload.get("type") != "file":
            # A directory listing, a symlink or a submodule is not a base source.
            return None
        content = payload.get("content")
        if payload.get("encoding") != "base64" or not isinstance(content, str):
            # A file over the API's inline limit carries no content; the
            # catalog sources are small, so such a file is not one.
            return None
        try:
            return base64.b64decode(content, validate=False).decode("utf-8")
        except (binascii.Error, UnicodeDecodeError):
            raise Unavailable("base_files") from None


def github_base_files_at(
    client: httpx.AsyncClient,
    *,
    api_url: str,
    installation_token: Callable[[RepositoryRef], Awaitable[str]],
) -> BaseFilesAt:
    """A ``BaseFilesAt`` over the contents API; ``installation_token`` mints the
    token for the work item's recorded installation."""

    def open_at(repository: RepositoryRef, base_sha: str) -> TrustedBaseFiles:
        async def token() -> str:
            return await installation_token(repository)

        return GitHubBaseFiles(
            client, api_url=api_url, repository=repository, base_sha=base_sha, token=token
        )

    return open_at
