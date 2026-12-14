"""The Linear tracker connection the forge registry builds (#6111).

One configured ``linear`` tracker entry: its web ``host`` (``linear.app``),
its GraphQL endpoint ``api_url`` (``https://api.linear.app/graphql``), its
``static_token`` credential (a personal API key of the bot's Linear user, with
no username), its label, its ``mention`` (the bot's Linear user id) and its
``workspace_url_key``. It is binding scoped: `for_binding` yields the tracker
for one binding's workspace and allowlist. The identity it verifies is cached
here, so it is read once per connection and key rather than per tracker. Each
tracker's transport takes a fresh `TokenSnapshot`, so a replaced token file is
used by the next operation with no restart (#4630).
"""

from __future__ import annotations

import httpx

from curie_api.code_host_trust import verify_for_bundle
from curie_api.forges.config import BindingConfig, StaticTokenCredentialConfig, TrackerConfig
from curie_api.forges.credential_providers import TokenSnapshot
from curie_api.forges.linear.identity import IdentityCache
from curie_api.forges.linear.tracker import LinearTracker, issue_link
from curie_api.forges.linear.transport import LinearTransport
from curie_api.forges.types import TrackerIssueRef

# The timeout of a client `LinearTrackerConnection.client` builds.
TIMEOUT_S = 15.0


class LinearTrackerConnection:
    """One configured Linear tracker: yields a `LinearTracker` per binding."""

    def __init__(self, config: TrackerConfig, *, ca_bundle: str = "") -> None:
        credential = config.credential
        if not isinstance(credential, StaticTokenCredentialConfig) or credential.username:
            raise ValueError("linear supports static_token credentials with no username only")
        if config.workspace_url_key is None:
            raise ValueError(f"tracker {config.name!r} needs a workspace_url_key")
        self.config = config
        self._ca_bundle = ca_bundle
        self._credential = credential
        self._url_key = config.workspace_url_key
        self._identity = IdentityCache()

    def __repr__(self) -> str:
        return f"LinearTrackerConnection(name={self.config.name!r}, host={self.config.host!r})"

    def client(self) -> httpx.AsyncClient:
        """A client trusting the configured CA bundle, with the 15 second timeout."""

        return httpx.AsyncClient(
            verify=verify_for_bundle(self._ca_bundle),
            timeout=httpx.Timeout(TIMEOUT_S),
            follow_redirects=False,
        )

    def for_binding(
        self, client: httpx.AsyncClient, binding: BindingConfig, *, label: str | None = None
    ) -> LinearTracker:
        """The tracker on ``binding``'s workspace. ``label`` replaces the entry's label."""

        if binding.tracker != self.config.name:
            raise ValueError(f"binding {binding.name!r} is not bound to {self.config.name!r}")
        transport = LinearTransport(
            client,
            entry=self.config.name,
            api_url=self.config.api_url,
            token=TokenSnapshot(self._credential),
        )
        return LinearTracker(
            transport,
            host=self.config.host,
            scope_id=binding.tracker_scope_id,
            label=self.config.label if label is None else label,
            mention=self.config.mention,
            url_key=self._url_key,
            start_authority=binding.start_authority,
            identity=self._identity,
        )

    def issue_url(self, issue: TrackerIssueRef) -> str:
        """``https://<host>/<workspace_url_key>/issue/<identifier>``, no request.
        `NotFound` when the issue has no identifier or is on another tracker."""

        return issue_link(self.config.host, self._url_key, issue)
