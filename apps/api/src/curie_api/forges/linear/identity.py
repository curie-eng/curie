"""Whose workspace and whose key a Linear binding talks to.

One query reads the key's user (``viewer``) and its workspace
(``organization``), once per connection and key, cached by a keyed fingerprint
of the key so a replaced token file (#4630) is read again. Every binding then
checks them against its own scope and the tracker's configuration:

1. ``organization.id`` is the binding's ``tracker_scope_id``;
2. ``viewer.id`` is the tracker's ``mention``, the bot's Linear user id;
3. ``organization.urlKey`` is the tracker's ``workspace_url_key``, so the
   issue links built with no request name the current workspace URL.

A mismatch is `Unauthorized` naming which one differs, never a value. The
tracker checks before its first poll and before every write, and the status
comments check before they select a comment as the bot's own, so a key that is
not the configured bot can neither split a ticket into two WorkItems nor edit
a person's comment.

Fields: Linear's published schema,
https://github.com/linear/linear/blob/master/packages/sdk/src/schema.graphql
(``Query.viewer: User!``, ``Query.organization: Organization!``, ``User.id``,
``User.url`` (the profile URL), ``Organization.id``, ``Organization.urlKey``).
"""

from __future__ import annotations

from dataclasses import dataclass, field

from curie_api.forges.errors import Unauthorized, Unavailable
from curie_api.forges.linear.transport import LinearTransport

VIEWER = "query CurieViewer { viewer { id url } organization { id urlKey } }"


@dataclass
class IdentityCache:
    """What the key says it is, read once per connection and credential
    (``credential`` is the verified one's keyed fingerprint)."""

    organization_id: str | None = None
    url_key: str | None = None
    viewer_id: str | None = None
    # The bot's profile URL: the plain URL a Linear mention of it is written as.
    profile_url: str | None = None
    credential: str | None = field(default=None, repr=False)


async def verify_identity(
    transport: LinearTransport,
    cache: IdentityCache,
    *,
    scope_id: str,
    mention: str,
    url_key: str,
) -> IdentityCache:
    """``cache`` once the workspace is ``scope_id`` under ``url_key`` and the key
    is ``mention``. `Unauthorized` names which differs, never either value."""

    fingerprint = transport.credential_fingerprint()
    if cache.organization_id is None or cache.viewer_id is None or cache.credential != fingerprint:
        data = await transport.query(VIEWER, what="viewer")
        viewer = data.get("viewer")
        organization = data.get("organization")
        viewer_id = viewer.get("id") if isinstance(viewer, dict) else None
        profile = viewer.get("url") if isinstance(viewer, dict) else None
        organization_id = organization.get("id") if isinstance(organization, dict) else None
        key = organization.get("urlKey") if isinstance(organization, dict) else None
        if not all(isinstance(value, str) and value for value in (viewer_id, organization_id, key)):
            raise Unavailable("viewer")
        cache.viewer_id = viewer_id
        cache.organization_id = organization_id
        cache.url_key = key
        cache.profile_url = profile if isinstance(profile, str) and profile else None
        cache.credential = fingerprint
    if cache.organization_id != scope_id:
        raise Unauthorized("workspace mismatch: the key's workspace is not the binding's scope")
    if cache.viewer_id != mention:
        raise Unauthorized("bot user mismatch: the key is not the tracker's mention")
    if cache.url_key != url_key:
        raise Unauthorized(
            "workspace url key mismatch: the workspace's URL key is not the tracker's"
            " workspace_url_key"
        )
    return cache
