"""A Linear GraphQL fake for the Linear tracker adapter (#6111).

A Starlette app holding one Linear workspace: users (people, apps and the
factory's own bot), labels, issues with history and comments, and
attachments. The adapter reaches it over real HTTP through
``httpx.ASGITransport``, as one ``POST`` of a GraphQL document to the
endpoint. It answers only the operations the adapter sends, chosen by their
operation name, and refuses any other with a GraphQL error.

Shapes follow Linear's published schema,
https://github.com/linear/linear/blob/master/packages/sdk/src/schema.graphql:
``Query.viewer``/``organization``/``issues``/``issue``/``issueLabels``,
``Issue`` (``id identifier title description url createdAt updatedAt
completedAt canceledAt creator team labels history comments
previousIdentifiers``), ``IssueHistory`` (``id createdAt actorId actor
botActor addedLabelIds removedLabelIds toStateId``), ``Comment`` (``id body
createdAt user botActor``), ``User`` (``id displayName app url``), and the
``commentCreate``, ``commentUpdate``, ``commentDelete``, ``issueAddLabel``, ``issueRemoveLabel``,
``issueLabelCreate`` and ``attachmentCreate`` mutations with their
``success`` payloads. Connections page Relay style with ``first``/``after``
and ``pageInfo { hasNextPage endCursor }``
(https://linear.app/developers/pagination), ordered by ``createdAt`` by
default; comments come newest first. Archived issues, deleted ones included
(they stay in the archive for 30 days,
https://linear.app/docs/delete-archive-issues), are hidden from a listing
unless it passes ``includeArchived: true``
(https://linear.app/developers/graphql, "Archived resources"). A key sees
only the issues of the teams its user can access: an issue of any other team
is absent from every listing and ``issue(id:)`` refuses it as not found. The
fake does not parse the selection set: it answers the fields the adapter's
documents select.

Errors follow https://linear.app/developers/graphql ("Error handling", a
top-level ``errors`` array, partial ``data`` with HTTP 200) and
https://linear.app/developers/rate-limiting (HTTP 429, ``extensions.code``
``RATELIMITED``). A request whose ``Authorization`` header is not exactly the
registered key (no ``Bearer`` prefix, https://linear.app/developers/graphql,
"Personal API keys") is refused with ``AUTHENTICATION_ERROR``.

Everything the adapter sends is in ``requests``; every mutation counts one in
``writes``. Nothing here is a real workspace, user, key or URL.
"""

from __future__ import annotations

import base64
import itertools
import json
import re
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import httpx
from curie_api.forges.config import ForgesConfig
from curie_api.forges.registry import ForgeRegistry, build_registry
from curie_api.forges.types import Actor, TrackerIssueRef
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

# The workspace and its identity. Placeholders only.
WEB_HOST = "linear.example"
URL_KEY = "acme"
API_HOST = "localhost:8791"
API_URL = f"http://{API_HOST}/graphql"
ORG_ID = "00000000-0000-4000-8000-00000000a001"
BOT_ID = "00000000-0000-4000-8000-0000000000b0"
BOT_NAME = "Curie Factory"
BOT_USERNAME = "curie-factory"
# A recognizable value so a leak is unmistakable in a log or a traceback.
TOKEN = "fixture-linear-key-must-never-be-logged-5c2d"
TEAM_ID = "00000000-0000-4000-8000-0000000000e1"
TEAM_KEY = "ENG"
OTHER_TEAM_ID = "00000000-0000-4000-8000-0000000000e2"
OTHER_TEAM_KEY = "OPS"

LABEL = "factory"
TRACKER_NAME = "acme-linear-workspace"
BINDING_NAME = "acme-linear"
CODE_HOST_NAME = "github"
GITHUB_REPO = "acme-corp/acme-bot"
GITHUB_REPO_ID = "4401"

START_MS = int(datetime(2026, 3, 8, 6, 0, tzinfo=UTC).timestamp() * 1000)

# Connection reads a page fault can hit (the harness's `fail_next_page`).
LISTINGS = frozenset(
    {"CurieMarkedIssues", "CurieIssueHistory", "CurieIssueComments", "CurieComments", "CurieLabels"}
)
WRITES = frozenset(
    {
        "CurieCommentCreate",
        "CurieCommentUpdate",
        "CurieCommentDelete",
        "CurieAddLabel",
        "CurieRemoveLabel",
        "CurieCreateLabel",
        "CurieAttach",
    }
)
# What a fault answers (see `LinearFake.fail_next_page`).
FAULTS = frozenset(
    {"errors", "ratelimited", "unauthorized", "missing_cursor", "partial", "http500", "malformed"}
)
_OPERATION = re.compile(r"\b(query|mutation)\s+(\w+)")


def linear_id(kind: str, number: int) -> str:
    """A deterministic lowercase UUID, as Linear writes ids."""

    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"linear-fake:{kind}:{number}"))


def linear_time(ms: int) -> str:
    """``ms`` as an ISO 8601 ``DateTime`` in UTC with milliseconds."""

    moment = datetime.fromtimestamp(ms / 1000, UTC)
    return f"{moment.strftime('%Y-%m-%dT%H:%M:%S')}.{ms % 1000:03d}Z"


def _ms(value: str) -> int:
    return int(datetime.fromisoformat(value).timestamp() * 1000)


# State -------------------------------------------------------------------------


@dataclass
class LinearUser:
    id: str
    display_name: str
    username: str
    app: bool = False

    def node(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "displayName": self.display_name,
            "app": self.app,
            "url": f"https://{WEB_HOST}/{URL_KEY}/profiles/{self.username}",
        }

    @property
    def actor(self) -> Actor:
        return Actor(id=self.id, login=self.display_name)


@dataclass
class LinearLabel:
    id: str
    name: str
    team_id: str | None = None
    is_group: bool = False

    def node(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "isGroup": self.is_group,
            "team": None if self.team_id is None else {"id": self.team_id},
        }


@dataclass
class LinearComment:
    id: str
    issue_id: str
    user: LinearUser | None
    body: str
    created_ms: int
    bot_actor: dict[str, Any] | None = None


@dataclass
class LinearHistory:
    id: str
    created_ms: int
    actor: LinearUser | None
    added: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    to_state_id: str | None = None
    bot_actor: dict[str, Any] | None = None


@dataclass
class LinearIssue:
    id: str
    team_id: str
    team_key: str
    number: int
    title: str
    description: str | None
    creator: LinearUser | None
    created_ms: int
    updated_ms: int
    label_ids: list[str] = field(default_factory=list)
    completed_ms: int | None = None
    canceled_ms: int | None = None
    history: list[LinearHistory] = field(default_factory=list)
    comments: list[LinearComment] = field(default_factory=list)
    attachments: dict[str, dict[str, Any]] = field(default_factory=dict)
    previous_identifiers: list[str] = field(default_factory=list)
    archived_ms: int | None = None

    @property
    def archived(self) -> bool:
        return self.archived_ms is not None

    @property
    def identifier(self) -> str:
        return f"{self.team_key}-{self.number}"


@dataclass
class Recorded:
    """One request the adapter made."""

    operation: str
    variables: dict[str, Any]
    authorization: str | None
    status: int = 0


@dataclass
class _Fault:
    countdown: int
    mode: str
    operations: frozenset[str]


class LinearFake:
    """One Linear workspace. Seed it with the methods below, never its fields."""

    def __init__(
        self,
        *,
        org_id: str = ORG_ID,
        url_key: str = URL_KEY,
        bot_id: str = BOT_ID,
        token: str = TOKEN,
        page_cap: int | None = None,
        start_ms: int = START_MS,
    ) -> None:
        self.org_id = org_id
        self.url_key = url_key
        self.page_cap = page_cap
        self.now_ms = start_ms
        self.users: dict[str, LinearUser] = {}
        self.labels: dict[str, LinearLabel] = {}
        self.issues: dict[str, LinearIssue] = {}
        self.requests: list[Recorded] = []
        self.writes = 0
        self.keys: set[str] = {token}
        self.forbid_writes = False
        self.rewrite_comment: Callable[[str], str] | None = None
        self.bot = self.add_user(bot_id, BOT_NAME, username=BOT_USERNAME, app=False)
        self.creator = self.add_user(linear_id("user", 1), "Ada Creator")
        self._ids = itertools.count(1)
        self._numbers: dict[str, itertools.count[int]] = {}
        self._faults: list[_Fault] = []
        self._repeat_issue: str | None = None
        self._omitted_history: set[str] = set()
        self._key_teams: dict[str, frozenset[str]] = {}
        self._caller: str | None = None
        self.app = Starlette(routes=[Route("/graphql", self._graphql, methods=["POST"])])

    # Clock ---------------------------------------------------------------

    def advance(self, seconds: float) -> int:
        self.now_ms += int(seconds * 1000)
        return self.now_ms

    def _tick(self) -> int:
        """The time of a change now; the clock then moves one second on."""

        stamp = self.now_ms
        self.now_ms += 1000
        return stamp

    def accept_key(self, key: str) -> None:
        """Linear accepts ``key`` for the bot from now on."""

        self.keys.add(key)

    def restrict_key(self, key: str, team_ids: frozenset[str]) -> None:
        """``key``'s user can access only ``team_ids`` from now on."""

        self._key_teams[key] = team_ids

    def _sees(self, issue: LinearIssue) -> bool:
        teams = self._key_teams.get(self._caller or "")
        return teams is None or issue.team_id in teams

    def revoke_keys(self) -> None:
        """Every key the bot holds is revoked (https://linear.app/docs/api-and-webhooks)."""

        self.keys.clear()

    def _id(self, kind: str) -> str:
        return linear_id(kind, next(self._ids))

    # Users and labels -----------------------------------------------------

    def add_user(
        self, user_id: str, display_name: str, *, username: str | None = None, app: bool = False
    ) -> LinearUser:
        user = LinearUser(
            user_id, display_name, username or display_name.lower().replace(" ", "-"), app
        )
        self.users[user_id] = user
        return user

    def user_for(self, actor: Actor, *, app: bool = False) -> LinearUser:
        """The Linear user whose id is ``actor``'s, added on first use."""

        found = self.users.get(actor.id)
        return found if found is not None else self.add_user(actor.id, actor.login, app=app)

    def label(self, name: str, *, team_id: str | None = None) -> LinearLabel:
        """The label ``name`` (a workspace label unless ``team_id``), created on demand."""

        for label in self.labels.values():
            if label.name == name and label.team_id == team_id:
                return label
        label = LinearLabel(self._id("label"), name, team_id)
        self.labels[label.id] = label
        return label

    # Issues ----------------------------------------------------------------

    def seed_issue(
        self,
        title: str,
        description: str | None = "",
        *,
        creator: LinearUser | None = None,
        labels: tuple[str, ...] = (),
        team_id: str = TEAM_ID,
        team_key: str = TEAM_KEY,
        at: int | None = None,
    ) -> LinearIssue:
        stamp = self._tick() if at is None else at
        number = next(self._numbers.setdefault(team_key, itertools.count(1)))
        issue = LinearIssue(
            id=self._id("issue"),
            team_id=team_id,
            team_key=team_key,
            number=number,
            title=title,
            description=description,
            creator=self.creator if creator is None else creator,
            created_ms=stamp,
            updated_ms=stamp,
            label_ids=[self.label(name).id for name in labels],
        )
        self.issues[issue.id] = issue
        return issue

    def ref(self, issue: LinearIssue) -> TrackerIssueRef:
        return TrackerIssueRef("linear", WEB_HOST, self.org_id, issue.id, issue.identifier)

    def issue(self, ref: TrackerIssueRef | LinearIssue | str) -> LinearIssue:
        if isinstance(ref, LinearIssue):
            return ref
        return self.issues[ref.issue_id if isinstance(ref, TrackerIssueRef) else ref]

    def _change(self, issue: LinearIssue, entry: LinearHistory) -> str:
        issue.history.append(entry)
        issue.updated_ms = max(issue.updated_ms, entry.created_ms)
        return entry.id

    def add_label(
        self,
        ref: TrackerIssueRef | LinearIssue | str,
        name: str,
        by: LinearUser | None,
        *,
        at: int | None = None,
        bot_actor: dict[str, Any] | None = None,
        team_id: str | None = None,
    ) -> str:
        """``by`` adds ``name``; returns the history entry id."""

        issue = self.issue(ref)
        label = self.label(name, team_id=team_id)
        issue.label_ids.append(label.id)
        stamp = self._tick() if at is None else at
        return self._change(
            issue,
            LinearHistory(self._id("history"), stamp, by, added=[label.id], bot_actor=bot_actor),
        )

    def remove_label(
        self,
        ref: TrackerIssueRef | LinearIssue | str,
        name: str,
        by: LinearUser | None,
        *,
        at: int | None = None,
    ) -> str:
        issue = self.issue(ref)
        removed = [i for i in issue.label_ids if self.labels[i].name == name]
        issue.label_ids = [i for i in issue.label_ids if i not in removed]
        stamp = self._tick() if at is None else at
        return self._change(issue, LinearHistory(self._id("history"), stamp, by, removed=removed))

    def replace_label(
        self,
        ref: TrackerIssueRef | LinearIssue | str,
        name: str,
        by: LinearUser | None,
        *,
        team_id: str,
    ) -> str:
        """``by`` swaps the issue's ``name`` labels for the team's label of the
        same name in one edit: one history entry that removes the old ids and
        adds the new one."""

        issue = self.issue(ref)
        label = self.label(name, team_id=team_id)
        removed = [i for i in issue.label_ids if self.labels[i].name == name]
        issue.label_ids = [i for i in issue.label_ids if i not in removed] + [label.id]
        return self._change(
            issue,
            LinearHistory(self._id("history"), self._tick(), by, [label.id], removed),
        )

    def add_conflicting_entry(self, ref: TrackerIssueRef | LinearIssue | str, name: str) -> str:
        """One history entry that both adds and removes ``name``."""

        issue = self.issue(ref)
        label = self.label(name)
        return self._change(
            issue,
            LinearHistory(self._id("history"), self._tick(), self.creator, [label.id], [label.id]),
        )

    def complete(self, ref: TrackerIssueRef | LinearIssue | str, by: LinearUser) -> str:
        issue = self.issue(ref)
        stamp = self._tick()
        issue.completed_ms = stamp
        return self._change(
            issue, LinearHistory(self._id("history"), stamp, by, to_state_id=self._id("state"))
        )

    def archive(self, ref: TrackerIssueRef | LinearIssue | str) -> None:
        """Archived issues leave every listing unless it passes ``includeArchived``."""

        self.issue(ref).archived_ms = self._tick()

    def move_issue(self, ref: TrackerIssueRef | LinearIssue | str, team_key: str) -> str:
        """Move the issue to another team: a new identifier, the same id, and the
        old identifier kept in ``previousIdentifiers``."""

        issue = self.issue(ref)
        issue.previous_identifiers.append(issue.identifier)
        issue.team_key = team_key
        issue.team_id = OTHER_TEAM_ID if team_key == OTHER_TEAM_KEY else issue.team_id
        issue.number = next(self._numbers.setdefault(team_key, itertools.count(1)))
        issue.updated_ms = max(issue.updated_ms, self._tick())
        return issue.identifier

    def add_comment(
        self,
        ref: TrackerIssueRef | LinearIssue | str,
        user: LinearUser | None,
        body: str,
        *,
        at: int | None = None,
        bot_actor: dict[str, Any] | None = None,
    ) -> str:
        issue = self.issue(ref)
        stamp = self._tick() if at is None else at
        comment = LinearComment(self._id("comment"), issue.id, user, body, stamp, bot_actor)
        issue.comments.append(comment)
        issue.updated_ms = max(issue.updated_ms, stamp)
        return comment.id

    def mention(self, user: LinearUser) -> str:
        """The plain profile URL a Linear mention of ``user`` is written as."""

        return str(user.node()["url"])

    def own_comments(self, ref: TrackerIssueRef | LinearIssue | str) -> list[LinearComment]:
        return [c for c in self.issue(ref).comments if c.user is self.bot]

    def label_names(self, ref: TrackerIssueRef | LinearIssue | str) -> list[str]:
        return [self.labels[i].name for i in self.issue(ref).label_ids]

    # Faults ----------------------------------------------------------------

    def fail_next_page(
        self, *, after: int = 0, mode: str = "errors", operations: frozenset[str] = LISTINGS
    ) -> None:
        """The read of ``operations`` made after ``after`` more successful ones
        answers ``mode`` once: ``errors`` (HTTP 200, an error and no data),
        ``ratelimited`` (HTTP 429, ``RATELIMITED``), ``unauthorized`` (HTTP 400,
        ``AUTHENTICATION_ERROR``), ``missing_cursor`` (a page saying it has a
        next page without an ``endCursor``), ``partial`` (HTTP 200 with the
        page's data and an error beside it), ``http500`` or ``malformed`` (a
        body that is not JSON)."""

        assert mode in FAULTS, mode
        self._faults.append(_Fault(after, mode, operations))

    def omit_history_field(self, name: str) -> None:
        """Every history entry from now on is answered without ``name``."""

        self._omitted_history.add(name)

    def complete_history(self) -> None:
        """History entries carry every field again."""

        self._omitted_history.clear()

    def repeat_next_issue_listing(self, issue: LinearIssue) -> None:
        """The next issue listing carries ``issue`` on two pages, as a listing
        that moves under the reader may."""

        self._repeat_issue = issue.id

    def _fault(self, operation: str) -> str | None:
        for fault in self._faults:
            if operation not in fault.operations:
                continue
            if fault.countdown > 0:
                fault.countdown -= 1
                return None
            self._faults.remove(fault)
            return fault.mode
        return None

    # Serving ---------------------------------------------------------------

    async def _graphql(self, request: Request) -> Response:
        try:
            body = json.loads(await request.body())
        except ValueError:
            return _error(400, "invalid json")
        document = body.get("query") if isinstance(body, dict) else None
        variables = body.get("variables") if isinstance(body, dict) else None
        matched = _OPERATION.search(document) if isinstance(document, str) else None
        operation = matched.group(2) if matched else ""
        recorded = Recorded(operation, dict(variables or {}), request.headers.get("authorization"))
        self.requests.append(recorded)
        self._caller = recorded.authorization
        response = self._answer(operation, dict(variables or {}), recorded.authorization)
        recorded.status = response.status_code
        return response

    def _answer(self, operation: str, variables: dict[str, Any], auth: str | None) -> Response:
        if auth is None or auth not in self.keys:
            return _error(400, "Authentication required", code="AUTHENTICATION_ERROR")
        handler: Callable[[dict[str, Any]], dict[str, Any]] | None = getattr(
            self, f"_op_{operation}", None
        )
        if handler is None:
            return _error(400, f"unknown operation {operation!r}", code="GRAPHQL_VALIDATION_FAILED")
        mode = self._fault(operation)
        if mode == "errors":
            return JSONResponse({"errors": [{"message": "Internal error"}], "data": None})
        if mode == "ratelimited":
            return _error(429, "Rate limit exceeded", code="RATELIMITED", retry_after="60")
        if mode == "unauthorized":
            return _error(400, "Authentication required", code="AUTHENTICATION_ERROR")
        if mode == "http500":
            return Response("upstream failure", status_code=500)
        if mode == "malformed":
            return Response("<html>not json</html>", status_code=200, media_type="text/html")
        if operation in WRITES:
            if self.forbid_writes:
                return _error(403, "Forbidden", code="FORBIDDEN")
            self.writes += 1
        try:
            data = handler(variables)
        except _Refused as refused:
            return _error(400, refused.message, code="INPUT_ERROR")
        if mode == "missing_cursor":
            for connection in _connections(data):
                connection["pageInfo"] = {"hasNextPage": True, "endCursor": None}
        if mode == "partial":
            return JSONResponse(
                {"data": data, "errors": [{"message": "a field failed", "path": ["x"]}]}
            )
        return JSONResponse({"data": data})

    # Pagination --------------------------------------------------------------

    def _page(self, nodes: list[dict[str, Any]], variables: Mapping[str, Any]) -> dict[str, Any]:
        first = variables.get("first")
        size = 50 if first is None else int(first)
        if self.page_cap is not None:
            size = min(size, self.page_cap)
        after = variables.get("after")
        start = 0 if after is None else int(base64.b64decode(str(after)).decode())
        page = nodes[start : start + size]
        end = start + len(page)
        more = end < len(nodes)
        return {
            "nodes": page,
            "pageInfo": {
                "hasNextPage": more,
                "endCursor": base64.b64encode(str(end).encode()).decode() if page else None,
            },
        }

    # Nodes ---------------------------------------------------------------

    def _user(self, user: LinearUser | None) -> dict[str, Any] | None:
        return None if user is None else user.node()

    def _issue_node(self, issue: LinearIssue) -> dict[str, Any]:
        labels = [self.labels[i].node() for i in issue.label_ids]
        return {
            "id": issue.id,
            "identifier": issue.identifier,
            "title": issue.title,
            "description": issue.description,
            "url": f"https://{WEB_HOST}/{self.url_key}/issue/{issue.identifier}",
            "createdAt": linear_time(issue.created_ms),
            "updatedAt": linear_time(issue.updated_ms),
            "completedAt": None if issue.completed_ms is None else linear_time(issue.completed_ms),
            "canceledAt": None if issue.canceled_ms is None else linear_time(issue.canceled_ms),
            "creator": self._user(issue.creator),
            "team": {"id": issue.team_id},
            "labels": {"nodes": labels, "pageInfo": {"hasNextPage": False, "endCursor": None}},
            "previousIdentifiers": list(issue.previous_identifiers),
            "archivedAt": None if issue.archived_ms is None else linear_time(issue.archived_ms),
        }

    def _comment_node(self, comment: LinearComment) -> dict[str, Any]:
        return {
            "id": comment.id,
            "body": comment.body,
            "createdAt": linear_time(comment.created_ms),
            "user": self._user(comment.user),
            "botActor": comment.bot_actor,
        }

    def _history_node(self, entry: LinearHistory) -> dict[str, Any]:
        node = {
            "id": entry.id,
            "createdAt": linear_time(entry.created_ms),
            "actorId": None if entry.actor is None else entry.actor.id,
            "actor": self._user(entry.actor),
            "botActor": entry.bot_actor,
            "addedLabelIds": list(entry.added) or None,
            "removedLabelIds": list(entry.removed) or None,
            "toStateId": entry.to_state_id,
        }
        return {key: value for key, value in node.items() if key not in self._omitted_history}

    def _visible(self, issue_id: Any) -> LinearIssue:
        issue = self.issues.get(str(issue_id))
        if issue is None or issue.archived or not self._sees(issue):
            raise _Refused("Entity not found: Issue")
        return issue

    # Operations ----------------------------------------------------------

    def _op_CurieViewer(self, _variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        viewer = self.bot.node()
        return {
            "viewer": {"id": viewer["id"], "url": viewer["url"]},
            "organization": {"id": self.org_id, "urlKey": self.url_key},
        }

    def _issue_matches(self, issue: LinearIssue, selected: Mapping[str, Any]) -> bool:
        for key, value in selected.items():
            if key == "id":
                if set(value) != {"eq"}:
                    raise _Refused("unsupported id filter")
                if issue.id != value["eq"]:
                    return False
            elif key == "labels":
                name = value["some"]["name"]["eq"]
                if name not in [self.labels[i].name for i in issue.label_ids]:
                    return False
            elif key in ("completedAt", "canceledAt"):
                if value != {"null": True}:
                    raise _Refused("unsupported date filter")
                stamp = issue.completed_ms if key == "completedAt" else issue.canceled_ms
                if stamp is not None:
                    return False
            elif key == "updatedAt":
                if set(value) != {"gte"}:
                    raise _Refused("unsupported updatedAt filter")
                if issue.updated_ms < _ms(value["gte"]):
                    return False
            else:
                raise _Refused(f"unsupported issue filter {key!r}")
        return True

    def _listed(self, variables: dict[str, Any]) -> list[dict[str, Any]]:
        selected = variables.get("filter") or {}
        include_archived = variables.get("includeArchived") is True
        found = [
            self._issue_node(issue)
            for issue in sorted(self.issues.values(), key=lambda i: (i.updated_ms, i.id))
            if (include_archived or not issue.archived)
            and self._sees(issue)
            and self._issue_matches(issue, selected)
        ]
        if self._repeat_issue is not None:
            repeated = [node for node in found if node["id"] == self._repeat_issue]
            self._repeat_issue = None
            found.extend(repeated)
        return found

    def _op_CurieMarkedIssues(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        return {"issues": self._page(self._listed(variables), variables)}

    def _op_CurieIssue(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        return {"issues": self._page(self._listed(variables), {"first": 1})}

    def _op_CurieIssueHistory(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        issue = self._visible(variables.get("id"))
        nodes = [self._history_node(entry) for entry in issue.history]
        return {"issue": {"history": self._page(nodes, variables)}}

    def _comments(self, issue: LinearIssue, selected: Mapping[str, Any]) -> list[dict[str, Any]]:
        listed = []
        newest_first = sorted(issue.comments, key=lambda c: (c.created_ms, c.id), reverse=True)
        for comment in newest_first:
            if "createdAt" in selected and comment.created_ms < _ms(selected["createdAt"]["gte"]):
                continue
            if "id" in selected and comment.id != selected["id"]["eq"]:
                continue
            if set(selected) - {"createdAt", "id"}:
                raise _Refused("unsupported comment filter")
            listed.append(self._comment_node(comment))
        return listed

    def _op_CurieIssueComments(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        issue = self._visible(variables.get("id"))
        nodes = self._comments(issue, variables.get("filter") or {})
        return {"issue": {"comments": self._page(nodes, variables)}}

    def _op_CurieComments(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        issue = self._visible(variables.get("id"))
        return {"issue": {"comments": self._page(self._comments(issue, {}), variables)}}

    def _op_CurieLabels(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        selected = variables.get("filter") or {}
        if set(selected) != {"name"} or set(selected["name"]) != {"eq"}:
            raise _Refused("unsupported label filter")
        nodes = [
            label.node() for label in self.labels.values() if label.name == selected["name"]["eq"]
        ]
        return {"issueLabels": self._page(nodes, variables)}

    def _stored(self, body: str) -> str:
        """The body Linear keeps for a written one: as given, unless a test
        set `rewrite_comment` to stand for Linear rendering it differently."""

        return body if self.rewrite_comment is None else self.rewrite_comment(body)

    def _op_CurieCommentCreate(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        given = variables["input"]
        issue = self._visible(given.get("issueId"))
        comment_id = self.add_comment(issue, self.bot, self._stored(str(given["body"])))
        comment = next(c for c in issue.comments if c.id == comment_id)
        return {
            "commentCreate": {
                "success": True,
                "comment": {
                    "id": comment.id,
                    "createdAt": linear_time(comment.created_ms),
                    "body": comment.body,
                },
            }
        }

    def _op_CurieCommentDelete(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        for issue in self.issues.values():
            for comment in issue.comments:
                if comment.id == variables.get("id"):
                    if comment.user is not self.bot:
                        raise _Refused("Only the author can delete a comment")
                    issue.comments.remove(comment)
                    return {"commentDelete": {"success": True}}
        raise _Refused("Entity not found: Comment")

    def _op_CurieCommentUpdate(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        for issue in self.issues.values():
            for comment in issue.comments:
                if comment.id == variables.get("id"):
                    if comment.user is not self.bot:
                        raise _Refused("Only the author can edit a comment")
                    comment.body = self._stored(str(variables["input"]["body"]))
                    return {
                        "commentUpdate": {
                            "success": True,
                            "comment": {
                                "id": comment.id,
                                "createdAt": linear_time(comment.created_ms),
                                "body": comment.body,
                            },
                        }
                    }
        raise _Refused("Entity not found: Comment")

    def _op_CurieAddLabel(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        issue = self._visible(variables.get("id"))
        label = self.labels.get(str(variables.get("labelId")))
        if label is None:
            raise _Refused("Entity not found: IssueLabel")
        if label.id not in issue.label_ids:
            issue.label_ids.append(label.id)
            self._change(
                issue, LinearHistory(self._id("history"), self._tick(), self.bot, added=[label.id])
            )
        return {"issueAddLabel": {"success": True}}

    def _op_CurieRemoveLabel(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        issue = self._visible(variables.get("id"))
        label_id = str(variables.get("labelId"))
        if label_id in issue.label_ids:
            issue.label_ids.remove(label_id)
            self._change(
                issue,
                LinearHistory(self._id("history"), self._tick(), self.bot, removed=[label_id]),
            )
        return {"issueRemoveLabel": {"success": True}}

    def _op_CurieCreateLabel(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        given = variables["input"]
        label = LinearLabel(self._id("label"), str(given["name"]), given.get("teamId"))
        self.labels[label.id] = label
        return {"issueLabelCreate": {"success": True, "issueLabel": label.node()}}

    def _op_CurieAttach(self, variables: dict[str, Any]) -> dict[str, Any]:  # noqa: N802
        # https://linear.app/developers/attachments: the URL is idempotent on
        # one issue, so the same URL updates the attachment it created.
        given = variables["input"]
        issue = self._visible(given.get("issueId"))
        url = str(given["url"])
        attachment = issue.attachments.get(url)
        if attachment is None:
            attachment = {"id": self._id("attachment"), "url": url}
            issue.attachments[url] = attachment
        attachment["title"] = given.get("title")
        return {
            "attachmentCreate": {
                "success": True,
                "attachment": {"id": attachment["id"], "url": url},
            }
        }


class _Refused(Exception):
    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


def _error(
    status: int, message: str, *, code: str | None = None, retry_after: str | None = None
) -> Response:
    error: dict[str, Any] = {"message": message}
    if code is not None:
        error["extensions"] = {"code": code}
    headers = {} if retry_after is None else {"Retry-After": retry_after}
    return JSONResponse({"errors": [error]}, status_code=status, headers=headers)


def _connections(node: Any) -> list[dict[str, Any]]:
    """Every connection (a mapping with ``pageInfo``) in ``node``."""

    if isinstance(node, list):
        return [found for child in node for found in _connections(child)]
    if not isinstance(node, dict):
        return []
    own = [node] if "pageInfo" in node else []
    return own + [found for value in node.values() for found in _connections(value)]


# The install --------------------------------------------------------------------


def linear_tracker_entry(
    *,
    api_url: str = API_URL,
    token: str = TOKEN,
    token_file: str | None = None,
    label: str = LABEL,
    mention: str = BOT_ID,
    url_key: str = URL_KEY,
    credential: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """One ``linear`` tracker entry: a personal API key and no username."""

    if credential is None:
        credential = (
            {"type": "static_token", "token_file": token_file}
            if token_file is not None
            else {"type": "static_token", "token": token}
        )
    return {
        "name": TRACKER_NAME,
        "kind": "linear",
        "host": WEB_HOST,
        "api_url": api_url,
        "credential": credential,
        "label": label,
        "mention": mention,
        "workspace_url_key": url_key,
        "poll_interval_s": 45,
    }


def linear_binding(
    *,
    scope_id: str = ORG_ID,
    start_authority: dict[str, Any] | None = None,
    accounts: tuple[str, ...] = (),
) -> dict[str, Any]:
    return {
        "name": BINDING_NAME,
        "tracker": TRACKER_NAME,
        "tracker_scope_id": scope_id,
        "repos": [
            {
                "alias": "bot",
                "code_host": CODE_HOST_NAME,
                "project_id": GITHUB_REPO_ID,
                "path": GITHUB_REPO,
            }
        ],
        "default_repo": "bot",
        "start_authority": start_authority
        or {"type": "allowlist", "accounts": list(accounts or (linear_id("user", 1),))},
    }


def linear_document(
    *,
    scope_id: str = ORG_ID,
    start_authority: dict[str, Any] | None = None,
    accounts: tuple[str, ...] = (),
    **tracker: Any,
) -> dict[str, Any]:
    """A Linear workspace bound to the GitHub fixture repository."""

    return {
        "code_hosts": [
            {
                "name": CODE_HOST_NAME,
                "kind": "github",
                "host": "github.com",
                "api_url": "https://api.github.com",
                "credential": {
                    "type": "github_app",
                    "app_id": "51",
                    "private_key": "example-private-key",
                },
            }
        ],
        "trackers": [linear_tracker_entry(**tracker)],
        "bindings": [
            linear_binding(scope_id=scope_id, start_authority=start_authority, accounts=accounts)
        ],
    }


def linear_registry(**document: Any) -> ForgeRegistry:
    return build_registry(ForgesConfig.model_validate(linear_document(**document)))


def fake_client(fake: LinearFake) -> httpx.AsyncClient:
    """A client whose every request is served by ``fake`` over ASGI."""

    return httpx.AsyncClient(transport=httpx.ASGITransport(app=fake.app))


def linear_tracker(
    fake: LinearFake,
    *,
    client: httpx.AsyncClient | None = None,
    label: str | None = None,
    **document: Any,
) -> Any:
    """The Linear tracker the production builder makes for the fixture binding:
    `build_registry` -> `binding_tracker` -> `for_binding`."""

    registry = linear_registry(**document)
    connection = registry.binding_tracker(TRACKER_NAME)
    return connection.for_binding(
        client or fake_client(fake), registry.binding(BINDING_NAME), label=label
    )
