"""The Linear tracker behind the Tracker port (ADR 0197, #6111).

One `LinearTracker` serves one binding: the web host (``linear.app``), the
binding's ``tracker_scope_id`` (the workspace's organization id), the trigger
label, the bot user the tracker's ``mention`` names, the workspace URL key and
the binding's allowlist of Linear user ids. Every read and write is a GraphQL
request through `curie_api.forges.linear.transport`. Linear supplies the
issue, its selection label, its content, who selected it and the factory's
status comments; the configured code host keeps Git, pull requests, review and
CI.

Schema references below are to Linear's published schema,
https://github.com/linear/linear/blob/master/packages/sdk/src/schema.graphql.

Identity. A WorkItem is keyed by the issue's UUID (``Issue.id``) in the
workspace scope. ``Issue.identifier`` (``ENG-123``) is carried as the display
key: it changes when the issue moves to another team, and Linear keeps every
earlier one in ``Issue.previousIdentifiers``
(https://linear.app/docs/creating-issues, "Move issues between teams").

Selection. Labels are ids in Linear. The trigger label's ids are every label
the workspace names ``label`` (``Query.issueLabels``); a selection is an
``Issue.history`` entry whose ``addedLabelIds`` holds one of them, made by the
entry's ``actor``. Only a person counts: an entry with a ``botActor``, an
``actor`` that is an app (``User.app``), one with no actor, or one by the bot
itself is never a notice, and an entry that both adds and removes the label
is no evidence at all. A selection stands only while its add is the latest
entry touching the label, so a later swap, removal or tie credits no one. An
issue created with the label and no add in its history is selected by its
creator, under the same rule. A history entry missing a field is `Unavailable`.

Polling. The cursor is opaque to the core and is ``"<T>;<ids>"``: ``T`` is the
largest issue ``updatedAt`` seen, in epoch ms, and ``<ids>`` the events a poll
already considered within `WINDOW_MS` of ``T``. Each window starts that long
before ``T`` and overlaps the last; the id set keeps the overlap from
delivering an event twice. Each id carries its namespace (``h`` a history
entry, ``c`` a comment, ``i`` an issue's creation). ``None`` is the first
poll: only the latest selection of each labelled issue is a notice. ``<ids>``
also keeps, as ``l``, every id the trigger label had, because a label that was
removed from an issue and then renamed is no longer found by its name.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from curie_api.forges.capabilities import TRACKER_OPERATIONS, Operation, Support
from curie_api.forges.config import AccountAllowlist, StartAuthority
from curie_api.forges.errors import NotFound, Unavailable, Unsupported
from curie_api.forges.linear.comments import LinearMarkedComments, linear_time
from curie_api.forges.linear.identity import IdentityCache, verify_identity
from curie_api.forges.linear.transport import Forbidden, LinearTransport, page_of
from curie_api.forges.types import (
    LINEAR,
    Actor,
    Disposition,
    MarkedNotice,
    NoticePage,
    PullRequest,
    RepositoryRef,
    SourceContent,
    TicketLabels,
    TrackerIssueRef,
)

logger = logging.getLogger(__name__)

WINDOW_MS = 120_000
TICKET_COMMENT_LIMIT = 100
EARLIER_COMMENTS = "_Earlier comments were not read._"
_HISTORY = "h"
_COMMENT = "c"
_CREATION = "i"
_LABEL = "l"
_ID = r"[0-9A-Za-z-]+"
_ID_TOKEN = re.compile(rf"(?:[{_HISTORY}{_COMMENT}{_LABEL}]{_ID}|{_CREATION}{_ID}:[0-9]+)")

_ISSUE_FIELDS = """
  id identifier title createdAt updatedAt completedAt canceledAt
  creator { id displayName app }
  team { id }
  labels(first: 100) { nodes { id name } pageInfo { hasNextPage endCursor } }
"""
ISSUES = f"""
query CurieMarkedIssues($filter: IssueFilter, $first: Int, $after: String) {{
  issues(filter: $filter, first: $first, after: $after) {{
    nodes {{ {_ISSUE_FIELDS} }}
    pageInfo {{ hasNextPage endCursor }}
  }}
}}
"""
ISSUE = f"""
query CurieIssue($filter: IssueFilter, $includeArchived: Boolean) {{
  issues(filter: $filter, first: 1, includeArchived: $includeArchived) {{
    nodes {{ {_ISSUE_FIELDS} description url previousIdentifiers archivedAt }}
    pageInfo {{ hasNextPage endCursor }}
  }}
}}
"""
HISTORY = """
query CurieIssueHistory($id: String!, $first: Int, $after: String) {
  issue(id: $id) {
    history(first: $first, after: $after) {
      nodes {
        id createdAt actorId actor { id displayName app } botActor { type }
        addedLabelIds removedLabelIds toStateId
      }
      pageInfo { hasNextPage endCursor }
    }
  }
}
"""
COMMENTS = """
query CurieIssueComments($id: String!, $filter: CommentFilter, $first: Int, $after: String) {
  issue(id: $id) {
    comments(filter: $filter, first: $first, after: $after) {
      nodes { id body createdAt user { id displayName app } botActor { type } }
      pageInfo { hasNextPage endCursor }
    }
  }
}
"""
LABELS = """
query CurieLabels($filter: IssueLabelFilter, $first: Int, $after: String) {
  issueLabels(filter: $filter, first: $first, after: $after) {
    nodes { id name isGroup team { id } }
    pageInfo { hasNextPage endCursor }
  }
}
"""
ADD_LABEL = """
mutation CurieAddLabel($id: String!, $labelId: String!) {
  issueAddLabel(id: $id, labelId: $labelId) { success }
}
"""
REMOVE_LABEL = """
mutation CurieRemoveLabel($id: String!, $labelId: String!) {
  issueRemoveLabel(id: $id, labelId: $labelId) { success }
}
"""
CREATE_LABEL = """
mutation CurieCreateLabel($input: IssueLabelCreateInput!) {
  issueLabelCreate(input: $input) { success issueLabel { id name } }
}
"""
ATTACH = """
mutation CurieAttach($input: AttachmentCreateInput!) {
  attachmentCreate(input: $input) { success attachment { id url } }
}
"""


@dataclass(frozen=True)
class Cursor:
    """The poll position: ``T`` and the overlap's considered ids."""

    time_ms: int
    ids: frozenset[str]

    @classmethod
    def parse(cls, text: str) -> Cursor:
        """The cursor ``text`` encodes; `ValueError` when it is not one, so the
        poll pass keeps it rather than resetting to a first poll."""

        time_text, separator, listed = text.partition(";")
        if not separator or not time_text.isascii() or not time_text.isdigit():
            raise ValueError("not a linear poll cursor")
        ids = frozenset(token for token in listed.split(",") if token)
        if not all(_ID_TOKEN.fullmatch(token) for token in ids):
            raise ValueError("not a linear poll cursor")
        return cls(int(time_text), ids)

    def render(self) -> str:
        return f"{self.time_ms};{','.join(sorted(self.ids))}"


def linear_ms(value: Any) -> int | None:
    moment = linear_time(value)
    return None if moment is None else int(moment.timestamp() * 1000)


def _iso(ms: int) -> str:
    moment = datetime.fromtimestamp(ms / 1000, UTC)
    return f"{moment.strftime('%Y-%m-%dT%H:%M:%S')}.{ms % 1000:03d}Z"


def _from_ms(value: int | None) -> datetime | None:
    return None if value is None else datetime.fromtimestamp(value / 1000, UTC)


_HISTORY_FIELDS = (
    "id",
    "createdAt",
    "actorId",
    "actor",
    "botActor",
    "addedLabelIds",
    "removedLabelIds",
    "toStateId",
)


def _ids(value: Any, what: str) -> frozenset[str]:
    if value is None:
        return frozenset()
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise Unavailable(what)
    return frozenset(value)


def _chronological(comment: Mapping[str, Any]) -> tuple[int, str]:
    comment_id = comment.get("id")
    created = linear_ms(comment.get("createdAt")) or 0
    return created, comment_id if isinstance(comment_id, str) else ""


def _labels(issue: Mapping[str, Any]) -> dict[str, str]:
    """The issue's current labels, id to name, from one complete page."""

    connection = issue.get("labels")
    if not isinstance(connection, dict):
        raise Unavailable("labels")
    nodes, more = page_of(connection, "labels")
    if more is not None:
        raise Unavailable("labels")
    labels: dict[str, str] = {}
    for node in nodes:
        label_id, name = node.get("id"), node.get("name")
        if not isinstance(label_id, str) or not isinstance(name, str):
            raise Unavailable("labels")
        labels[label_id] = name
    return labels


def _done(issue: Mapping[str, Any]) -> bool:
    return issue.get("completedAt") is not None or issue.get("canceledAt") is not None


def issue_link(host: str, url_key: str, issue: TrackerIssueRef) -> str:
    """``https://<host>/<url key>/issue/<identifier>`` with no request; Linear
    redirects an earlier identifier to the issue's current URL
    (https://linear.app/docs/creating-issues). `NotFound` without a key."""

    if issue.kind != LINEAR or issue.host != host or not issue.display_key:
        raise NotFound("issue")
    return f"https://{host}/{url_key}/issue/{issue.display_key}"


@dataclass(frozen=True)
class _Event:
    """One validated history entry."""

    id: str
    at: int
    added: frozenset[str]
    removed: frozenset[str]
    state_changed: bool
    person: Actor | None
    actor: Actor | None


@dataclass(frozen=True)
class _Pending:
    issue: TrackerIssueRef
    actor: Actor
    event_id: str
    disposition: Disposition
    at: int | None


class LinearTracker:
    """The factory's tracker on one Linear workspace, for one binding."""

    kind = LINEAR
    facts = None
    capabilities: Mapping[Operation, Support] = {
        **dict.fromkeys(TRACKER_OPERATIONS, Support.SUPPORTED),
        # Native Linear blocker relations wait on the ADR 0165 contract.
        Operation.DEPENDENCIES: Support.UNSUPPORTED,
        Operation.GROUP_MEMBERSHIP: Support.UNSUPPORTED,
        Operation.FACTS_EXCHANGE: Support.UNSUPPORTED,
    }

    def __init__(
        self,
        transport: LinearTransport,
        *,
        host: str,
        scope_id: str,
        label: str,
        mention: str,
        url_key: str,
        start_authority: StartAuthority,
        identity: IdentityCache,
    ) -> None:
        self._transport = transport
        self.host = host
        self._scope_id = scope_id
        self.label = label
        self._mention = mention
        self._url_key = url_key
        self._authority = start_authority
        self._identity = identity
        self._comments = LinearMarkedComments(
            transport,
            host=host,
            scope_id=scope_id,
            mention=mention,
            url_key=url_key,
            identity=identity,
        )

    @property
    def marked_comments(self) -> LinearMarkedComments:
        return self._comments

    # References ---------------------------------------------------------

    def _ref(self, issue: Mapping[str, Any]) -> TrackerIssueRef:
        issue_id, key = issue.get("id"), issue.get("identifier")
        if not isinstance(issue_id, str) or not issue_id or not isinstance(key, str) or not key:
            raise Unavailable("issue")
        return TrackerIssueRef(LINEAR, self.host, self._scope_id, issue_id, key)

    def _issue_id(self, issue: TrackerIssueRef) -> str:
        if issue.kind != LINEAR or issue.host != self.host or issue.scope_id != self._scope_id:
            raise NotFound("issue")
        return issue.issue_id

    def _own(self, refs: Sequence[TrackerIssueRef]) -> set[str]:
        return {
            ref.issue_id
            for ref in refs
            if ref.kind == LINEAR and ref.host == self.host and ref.scope_id == self._scope_id
        }

    def _person(self, user: Any, bot: Any = None) -> Actor | None:
        """``user`` when a person other than the bot: not an app, and with no
        ``botActor`` beside it. None otherwise."""

        if bot is not None or not isinstance(user, dict) or user.get("app") is not False:
            return None
        user_id = user.get("id")
        if not isinstance(user_id, str) or not user_id or user_id == self._mention:
            return None
        name = user.get("displayName")
        return Actor(id=user_id, login=name if isinstance(name, str) and name else user_id)

    # Reads ----------------------------------------------------------------

    async def _verify(self, cache: IdentityCache | None = None) -> IdentityCache:
        return await verify_identity(
            self._transport,
            self._identity if cache is None else cache,
            scope_id=self._scope_id,
            mention=self._mention,
            url_key=self._url_key,
        )

    async def verify_credential(self) -> None:
        """Read-only credential check for health reporting (#4630): the identity
        read with an empty cache, so it always asks Linear now. Writes nothing."""

        await self._verify(IdentityCache())

    async def _issue(self, issue_id: str, *, archived: bool = False) -> dict[str, Any]:
        """One issue by its id; `NotFound` when the listing has none. Without
        ``archived`` that is also how an archived or deleted issue answers."""

        data = await self._transport.query(
            ISSUE,
            {"filter": {"id": {"eq": issue_id}}, "includeArchived": archived},
            what="issue",
        )
        connection = data.get("issues")
        if not isinstance(connection, dict):
            raise Unavailable("issue")
        nodes, _more = page_of(connection, "issue")
        found = [node for node in nodes if node.get("id") == issue_id]
        if not found:
            raise NotFound("issue")
        return found[0]

    async def _trigger_ids(self, label: str) -> frozenset[str]:
        """Every label id the workspace names ``label``, team and workspace labels."""

        nodes = await self._transport.paginate(
            LABELS, {"filter": {"name": {"eq": label}}}, ("issueLabels",), what="labels"
        )
        ids: set[str] = set()
        for node in nodes:
            label_id, name = node.get("id"), node.get("name")
            if not isinstance(label_id, str) or not isinstance(name, str):
                raise Unavailable("labels")
            if name == label:
                ids.add(label_id)
        return frozenset(ids)

    async def _history(self, issue_id: str) -> list[_Event]:
        """The issue's whole history, oldest first, every entry validated."""

        nodes = await self._transport.paginate(
            HISTORY, {"id": issue_id}, ("issue", "history"), what="history"
        )
        events: list[_Event] = []
        for node in nodes:
            if any(name not in node for name in _HISTORY_FIELDS):
                raise Unavailable("history")
            event_id, at = node.get("id"), linear_ms(node.get("createdAt"))
            if not isinstance(event_id, str) or not event_id or at is None:
                raise Unavailable("history")
            actor = node.get("actor")
            actor_id = node.get("actorId")
            if isinstance(actor, dict) and actor.get("id") != actor_id:
                raise Unavailable("history")
            any_actor = None
            if isinstance(actor, dict) and isinstance(actor_id, str) and actor_id:
                name = actor.get("displayName")
                any_actor = Actor(actor_id, name if isinstance(name, str) and name else actor_id)
            events.append(
                _Event(
                    id=event_id,
                    at=at,
                    added=_ids(node.get("addedLabelIds"), "history"),
                    removed=_ids(node.get("removedLabelIds"), "history"),
                    state_changed=node.get("toStateId") is not None,
                    person=self._person(actor, node.get("botActor")),
                    actor=any_actor,
                )
            )
        events.sort(key=lambda event: (event.at, event.id))
        return events

    async def _comments_since(self, issue_id: str, floor: int | None) -> list[dict[str, Any]]:
        """The issue's comments since ``floor``, oldest first, whatever order
        Linear lists them in (``createdAt``, newest first, by default)."""

        variables: dict[str, Any] = {"id": issue_id}
        if floor is not None:
            variables["filter"] = {"createdAt": {"gte": _iso(max(floor, 0))}}
        listed = await self._transport.paginate(
            COMMENTS, variables, ("issue", "comments"), what="comments"
        )
        return sorted(listed, key=_chronological)

    @staticmethod
    def _adds(event: _Event, trigger: frozenset[str]) -> bool:
        return bool(event.added & trigger) and not event.removed & trigger

    @staticmethod
    def _removes(event: _Event, trigger: frozenset[str]) -> bool:
        return bool(event.removed & trigger) and not event.added & trigger

    def _creation(
        self,
        ref: TrackerIssueRef,
        issue: Mapping[str, Any],
        events: Sequence[_Event],
        trigger: frozenset[str],
        label: str,
    ) -> _Pending | None:
        """The creator's selection of an issue created with the label: no add
        of it in the history, still labelled, not done, made by a person."""

        if any(event.added & trigger for event in events):
            return None
        if label not in _labels(issue).values() or _done(issue):
            return None
        created = linear_ms(issue.get("createdAt"))
        actor = self._person(issue.get("creator"))
        if created is None or actor is None:
            return None
        return _Pending(
            ref, actor, f"creation:{ref.issue_id}:{created}", Disposition.ADMIT, created
        )

    def _selecting(
        self, events: Sequence[_Event], trigger: frozenset[str]
    ) -> tuple[bool, _Event | None]:
        """Whether any entry touches the label, and the add that selected the
        issue now: the latest touching entry, when it alone has its time and
        only adds. An entry that also removes, a later removal or a tie is no
        selection by anyone."""

        touching = [event for event in events if (event.added | event.removed) & trigger]
        if not touching:
            return False, None
        latest = touching[-1]
        ties = [event for event in touching if event.at == latest.at]
        if len(ties) > 1 or not self._adds(latest, trigger):
            return True, None
        return True, latest

    # Tracker port -------------------------------------------------------

    def _filter(self, start: Cursor | None) -> dict[str, Any]:
        selected: dict[str, Any] = {
            "labels": {"some": {"name": {"eq": self.label}}},
            "completedAt": {"null": True},
            "canceledAt": {"null": True},
        }
        if start is not None and start.time_ms > 0:
            selected["updatedAt"] = {"gte": _iso(start.time_ms - WINDOW_MS)}
        return selected

    async def poll_marked(
        self,
        cursor: str | None,
        *,
        running: Sequence[TrackerIssueRef],
        answering: Sequence[TrackerIssueRef],
    ) -> NoticePage:
        """Every listing is read to its end first (issues, then each issue's
        history and comments, then each running issue); any failed read raises
        before a cursor exists. On an ``answering`` issue every comment by a
        person is an answer, mention or not."""

        start = None if cursor is None else Cursor.parse(cursor)
        answers = self._own(answering)
        live = self._own(running)
        identity = await self._verify()
        found = await self._transport.paginate(
            ISSUES, {"filter": self._filter(start)}, ("issues",), what="issues"
        )
        issues: dict[str, tuple[TrackerIssueRef, int, Mapping[str, Any]]] = {}
        for listed in found:
            ref = self._ref(listed)
            updated = linear_ms(listed.get("updatedAt"))
            if updated is None:
                raise Unavailable("issues")
            issues[ref.issue_id] = (ref, updated, listed)
        trigger = await self._trigger_ids(self.label) if issues or running else frozenset()
        previous = 0 if start is None else start.time_ms
        latest = max([previous, *(updated for _, updated, _issue in issues.values())])
        window = previous - WINDOW_MS if start is not None and previous > 0 else None
        floor = latest - WINDOW_MS
        known = frozenset() if start is None else start.ids
        histories = {issue_id: await self._history(issue_id) for issue_id in issues}
        read_back = floor if start is None else window
        labelled_at = {
            issue_id: self._labelled_at(ref, issue, histories[issue_id], trigger)
            for issue_id, (ref, _updated, issue) in issues.items()
            if start is None and issue_id in live and issue_id not in answers
        }
        comments: dict[str, list[dict[str, Any]]] = {}
        for issue_id in issues:
            if start is None and issue_id in answers:
                back = None
            elif labelled_at.get(issue_id) is not None and read_back is not None:
                back = min(labelled_at[issue_id] or read_back, read_back)
            else:
                back = read_back
            comments[issue_id] = await self._comments_since(issue_id, back)
        considered: dict[str, int] = {}
        pending: list[_Pending] = []
        for issue_id, (ref, _updated, issue) in issues.items():
            pending.extend(
                self._label_notices(
                    ref, issue, histories[issue_id], trigger, start, window, known, considered
                )
            )
            pending.extend(
                self._comment_notices(
                    ref,
                    comments[issue_id],
                    start,
                    window,
                    known,
                    considered,
                    answering=issue_id in answers,
                    since=labelled_at.get(issue_id),
                    touching=[e for e in histories[issue_id] if (e.added | e.removed) & trigger],
                    trigger=trigger,
                    profile=identity.profile_url,
                )
            )
        labels = {token for token in known if token.startswith(_LABEL)}
        labels |= {f"{_LABEL}{label_id}" for label_id in trigger}
        ever_trigger = frozenset(token.removeprefix(_LABEL) for token in labels)
        for ref in running:
            cancel = await self._cancellation(ref, ever_trigger)
            if cancel is not None:
                pending.append(cancel)
        ids = {token for token, created in considered.items() if created >= floor}
        if latest == previous:
            ids |= known - considered.keys()
        page_cursor = Cursor(latest, frozenset(ids | labels)).render()
        return NoticePage(
            notices=tuple(
                MarkedNotice(
                    issue=item.issue,
                    marker=self.label,
                    actor=item.actor,
                    event_id=item.event_id,
                    disposition=item.disposition,
                    cursor=page_cursor,
                    occurred_at=_from_ms(item.at),
                )
                for item in pending
            ),
            cursor=page_cursor,
        )

    def _labelled_at(
        self,
        ref: TrackerIssueRef,
        issue: Mapping[str, Any],
        events: Sequence[_Event],
        trigger: frozenset[str],
    ) -> int | None:
        adds = [event for event in events if self._adds(event, trigger)]
        if adds:
            return adds[-1].at
        creation = self._creation(ref, issue, events, trigger, self.label)
        return None if creation is None else creation.at

    def _label_notices(
        self,
        ref: TrackerIssueRef,
        issue: Mapping[str, Any],
        events: Sequence[_Event],
        trigger: frozenset[str],
        start: Cursor | None,
        window: int | None,
        known: frozenset[str],
        considered: dict[str, int],
    ) -> list[_Pending]:
        creation = self._creation(ref, issue, events, trigger, self.label)
        if creation is not None and creation.at is not None:
            if window is not None and creation.at < window:
                return []
            token = f"{_CREATION}{ref.issue_id}:{creation.at}"
            considered[token] = creation.at
            return [] if token in known else [creation]
        adds: list[_Event] = []
        for event in events:
            if not self._adds(event, trigger):
                continue
            if start is None:
                # First poll: only the latest add is a notice, and only when a
                # person made it. Earlier adds are remembered, not delivered.
                adds = [] if event.person is None else [event]
                if event.person is not None:
                    considered[f"{_HISTORY}{event.id}"] = event.at
                continue
            if event.person is None or (window is not None and event.at < window):
                continue
            adds.append(event)
        notices: list[_Pending] = []
        for event in adds:
            token = f"{_HISTORY}{event.id}"
            considered[token] = event.at
            if token in known:
                continue
            assert event.person is not None
            notices.append(_Pending(ref, event.person, event.id, Disposition.ADMIT, event.at))
        return notices

    def _mentions(self, body: Any, profile: str | None) -> bool:
        """The body names the bot by its profile URL, the plain URL a Linear
        mention is written as (https://linear.app/developers/graphql)."""

        if profile is None or not isinstance(body, str):
            return False
        return re.search(rf"{re.escape(profile)}(?![\w/-])", body) is not None

    def _carried(self, touching: Sequence[_Event], trigger: frozenset[str], at: int) -> bool:
        """Whether the issue carried the label at ``at``, from the history entries
        that touch it. Before the first of them, it did unless that one adds it."""

        earlier = [event for event in touching if event.at <= at]
        if earlier:
            return not self._removes(earlier[-1], trigger)
        return not touching or not self._adds(touching[0], trigger)

    def _comment_notices(
        self,
        ref: TrackerIssueRef,
        comments: Sequence[Mapping[str, Any]],
        start: Cursor | None,
        window: int | None,
        known: frozenset[str],
        considered: dict[str, int],
        *,
        answering: bool,
        since: int | None,
        touching: Sequence[_Event],
        trigger: frozenset[str],
        profile: str | None,
    ) -> list[_Pending]:
        """Mentions, or on an ``answering`` issue every comment by a person as an
        answer: one comment is one notice, never both. A first poll remembers
        older mentions without delivering them, but delivers answers and, on a
        running issue, mentions made since its label was last added. A later poll
        drops a mention made while the issue did not carry the label: the run
        reads it with the ticket, and it asks for no revision."""

        disposition = Disposition.ANSWER if answering else Disposition.MENTION
        notices: list[_Pending] = []
        for comment in comments:
            comment_id = comment.get("id")
            created = linear_ms(comment.get("createdAt"))
            actor = self._person(comment.get("user"), comment.get("botActor"))
            if (
                actor is None
                or created is None
                or not isinstance(comment_id, str)
                or not re.fullmatch(_ID, comment_id)
                or (not answering and not self._mentions(comment.get("body"), profile))
            ):
                continue
            token = f"{_COMMENT}{comment_id}"
            if start is None:
                considered[token] = created
                if answering or (since is not None and created >= since):
                    notices.append(_Pending(ref, actor, comment_id, disposition, created))
                continue
            if window is not None and created < window:
                continue
            # Not remembered: the history was read before the comments, so a label
            # added in between is missing from it. The next poll judges it again.
            if not (answering or token in known or self._carried(touching, trigger, created)):
                continue
            considered[token] = created
            if token in known:
                continue
            notices.append(_Pending(ref, actor, comment_id, disposition, created))
        return notices

    async def _cancellation(self, ref: TrackerIssueRef, trigger: frozenset[str]) -> _Pending | None:
        """A running issue that lost the label, is done, or archived is cancelled.
        ``trigger`` holds every id the label had. An issue that only lost the name,
        because the label itself was renamed, keeps its work until it ends. A
        deleted issue stays archived for 30 days
        (https://linear.app/docs/delete-archive-issues), so it is read with
        ``includeArchived``. One this key cannot read at all, as when its
        user lost access to the issue's team, is `Unavailable`, never a
        cancellation."""

        issue_id = self._issue_id(ref)
        try:
            issue = await self._issue(issue_id, archived=True)
        except NotFound:
            raise Unavailable("issue") from None
        if issue.get("archivedAt") is not None:
            return _Pending(
                ref, Actor(id="system", login="system"), "deleted", Disposition.CANCEL, None
            )
        labels = _labels(issue)
        labelled = self.label in labels.values() or bool(labels.keys() & trigger)
        done = _done(issue)
        if labelled and not done:
            return None
        event = None
        for candidate in await self._history(issue_id):
            if (not labelled and self._removes(candidate, trigger)) or (
                done and candidate.state_changed
            ):
                event = candidate
        if event is None:
            return None
        actor = event.actor or Actor(id="system", login="system")
        return _Pending(ref, actor, event.id, Disposition.CANCEL, event.at)

    async def verify_current(self, notice: MarkedNotice) -> bool:
        """Re-reads the issue every time. An admission, a mention or an answer is
        current only while the issue keeps its label and is not done; a mention
        or an answer also only while its comment stands."""

        issue_id = self._issue_id(notice.issue)
        try:
            issue = await self._issue(issue_id)
        except NotFound:
            return notice.disposition is Disposition.CANCEL
        labelled = notice.marker in _labels(issue).values()
        done = _done(issue)
        if notice.disposition is Disposition.CANCEL:
            return not labelled or done
        if not labelled or done:
            return False
        if notice.disposition in (Disposition.MENTION, Disposition.ANSWER):
            return await self._comment_current(
                issue_id, notice, mention=notice.disposition is Disposition.MENTION
            )
        trigger = await self._trigger_ids(notice.marker)
        events = await self._history(issue_id)
        touched, add = self._selecting(events, trigger)
        if touched:
            return add is not None and add.id == notice.event_id and add.person == notice.actor
        creation = self._creation(notice.issue, issue, events, trigger, notice.marker)
        return (
            creation is not None
            and creation.event_id == notice.event_id
            and creation.actor == notice.actor
        )

    async def _comment_current(self, issue_id: str, notice: MarkedNotice, *, mention: bool) -> bool:
        """The notice's comment is still on this issue by the same person, and,
        for a mention, still names the bot."""

        if not re.fullmatch(_ID, notice.event_id):
            return False
        identity = await self._verify()
        listed = await self._transport.paginate(
            COMMENTS,
            {"id": issue_id, "filter": {"id": {"eq": notice.event_id}}},
            ("issue", "comments"),
            what="comments",
        )
        for comment in listed:
            if comment.get("id") != notice.event_id:
                continue
            author = self._person(comment.get("user"), comment.get("botActor"))
            return author == notice.actor and (
                not mention or self._mentions(comment.get("body"), identity.profile_url)
            )
        return False

    async def marking_actor(self, issue: TrackerIssueRef, marker: str) -> Actor | None:
        """The person whose selection put ``marker`` on the issue now: the latest
        history entry touching it must be an add by a person, else None. An
        issue created with it and never touched names its creator."""

        issue_id = self._issue_id(issue)
        current = await self._issue(issue_id)
        if marker not in _labels(current).values():
            return None
        trigger = await self._trigger_ids(marker)
        events = await self._history(issue_id)
        touched, add = self._selecting(events, trigger)
        if touched:
            return None if add is None else add.person
        creation = self._creation(issue, current, events, trigger, marker)
        return None if creation is None else creation.actor

    async def may_start(self, issue: TrackerIssueRef, actor: Actor) -> bool:
        """An allowlisted Linear user id, never the bot itself."""

        self._issue_id(issue)
        if actor.id == self._mention:
            return False
        if isinstance(self._authority, AccountAllowlist):
            return actor.id in self._authority.accounts
        return False

    async def in_group(self, actor: Actor, group_id: str) -> bool:
        raise Unsupported(Operation.GROUP_MEMBERSHIP)

    async def read_ticket(self, issue: TrackerIssueRef) -> str:
        """Title, description, then the newest 100 comments, oldest first, after
        a line saying earlier ones were not read when there were more."""

        issue_id = self._issue_id(issue)
        current = await self._issue(issue_id)
        title = current.get("title")
        parts = [f"# {title if isinstance(title, str) else ''}"]
        description = current.get("description")
        if isinstance(description, str) and description.strip():
            parts.append(description.strip())
        comments = await self._comments_since(issue_id, None)
        if len(comments) > TICKET_COMMENT_LIMIT:
            parts.append(EARLIER_COMMENTS)
        for comment in comments[-TICKET_COMMENT_LIMIT:]:
            user = comment.get("user")
            name = user.get("displayName") if isinstance(user, dict) else None
            heading = f"## Comment by {name if isinstance(name, str) else 'unknown'}"
            created = comment.get("createdAt")
            if isinstance(created, str):
                heading += f" at {created}"
            body = comment.get("body")
            text = body.strip() if isinstance(body, str) else ""
            parts.append(f"{heading}\n\n{text}" if text else heading)
        return "\n\n".join(parts) + "\n"

    async def read_source_content(self, issue: TrackerIssueRef) -> SourceContent:
        """The issue's ``title`` and markdown ``description`` from one read,
        never its comments; a missing description is the empty text."""

        current = await self._issue(self._issue_id(issue))
        title, description = current.get("title"), current.get("description")
        if not isinstance(title, str) or not (description is None or isinstance(description, str)):
            raise Unavailable("issue")
        return SourceContent(title=title, body=description or "")

    async def ticket_labels(self, issue: TrackerIssueRef) -> TicketLabels:
        current = await self._issue(self._issue_id(issue))
        return TicketLabels(labels=frozenset(_labels(current).values()))

    async def set_state_label(
        self, issue: TrackerIssueRef, *, add: str | None, remove: Collection[str]
    ) -> None:
        """Adds and removes single labels by id, never a whole label set that
        would drop a label a person added meanwhile. A missing state label is
        created on the issue's team. A refused write (HTTP 403) is logged and
        counts as done, as on GitHub and Jira."""

        issue_id = self._issue_id(issue)
        dropped = {name for name in remove if name != add}
        if add is None and not dropped:
            return
        await self._verify()
        current = await self._issue(issue_id)
        labels = _labels(current)
        try:
            for label_id, name in labels.items():
                if name in dropped:
                    await self._transport.mutate(
                        REMOVE_LABEL,
                        {"id": issue_id, "labelId": label_id},
                        field="issueRemoveLabel",
                        what="label_remove",
                    )
            if add is not None and add not in labels.values():
                label_id = await self._resolve_label(add, current)
                await self._transport.mutate(
                    ADD_LABEL,
                    {"id": issue_id, "labelId": label_id},
                    field="issueAddLabel",
                    what="label_add",
                )
        except Forbidden:
            logger.warning(
                "factory state label refused", extra={"linear_issue_id": issue_id, "status": 403}
            )

    async def _resolve_label(self, name: str, issue: Mapping[str, Any]) -> str:
        """The id of the label ``name`` the issue can carry: its team's label,
        else the workspace's, else one created on its team."""

        team = issue.get("team")
        team_id = team.get("id") if isinstance(team, dict) else None
        if not isinstance(team_id, str) or not team_id:
            raise Unavailable("issue")
        nodes = await self._transport.paginate(
            LABELS, {"filter": {"name": {"eq": name}}}, ("issueLabels",), what="labels"
        )
        team_labels: list[str] = []
        workspace_labels: list[str] = []
        for node in nodes:
            label_id, label_name, owner = node.get("id"), node.get("name"), node.get("team")
            if not isinstance(label_id, str) or label_name != name or node.get("isGroup") is True:
                continue
            if owner is None:
                workspace_labels.append(label_id)
            elif isinstance(owner, dict) and owner.get("id") == team_id:
                team_labels.append(label_id)
        for candidates in (team_labels, workspace_labels):
            if len(candidates) == 1:
                return candidates[0]
            if len(candidates) > 1:
                raise Unavailable("labels")
        payload = await self._transport.mutate(
            CREATE_LABEL,
            {"input": {"name": name, "teamId": team_id}},
            field="issueLabelCreate",
            what="label_create",
        )
        created = payload.get("issueLabel")
        label_id = created.get("id") if isinstance(created, dict) else None
        if not isinstance(label_id, str) or not label_id:
            raise Unavailable("label_create")
        return label_id

    def issue_url(self, issue: TrackerIssueRef) -> str:
        if issue.scope_id != self._scope_id:
            raise NotFound("issue")
        return issue_link(self.host, self._url_key, issue)

    async def closing_reference(self, issue: TrackerIssueRef, repository: RepositoryRef) -> str:
        """``Linear: <ENG-123> <url>`` with the identifier read by id now, so a
        moved issue is referenced by its current identifier."""

        current = await self._issue(self._issue_id(issue))
        return self._reference(self._ref(current).display_key or "")

    async def publication_references(
        self, issue: TrackerIssueRef, repository: RepositoryRef
    ) -> tuple[str, ...]:
        """The closing reference for the current identifier and for every
        identifier the issue held before a move (``Issue.previousIdentifiers``).
        An identifier names one issue in the workspace whatever the repository,
        so each is scope-qualified. An unreadable answer raises `Unavailable`."""

        current = await self._issue(self._issue_id(issue))
        key = self._ref(current).display_key or ""
        previous = current.get("previousIdentifiers")
        if not isinstance(previous, list) or not all(
            isinstance(item, str) and item and not any(c.isspace() for c in item)
            for item in previous
        ):
            raise Unavailable("issue")
        return tuple(self._reference(name) for name in dict.fromkeys([key, *reversed(previous)]))

    def _reference(self, key: str) -> str:
        return f"Linear: {key} https://{self.host}/{self._url_key}/issue/{key}"

    async def link_pull_request(self, issue: TrackerIssueRef, pull_request: PullRequest) -> None:
        """One attachment keyed by the pull request URL: Linear treats the URL
        as idempotent on the same issue, so a second call updates the same
        attachment (https://linear.app/developers/attachments)."""

        issue_id = self._issue_id(issue)
        await self._verify()
        number = pull_request.ref.number
        title = f"PR #{number}: {pull_request.title}" if pull_request.title else f"PR #{number}"
        payload = await self._transport.mutate(
            ATTACH,
            {"input": {"issueId": issue_id, "url": pull_request.url, "title": title}},
            field="attachmentCreate",
            what="attachment_create",
        )
        attachment = payload.get("attachment")
        if not isinstance(attachment, dict) or attachment.get("url") != pull_request.url:
            raise Unavailable("attachment_create")

    async def dependencies(self, issue: TrackerIssueRef) -> tuple[TrackerIssueRef, ...]:
        raise Unsupported(Operation.DEPENDENCIES)
