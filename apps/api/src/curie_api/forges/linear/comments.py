"""Linear status comments behind the MarkedComments port.

A Linear comment body is markdown
(https://linear.app/developers/graphql, ``CommentCreateInput.body``), and
Linear documents no way to keep hidden text or metadata on a comment, so the
core's marker rides visibly. HTML comments outside a code fence are dropped
from the body first, as the Jira adapter drops them, so no core-internal
comment line shows on Linear. The body's last paragraph is one code span
holding the marker and the first 16 hex digits of the core body's sha256,
`` `<marker> <digest>` ``. A code span keeps its text verbatim in markdown, and
the digest lets an unchanged body write nothing.

Ownership is the marker plus the comment's author: only a comment whose
``user.id`` is the bot's own Linear user id counts, and the bot is the
tracker's ``mention``, verified against the key's ``viewer`` before any
comment is selected (`curie_api.forges.linear.identity`). A person who pastes
the marker line into their own comment is neither found nor edited.

Linear documents no comment length limit. The body is cut at the last line
boundary under 30,000 characters with a note, the bound the core's question
comments are already composed under.

Schema: https://github.com/linear/linear/blob/master/packages/sdk/src/schema.graphql
(``Issue.comments``, ``Comment.id/body/createdAt/user``,
``Mutation.commentCreate(input: CommentCreateInput!)`` and
``Mutation.commentUpdate(id: String!, input: CommentUpdateInput!)``, each
answering a ``CommentPayload { success comment }``, and
``Mutation.commentDelete(id: String!)`` answering a ``DeletePayload``).

Linear stores a comment body as its own document and answers the markdown it
rendered back, so a write counts only when the body it answers still ends in
this marker and digest. Otherwise the next lookup could not find the comment
and the next status would post a second one. An unconfirmed edit puts the
previous body back, an unconfirmed new comment is deleted, and a comment whose
restore is unconfirmed too is deleted; the write then raises `Unavailable`, so
the next status finds the comment or creates exactly one. A cleanup that fails
is logged and the write still raises `Unavailable`.
"""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from curie_api.forges.capabilities import MARKED_COMMENT_OPERATIONS, Operation, Support
from curie_api.forges.errors import ForgeError, NotFound, Unavailable
from curie_api.forges.jira_cloud.adf import without_html_comments
from curie_api.forges.linear.identity import IdentityCache, verify_identity
from curie_api.forges.linear.transport import LinearTransport
from curie_api.forges.types import LINEAR, MarkedComment, ReplyTarget, UpsertResult

logger = logging.getLogger(__name__)

BODY_LIMIT = 30_000
TRUNCATION_NOTE = "_Status truncated to fit the comment limit._"
_DIGEST_LENGTH = 16
_MARKER_LINE = re.compile(r"`([^`\n]+) ([0-9a-f]{16})`")

COMMENTS = """
query CurieComments($id: String!, $first: Int, $after: String) {
  issue(id: $id) {
    comments(first: $first, after: $after) {
      nodes { id body createdAt user { id } }
      pageInfo { hasNextPage endCursor }
    }
  }
}
"""
COMMENT_CREATE = """
mutation CurieCommentCreate($input: CommentCreateInput!) {
  commentCreate(input: $input) { success comment { id createdAt body } }
}
"""
COMMENT_UPDATE = """
mutation CurieCommentUpdate($id: String!, $input: CommentUpdateInput!) {
  commentUpdate(id: $id, input: $input) { success comment { id createdAt body } }
}
"""
COMMENT_DELETE = """
mutation CurieCommentDelete($id: String!) {
  commentDelete(id: $id) { success }
}
"""


def digest(body: str) -> str:
    return hashlib.sha256(body.encode()).hexdigest()[:_DIGEST_LENGTH]


def embed(marker: str, body: str) -> str:
    """How a status comment carries ``marker``: the body, cut to fit, then the
    marker and the body's digest in one code span as the last paragraph. A
    marker is one line with no backtick, so the span holds it verbatim."""

    if "`" in marker or "\n" in marker or marker != marker.strip():
        raise ValueError("a marker a linear comment carries is one trimmed line with no backtick")
    return f"{fit(without_html_comments(body)).rstrip()}\n\n`{marker} {digest(body)}`"


def fit(body: str) -> str:
    """``body`` cut at the last line boundary under `BODY_LIMIT`, with a note."""

    if len(body) <= BODY_LIMIT:
        return body
    head = body[:BODY_LIMIT]
    cut = head.rfind("\n")
    kept = (head[:cut] if cut > 0 else head).rstrip("\n")
    return f"{kept}\n\n{TRUNCATION_NOTE}\n"


def parse(text: str) -> tuple[str, str, str] | None:
    """The marker, digest and body above the marker line, or None when the
    comment's last line is not one."""

    stripped = text.rstrip()
    head, _newline, last = stripped.rpartition("\n")
    matched = _MARKER_LINE.fullmatch(last.strip())
    if matched is None:
        return None
    return matched.group(1), matched.group(2), head.rstrip()


def _keeps(comment: Any, marker: str, stamp: str) -> bool:
    """Whether the body Linear answered for a written comment still ends in
    ``marker`` and the digest ``stamp``."""

    text = comment.get("body") if isinstance(comment, dict) else None
    parsed = parse(text) if isinstance(text, str) else None
    return parsed is not None and parsed[:2] == (marker, stamp)


def linear_time(value: Any) -> datetime | None:
    """An ISO 8601 ``DateTime`` as Linear writes it, with its zone, or None."""

    if not isinstance(value, str):
        return None
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return None
    return moment if moment.utcoffset() is not None else None


class LinearMarkedComments:
    """Status comments on the issues of one Linear workspace, as the bot."""

    kind = LINEAR
    capabilities: Mapping[Operation, Support] = dict.fromkeys(
        MARKED_COMMENT_OPERATIONS, Support.SUPPORTED
    )

    def __init__(
        self,
        transport: LinearTransport,
        *,
        host: str,
        scope_id: str,
        mention: str,
        url_key: str,
        identity: IdentityCache,
    ) -> None:
        self._transport = transport
        self.host = host
        self._scope_id = scope_id
        self._mention = mention
        self._url_key = url_key
        self._identity = identity

    @staticmethod
    def embed(marker: str, body: str) -> str:
        return embed(marker, body)

    def _issue_id(self, target: ReplyTarget) -> str:
        issue = target.issue
        if (
            target.kind != "issue"
            or issue is None
            or issue.kind != LINEAR
            or issue.host != self.host
            or issue.scope_id != self._scope_id
        ):
            raise NotFound("issue")
        return issue.issue_id

    async def find_marked(self, target: ReplyTarget, marker: str) -> MarkedComment | None:
        found = await self._find(target, marker)
        return None if found is None else found[0]

    async def upsert_marked(self, target: ReplyTarget, marker: str, body: str) -> UpsertResult:
        issue_id = self._issue_id(target)
        text = embed(marker, body)
        found = await self._find(target, marker)
        if found is not None:
            comment, stored = found
            if stored == digest(body):
                return UpsertResult(comment=comment, written=False)
            payload = await self._transport.mutate(
                COMMENT_UPDATE,
                {"id": comment.id, "input": {"body": text}},
                field="commentUpdate",
                what="comment_update",
            )
            written = payload.get("comment")
            if not isinstance(written, dict) or written.get("id") != comment.id:
                raise Unavailable("comment_update")
            if not _keeps(written, marker, digest(body)):
                await self._restore(comment, marker, stored)
                raise Unavailable("comment_update")
            return UpsertResult(
                comment=MarkedComment(
                    id=comment.id, target=target, body=body, created_at=comment.created_at
                ),
                written=True,
            )
        payload = await self._transport.mutate(
            COMMENT_CREATE,
            {"input": {"issueId": issue_id, "body": text}},
            field="commentCreate",
            what="comment_create",
        )
        created = payload.get("comment")
        comment_id = created.get("id") if isinstance(created, dict) else None
        if not isinstance(comment_id, str) or not comment_id:
            raise Unavailable("comment_create")
        if not _keeps(created, marker, digest(body)):
            await self._discard(comment_id)
            raise Unavailable("comment_create")
        return UpsertResult(
            comment=MarkedComment(
                id=comment_id,
                target=target,
                body=body,
                created_at=linear_time(created.get("createdAt") if created else None),
            ),
            written=True,
        )

    async def _restore(self, comment: MarkedComment, marker: str, stamp: str) -> None:
        """Put back the marked body an unconfirmed edit replaced, so the next
        lookup finds the comment; delete it when that is unconfirmed too."""

        try:
            payload = await self._transport.mutate(
                COMMENT_UPDATE,
                {"id": comment.id, "input": {"body": f"{comment.body}\n\n`{marker} {stamp}`"}},
                field="commentUpdate",
                what="comment_update",
            )
            if _keeps(payload.get("comment"), marker, stamp):
                return
        except ForgeError as error:
            logger.warning(
                "linear status comment restore failed",
                extra={"linear_comment_id": comment.id, "error": type(error).__name__},
            )
        await self._discard(comment.id)

    async def _discard(self, comment_id: str) -> None:
        """Delete a status comment whose marker Linear did not keep; a failed
        delete is logged, never raised over the write's own failure."""

        try:
            await self._transport.mutate(
                COMMENT_DELETE, {"id": comment_id}, field="commentDelete", what="comment_delete"
            )
        except ForgeError as error:
            logger.warning(
                "linear status comment delete failed",
                extra={"linear_comment_id": comment_id, "error": type(error).__name__},
            )

    async def _find(self, target: ReplyTarget, marker: str) -> tuple[MarkedComment, str] | None:
        """Our own comment carrying ``marker`` and its stored digest, from a
        complete listing, once the key is verified to be the bot."""

        issue_id = self._issue_id(target)
        await verify_identity(
            self._transport,
            self._identity,
            scope_id=self._scope_id,
            mention=self._mention,
            url_key=self._url_key,
        )
        comments = await self._transport.paginate(
            COMMENTS, {"id": issue_id}, ("issue", "comments"), what="comments"
        )
        for comment in comments:
            user = comment.get("user")
            if not isinstance(user, dict) or user.get("id") != self._mention:
                continue
            comment_id, text = comment.get("id"), comment.get("body")
            if not isinstance(comment_id, str) or not comment_id or not isinstance(text, str):
                raise Unavailable("comments")
            parsed = parse(text)
            if parsed is None or parsed[0] != marker:
                continue
            return (
                MarkedComment(
                    id=comment_id,
                    target=target,
                    body=parsed[2],
                    created_at=linear_time(comment.get("createdAt")),
                ),
                parsed[1],
            )
        return None
