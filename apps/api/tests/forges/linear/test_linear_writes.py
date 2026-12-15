"""The Linear tracker's writes and ticket reads (#6111 AC 1 and 3).

Status comments carry the core's marker as their last paragraph and are found
only when the bot wrote them; the state label is added and removed by label id,
created on the issue's team when the workspace has none; a pull request is
linked once as an attachment; the closing and publication references name
every identifier the issue held; the ticket read returns its title,
description and comments.
"""

from __future__ import annotations

import uuid

import pytest
from curie_api.factory_comment_text import marker_for
from curie_api.forges import types
from curie_api.forges.errors import Unauthorized, Unavailable
from curie_api.forges.linear.comments import BODY_LIMIT, TRUNCATION_NOTE, LinearMarkedComments
from curie_api.forges.types import (
    PullRequest,
    PullRequestRef,
    PullRequestState,
    ReplyTarget,
    RepositoryRef,
)
from forge_fakes.linear import (
    LABEL,
    OTHER_TEAM_KEY,
    TEAM_ID,
    URL_KEY,
    WEB_HOST,
    LinearFake,
    linear_id,
    linear_tracker,
)

STARTER = "00000000-0000-4000-8000-000000000101"
MARKER = marker_for(uuid.UUID("00000000-0000-4000-8000-000000000001"))
REPOSITORY = RepositoryRef(types.GITHUB, "github.com", "4401", "acme-corp/acme-bot")
PULL = PullRequest(
    ref=PullRequestRef(REPOSITORY, "12"),
    head_sha="a" * 40,
    head_ref="factory/eng-1",
    base_ref="main",
    state=PullRequestState.OPEN,
    url="https://github.com/acme-corp/acme-bot/pull/12",
    title="Fix it",
)


def _tracker(fake: LinearFake) -> object:
    return linear_tracker(fake, accounts=(STARTER,))


@pytest.mark.anyio
async def test_a_linear_status_comment_is_posted_once_and_edited_in_place(
    fake: LinearFake,
) -> None:
    issue = fake.seed_issue("Ticket")
    target = ReplyTarget.on_issue(fake.ref(issue))
    comments = _tracker(fake).marked_comments

    assert await comments.find_marked(target, MARKER) is None
    created = await comments.upsert_marked(target, MARKER, "Queued.")
    assert created.written is True and created.comment.created_at is not None
    same = await comments.upsert_marked(target, MARKER, "Queued.")
    assert same.written is False and same.comment.id == created.comment.id
    edited = await comments.upsert_marked(target, MARKER, "Running.")
    assert edited.written is True and edited.comment.id == created.comment.id

    (own,) = fake.own_comments(issue)
    assert own.body.startswith("Running.") and MARKER in own.body.splitlines()[-1]
    found = await comments.find_marked(target, MARKER)
    assert found is not None and found.body == "Running." and found.id == own.id
    assert fake.writes == 2


@pytest.mark.anyio
async def test_a_linear_status_comment_drops_core_html_comments(fake: LinearFake) -> None:
    issue = fake.seed_issue("Ticket")
    target = ReplyTarget.on_issue(fake.ref(issue))
    body = "Done.\n\n<!-- curie-status:final -->\n\n```\n<!-- kept in code -->\n```"
    await _tracker(fake).marked_comments.upsert_marked(target, MARKER, body)
    (own,) = fake.own_comments(issue)
    assert "curie-status:final" not in own.body and "<!-- kept in code -->" in own.body
    again = await _tracker(fake).marked_comments.upsert_marked(target, MARKER, body)
    assert again.written is False


def _drop_marker_line(body: str) -> str:
    """Linear keeping a body without its last paragraph, the marker line."""

    return body.rstrip().rpartition("\n")[0]


@pytest.mark.anyio
async def test_a_new_linear_comment_that_loses_its_marker_is_deleted_and_refused(
    fake: LinearFake,
) -> None:
    issue = fake.seed_issue("Ticket")
    target = ReplyTarget.on_issue(fake.ref(issue))
    comments = _tracker(fake).marked_comments
    fake.rewrite_comment = _drop_marker_line

    for _attempt in range(2):
        with pytest.raises(Unavailable):
            await comments.upsert_marked(target, MARKER, "Queued.")
        assert fake.own_comments(issue) == []

    fake.rewrite_comment = None
    created = await comments.upsert_marked(target, MARKER, "Queued.")
    assert created.written is True
    (own,) = fake.own_comments(issue)
    assert own.id == created.comment.id


def _drop_marker_line_once(fake: LinearFake) -> None:
    """Linear dropping the marker line from the next stored body only."""

    def rewrite(body: str) -> str:
        fake.rewrite_comment = None
        return _drop_marker_line(body)

    fake.rewrite_comment = rewrite


@pytest.mark.anyio
async def test_an_edit_that_loses_the_linear_marker_restores_the_previous_body(
    fake: LinearFake,
) -> None:
    issue = fake.seed_issue("Ticket")
    target = ReplyTarget.on_issue(fake.ref(issue))
    comments = _tracker(fake).marked_comments
    created = await comments.upsert_marked(target, MARKER, "Queued.")
    _drop_marker_line_once(fake)

    with pytest.raises(Unavailable):
        await comments.upsert_marked(target, MARKER, "Running.")

    found = await comments.find_marked(target, MARKER)
    assert found is not None and found.id == created.comment.id and found.body == "Queued."
    edited = await comments.upsert_marked(target, MARKER, "Running.")
    assert edited.written is True and edited.comment.id == created.comment.id
    (own,) = fake.own_comments(issue)
    assert own.id == created.comment.id and own.body.startswith("Running.")


@pytest.mark.anyio
async def test_a_linear_comment_whose_restore_also_loses_the_marker_is_deleted(
    fake: LinearFake,
) -> None:
    issue = fake.seed_issue("Ticket")
    target = ReplyTarget.on_issue(fake.ref(issue))
    comments = _tracker(fake).marked_comments
    await comments.upsert_marked(target, MARKER, "Queued.")
    fake.rewrite_comment = _drop_marker_line

    with pytest.raises(Unavailable):
        await comments.upsert_marked(target, MARKER, "Running.")
    assert fake.own_comments(issue) == []

    fake.rewrite_comment = None
    await comments.upsert_marked(target, MARKER, "Running.")
    (own,) = fake.own_comments(issue)
    assert own.body.startswith("Running.")


@pytest.mark.anyio
async def test_a_failed_cleanup_delete_keeps_the_linear_write_failure(fake: LinearFake) -> None:
    issue = fake.seed_issue("Ticket")
    target = ReplyTarget.on_issue(fake.ref(issue))
    fake.rewrite_comment = _drop_marker_line
    fake.fail_next_page(mode="unauthorized", operations=frozenset({"CurieCommentDelete"}))

    with pytest.raises(Unavailable, match="comment_create"):
        await _tracker(fake).marked_comments.upsert_marked(target, MARKER, "Queued.")
    assert [r.operation for r in fake.requests][-1] == "CurieCommentDelete"


@pytest.mark.anyio
async def test_a_person_who_pastes_the_linear_marker_is_never_edited(fake: LinearFake) -> None:
    issue = fake.seed_issue("Ticket")
    person = fake.add_user(STARTER, "Ada Starter")
    target = ReplyTarget.on_issue(fake.ref(issue))
    fake.add_comment(issue, person, LinearMarkedComments.embed(MARKER, "pasted"))
    comments = _tracker(fake).marked_comments

    assert await comments.find_marked(target, MARKER) is None
    await comments.upsert_marked(target, MARKER, "Ours.")
    bodies = [(c.user.id if c.user else None, c.body) for c in fake.issue(issue).comments]
    assert bodies[0] == (STARTER, LinearMarkedComments.embed(MARKER, "pasted"))
    assert len(bodies) == 2 and bodies[1][0] == fake.bot.id


@pytest.mark.anyio
async def test_a_long_linear_status_is_cut_with_a_note(fake: LinearFake) -> None:
    issue = fake.seed_issue("Ticket")
    target = ReplyTarget.on_issue(fake.ref(issue))
    body = "\n".join(f"line {n} " + "x" * 90 for n in range(BODY_LIMIT // 50))
    await _tracker(fake).marked_comments.upsert_marked(target, MARKER, body)
    (own,) = fake.own_comments(issue)
    assert len(own.body) < BODY_LIMIT + 200
    assert TRUNCATION_NOTE in own.body and own.body.splitlines()[-1].startswith(f"`{MARKER} ")
    short = await _tracker(fake).marked_comments.upsert_marked(target, MARKER, body)
    assert short.written is False


@pytest.mark.anyio
async def test_linear_status_comments_refuse_a_key_that_is_not_the_bot(fake: LinearFake) -> None:
    issue = fake.seed_issue("Ticket")
    tracker = linear_tracker(fake, accounts=(STARTER,), mention=linear_id("user", 50))
    with pytest.raises(Unauthorized):
        await tracker.marked_comments.upsert_marked(
            ReplyTarget.on_issue(fake.ref(issue)), MARKER, "x"
        )
    assert fake.writes == 0


@pytest.mark.anyio
async def test_a_linear_comment_listing_gap_finds_nothing_and_writes_nothing(
    fake: LinearFake,
) -> None:
    issue = fake.seed_issue("Ticket")
    for n in range(3):
        fake.add_comment(issue, fake.creator, f"note {n}")
    fake.fail_next_page(after=1, mode="missing_cursor")
    with pytest.raises(Unavailable):
        await _tracker(fake).marked_comments.upsert_marked(
            ReplyTarget.on_issue(fake.ref(issue)), MARKER, "x"
        )
    assert fake.writes == 0


@pytest.mark.anyio
async def test_the_linear_state_label_moves_by_id_and_is_created_once(fake: LinearFake) -> None:
    issue = fake.seed_issue("Ticket", labels=(LABEL, "bug"))
    ref = fake.ref(issue)
    tracker = _tracker(fake)

    await tracker.set_state_label(ref, add="curie-factory:queued", remove=())
    assert fake.label_names(issue) == [LABEL, "bug", "curie-factory:queued"]
    (queued,) = [label for label in fake.labels.values() if label.name == "curie-factory:queued"]
    assert queued.team_id == TEAM_ID

    await tracker.set_state_label(
        ref, add="curie-factory:running", remove=("curie-factory:queued",)
    )
    assert fake.label_names(issue) == [LABEL, "bug", "curie-factory:running"]
    await tracker.set_state_label(
        ref, add="curie-factory:queued", remove=("curie-factory:running",)
    )
    assert [label.name for label in fake.labels.values()].count("curie-factory:queued") == 1
    writes = fake.writes
    await tracker.set_state_label(ref, add="curie-factory:queued", remove=())
    assert fake.writes == writes
    assert (await tracker.ticket_labels(ref)).labels == {LABEL, "bug", "curie-factory:queued"}


@pytest.mark.anyio
async def test_a_workspace_state_label_is_reused_and_an_ambiguous_one_refused(
    fake: LinearFake,
) -> None:
    issue = fake.seed_issue("Ticket")
    workspace = fake.label("curie-factory:pr-open")
    tracker = _tracker(fake)
    await tracker.set_state_label(fake.ref(issue), add="curie-factory:pr-open", remove=())
    assert workspace.id in fake.issue(issue).label_ids

    other = fake.seed_issue("Other")
    fake.label("curie-factory:needs-human")
    fake.labels[linear_id("label", 900)] = type(workspace)(
        linear_id("label", 900), "curie-factory:needs-human"
    )
    with pytest.raises(Unavailable):
        await tracker.set_state_label(fake.ref(other), add="curie-factory:needs-human", remove=())
    assert fake.label_names(other) == []


@pytest.mark.anyio
async def test_a_refused_linear_state_label_counts_as_done(fake: LinearFake) -> None:
    issue = fake.seed_issue("Ticket", labels=("curie-factory:queued",))
    fake.forbid_writes = True
    await _tracker(fake).set_state_label(
        fake.ref(issue), add=None, remove=("curie-factory:queued",)
    )
    assert fake.label_names(issue) == ["curie-factory:queued"]


@pytest.mark.anyio
async def test_a_pull_request_is_linked_to_the_linear_issue_once(fake: LinearFake) -> None:
    issue = fake.seed_issue("Ticket")
    tracker = _tracker(fake)
    await tracker.link_pull_request(fake.ref(issue), PULL)
    await tracker.link_pull_request(fake.ref(issue), PULL)
    attachments = fake.issue(issue).attachments
    assert list(attachments) == [PULL.url]
    assert attachments[PULL.url]["title"] == "PR #12: Fix it"


@pytest.mark.anyio
async def test_linear_references_name_every_identifier_the_issue_held(fake: LinearFake) -> None:
    issue = fake.seed_issue("Ticket")
    ref = fake.ref(issue)
    tracker = _tracker(fake)
    base = f"https://{WEB_HOST}/{URL_KEY}/issue"
    assert await tracker.closing_reference(ref, REPOSITORY) == f"Linear: ENG-1 {base}/ENG-1"
    fake.move_issue(issue, OTHER_TEAM_KEY)
    assert await tracker.closing_reference(ref, REPOSITORY) == f"Linear: OPS-1 {base}/OPS-1"
    assert await tracker.publication_references(ref, REPOSITORY) == (
        f"Linear: OPS-1 {base}/OPS-1",
        f"Linear: ENG-1 {base}/ENG-1",
    )


@pytest.mark.anyio
async def test_the_linear_ticket_reads_title_description_and_comments(fake: LinearFake) -> None:
    issue = fake.seed_issue("Widget parser drops the last field", "Three in, two out.")
    person = fake.add_user(STARTER, "Ada Starter")
    fake.add_comment(issue, person, "It happens on CSV only.")
    tracker = _tracker(fake)
    ticket = await tracker.read_ticket(fake.ref(issue))
    assert ticket.startswith("# Widget parser drops the last field\n\nThree in, two out.\n\n")
    assert "## Comment by Ada Starter at " in ticket and "It happens on CSV only." in ticket
    content = await tracker.read_source_content(fake.ref(issue))
    assert (content.title, content.body) == (
        "Widget parser drops the last field",
        "Three in, two out.",
    )
    bare = fake.seed_issue("No description", None)
    assert (await tracker.read_source_content(fake.ref(bare))).body == ""


@pytest.mark.anyio
async def test_the_linear_ticket_keeps_the_newest_hundred_comments(fake: LinearFake) -> None:
    issue = fake.seed_issue("Ticket", "Body.")
    fake.page_cap = None
    for n in range(103):
        fake.add_comment(issue, fake.creator, f"comment number {n}")
    ticket = await _tracker(fake).read_ticket(fake.ref(issue))
    assert "_Earlier comments were not read._" in ticket
    assert "comment number 2\n" not in ticket and "comment number 3\n" in ticket
    assert ticket.index("comment number 3\n") < ticket.index("comment number 4\n")
    assert ticket.rstrip().endswith("comment number 102")
