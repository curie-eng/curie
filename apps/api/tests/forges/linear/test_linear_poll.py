"""The Linear tracker's poll, selection authority and identity (#6111 AC 1, 2).

A selection is an ``Issue.history`` entry adding the trigger label, by the
person who made it. Apps, bot actors, the factory's own user and entries with
no actor never select; an entry that both adds and removes the label is no
evidence. The WorkItem key is the issue's UUID, so a team move that changes
``ENG-1`` to ``OPS-1`` keeps it, and the link names the current identifier.
"""

from __future__ import annotations

from dataclasses import replace

import pytest
from curie_api.forges.errors import NotFound, Unauthorized, Unavailable, Unsupported
from curie_api.forges.types import Actor, Disposition, MarkedNotice, NoticePage
from forge_fakes.linear import (
    BOT_ID,
    LABEL,
    ORG_ID,
    OTHER_TEAM_ID,
    OTHER_TEAM_KEY,
    TEAM_ID,
    TOKEN,
    URL_KEY,
    WEB_HOST,
    LinearFake,
    linear_id,
    linear_registry,
    linear_tracker,
)

STARTER = "00000000-0000-4000-8000-000000000101"
OUTSIDER = "00000000-0000-4000-8000-000000000102"


def _mentioned(page: NoticePage) -> list[str]:
    return [n.event_id for n in page.notices if n.disposition is Disposition.MENTION]


def _tracker(fake: LinearFake, **document: object) -> object:
    return linear_tracker(fake, accounts=(STARTER,), **document)


@pytest.mark.anyio
async def test_a_linear_label_add_by_an_allowlisted_person_admits_once(fake: LinearFake) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    issue = fake.seed_issue("Widget parser drops the last field", "Three fields in, two out.")
    event = fake.add_label(issue, LABEL, starter)
    tracker = _tracker(fake)

    first = await tracker.poll_marked(None, running=(), answering=())
    (notice,) = first.notices
    assert (notice.issue, notice.actor.id, notice.event_id, notice.disposition) == (
        fake.ref(issue),
        STARTER,
        event,
        Disposition.ADMIT,
    )
    assert notice.issue.display_key == "ENG-1"
    assert await tracker.marking_actor(notice.issue, LABEL) == starter.actor
    assert await tracker.may_start(notice.issue, starter.actor) is True
    assert await tracker.verify_current(notice) is True

    again = await tracker.poll_marked(None, running=(), answering=())
    assert again.notices == first.notices and again.cursor == first.cursor
    after = await tracker.poll_marked(first.cursor, running=(), answering=())
    assert after.notices == ()


@pytest.mark.anyio
async def test_a_linear_label_add_by_an_outsider_starts_nothing(fake: LinearFake) -> None:
    outsider = fake.add_user(OUTSIDER, "Oscar Outsider")
    issue = fake.seed_issue("Ticket")
    fake.add_label(issue, LABEL, outsider)
    tracker = _tracker(fake)

    (notice,) = (await tracker.poll_marked(None, running=(), answering=())).notices
    assert notice.actor.id == OUTSIDER
    assert await tracker.marking_actor(fake.ref(issue), LABEL) == outsider.actor
    assert await tracker.may_start(fake.ref(issue), outsider.actor) is False


@pytest.mark.anyio
async def test_a_linear_issue_created_with_the_label_is_selected_by_its_creator(
    fake: LinearFake,
) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    outsider = fake.add_user(OUTSIDER, "Oscar Outsider")
    allowed = fake.seed_issue("Allowed", creator=starter, labels=(LABEL,))
    refused = fake.seed_issue("Refused", creator=outsider, labels=(LABEL,))
    tracker = _tracker(fake)

    page = await tracker.poll_marked(None, running=(), answering=())
    actors = {n.issue.issue_id: n.actor for n in page.notices}
    assert actors == {allowed.id: starter.actor, refused.id: outsider.actor}
    assert await tracker.may_start(fake.ref(allowed), starter.actor) is True
    assert await tracker.may_start(fake.ref(refused), outsider.actor) is False
    for notice in page.notices:
        assert notice.event_id.startswith(f"creation:{notice.issue.issue_id}:")
        assert await tracker.verify_current(notice) is True


@pytest.mark.anyio
@pytest.mark.parametrize("who", ["app", "bot_actor", "factory", "nobody"])
async def test_a_linear_label_add_by_no_person_is_no_selection(fake: LinearFake, who: str) -> None:
    issue = fake.seed_issue("Ticket")
    if who == "app":
        fake.add_label(issue, LABEL, fake.add_user(linear_id("app", 1), "Zap", app=True))
    elif who == "bot_actor":
        fake.add_label(issue, LABEL, None, bot_actor={"type": "workflow"})
    elif who == "factory":
        fake.add_label(issue, LABEL, fake.bot)
    else:
        fake.add_label(issue, LABEL, None)
    tracker = _tracker(fake)

    page = await tracker.poll_marked(None, running=(), answering=())
    assert page.notices == ()
    assert await tracker.marking_actor(fake.ref(issue), LABEL) is None


@pytest.mark.anyio
async def test_linear_selection_evidence_that_conflicts_names_no_actor(fake: LinearFake) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    issue = fake.seed_issue("Ticket")
    fake.add_label(issue, LABEL, starter)
    fake.add_conflicting_entry(issue, LABEL)
    tracker = _tracker(fake)
    assert await tracker.marking_actor(fake.ref(issue), LABEL) is None

    tied = fake.seed_issue("Tied")
    stamp = fake.advance(5)
    fake.add_label(tied, LABEL, starter, at=stamp)
    fake.add_label(tied, LABEL, fake.add_user(OUTSIDER, "Oscar"), at=stamp)
    assert await tracker.marking_actor(fake.ref(tied), LABEL) is None

    clean = fake.seed_issue("Clean")
    fake.add_label(clean, LABEL, starter)
    assert await tracker.marking_actor(fake.ref(clean), LABEL) == starter.actor


@pytest.mark.anyio
async def test_a_linear_label_an_outsider_swaps_in_one_edit_is_credited_to_no_one(
    fake: LinearFake,
) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    outsider = fake.add_user(OUTSIDER, "Oscar Outsider")
    issue = fake.seed_issue("Ticket")
    event = fake.add_label(issue, LABEL, starter)
    tracker = _tracker(fake)
    (notice,) = (await tracker.poll_marked(None, running=(), answering=())).notices
    assert notice.event_id == event and await tracker.verify_current(notice) is True

    fake.replace_label(issue, LABEL, outsider, team_id=TEAM_ID)

    assert LABEL in fake.label_names(issue)
    assert await tracker.marking_actor(fake.ref(issue), LABEL) is None
    assert await tracker.verify_current(notice) is False

    tied = fake.seed_issue("Tied")
    stamp = fake.advance(5)
    tied_event = fake.add_label(tied, LABEL, starter, at=stamp)
    fake.add_label(tied, LABEL, outsider, at=stamp, team_id=TEAM_ID)
    forged = replace(notice, issue=fake.ref(tied), event_id=tied_event)
    assert await tracker.verify_current(forged) is False


@pytest.mark.anyio
@pytest.mark.parametrize(
    "omitted",
    ["addedLabelIds", "removedLabelIds", "actorId", "actor", "botActor", "toStateId"],
)
async def test_a_linear_history_entry_missing_a_field_selects_no_one(
    fake: LinearFake, omitted: str
) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    outsider = fake.add_user(OUTSIDER, "Oscar Outsider")
    issue = fake.seed_issue("Ticket", creator=starter)
    fake.add_label(issue, LABEL, outsider)
    tracker = _tracker(fake)
    creation = MarkedNotice(
        issue=fake.ref(issue),
        marker=LABEL,
        actor=starter.actor,
        event_id=f"creation:{issue.id}:{issue.created_ms}",
        disposition=Disposition.ADMIT,
        cursor="",
        occurred_at=None,
    )
    fake.omit_history_field(omitted)

    with pytest.raises(Unavailable):
        await tracker.poll_marked(None, running=(), answering=())
    with pytest.raises(Unavailable):
        await tracker.marking_actor(fake.ref(issue), LABEL)
    with pytest.raises(Unavailable):
        await tracker.verify_current(creation)


@pytest.mark.anyio
async def test_a_complete_linear_history_still_credits_the_adder_and_the_creator(
    fake: LinearFake,
) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    outsider = fake.add_user(OUTSIDER, "Oscar Outsider")
    labelled = fake.seed_issue("Labelled later", creator=starter)
    fake.add_label(labelled, LABEL, outsider)
    created = fake.seed_issue("Created labelled", creator=starter, labels=(LABEL,))
    tracker = _tracker(fake)

    page = await tracker.poll_marked(None, running=(), answering=())
    actors = {n.issue.issue_id: n.actor for n in page.notices}
    assert actors == {labelled.id: outsider.actor, created.id: starter.actor}
    for notice in page.notices:
        assert await tracker.verify_current(notice) is True


@pytest.mark.anyio
async def test_the_factory_itself_may_never_start_linear_work(fake: LinearFake) -> None:
    issue = fake.seed_issue("Ticket")
    tracker = linear_tracker(fake, accounts=(STARTER, BOT_ID))
    assert await tracker.may_start(fake.ref(issue), fake.bot.actor) is False
    assert await tracker.may_start(fake.ref(issue), Actor(STARTER, "Ada")) is True


@pytest.mark.anyio
async def test_a_linear_relabel_is_a_new_selection(fake: LinearFake) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    issue = fake.seed_issue("Ticket")
    first_add = fake.add_label(issue, LABEL, starter)
    tracker = _tracker(fake)
    first = await tracker.poll_marked(None, running=(), answering=())
    fake.remove_label(issue, LABEL, starter)
    fake.advance(30)
    second_add = fake.add_label(issue, LABEL, starter)

    page = await tracker.poll_marked(first.cursor, running=(), answering=())
    assert [n.event_id for n in page.notices] == [second_add]
    assert first_add != second_add
    stale = replace(first.notices[0], event_id=first_add)
    assert await tracker.verify_current(stale) is False


@pytest.mark.anyio
async def test_a_moved_linear_issue_keeps_its_work_item_identity(fake: LinearFake) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    issue = fake.seed_issue("Ticket")
    fake.add_label(issue, LABEL, starter)
    tracker = _tracker(fake)
    before = (await tracker.poll_marked(None, running=(), answering=())).notices[0].issue

    assert fake.move_issue(issue, OTHER_TEAM_KEY) == "OPS-1"
    after = (await tracker.poll_marked(None, running=(), answering=())).notices[0].issue
    assert after == before and hash(after) == hash(before)
    assert (before.display_key, after.display_key) == ("ENG-1", "OPS-1")
    assert after.issue_id == issue.id and after.scope_id == ORG_ID
    assert tracker.issue_url(after) == f"https://{WEB_HOST}/{URL_KEY}/issue/OPS-1"
    registry = linear_registry(accounts=(STARTER,))
    connection = registry.binding_tracker("acme-linear-workspace")
    assert connection.issue_url(after) == tracker.issue_url(after)
    with pytest.raises(NotFound):
        tracker.issue_url(replace(after, display_key=None))
    with pytest.raises(NotFound):
        tracker.issue_url(replace(after, scope_id=linear_id("org", 2)))


@pytest.mark.anyio
async def test_a_linear_issue_listed_twice_is_one_notice(fake: LinearFake) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    issues = [fake.seed_issue(f"Ticket {n}") for n in range(3)]
    for issue in issues:
        fake.add_label(issue, LABEL, starter)
    fake.repeat_next_issue_listing(issues[0])
    page = await _tracker(fake).poll_marked(None, running=(), answering=())
    assert sorted(n.issue.issue_id for n in page.notices) == sorted(i.id for i in issues)


@pytest.mark.anyio
@pytest.mark.parametrize("ending", ["removed", "completed", "archived"])
async def test_a_running_linear_issue_that_ends_is_cancelled(fake: LinearFake, ending: str) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    issue = fake.seed_issue("Ticket")
    fake.add_label(issue, LABEL, starter)
    tracker = _tracker(fake)
    first = await tracker.poll_marked(None, running=(), answering=())
    running = (fake.ref(issue),)
    quiet = await tracker.poll_marked(first.cursor, running=running, answering=())
    assert quiet.notices == ()

    if ending == "removed":
        event = fake.remove_label(issue, LABEL, starter)
    elif ending == "completed":
        event = fake.complete(issue, starter)
    else:
        fake.archive(issue)
        event = "deleted"
    page = await tracker.poll_marked(first.cursor, running=running, answering=())
    (cancel,) = page.notices
    assert (cancel.disposition, cancel.event_id) == (Disposition.CANCEL, event)
    assert await tracker.verify_current(cancel) is True


@pytest.mark.anyio
async def test_a_linear_label_removed_then_renamed_before_the_poll_still_cancels(
    fake: LinearFake,
) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    issue = fake.seed_issue("Ticket")
    fake.add_label(issue, LABEL, starter)
    tracker = _tracker(fake)
    first = await tracker.poll_marked(None, running=(), answering=())
    running = (fake.ref(issue),)

    event = fake.remove_label(issue, LABEL, starter)
    fake.label(LABEL).name = "old-factory"

    page = await tracker.poll_marked(first.cursor, running=running, answering=())
    (cancel,) = page.notices
    assert (cancel.disposition, cancel.event_id, cancel.actor) == (
        Disposition.CANCEL,
        event,
        starter.actor,
    )
    assert await tracker.verify_current(cancel) is True
    # The next page still knows the label, so a removal that waits is not lost.
    later = await tracker.poll_marked(page.cursor, running=running, answering=())
    assert [n.event_id for n in later.notices] == [event]


@pytest.mark.anyio
async def test_a_renamed_linear_label_cancels_nothing_until_the_issue_ends(
    fake: LinearFake,
) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    finished = fake.seed_issue("Finished")
    unlabelled = fake.seed_issue("Unlabelled")
    for issue in (finished, unlabelled):
        fake.add_label(issue, "triage", starter)
        fake.add_label(issue, LABEL, starter)
        fake.remove_label(issue, LABEL, starter)
        fake.add_label(issue, LABEL, starter)
    tracker = _tracker(fake)
    first = await tracker.poll_marked(None, running=(), answering=())
    running = (fake.ref(finished), fake.ref(unlabelled))

    fake.label(LABEL).name = "new-factory"
    for issue in (finished, unlabelled):
        fake.remove_label(issue, "triage", starter)
    quiet = await tracker.poll_marked(first.cursor, running=running, answering=())
    assert quiet.notices == ()

    completed = fake.complete(finished, starter)
    removed = fake.remove_label(unlabelled, "new-factory", starter)
    page = await tracker.poll_marked(quiet.cursor, running=running, answering=())
    assert {(n.disposition, n.event_id) for n in page.notices} == {
        (Disposition.CANCEL, completed),
        (Disposition.CANCEL, removed),
    }


@pytest.mark.anyio
async def test_a_running_linear_issue_a_replacement_key_cannot_see_is_not_cancelled(
    fake: LinearFake,
) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    issue = fake.seed_issue("Ticket")
    fake.add_label(issue, LABEL, starter)
    first = await _tracker(fake).poll_marked(None, running=(), answering=())
    running = (fake.ref(issue),)
    replacement = "fixture-linear-replacement-key-7e1a"
    fake.accept_key(replacement)
    fake.restrict_key(replacement, frozenset({OTHER_TEAM_ID}))
    narrower = linear_tracker(fake, accounts=(STARTER,), token=replacement)

    with pytest.raises(Unavailable):
        await narrower.poll_marked(first.cursor, running=running, answering=())

    fake.restrict_key(replacement, frozenset({TEAM_ID, OTHER_TEAM_ID}))
    assert (await narrower.poll_marked(first.cursor, running=running, answering=())).notices == ()
    fake.archive(issue)
    (cancel,) = (await narrower.poll_marked(first.cursor, running=running, answering=())).notices
    assert (cancel.disposition, cancel.event_id) == (Disposition.CANCEL, "deleted")
    assert TOKEN in fake.keys


@pytest.mark.anyio
async def test_a_linear_mention_and_an_answer_are_one_notice_each(fake: LinearFake) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    issue = fake.seed_issue("Ticket")
    fake.add_label(issue, LABEL, starter)
    tracker = _tracker(fake)
    first = await tracker.poll_marked(None, running=(), answering=())
    ref = fake.ref(issue)
    mention = fake.add_comment(issue, starter, f"{fake.mention(fake.bot)} please look")
    plain = fake.add_comment(issue, starter, "Use the blue one.")
    fake.add_comment(issue, fake.bot, "status from the factory")
    fake.add_comment(issue, None, "synced", bot_actor={"type": "slack"})
    prefix = fake.add_comment(issue, starter, f"{fake.mention(fake.bot)}-two is someone else")

    mentioned = await tracker.poll_marked(first.cursor, running=(ref,), answering=())
    assert [(n.disposition, n.event_id) for n in mentioned.notices] == [
        (Disposition.MENTION, mention)
    ]
    assert await tracker.verify_current(mentioned.notices[0]) is True
    answered = await tracker.poll_marked(first.cursor, running=(ref,), answering=(ref,))
    assert [(n.disposition, n.event_id) for n in answered.notices] == [
        (Disposition.ANSWER, mention),
        (Disposition.ANSWER, plain),
        (Disposition.ANSWER, prefix),
    ]
    for notice in answered.notices:
        assert notice.occurred_at is not None and notice.occurred_at.utcoffset() is not None
        assert await tracker.verify_current(notice) is True
    gone = replace(answered.notices[1], event_id=linear_id("comment", 999))
    assert await tracker.verify_current(gone) is False


@pytest.mark.anyio
@pytest.mark.parametrize("earlier_work", [False, True])
@pytest.mark.parametrize("running", [False, True])
async def test_a_linear_mention_from_before_the_label_asks_for_nothing(
    fake: LinearFake, earlier_work: bool, running: bool
) -> None:
    """``running`` is the page read again after another issue held it: the issue
    was admitted by then."""

    starter = fake.add_user(STARTER, "Ada Starter")
    if earlier_work:
        fake.add_label(fake.seed_issue("Earlier"), LABEL, starter)
    tracker = _tracker(fake)
    first = await tracker.poll_marked(None, running=(), answering=())

    issue = fake.seed_issue("Ticket")
    fake.add_comment(issue, starter, f"{fake.mention(fake.bot)} an old idea")
    fake.advance(5)
    added = fake.add_label(issue, LABEL, starter)
    fake.advance(5)
    mention = fake.add_comment(issue, starter, f"{fake.mention(fake.bot)} use the blue one")

    work = (fake.ref(issue),) if running else ()
    page = await tracker.poll_marked(first.cursor, running=work, answering=())
    assert [(n.disposition, n.event_id) for n in page.notices] == [
        (Disposition.ADMIT, added),
        (Disposition.MENTION, mention),
    ]
    assert (await tracker.poll_marked(page.cursor, running=work, answering=())).notices == ()


@pytest.mark.anyio
async def test_a_linear_mention_before_a_relabel_is_kept(fake: LinearFake) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    labelled = fake.seed_issue("Labelled later")
    fake.add_label(labelled, LABEL, starter)
    created = fake.seed_issue("Created with it", creator=starter, labels=(LABEL,))
    tracker = _tracker(fake)
    first = await tracker.poll_marked(None, running=(), answering=())

    kept = set()
    for issue in (labelled, created):
        fake.advance(5)
        kept.add(fake.add_comment(issue, starter, f"{fake.mention(fake.bot)} while labelled"))
        fake.advance(5)
        fake.remove_label(issue, LABEL, starter)
        fake.advance(5)
        fake.add_comment(issue, starter, f"{fake.mention(fake.bot)} while unlabelled")
        fake.advance(5)
        fake.add_label(issue, LABEL, starter)

    running = (fake.ref(labelled), fake.ref(created))
    page = await tracker.poll_marked(first.cursor, running=running, answering=())
    mentions = {n.event_id for n in page.notices if n.disposition is Disposition.MENTION}
    assert mentions == kept


@pytest.mark.anyio
async def test_a_linear_mention_between_the_history_and_the_comments_is_not_lost(
    fake: LinearFake, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The label comes back, with a mention, after the poll read the history and
    before it read the comments. The stale history must not lose that mention, and
    the one from while the label was absent never becomes a revision."""

    starter = fake.add_user(STARTER, "Ada Starter")
    issue = fake.seed_issue("Ticket")
    fake.add_label(issue, LABEL, starter)
    tracker = _tracker(fake)
    first = await tracker.poll_marked(None, running=(), answering=())
    running = (fake.ref(issue),)
    body = f"{fake.mention(fake.bot)} please look"
    fake.advance(5)
    made: list[str] = []
    read_history, read_comments = tracker._history, tracker._comments_since

    async def history(issue_id: str) -> object:
        if not made:
            fake.remove_label(issue, LABEL, starter)
            made.append(fake.add_comment(issue, starter, body))
        return await read_history(issue_id)

    async def comments(issue_id: str, floor: int | None) -> object:
        if len(made) == 1:
            fake.add_label(issue, LABEL, starter)
            made.append(fake.add_comment(issue, starter, body))
        return await read_comments(issue_id, floor)

    fake.add_comment(issue, starter, "A plain comment, so the next poll lists the issue.")
    monkeypatch.setattr(tracker, "_history", history)
    monkeypatch.setattr(tracker, "_comments_since", comments)

    page = await tracker.poll_marked(first.cursor, running=running, answering=())
    delivered = [_mentioned(page)]
    for _ in range(3):
        page = await tracker.poll_marked(page.cursor, running=running, answering=())
        delivered.append(_mentioned(page))
    absent, present = made
    assert delivered == [[], [present], [], []]
    assert absent not in page.cursor and present in page.cursor


@pytest.mark.anyio
async def test_a_linear_cursor_that_is_not_one_is_refused(fake: LinearFake) -> None:
    with pytest.raises(ValueError):
        await _tracker(fake).poll_marked("17;not a token", running=(), answering=())


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("document", "named"),
    [
        ({"scope_id": linear_id("org", 2)}, "workspace mismatch"),
        ({"mention": linear_id("user", 77)}, "bot user mismatch"),
        ({"url_key": "acme-old"}, "workspace url key mismatch"),
    ],
)
async def test_a_linear_identity_mismatch_is_unauthorized_before_any_read(
    fake: LinearFake, document: dict[str, str], named: str
) -> None:
    fake.seed_issue("Ticket", labels=(LABEL,))
    tracker = linear_tracker(fake, accounts=(STARTER,), **document)
    with pytest.raises(Unauthorized, match=named) as raised:
        await tracker.poll_marked(None, running=(), answering=())
    assert all(value not in str(raised.value) for value in document.values())
    assert [r.operation for r in fake.requests] == ["CurieViewer"]


@pytest.mark.anyio
async def test_the_linear_identity_is_read_once_per_key(fake: LinearFake) -> None:
    registry = linear_registry(accounts=(STARTER,))
    connection = registry.binding_tracker("acme-linear-workspace")
    binding = registry.binding("acme-linear")
    from forge_fakes.linear import fake_client

    client = fake_client(fake)
    for _ in range(3):
        await connection.for_binding(client, binding).poll_marked(None, running=(), answering=())
    assert [r.operation for r in fake.requests].count("CurieViewer") == 1


@pytest.mark.anyio
async def test_linear_group_and_dependency_operations_are_unsupported(fake: LinearFake) -> None:
    issue = fake.ref(fake.seed_issue("Ticket"))
    tracker = _tracker(fake)
    with pytest.raises(Unsupported):
        await tracker.in_group(Actor(STARTER, "Ada"), "group")
    with pytest.raises(Unsupported):
        await tracker.dependencies(issue)
    assert fake.writes == 0


@pytest.mark.anyio
async def test_a_linear_notice_for_another_scope_is_not_found(fake: LinearFake) -> None:
    starter = fake.add_user(STARTER, "Ada Starter")
    issue = fake.seed_issue("Ticket")
    fake.add_label(issue, LABEL, starter)
    tracker = _tracker(fake)
    (notice,) = (await tracker.poll_marked(None, running=(), answering=())).notices
    foreign: MarkedNotice = replace(notice, issue=replace(notice.issue, scope_id=linear_id("o", 3)))
    with pytest.raises(NotFound):
        await tracker.verify_current(foreign)
