"""Public render and outbox isolation through the admission API and progress worker."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from functools import partial

import pytest
from curie_api.config import get_settings
from curie_worker.factory_slack_progress import delivery_id_for

from apps.api.tests.conftest import _disposable_db as _disposable_db
from apps.api.tests.conftest import clean_db as clean_db
from apps.api.tests.conftest import identity_fence_backend as identity_fence_backend
from apps.api.tests.conftest import identity_fence_key as identity_fence_key
from apps.api.tests.conftest import migrated as migrated
from apps.api.tests.test_factory_slack_runtime import (
    CHANNEL,
    REPO,
    REPO_ID,
    WORKER_TOKEN,
    WORKING,
    Stack,
    _rows,
    _switched_progress_pass,
)
from apps.api.tests.test_factory_slack_runtime import stack as stack
from apps.worker.tests.test_factory_slack_progress import _posted_question_round


def _public_progress(stack: Stack) -> Callable[[], Awaitable[bool]]:
    # The configuration route's provider check is tested separately.
    _rows(
        """
        UPDATE curie.agents SET factory_public_slack_channel = :channel, factory_slack_since = now()
        WHERE id = :id
    """,
        {"channel": CHANNEL, "id": uuid.UUID(stack.agent_id)},
    )
    stack.slack.public_channels.add(CHANNEL)
    return partial(
        _switched_progress_pass,
        stack.worker,
        stack.slack.base_url,
        stack.identity,
        stack.factory_token,
        enabled=True,
        api_url=stack.api_url,
        worker_token=WORKER_TOKEN,
    )


def test_tracker_public_run_isolated_from_legacy_senders(
    stack: Stack
) -> None:
    before, historical_item = stack.admit(8011)
    marker = "restricted-source-marker"
    run = _public_progress(stack)
    request, item = stack.admit(8012, objective=marker)
    epoch = stack.start(request)
    stack.report(request, "implement", marker)
    assert _rows("SELECT work_item_id FROM curie.factory_slack_public_threads") == [
        {"work_item_id": item}
    ]
    assert stack.request_view(before)["work_item_id"] == str(historical_item)
    assert stack.client.portal.call(run)
    stack.finish(request, epoch, published=False)
    assert stack.client.portal.call(run)
    assert stack.client.portal.call(run)
    roots = stack.slack.roots(stack.factory_token)
    assert len(roots) == 1
    root = roots[0]
    root_ts = root.response["ts"]
    assert root.text == (
        f"🏭 Factory run: {REPO} issue ticket #8012\nhttps://github.com/{REPO}/issues/8012{WORKING}"
    )
    assert str(item) not in root.text
    assert root.params["client_msg_id"] == delivery_id_for(item, "public/root")
    messages = stack.slack.thread_posts(stack.factory_token, root_ts)
    assert len(messages) == 2
    assert any("needs your help" in m.text for m in messages)
    assert any(
        "In progress: writing the change." in call.haystack
        for call in stack.slack.calls
        if call.method == "chat.update"
    )
    # A person can do nothing with the internal id, so no message shows it.
    assert all(str(item) not in str(call.params.get("text")) for call in stack.slack.calls)
    assert all(marker not in call.haystack for call in stack.slack.calls)
    assert _rows("SELECT work_item_id FROM curie.factory_slack_threads") == []
    lineage, _ = stack.own_pull_request(item, 8012)
    private_head = "fa" * 20
    _rows(
        """
        INSERT INTO curie.factory_maintenance_events
               (work_item_id, lineage_id, source_request_id, head_sha, reason, outcome)
        VALUES (:item, :lineage, :request, :head, 'late_ci_red', 'green')
        """,
        {"item": item, "lineage": lineage, "request": request, "head": private_head},
    )
    assert stack.client.portal.call(run)
    assert stack.client.portal.call(run)
    messages = stack.slack.thread_posts(stack.factory_token, root_ts)
    assert [m.text for m in messages].count("✅ The checks passed.") == 1
    assert all(private_head not in m.text for m in messages)
    assert _rows("SELECT kind FROM curie.factory_slack_posts") == []
    assert _rows("SELECT DISTINCT payload FROM curie.factory_slack_public_posts") == [
        {"payload": {}}
    ]
    assert _rows(
        """
        SELECT work_item_id, destination_role FROM curie.factory_slack_mapped_roots
        WHERE root_ts = :root
    """,
        {"root": root_ts},
    ) == [{"work_item_id": item, "destination_role": "public"}]


def test_public_root_issue_link_names_issue_and_url(
    stack: Stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = _public_progress(stack)
    number = 8014
    request, item = stack.admit(number)
    stack.start(request)
    # The factory code host's verified origin and the installation's own GitHub
    # origin differ; the public root link follows the configured factory code
    # host without a repository visibility read.
    monkeypatch.setattr(get_settings(), "github_api_url", "https://installation.example")
    assert get_settings().github_html_base == "https://installation.example"
    assert stack.github is not None
    stack.github.repository_reads.clear()
    assert stack.client.portal.call(run)
    roots = stack.slack.roots(stack.factory_token)
    assert len(roots) == 1
    root = roots[0]
    url = f"https://github.com/{REPO}/issues/{number}"
    assert root.text == f"🏭 Factory run: {REPO} issue ticket #{number}\n{url}{WORKING}"
    assert "installation.example" not in root.text
    assert str(item) not in root.text
    assert stack.github.repository_reads == []
    assert root.params["client_msg_id"] == delivery_id_for(item, "public/root")
    # A later ordinary pass keeps the one visible root.
    assert stack.client.portal.call(run)
    assert len(stack.slack.roots(stack.factory_token)) == 1


def test_public_root_issue_link_for_private_repository(stack: Stack) -> None:
    assert stack.github is not None
    stack.github.visibility = "private"
    run = _public_progress(stack)
    number = 8015
    marker = "restricted-source-marker"
    request, item = stack.admit(number, objective=marker)
    stack.start(request)
    stack.github.repository_reads.clear()
    assert stack.client.portal.call(run)
    roots = stack.slack.roots(stack.factory_token)
    assert len(roots) == 1
    root = roots[0]
    url = f"https://github.com/{REPO}/issues/{number}"
    assert root.text == f"🏭 Factory run: {REPO} issue ticket #{number}\n{url}{WORKING}"
    assert str(item) not in root.text
    assert marker not in root.haystack
    assert stack.github.repository_reads == []
    assert root.params["client_msg_id"] == delivery_id_for(item, "public/root")


def test_public_root_issue_link_survives_failed_github_read(stack: Stack) -> None:
    assert stack.github is not None
    run = _public_progress(stack)
    number = 8017
    request, item = stack.admit(number)
    stack.start(request)
    stack.github.repository_reads.clear()
    stack.github.fail_repository_read = True
    assert stack.client.portal.call(run)
    roots = stack.slack.roots(stack.factory_token)
    assert len(roots) == 1
    root = roots[0]
    url = f"https://github.com/{REPO}/issues/{number}"
    assert root.text == f"🏭 Factory run: {REPO} issue ticket #{number}\n{url}{WORKING}"
    assert str(item) not in root.text
    assert stack.github.repository_reads == []
    assert root.params["client_msg_id"] == delivery_id_for(item, "public/root")


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("tracker_scope_id", "999999"),
        ("tracker_host", "github.example"),
        ("tracker_kind", "gitlab"),
    ],
)
def test_public_root_issue_link_omitted_on_tracker_identity_mismatch(
    stack: Stack, column: str, value: str
) -> None:
    run = _public_progress(stack)
    number = 8016
    tracker = {
        "kind": "github",
        "host": "github.com",
        "scope_id": str(REPO_ID),
        "issue_id": str(number),
    }
    tracker_key = {
        "tracker_scope_id": "scope_id",
        "tracker_host": "host",
        "tracker_kind": "kind",
    }[column]
    tracker[tracker_key] = value
    _, item = stack.admit(number, tracker=tracker)
    assert stack.client.portal.call(run)
    root = stack.slack.roots(stack.factory_token)[0]
    assert root.text == f"🏭 Factory run{WORKING}"
    assert REPO not in root.haystack
    assert f"https://github.com/{REPO}/issues/{number}" not in root.haystack
    assert str(item) not in root.text


@pytest.mark.parametrize(
    ("repository_host", "repository_path"),
    [
        pytest.param("github.example", REPO, id="configured-host"),
        pytest.param("github.com", f"{REPO}/extra", id="invalid-path"),
    ],
)
def test_public_root_issue_link_omitted_for_invalid_repository_identity(
    stack: Stack, repository_host: str, repository_path: str
) -> None:
    run = _public_progress(stack)
    number = 8019
    tracker = {
        "kind": "github",
        "host": repository_host,
        "scope_id": str(REPO_ID),
        "issue_id": str(number),
    }
    repository = {
        "code_host_kind": "github",
        "host": repository_host,
        "project_id": str(REPO_ID),
        "path": repository_path,
    }
    _, item = stack.admit(number, tracker=tracker, repository=repository)
    assert stack.client.portal.call(run)
    root = stack.slack.roots(stack.factory_token)[0]
    assert root.text == f"🏭 Factory run{WORKING}"
    assert REPO not in root.haystack
    assert f"https://github.com/{REPO}/issues/{number}" not in root.haystack
    assert str(item) not in root.text


def test_public_root_issue_link_requires_a_public_thread(stack: Stack) -> None:
    _, item = stack.admit(8018)
    response = stack.client.get(
        f"/v1/internal/factory-slack/issue/{item}",
        headers=stack.internal,
    )
    assert response.status_code == 200, response.text
    assert response.json() == {}


@pytest.mark.parametrize("unserved", ["tracker", "http_receiver"])
def test_a_questions_card_offers_the_thread_only_where_it_takes_answers(
    stack: Stack, unserved: str
) -> None:
    run = _public_progress(stack)
    # A ticket on another tracker than the code host the account links name.
    jira = {"kind": "jira_cloud", "host": "acme.atlassian.net", "scope_id": "1", "issue_id": "2"}
    request, item = stack.admit(8020, tracker=jira if unserved == "tracker" else None)
    # The settled asking request; the runtime path needs that tracker's surface.
    _posted_question_round(item, request)
    _rows(
        "UPDATE curie.execution_requests SET status = 'completed', "
        "terminal_cause = 'questions_asked', execution_attempts = 1, started_at = now(), "
        "execution_deadline = now() + interval '1 hour', terminal_at = now() WHERE id = :id",
        {"id": request},
    )
    if unserved == "http_receiver":
        # Turns selected through the HTTP receiver carry no mention receipt.
        _rows(
            "INSERT INTO curie.tenant_identity_providers "
            "(tenant_id, issuer, http_selection, lifecycle_generation) "
            "SELECT tenant_id, 'https://idp.example', '{}'::jsonb, 1 "
            "FROM curie.agents WHERE id = :id",
            {"id": uuid.UUID(stack.agent_id)},
        )

    assert stack.client.portal.call(run)

    card = [call for call in stack.slack.calls if call.method == "chat.update"][-1].haystack
    assert "Please answer it there, and the work will continue." in card
    assert "You can also answer here" not in card


def test_public_questions_card_waits_for_answers_until_cancelled(stack: Stack) -> None:
    run = _public_progress(stack)
    request, item = stack.admit(8013)
    epoch = stack.start(request)
    _posted_question_round(item, request)
    finished = stack.client.post(
        f"/v1/internal/work-items/requests/{request}/finish",
        headers=stack.internal,
        json={
            "runtime_epoch": epoch,
            "outcome": "failed",
            "cause": "no_pull_request",
            "retry_safety": "no_effects",
        },
    )
    assert finished.status_code == 200, finished.text
    assert finished.json()["terminal_cause"] == "questions_asked"
    assert stack.client.portal.call(run)
    edits = [call for call in stack.slack.calls if call.method == "chat.update"]
    # Nobody is linked, so the question goes to the ticket and no message follows here.
    assert "Please answer it there, and the work will continue." in edits[-1].haystack
    assert "see the message below" not in edits[-1].haystack
    # Anyone who is linked can answer here, so the card says how.
    assert "You can also answer here. Please mention this app" in edits[-1].haystack
    notices = "SELECT id FROM curie.factory_slack_public_posts WHERE kind = 'needs_answer'"
    assert _rows(notices) == []

    (row,) = _rows("SELECT version FROM curie.work_items WHERE id = :id", {"id": item})
    cancelled = stack.client.post(
        f"/v1/internal/work-items/{item}/cancel",
        headers=stack.internal,
        json={"expected_version": row["version"]},
    )
    assert cancelled.status_code == 200, cancelled.text
    assert stack.client.portal.call(run)
    updates = [call for call in stack.slack.calls if call.method == "chat.update"]
    assert updates[-1].params["ts"] == edits[-1].params["ts"]
    assert "This run was canceled" in updates[-1].haystack


def _stopped_message(
    stack: Stack, number: int, cause: str, *phases: str, notes: str = "restricted-source-marker"
) -> str:
    """The one stop message of a run that ends with ``cause`` after reporting ``phases``."""

    run = _public_progress(stack)
    request, _ = stack.admit(number, objective=notes)
    epoch = stack.start(request)
    for phase in phases:
        stack.report(request, phase, notes)
    finished = stack.client.post(
        f"/v1/internal/work-items/requests/{request}/finish",
        headers=stack.internal,
        json={
            "runtime_epoch": epoch,
            "outcome": "failed",
            "cause": cause,
            "retry_safety": "uncertain",
        },
    )
    assert finished.status_code == 200, finished.text
    assert finished.json()["terminal_cause"] == cause
    assert stack.client.portal.call(run)
    assert stack.client.portal.call(run)
    (root,) = stack.slack.roots(stack.factory_token)
    stops = [
        message.text
        for message in stack.slack.thread_posts(stack.factory_token, root.response["ts"])
        if message.text.startswith("🙋 This run ")
    ]
    assert len(stops) == 1
    assert all(notes not in call.haystack for call in stack.slack.calls)
    assert _rows(
        "SELECT payload FROM curie.factory_slack_public_posts WHERE kind = 'needs_person'"
    ) == [{"payload": {}}]
    return stops[0]


def test_public_stop_after_review_names_the_step_and_links_the_ticket(stack: Stack) -> None:
    message = _stopped_message(
        stack, 8021, "no_pull_request", "implement", "review_diff", "implement", "review_diff"
    )
    assert message == (
        "🙋 This run needs your help to continue.\n"
        "It stopped during review, so there's no pull request yet.\n"
        "Please see the ticket for the details and a suggested next step:\n"
        f"https://github.com/{REPO}/issues/8021"
    )


def test_public_stop_on_a_missing_tool_names_the_step(stack: Stack) -> None:
    message = _stopped_message(stack, 8022, "no_pull_request", "plan", "implement")
    assert message.startswith(
        "🙋 This run needs your help to continue.\nIt stopped while writing the change, "
    )


def test_public_stop_on_credits_says_it_may_be_temporary_and_how_to_restart(
    stack: Stack,
) -> None:
    message = _stopped_message(stack, 8023, "model_credit_exhausted")
    assert message == (
        "🙋 This run is paused because the model account is low on credit.\n"
        "This may clear up by itself once other runs finish. If it happens again, please add "
        "credits or raise the key's limit.\n"
        "To restart, please remove the factory label from the ticket and add it back. "
        "The run will start from the beginning:\n"
        f"https://github.com/{REPO}/issues/8023\n"
        "You can also restart here, without changing the label. Please mention this app in a "
        'reply with only the word "restart".'
    )


@pytest.mark.parametrize("break_read", [False, True], ids=["private", "unverifiable"])
def test_public_stop_for_a_restricted_repository_has_no_name_or_link(
    stack: Stack, break_read: bool
) -> None:
    assert stack.github is not None
    if break_read:
        stack.github.fail_repository_read = True
    else:
        stack.github.visibility = "private"
    message = _stopped_message(stack, 8024, "no_pull_request", "implement")
    assert message == (
        "🙋 This run needs your help to continue.\n"
        "It stopped while writing the change, so there's no pull request yet.\n"
        "Please see the ticket for the details and a suggested next step."
    )
    assert REPO not in message and "http" not in message


def test_public_stop_points_to_the_ticket_for_lines_the_ticket_shows_below(stack: Stack) -> None:
    message = _stopped_message(stack, 8025, "sandbox_terminated")
    assert "Kubernetes reason on the ticket" in message
    assert " below" not in message
