"""A successful run's outcome is scannable on GitHub and Jira (#5832).

The terminal comment of a completed run — a new pull request, a revision
pushed to an existing one, or an unchanged continuation — leads with what was
delivered, where to inspect it, the recorded publication and CI state, the
next owner and the next action, each with its provenance. Acceptance-criteria
evidence stays attributed: agent-reported rows are never promoted into
platform passes, and a missing or malformed handoff leaves only recorded
facts with the unknowns named. Empty filler is suppressed; real findings,
human decisions, unverified criteria and later gates stay.

The DB-free cases render `successful_summary` directly and run anywhere; the
fake-tracker cases drive the production renderer through the real reconciler
into the GitHub fake and the Jira fake, whose stored ADF bodies are read back
with `to_markdown`.
"""

from __future__ import annotations

import uuid
from dataclasses import replace
from typing import Any

import pytest
from curie_api import factory_notices
from curie_api.config import get_settings
from curie_api.factory_comment_text import marker_for
from curie_api.factory_notices import FINAL_MARKER
from curie_api.factory_run_handoff import RunHandoff
from curie_api.forges.jira_cloud.adf import from_markdown, to_markdown
from curie_api.forges.registry import forges_registry
from curie_api.forges.types import PullRequest, PullRequestRef, PullRequestState
from forge_fakes.github import REPO, REPO_ID
from forge_fakes.github_comments import (  # noqa: F401  (fixtures)
    HEAD_A,
    HEAD_B,
    admitted,
    comments,
)
from forge_fakes.jira import JiraFake, jira_tracker
from forge_fakes.jira import fake_client as jira_client
from test_factory_progress import progress_token, report
from test_factory_status_comment import (
    _admit,
    _execute,
    _marked,
    _reconcile,
    _request,
    _rows,
)
from test_factory_terminus import (
    ISSUE_REPLY,
    _attach_publication,
    _attach_revision_publication,
    _finish_unpublished,
    _insert_revision,
    _start_running,
)


def _summary() -> Any:
    """The success renderer under test (#5832), imported lazily.

    The module keeps collecting on the base commit, so the reconciler
    regressions fail there on behavior — the comment body they read — and not
    at import; only these renderer cases name the new function directly.
    """

    from curie_api.factory_run_handoff import successful_summary

    return successful_summary


PR_URL = f"https://github.com/{REPO}/pull/77"
DELIVERED = f"a new pull request — [{REPO}#77]({PR_URL})"
PUBLICATION = "recorded as succeeded by the platform"
CHECKS = "not recorded by the platform"


def _handoff() -> RunHandoff:
    return RunHandoff.model_validate(
        {
            "next_owner": "human",
            "next_action": "Review the pull request",
            "human_decision": "Confirm the rollback behavior",
            "later_gate": "Merge only after the live deployment check",
            "findings": [
                {
                    "summary": "Rollback behavior unconfirmed",
                    "owner": "human",
                    "next_step": "Confirm the rollback",
                    "source": "agent_reported",
                }
            ],
            "verification": [
                {
                    "check": "Python tests",
                    "command": "uv run pytest apps/api/tests/test_example.py",
                    "state": "passed",
                    "source": "agent_reported",
                    "acceptance_criteria": ["AC1", "AC2"],
                }
            ],
        }
    )


# --- the renderer, without a tracker -------------------------------------------------


def test_the_lead_answers_delivery_destination_owner_and_action_with_provenance() -> None:
    summary = _summary()(
        delivered=DELIVERED,
        publication=PUBLICATION,
        checks=CHECKS,
        handoff=_handoff(),
        platform_checks=[
            (
                "API preflight",
                "uv run pytest apps/api/tests",
                "unverified",
                "platform observed preflight",
            )
        ],
    )
    assert summary.startswith("## Run outcome\n")
    assert f"- **Delivered:** {DELIVERED}" in summary
    assert f"- **Publication:** {PUBLICATION}" in summary
    assert f"- **Checks:** {CHECKS}" in summary
    assert "- **Next owner:** human (agent reported)" in summary
    assert "- **Next action:** Review the pull request (agent reported)" in summary
    assert "- **Human decision now:** Confirm the rollback behavior (agent reported)" in summary
    assert (
        "- **Merge gate:** Merge only after the live deployment check (agent reported)" in summary
    )
    # The lead precedes every supporting section.
    lead = summary.index("- **Delivered:**")
    for detail in (
        "### Open findings",
        "### Acceptance-criteria evidence",
        "### Platform-observed checks",
    ):
        assert lead < summary.index(detail)


def test_agent_reported_criteria_carry_command_state_and_source_and_never_promote() -> None:
    summary = _summary()(
        delivered=DELIVERED,
        publication=PUBLICATION,
        checks=CHECKS,
        handoff=_handoff(),
    )
    assert (
        "- **AC1 — Python tests:** passed (agent reported) · "
        "**Command:** uv run pytest apps/api/tests/test\\_example\\.py" in summary
    )
    assert "- **AC2 — Python tests:** passed (agent reported)" in summary
    # No platform rows were recorded, so no platform section is implied.
    assert "### Platform-observed checks" not in summary
    assert "platform observed" not in summary


def test_a_partial_handoff_keeps_agent_and_platform_provenance_separate() -> None:
    handoff = RunHandoff.model_validate(
        {
            "next_owner": "human",
            "next_action": "Review",
            "verification": [
                {
                    "check": "Python tests",
                    "command": "uv run pytest apps/api/tests/test_example.py",
                    "state": "unverified",
                    "source": "agent_reported",
                    "acceptance_criteria": ["AC1"],
                },
                {
                    "check": "Lint",
                    "command": "uv run ruff check apps/api",
                    "state": "not_run",
                    "source": "agent_reported",
                    "acceptance_criteria": ["AC3"],
                },
            ],
        }
    )
    summary = _summary()(
        delivered=DELIVERED,
        publication=PUBLICATION,
        checks="passed on head `a1a1a1a` (platform recorded CI settlement)",
        handoff=handoff,
        platform_checks=[
            ("CI after the run", None, "unverified", "platform observed CI"),
            ("Stored preflight evidence", None, "unverified", "platform observed preflight"),
        ],
    )
    assert "- **AC1 — Python tests:** unverified (agent reported)" in summary
    assert "- **AC3 — Lint:** not run (agent reported)" in summary
    # Platform facts carry their own source; agent rows keep theirs.
    assert "- **CI after the run:** unverified (platform observed CI)" in summary
    assert "- **Stored preflight evidence:** unverified (platform observed preflight)" in summary
    criteria_section = summary.split("### Acceptance-criteria evidence")[1].split(
        "### Platform-observed checks"
    )[0]
    platform_section = summary.split("### Platform-observed checks")[1]
    assert "(platform observed" not in criteria_section
    assert "(agent reported)" not in platform_section


def test_a_handoff_without_criterion_rows_marks_them_unverified() -> None:
    handoff = RunHandoff.model_validate(
        {
            "next_owner": "human",
            "next_action": "Review",
            "verification": [],
        }
    )
    summary = _summary()(
        delivered=DELIVERED, publication=PUBLICATION, checks=CHECKS, handoff=handoff
    )
    assert (
        "No acceptance-criterion results were reported; "
        "the recorded criteria remain unverified." in summary
    )


def test_without_a_handoff_only_recorded_facts_and_explicit_unknowns_remain() -> None:
    summary = _summary()(
        delivered=DELIVERED,
        publication=PUBLICATION,
        checks=CHECKS,
        handoff=None,
        platform_checks=[
            ("CI after the run", None, "unverified", "platform observed CI"),
        ],
    )
    assert "- **Delivered:**" in summary
    assert "- **Next owner:** unknown (nothing reported)" in summary
    assert "- **Next action:** unknown (nothing reported)" in summary
    assert "### Open findings" not in summary
    assert "### Acceptance-criteria evidence" not in summary
    assert "### Agent-reported checks" not in summary
    assert "(agent reported)" not in summary
    assert "- **CI after the run:** unverified (platform observed CI)" in summary


def test_empty_filler_is_suppressed_but_real_exceptions_stay() -> None:
    quiet = RunHandoff.model_validate(
        {"next_owner": "human", "next_action": "Review the pull request", "verification": []}
    )
    summary = _summary()(delivered=DELIVERED, publication=PUBLICATION, checks=CHECKS, handoff=quiet)
    assert "### Open findings" not in summary
    assert "None reported" not in summary
    assert "None recorded" not in summary
    assert "No other checks reported" not in summary
    assert "### Acceptance-criteria evidence" in summary
    assert "remain unverified" in summary

    noisy = _summary()(
        delivered=DELIVERED,
        publication=PUBLICATION,
        checks=CHECKS,
        handoff=_handoff(),
    )
    assert "### Open findings" in noisy
    assert (
        "- Rollback behavior unconfirmed · owner: human · "
        "next: Confirm the rollback (agent reported)" in noisy
    )


def test_the_lead_and_criteria_survive_the_jira_adf_round_trip() -> None:
    summary = _summary()(
        delivered=DELIVERED,
        publication=PUBLICATION,
        checks=CHECKS,
        handoff=_handoff(),
        platform_checks=[
            ("CI after the run", None, "unverified", "platform observed CI"),
        ],
    )
    doc = from_markdown(summary)
    # The destination is an explicit link, so Jira keeps it a link.
    assert f"{{'type': 'link', 'attrs': {{'href': '{PR_URL}'}}}}" in str(doc)
    readback = to_markdown(doc)
    assert f"a new pull request — [{REPO}#77]({PR_URL})" in readback
    assert "- **Next owner:** human (agent reported)" in readback
    assert "- **AC1 — Python tests:** passed (agent reported)" in readback
    assert "(platform observed CI)" in readback
    assert readback.index("- **Delivered:**") < readback.index("### Acceptance-criteria evidence")


# --- the production renderer, through the GitHub fake --------------------------------


def _post_handoff(client: Any, request_id: uuid.UUID, payload: dict[str, Any]) -> None:
    posted = client.post(
        f"/v1/work-item-progress/{request_id}/handoff",
        headers={"X-API-Key": progress_token(request_id)},
        json=payload,
    )
    assert posted.status_code == 201, posted.text


def test_a_new_pull_request_completion_leads_with_the_outcome(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 55841
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    assert report(client, request_id, "implement", round=1).status_code == 201
    _post_handoff(
        client,
        request_id,
        {
            "next_owner": "human",
            "next_action": "Review the pull request",
            "human_decision": "Approve the migration plan",
            "later_gate": "Merge only after the live deployment check",
            "findings": [
                {
                    "summary": "Migration rollback unconfirmed",
                    "owner": "human",
                    "next_step": "Confirm the rollback",
                    "source": "agent_reported",
                }
            ],
            "verification": [
                {
                    "check": "Python tests",
                    "command": "uv run pytest apps/api/tests/test_factory_run_handoff_delivery.py",
                    "state": "passed",
                    "source": "agent_reported",
                    "acceptance_criteria": ["AC1", "AC2"],
                }
            ],
        },
    )
    work_item_id = _request(number)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=77)
    sink.requests.clear()
    _reconcile()

    assert _request(number)["status"] == "completed"
    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert body.splitlines()[0] == f"Curie · ready for review: {PR_URL}"
    details = body.split("<details><summary>Details</summary>\n\n", 1)[1]
    assert details.startswith("## Run outcome\n")
    assert f"- **Delivered:** a new pull request — [{REPO}#77]({PR_URL})" in body
    assert "- **Publication:** recorded as succeeded by the platform" in body
    # The reconciler's CI gate settled this request on the fixture's green
    # checks, so the platform recorded its own settlement for it.
    assert f"- **Checks:** passed on head `{HEAD_A[:7]}` (platform recorded CI settlement)" in body
    assert "- **Next owner:** human (agent reported)" in body
    assert "- **Next action:** Review the pull request (agent reported)" in body
    assert "- **Human decision now:** Approve the migration plan (agent reported)" in body
    assert "- **Merge gate:** Merge only after the live deployment check (agent reported)" in body
    # Everything the reader needs precedes the supporting detail.
    lead = body.index("- **Delivered:**")
    for detail in (
        "### Open findings",
        "### Acceptance-criteria evidence",
        "### Recorded result",
        f"Completed: {PR_URL}",
        "Status: SUCCEEDED",
        FINAL_MARKER,
        marker_for(request_id),
    ):
        assert lead < body.index(detail), detail
    # The recorded result keeps its own outcome sentence and the pill.
    assert f"Completed: {PR_URL}" in body
    assert "Status: SUCCEEDED" in body


def test_a_recorded_ci_settlement_shows_in_the_lead_without_a_recovery_observation(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 55842
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    work_item_id = _request(number)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=77)
    lineage = _rows(
        "SELECT publication_lineage_id FROM curie.work_items WHERE id = :id",
        {"id": work_item_id},
    )[0]["publication_lineage_id"]
    _execute(
        "INSERT INTO curie.factory_maintenance_events "
        "(work_item_id, lineage_id, source_request_id, head_sha, reason, outcome, notify_slack) "
        "VALUES (:work_item, :lineage, :request, :sha, 'ci_settlement', 'green', false)",
        {"work_item": work_item_id, "lineage": lineage, "request": request_id, "sha": HEAD_A},
    )
    sink.requests.clear()
    _reconcile()

    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert f"- **Checks:** passed on head `{HEAD_A[:7]}` (platform recorded CI settlement)" in body
    assert "not recorded by the platform" not in body.split("### Recorded result")[0]


def test_a_settlement_recorded_under_another_work_item_never_shows_in_the_lead(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 55847
    other = 55848
    request_id = _admit(client, github, sink, number)
    _admit(client, github, sink, other)
    _start_running(client, request_id)
    work_item_id = _request(number)["work_item_id"]
    other_item = _request(other)["work_item_id"]
    # The pull request's head has moved on, so the CI gate settles this request
    # green without recording a settlement of its own (the gate records one
    # only when the pull head is the published head): the event filed below
    # stays the only settlement citing this request, so the lead it renders
    # turns on the work-item scope alone.
    sink.pull_script = [
        {
            "head": {
                "sha": HEAD_B,
                "ref": "curie/pr-77",
                "repo": {"id": REPO_ID, "full_name": REPO},
            }
        }
    ]
    _attach_publication(work_item_id, status="succeeded", pr=77)
    lineage = _rows(
        "SELECT publication_lineage_id FROM curie.work_items WHERE id = :id",
        {"id": work_item_id},
    )[0]["publication_lineage_id"]
    # A settlement recorded under another work item, citing this request as its
    # source: every other column is this item's, so only the work-item scope
    # can keep that item's CI proof out of this request's lead.
    _execute(
        "INSERT INTO curie.factory_maintenance_events "
        "(work_item_id, lineage_id, source_request_id, head_sha, reason, outcome, notify_slack) "
        "VALUES (:work_item, :lineage, :request, :sha, 'ci_settlement', 'green', false)",
        {"work_item": other_item, "lineage": lineage, "request": request_id, "sha": HEAD_A},
    )
    sink.requests.clear()
    _reconcile()

    # The moved pull head still settles this request green; with no settlement
    # of its own recorded, the event filed above is the only one citing it.
    assert _request(number)["status"] == "completed"
    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert "- **Checks:** not recorded by the platform" in body
    assert "platform recorded CI settlement" not in body


def test_an_issue_targeted_revision_names_the_existing_pr_and_never_a_new_one(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 55843
    first = _admit(client, github, sink, number)
    _start_running(client, first)
    work_item_id = _request(number)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=77)
    _reconcile()
    assert _request(number)["status"] == "completed"

    revision = _insert_revision(
        work_item_id,
        number,
        f"https://github.com/{REPO}/issues/{number}\n\nA second run asked for a follow-up.",
        ISSUE_REPLY,
    )
    _start_running(client, revision)
    assert report(client, revision, "implement", round=1).status_code == 201
    _post_handoff(
        client,
        revision,
        {
            "next_owner": "human",
            "next_action": "Review the revision",
            "verification": [
                {
                    "check": "Python tests",
                    "command": "uv run pytest apps/api/tests/test_factory_run_handoff_delivery.py",
                    "state": "passed",
                    "source": "agent_reported",
                    "acceptance_criteria": ["AC1"],
                }
            ],
        },
    )
    _attach_revision_publication(work_item_id, revision, head_sha=HEAD_B)
    sink.requests.clear()
    _reconcile()
    _reconcile()

    # Two requests exist now, so the revision is read by its own id.
    row = _rows(
        "SELECT status, terminal_cause FROM curie.execution_requests WHERE id = :id",
        {"id": revision},
    )[0]
    assert row == {"status": "completed", "terminal_cause": "completed"}
    (comment,) = _marked(sink, revision)
    body = comment["body"]
    assert (
        f"- **Delivered:** a revision pushed to the existing pull request "
        f"— [{REPO}#77]({PR_URL})" in body
    )
    assert "a new pull request" not in body
    assert "- **Publication:** recorded as succeeded by the platform" in body
    assert "- **Next owner:** human (agent reported)" in body
    assert "- **AC1 — Python tests:** passed (agent reported)" in body


def test_an_unchanged_continuation_says_why_and_never_claims_a_new_pr(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 55844
    first = _admit(client, github, sink, number)
    _start_running(client, first)
    work_item_id = _request(number)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=77)
    _reconcile()

    # The relabel objective must open with the issue link under the code host's
    # web origin — the link admission writes — or the unchanged-follow-up
    # classification cannot recognize the relabel.
    code_host = forges_registry(get_settings()).github_code_host()
    assert code_host is not None
    relabel = f"{code_host.html_base}/{REPO}/issues/{number}"
    follow_up = _insert_revision(
        work_item_id,
        number,
        f"{relabel}\n\nA relabel asked for another look.",
        ISSUE_REPLY,
    )
    _start_running(client, follow_up)
    assert report(client, follow_up, "implement", round=1).status_code == 201
    _post_handoff(
        client,
        follow_up,
        {
            "next_owner": "human",
            "next_action": "Confirm the recorded decision",
            "verification": [
                {
                    "check": "Existing decision covers the follow-up",
                    "command": "uv run pytest apps/api/tests/test_factory_run_handoff_delivery.py",
                    "state": "unverified",
                    "source": "agent_reported",
                    "acceptance_criteria": ["AC1"],
                }
            ],
        },
    )
    finished = _finish_unpublished(
        client,
        follow_up,
        cause="no_pull_request",
        detail="No changes needed: Decisions entry 1 already records this approach.",
    )
    assert finished.status_code == 200, finished.text
    sink.requests.clear()
    _reconcile()

    row = _rows(
        "SELECT status, terminal_cause FROM curie.execution_requests WHERE id = :id",
        {"id": follow_up},
    )[0]
    assert row == {"status": "completed", "terminal_cause": "completed"}
    (comment,) = _marked(sink, follow_up)
    body = comment["body"]
    assert (
        f"- **Delivered:** no change — the existing pull request "
        f"[{REPO}#77]({PR_URL}) already covers this request" in body
    )
    assert "a new pull request" not in body
    assert "- **Publication:** none recorded for this request" in body
    assert "- **AC1 — Existing decision covers the follow-up:** unverified (agent reported)" in body
    assert "**Agent-reported answer:** Decisions entry 1" in body


def test_a_malformed_handoff_leaves_recorded_facts_and_explicit_unknowns(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 55845
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    assert report(client, request_id, "implement", round=1).status_code == 201
    _post_handoff(
        client,
        request_id,
        {
            "next_owner": "human",
            "next_action": "Review the pull request",
            "verification": [
                {
                    "check": "Python tests",
                    "command": "uv run pytest apps/api/tests/test_factory_run_handoff_delivery.py",
                    "state": "passed",
                    "source": "agent_reported",
                    "acceptance_criteria": ["AC1"],
                }
            ],
        },
    )
    _execute(
        "UPDATE curie.factory_terminal_notices SET run_handoff = CAST(:garbage AS jsonb) "
        "WHERE execution_request_id = :id",
        {"garbage": '{"next_owner": "human"}', "id": request_id},
    )
    work_item_id = _request(number)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=77)
    sink.requests.clear()
    _reconcile()

    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert f"- **Delivered:** a new pull request — [{REPO}#77]({PR_URL})" in body
    assert "- **Publication:** recorded as succeeded by the platform" in body
    assert "- **Next owner:** unknown (nothing reported)" in body
    assert "- **Next action:** unknown (nothing reported)" in body
    assert "(agent reported)" not in body
    assert "### Acceptance-criteria evidence" not in body
    assert "Agent-reported answer" not in body


# --- the same facts through the Jira fake -------------------------------------------


class _LinkingCodeHost:
    """A code host that only serves the pull request read a link needs; the
    tracker is the real Jira fake, so comments and links are really written."""

    async def read_pull_request(self, ref: PullRequestRef) -> PullRequest:
        return PullRequest(
            ref=ref,
            head_sha=HEAD_A,
            head_ref="curie/publication",
            base_ref="main",
            state=PullRequestState.OPEN,
            url=f"https://github.com/{REPO}/pull/{ref.number}",
        )


def test_the_outcome_survives_jira_delivery_in_one_marked_comment(
    admitted: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, github, sink = admitted
    jira = JiraFake()
    ticket = jira.seed_issue("Ticket")

    async def sync_one(http: Any, settings: Any, claim: Any, _verified_repository: Any) -> int:
        async with jira_client(jira) as jira_http:
            tracker = jira_tracker(jira, client=jira_http)
            with monkeypatch.context() as adapters:
                adapters.setattr(
                    factory_notices, "tracker_for_work_item", lambda *_a, **_k: tracker
                )
                adapters.setattr(
                    factory_notices,
                    "code_host_for_repository",
                    lambda *_a, **_k: _LinkingCodeHost(),
                )
                issue = jira.ref(ticket)
                return await factory_notices._sync_through_ports(
                    http,
                    settings,
                    replace(
                        claim,
                        tracker_issue=issue,
                        target=replace(claim.target, issue=issue),
                    ),
                )

    monkeypatch.setattr(factory_notices, "_sync_one", sync_one)
    number = 55846
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    assert report(client, request_id, "implement", round=1).status_code == 201
    _post_handoff(
        client,
        request_id,
        {
            "next_owner": "human",
            "next_action": "Review the pull request",
            "later_gate": "Merge only after the live deployment check",
            "verification": [
                {
                    "check": "Python tests",
                    "command": "uv run pytest apps/api/tests/test_factory_run_handoff_delivery.py",
                    "state": "passed",
                    "source": "agent_reported",
                    "acceptance_criteria": ["AC1"],
                }
            ],
        },
    )
    work_item_id = _request(number)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=77)
    sink.requests.clear()
    _reconcile()

    assert _request(number)["status"] == "completed"
    issue = jira.issue(ticket.id)
    assert len(issue.comments) == 1
    readback = to_markdown(issue.comments[0].body)
    assert f"a new pull request — [{REPO}#77]({PR_URL})" in readback
    assert "- **Publication:** recorded as succeeded by the platform" in readback
    assert "- **Next owner:** human (agent reported)" in readback
    assert "- **Next action:** Review the pull request (agent reported)" in readback
    assert (
        "- **Merge gate:** Merge only after the live deployment check (agent reported)" in readback
    )
    assert "- **AC1 — Python tests:** passed (agent reported)" in readback
    # The Markdown escapes the ADF parse decodes, so the command reads plain.
    assert "uv run pytest apps/api/tests/test_factory_run_handoff_delivery.py" in readback
    assert (
        readback.index("- **Delivered:**")
        < readback.index("### Acceptance-criteria evidence")
        < readback.index("### Recorded result")
    )
    assert marker_for(request_id) not in readback  # Jira carries it in a property, not text

    writes = jira.writes
    _reconcile()
    assert len(jira.issue(ticket.id).comments) == 1
    assert jira.writes == writes
