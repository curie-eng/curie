"""POST /agents conflict handling: a duplicate is a 409, not a 500.

Real Postgres round-trip (the disposable-DB conftest provisions and migrates a
throwaway database per run); name and repo_full_name are unique columns, so a
collision must surface as a caller conflict, not an opaque server error.

An agent's channel binding is the neutral `{kind, address}` object of ADR-0096
(#1459); the read side also carries `adapter`, the route's identity, since
ADR-0168 decision 3. Cardinality stopped being 1:1 in ADR-0118 (#1525), which
amends
ADR-0089's "one agent still binds one channel" clause: a create still supplies
exactly ONE binding through the singular `channel` key, reads carry a
`channels` LIST ordered by `(kind, address)`, and every binding after the first
is written through the `/agents/{id}/channels` subresource -- covered by
`test_agent_channels_subresource.py`, not here. `AgentUpdate` carries no
binding key at all, which is why the retired shapes are refused below rather
than ignored.
"""

import asyncio
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from curie_api.config import get_settings
from curie_api.schemas.agents import AgentCreate, AgentUpdate
from pydantic import ValidationError
from sqlalchemy import event
from sqlalchemy import text as sql_text
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import create_async_engine

# The committed, exported contract -- the artifact every generated client and
# every drift gate reads, not the in-process Pydantic model.
OPENAPI = Path(__file__).resolve().parents[1] / "openapi.json"
REPO_FULL_NAME_CORPUS = json.loads(
    (Path(__file__).resolve().parents[3] / "tests/vectors/repo-full-name.json").read_text()
)
VALID_REPOSITORIES: list[dict[str, Any]] = REPO_FULL_NAME_CORPUS["valid"]
INVALID_REPOSITORIES: list[dict[str, Any]] = REPO_FULL_NAME_CORPUS["invalid"]


def _slack(address: str) -> dict[str, str]:
    """The Slack-kind binding WRITE literal, so a shape change lands in one place.

    Also valid input to `ApprovalResolutionTarget` (plain `ChannelBinding`,
    which forbids extra keys), which is why this stays the two-key shape
    rather than growing `adapter`: see `_slack_out` for the `AgentOut.channels`
    read shape (approval routes' `resolution`/`notification` read through
    `ApprovalTargetOut`, which does not carry `adapter` -- `_slack` alone
    covers those).
    """

    return {"kind": "slack", "address": address}


def _slack_out(address: str) -> dict[str, str | None]:
    """The Slack-kind `AgentOut.channels` READ shape: an omitted write stores
    and reads back the default identity by name (ADR-0168 decision 3), with no
    caller restriction by default."""

    return {
        "kind": "slack",
        "address": address,
        "adapter": "default",
        "allowed_callers": None,
        "allowed_approvers": None,
        "trigger_label": None,
    }


def _create(client: Any, headers: dict[str, str], **fields: Any) -> Any:
    return client.post("/agents", json=fields, headers=headers)


def _binding_row(agent_id: str) -> Any:
    """The agent's `agent_channels` row, read straight from Postgres.

    `generation` (ADR-0096 phase 2, D5/EB-A16) is deliberately NOT on the API's
    response shape -- it is a token-validation fact, not an operator-facing one
    -- so the only honest way to assert it is against the durable row. Follows
    `test_crud.py`'s fresh-engine-per-query pattern, which keeps the query off
    the TestClient's portal loop.
    """

    async def run() -> Any:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.connect() as conn:
                result = await conn.execute(
                    sql_text(
                        "SELECT kind, address, generation, endpoint, adapter "
                        "FROM curie.agent_channels WHERE agent_id = :aid"
                    ),
                    {"aid": agent_id},
                )
                return result.mappings().one()
        finally:
            await engine.dispose()

    return asyncio.run(run())


def _approval_routes_row(agent_id: str) -> dict[str, Any] | None:
    """Read the unredacted durable route config straight from Postgres."""

    async def run() -> dict[str, Any] | None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.connect() as conn:
                result = await conn.execute(
                    sql_text("SELECT approval_routes FROM curie.agents WHERE id = :aid"),
                    {"aid": agent_id},
                )
                return result.scalar_one()
        finally:
            await engine.dispose()

    return asyncio.run(run())


def _set_approval_routes_row(agent_id: str, routes: dict[str, Any]) -> None:
    """Seed an out-of-band route shape to prove read-side repairability."""

    async def run() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    sql_text(
                        "UPDATE curie.agents SET approval_routes = CAST(:routes AS jsonb) "
                        "WHERE id = :aid"
                    ),
                    {"aid": agent_id, "routes": json.dumps(routes)},
                )
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_duplicate_name_is_409(client: Any, auth_headers: dict[str, str], clean_db: None) -> None:
    first = _create(client, auth_headers, name="dup-name", channel=_slack("C0AAAAAA1"))
    assert first.status_code == 201, first.text

    dup = _create(client, auth_headers, name="dup-name", channel=_slack("C0BBBBBB2"))
    assert dup.status_code == 409, dup.text
    assert dup.json()["detail"] == "an agent with that name already exists"


def test_two_agents_may_share_one_repository(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """ADR-0091: one repository builds many agents.

    This asserted a 409 until migration 0018. That constraint is what forced a
    repo wanting a dev bot AND a prod bot -- the same bundle on two channels,
    which is what a dev/prod split IS -- to create the second one out of band
    and carry deploy workflows to do it. Which agent a push deploys to is now
    answered by the bundle's `deploy.yaml`, not by the schema.
    """

    first = _create(
        client,
        auth_headers,
        name="repo-agent-a",
        channel={"kind": "slack", "address": "C0CCCCCC3"},
        repo_full_name="octo/shared-repo",
    )
    assert first.status_code == 201, first.text

    second = _create(
        client,
        auth_headers,
        name="repo-agent-b",
        channel={"kind": "slack", "address": "C0DDDDDD4"},
        repo_full_name="octo/shared-repo",
    )
    assert second.status_code == 201, second.text
    assert second.json()["repo_full_name"] == "octo/shared-repo"


@pytest.mark.parametrize("case", INVALID_REPOSITORIES, ids=lambda case: case["name"])
def test_repo_full_name_invalid_corpus_is_rejected_on_create_and_patch(
    case: dict[str, str],
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    seed = _create(
        client,
        auth_headers,
        name="repo-patch-target",
        channel=_slack("C0EXAMPLE1"),
    )
    assert seed.status_code == 201, seed.text

    created = _create(
        client,
        auth_headers,
        name="invalid-repo-create",
        channel=_slack("C0EXAMPLE2"),
        repo_full_name=case["value"],
    )
    patched = client.patch(
        f"/agents/{seed.json()['id']}",
        json={"repo_full_name": case["value"]},
        headers=auth_headers,
    )

    assert (created.status_code, patched.status_code) == (422, 422), (
        f"{case['name']} was accepted: create={created.text}, patch={patched.text}"
    )


@pytest.mark.parametrize("case", VALID_REPOSITORIES, ids=lambda case: case["name"])
def test_repo_full_name_valid_corpus_round_trips_without_normalization(
    case: dict[str, str],
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    created = _create(
        client,
        auth_headers,
        name="valid-repo-create",
        channel=_slack("C0EXAMPLE1"),
        repo_full_name=case["value"],
    )
    assert created.status_code == 201, created.text
    assert created.json()["repo_full_name"] == case["value"]

    patch_target = _create(
        client,
        auth_headers,
        name="valid-repo-patch",
        channel=_slack("C0EXAMPLE2"),
    )
    assert patch_target.status_code == 201, patch_target.text
    patched = client.patch(
        f"/agents/{patch_target.json()['id']}",
        json={"repo_full_name": case["value"]},
        headers=auth_headers,
    )
    assert patched.status_code == 200, patched.text
    assert patched.json()["repo_full_name"] == case["value"]


def test_two_agents_may_not_share_one_channel(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """The deliberate asymmetry (#38). Sharing a repo is intended; sharing a
    channel is the silent-shadowing bug -- the worker resolves a channel to one
    agent, so the loser is deployed, healthy-looking, and never answering."""

    assert (
        _create(
            client,
            auth_headers,
            name="chan-agent-a",
            channel={"kind": "slack", "address": "C0EEEEEE5"},
            repo_full_name="octo/one-repo",
        ).status_code
        == 201
    )
    clash = _create(
        client,
        auth_headers,
        name="chan-agent-b",
        channel={"kind": "slack", "address": "C0EEEEEE5"},
        repo_full_name="octo/other-repo",
    )
    assert clash.status_code == 409, clash.text


def test_duplicate_address_is_409_on_create(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """T3, create half. #38: one agent per address. A second agent on a taken
    address is refused at create time, rather than being accepted and then
    silently shadowed by the worker's resolver (which routes an address to
    exactly one agent).

    409 specifically, not "not 201": the failure mode the constraint rename
    invites is an unmapped constraint name, which turns this into an opaque 500
    and hands the operator nothing. The guidance is asserted for the same
    reason -- naming the fix IS the deliverable of #38's error map -- while
    "Slack" deliberately is NOT asserted, because the invariant now holds for
    every channel kind and a Slack-only message would misdescribe it.
    """

    first = _create(client, auth_headers, name="chan-agent-a", channel=_slack("C0EEEEEE5"))
    assert first.status_code == 201, first.text

    dup = _create(client, auth_headers, name="chan-agent-b", channel=_slack("C0EEEEEE5"))
    assert dup.status_code == 409, dup.text
    detail = dup.json()["detail"]
    assert "already bound" in detail, detail
    assert "move or delete" in detail, detail


def test_patch_onto_taken_address_is_409(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """T3, move half. The write seam is fenced identically to create (#143's
    posture): the constraint cannot be sidestepped by creating on a free address
    and then moving onto a taken one. The seam is now the channels subresource
    (ADR-0118), so the move goes there; the 409 it must answer is unchanged."""

    first = _create(client, auth_headers, name="patch-chan-a", channel=_slack("C0FFFFFF6"))
    assert first.status_code == 201, first.text
    second = _create(client, auth_headers, name="patch-chan-b", channel=_slack("C0FFFFFF7"))
    assert second.status_code == 201, second.text

    moved = client.patch(
        f"/agents/{second.json()['id']}/channels",
        params={"kind": "slack", "address": "C0FFFFFF7"},
        json=_slack("C0FFFFFF6"),
        headers=auth_headers,
    )
    assert moved.status_code == 409, moved.text
    detail = moved.json()["detail"]
    assert "already bound" in detail, detail
    assert "move or delete" in detail, detail


# --- ADR-0096 / #1459: the channel-neutral binding ----------------------------


def test_a_non_slack_kind_binds_and_reads_back_through_the_api(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """T1 / AC1, the acceptance criterion stated as a command.

    An agent binds a channel kind the platform has never heard of, with no
    schema change and no migration between the write and the read. `webhook` has
    no registered address shape, so it validates on the generic rule; that is
    exactly what makes "without schema changes" true rather than aspirational.

    The read-back asserts the binding surface is a LIST. ADR-0118 amends
    ADR-0089's singular clause, so an object here would satisfy "the binding
    round-trips" while making the second binding of #1525 unrepresentable in
    the response an operator and the console both read. The shape is asserted,
    not just the values, in both directions: a create still SENDS one object,
    and the read returns a one-element list.
    """

    created = _create(
        client,
        auth_headers,
        name="webhook-agent",
        channel={"kind": "webhook", "address": "acme-room-7"},
    )
    assert created.status_code == 201, created.text
    assert created.json()["channels"] == [
        {
            "kind": "webhook",
            "address": "acme-room-7",
            "adapter": None,
            "allowed_callers": None,
            "allowed_approvers": None,
            "trigger_label": None,
        }
    ]

    fetched = client.get(f"/agents/{created.json()['id']}", headers=auth_headers)
    assert fetched.status_code == 200, fetched.text
    bindings = fetched.json()["channels"]
    assert isinstance(bindings, list), bindings
    assert bindings == [
        {
            "kind": "webhook",
            "address": "acme-room-7",
            "adapter": None,
            "allowed_callers": None,
            "allowed_approvers": None,
            "trigger_label": None,
        }
    ]


def test_the_slack_address_shape_check_survives_the_rename(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """T2 / AC2. #143's regression: `--slack-channel '#name'` stored the literal
    name, reported success, and never routed, because the worker matches on the
    channel ID. The validator's actionable text IS the fix, so the assertion is
    on the guidance, not merely on the 422. A kind-dispatched validator that
    forgot to keep Slack's arm re-opens #143 while the status code stays green.
    """

    ok = _create(client, auth_headers, name="slack-ok", channel=_slack("C0EXAMPLE1"))
    assert ok.status_code == 201, ok.text
    assert ok.json()["channels"] == [
        {
            "kind": "slack",
            "address": "C0EXAMPLE1",
            "adapter": "default",
            "allowed_callers": None,
            "allowed_approvers": None,
            "trigger_label": None,
        }
    ]

    bad = _create(client, auth_headers, name="slack-bad", channel=_slack("#general"))
    assert bad.status_code == 422, bad.text
    # The About tab and the /archives/ URL form are the guidance #143 shipped.
    assert "About tab" in bad.text, bad.text
    assert "archives/C0123ABCD" in bad.text, bad.text


def test_the_pair_is_identity_and_the_address_alone_is_not(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """T-A6 / AC5. The INVERSION PR 1 promised, now that the wire carries kind.

    This is the rewrite of `test_the_address_is_identity_and_the_kind_is_not`,
    which asserted that a second kind on a taken address was a 409. That was
    correct while the resolver saw only the address and could not have told the
    two rows apart. Phase 2's resolver routes on the pair (T-A4), so the
    constraint widens to `(kind, address)` in migration 0023 and the second kind
    is now legal. Rewritten, never deleted: this inversion is the observable
    proof that kind actually reached the wire rather than only the schema.

    Both halves are asserted in one test on purpose. Widening the constraint
    while forgetting to remap the API's 409 message (the constraint name changes
    from `agent_channels_address_key` to `agent_channels_kind_address_key`, and
    `routers/agents.py` keys its message map on that literal) turns #38's
    user-facing conflict into an opaque 500 -- and a test that only checked the
    new success case would never notice.
    """

    # A Slack-shaped address, because the slack binding has to pass the slack arm
    # of the write-time validator before any constraint can be reached.
    first = _create(client, auth_headers, name="kind-a", channel=_slack("C0EXAMPLE1"))
    assert first.status_code == 201, first.text

    # The widening: a DIFFERENT kind at the same address is a distinct route.
    other_kind = _create(
        client,
        auth_headers,
        name="kind-b",
        channel={"kind": "email", "address": "C0EXAMPLE1"},
    )
    assert other_kind.status_code == 201, other_kind.text
    assert other_kind.json()["channels"] == [
        {
            "kind": "email",
            "address": "C0EXAMPLE1",
            "adapter": None,
            "allowed_callers": None,
            "allowed_approvers": None,
            "trigger_label": None,
        }
    ]

    # And the pair itself is still identity: the SAME pair still conflicts, with
    # the guidance that names the fix (#38's error map), not a bare 500.
    dup_pair = _create(client, auth_headers, name="kind-c", channel=_slack("C0EXAMPLE1"))
    assert dup_pair.status_code == 409, dup_pair.text
    detail = dup_pair.json()["detail"]
    assert "already bound" in detail, detail
    assert "move or delete" in detail, detail

    # The PATCH seam is fenced identically -- the constraint cannot be sidestepped
    # by binding a free pair and then moving onto a taken one.
    free = _create(client, auth_headers, name="kind-d", channel=_slack("C0EXAMPLE2"))
    assert free.status_code == 201, free.text
    moved = client.patch(
        f"/agents/{free.json()['id']}/channels",
        params={"kind": "slack", "address": "C0EXAMPLE2"},
        json=_slack("C0EXAMPLE1"),
        headers=auth_headers,
    )
    assert moved.status_code == 409, moved.text
    assert "already bound" in moved.json()["detail"]


def test_patching_a_binding_moves_it_rather_than_adding_a_second(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """T4, rewritten for ADR-0118: the two verbs stay distinct.

    Adding a binding is `POST /agents/{id}/channels`; PATCH still MOVES the row
    it names and never appends. Collapsing the two would make the move silently
    additive, leaving the agent listening on an address the operator believed
    they had left -- and holding that pair against every other agent.

    The freed-pair assertion is the observable half: if the PATCH had appended,
    the create below would collide with the row it left behind.
    """

    created = _create(client, auth_headers, name="single-binding", channel=_slack("C0EXAMPLE1"))
    assert created.status_code == 201, created.text
    agent_id = created.json()["id"]

    moved = client.patch(
        f"/agents/{agent_id}/channels",
        params={"kind": "slack", "address": "C0EXAMPLE1"},
        json={"kind": "webhook", "address": "moved-here"},
        headers=auth_headers,
    )
    assert moved.status_code == 200, moved.text
    assert moved.json()["channels"] == [
        {
            "kind": "webhook",
            "address": "moved-here",
            "adapter": None,
            "allowed_callers": None,
            "allowed_approvers": None,
            "trigger_label": None,
        }
    ]

    # The move REPLACED the binding; the old address is now free for another
    # agent. If the PATCH had appended, this create would collide.
    reuse = _create(client, auth_headers, name="reuses-old", channel=_slack("C0EXAMPLE1"))
    assert reuse.status_code == 201, reuse.text

    fetched = client.get(f"/agents/{agent_id}", headers=auth_headers)
    assert fetched.json()["channels"] == [
        {
            "kind": "webhook",
            "address": "moved-here",
            "adapter": None,
            "allowed_callers": None,
            "allowed_approvers": None,
            "trigger_label": None,
        }
    ]


def test_every_rebind_bumps_the_generation_including_a_no_op_patch(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """T-A13 / AC13 (plan D5, EB-A16, finding 10).

    A `chn` ingress token claims `{channel_id, generation}`, not `(kind,
    address)`, because `update_channel_binding` mutates the binding row IN PLACE:
    without a generation, a token minted before a rebind stays valid against the
    row's NEW owner. The generation is what makes a rebind observable to a token
    that never saw it.

    The no-op PATCH is the load-bearing half, and the one an implementation gets
    wrong by writing `if channel.address != agent.channel.address`. A rebind to
    the SAME value is still a rebind for token purposes -- an operator
    re-asserting a binding is exactly the "I think something is wrong with this
    route" gesture that should invalidate outstanding credentials. Guarding the
    bump on a value change makes T-C8 pass on the moved case and silently fail on
    this one.
    """

    created = _create(client, auth_headers, name="gen-agent", channel=_slack("C0EXAMPLE1"))
    assert created.status_code == 201, created.text
    agent_id = created.json()["id"]

    fresh = _binding_row(agent_id)
    assert fresh["generation"] == 0, "a newly created binding starts at generation 0"

    moved = client.patch(
        f"/agents/{agent_id}/channels",
        params={"kind": "slack", "address": "C0EXAMPLE1"},
        json={"kind": "email", "address": "ops@example.test"},
        headers=auth_headers,
    )
    assert moved.status_code == 200, moved.text
    after_move = _binding_row(agent_id)
    assert after_move["generation"] == 1
    assert after_move["kind"] == "email"

    # A move that changes nothing at all still counts.
    same = client.patch(
        f"/agents/{agent_id}/channels",
        params={"kind": "email", "address": "ops@example.test"},
        json={"kind": "email", "address": "ops@example.test"},
        headers=auth_headers,
    )
    assert same.status_code == 200, same.text
    assert _binding_row(agent_id)["generation"] == 2

    # An agent PATCH that does not touch the binding at all does NOT bump it:
    # the generation tracks rebinds, and bumping on every unrelated write would
    # invalidate live adapter tokens on a model change.
    unrelated = client.patch(
        f"/agents/{agent_id}", json={"model": "claude-sonnet-5"}, headers=auth_headers
    )
    assert unrelated.status_code == 200, unrelated.text
    assert _binding_row(agent_id)["generation"] == 2


def test_an_explicit_null_channel_is_rejected_on_patch(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """Edge case E1, still 422 but for a stronger reason under ADR-0118.

    It used to be refused by a dedicated validator: `model` and `thinking` treat
    explicit null as "clear back to the platform default", and the binding
    deliberately did not follow that neighbouring convention, because there is
    no default binding to fall back to and a null would strand the agent --
    deployed, healthy-looking, unable to receive a turn.

    `AgentUpdate` now carries no binding key at all, so the null is refused as a
    retired key rather than as a null. Kept, not deleted: the OUTCOME an
    operator sees is the thing that must not regress, and `extra="ignore"` would
    turn this exact payload back into a 200 that changed nothing.
    """

    created = _create(client, auth_headers, name="null-channel", channel=_slack("C0EXAMPLE1"))
    assert created.status_code == 201, created.text
    agent_id = created.json()["id"]

    cleared = client.patch(f"/agents/{agent_id}", json={"channel": None}, headers=auth_headers)
    assert cleared.status_code == 422, cleared.text

    untouched = client.patch(
        f"/agents/{agent_id}", json={"model": "claude-sonnet-5"}, headers=auth_headers
    )
    assert untouched.status_code == 200, untouched.text
    assert untouched.json()["channels"] == [_slack_out("C0EXAMPLE1")]


def test_a_legacy_slack_channel_patch_is_rejected_not_silently_ignored(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """The rename must break loudly for a caller that never got the memo.

    Pydantic's default `extra="ignore"` makes `{"slack_channel": "..."}` parse
    into an AgentUpdate with NOTHING set, so the PATCH returns 200 having done
    nothing at all. Every layer then agrees the move succeeded: the API says
    200, the operator's script exits 0, and the agent stays on its old address,
    answering in a channel nobody is watching. That is #38's silent-shadow
    failure re-entered through the write path, and a 200 is strictly worse than
    a 500 here because nothing anywhere reports it.

    A released CLI, a shell script, or a curl in a runbook is exactly this
    caller. The contract is one shape, and a request in the old shape is a
    contract violation, not a partial request.
    """

    created = _create(client, auth_headers, name="legacy-patch", channel=_slack("C0EXAMPLE1"))
    assert created.status_code == 201, created.text
    agent_id = created.json()["id"]

    legacy = client.patch(
        f"/agents/{agent_id}",
        json={"slack_channel": "C0EXAMPLE2"},
        headers=auth_headers,
    )
    assert legacy.status_code == 422, legacy.text

    # And the refusal was total: nothing moved, so a caller cannot read the
    # response as "partially applied" either.
    after = client.get(f"/agents/{agent_id}", headers=auth_headers)
    assert after.json()["channels"] == [_slack_out("C0EXAMPLE1")]

def test_a_singular_channel_patch_is_rejected_not_silently_ignored(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """D1's no-silently-accepted-retired-shape test, replacing the plural one.

    `channel` on `PATCH /agents/{id}` is the shape that was withdrawn by
    ADR-0118, and PATCH is where saying so matters. Pydantic's default
    `extra="ignore"` makes the retired key parse into an AgentUpdate with
    NOTHING set, so the request returns 200 having done nothing at all: every
    layer agrees the rebind succeeded (the API says 200, the operator's script
    exits 0) while the agent keeps answering on its old address. That is the #38
    silent-misroute failure, reached by a caller who read last release's docs.

    Deleting the field is therefore not enough on its own, and a grep for
    `AgentUpdate.channel` cannot prove this: the 422 has to be asserted, and it
    has to NAME the subresource, or the operator reads it as "my JSON was
    malformed" and retries the same shape.
    """

    created = _create(client, auth_headers, name="singular-patch", channel=_slack("C0EXAMPLE1"))
    assert created.status_code == 201, created.text
    agent_id = created.json()["id"]

    retired = client.patch(
        f"/agents/{agent_id}",
        json={"channel": {"kind": "slack", "address": "C0EXAMPLE2"}},
        headers=auth_headers,
    )
    assert retired.status_code == 422, retired.text
    body = retired.text
    assert "channel is no longer an agent field" in body, body
    assert "/channels" in body, body

    after = client.get(f"/agents/{agent_id}", headers=auth_headers)
    assert after.json()["channels"] == [_slack_out("C0EXAMPLE1")]


@pytest.mark.parametrize(
    ("model", "payload", "guidance"),
    [
        # A create naming `channels` omits the required `channel` entirely, and
        # the refusal must point at the subresource (ADR-0118), not just refuse.
        pytest.param(
            AgentCreate,
            {"name": "plural-agent", "channels": [_slack("C0EXAMPLE1")]},
            ("/channels", "channels is not an agent field"),
            id="create-plural-channels",
        ),
        # A list where the single binding object belongs.
        pytest.param(
            AgentCreate,
            {"name": "listed-agent", "channel": [_slack("C0EXAMPLE2")]},
            (),
            id="create-channel-as-list",
        ),
        pytest.param(
            AgentCreate,
            {"name": "legacy-create", "slack_channel": "C0EXAMPLE1"},
            (),
            id="create-slack-channel-instead",
        ),
        # The dangerous one: without the refusal this is a clean create with the
        # legacy key silently dropped.
        pytest.param(
            AgentCreate,
            {
                "name": "legacy-both",
                "channel": _slack("C0EXAMPLE2"),
                "slack_channel": "C0EXAMPLE3",
            },
            (),
            id="create-slack-channel-alongside",
        ),
        # Edge case E1: refused as a retired key rather than as a null, since
        # there is no default binding a null could clear back to.
        pytest.param(AgentUpdate, {"channel": None}, (), id="update-null-channel"),
        pytest.param(AgentUpdate, {"slack_channel": "C0EXAMPLE2"}, (), id="update-slack-channel"),
        pytest.param(
            AgentUpdate,
            {"channel": _slack("C0EXAMPLE2")},
            ("channel is no longer an agent field", "/channels"),
            id="update-singular-channel",
        ),
    ],
)
def test_a_retired_binding_shape_is_rejected_by_the_schema(
    model: type[AgentCreate] | type[AgentUpdate],
    payload: dict[str, Any],
    guidance: tuple[str, ...],
) -> None:
    """Every retired or never-existing binding shape fails validation loudly.

    Pydantic's default `extra="ignore"` would parse each of these into a model
    with the binding silently absent, so a PATCH would return 200 having changed
    nothing (#38's silent misroute) and a create would bind whichever key won.
    The refusal lives in the schema's `mode="before"` validators, so it is
    asserted there; `test_a_singular_channel_patch_is_rejected_not_silently_ignored`
    proves the API wires it as a 422 that mutates nothing. Where the refusal
    carries guidance, the guidance is asserted, not just the rejection.
    """

    with pytest.raises(ValidationError) as excinfo:
        model.model_validate(payload)
    messages = " ".join(err["msg"] for err in excinfo.value.errors())
    for fragment in guidance:
        assert fragment in messages, messages


def test_the_published_agent_update_has_no_channel_property_at_all() -> None:
    """A contract pin on the exported artifact, because the artifact IS the
    contract. Replaces the nullable-channel pin, which died with the field.

    The old test existed because the published `AgentUpdate.channel` advertised
    `null` as a value the server refused. ADR-0118 removes the field outright,
    and the same generated-client argument now runs the other way: generated
    clients and the CLI's field-parity gate read this file, not the Python, so a
    `channel` property left in the document hands their users a call that always
    422s -- and no runtime test catches it, because no runtime test sends the
    shape a generated client would.

    `AgentOut.channels` is asserted beside it, since a document that retired the
    write key while still publishing a singular read key would describe an API
    that never existed.

    A structural assertion on the JSON is the right shape ONLY here, where the
    published document is itself the deliverable. The schema-validation
    matrices assert on the request models, each paired with an HTTP test that
    proves the API wires the model; everything else asserts through HTTP.
    """

    schemas = json.loads(OPENAPI.read_text(encoding="utf-8"))["components"]["schemas"]
    update = schemas["AgentUpdate"]["properties"]

    assert "channel" not in update, (
        "openapi.json still publishes AgentUpdate.channel, but the API refuses "
        "that key with a 422 naming the /agents/{id}/channels subresource "
        f"(ADR-0118). Published properties: {sorted(update)}"
    )
    assert "channels" not in update, (
        "the binding is not an AgentUpdate field in either number; the plural "
        f"write surface is the subresource. Published properties: {sorted(update)}"
    )

    read = schemas["AgentOut"]["properties"]["channels"]
    assert read.get("type") == "array", read
    # Still the binding READ object, one element type: this cannot be satisfied
    # by loosening the read surface to a bare list of anything, nor by pointing
    # it at the neutral pair or the write model, which share its name prefix.
    assert read.get("items") == {"$ref": "#/components/schemas/ChannelBindingOut"}, read


@pytest.fixture
def statement_log() -> Iterator[list[str]]:
    """Every SQL statement the app issues, captured at the driver.

    Listens on the Engine CLASS rather than on an instance because the app builds
    its own engine inside its lifespan, which the TestClient owns. Used only to
    bound a query COUNT; nothing asserts on statement text.
    """

    captured: list[str] = []

    def _record(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        captured.append(statement)

    event.listen(Engine, "before_cursor_execute", _record)
    try:
        yield captured
    finally:
        event.remove(Engine, "before_cursor_execute", _record)


def test_the_binding_serializes_on_every_read_endpoint(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """T14 / AC10, and it must hit HTTP, not `crud`.

    `AgentOut.model_validate` on a relationship that was never loaded raises
    under asyncio instead of lazy-loading. A crud-level test holds its own live
    session open and passes against exactly that bug; only the endpoint, whose
    session is already closed by the time the response model is built, provokes
    it. So all three read paths are exercised through the app: the create
    response, the list, and the by-id fetch.
    """

    created = _create(client, auth_headers, name="reader-a", channel=_slack("C0EXAMPLE1"))
    assert created.status_code == 201, created.text
    assert created.json()["channels"] == [_slack_out("C0EXAMPLE1")]
    agent_id = created.json()["id"]

    # A second binding, because the plural relationship is a DIFFERENT loading
    # problem from the singular one: an eager strategy that survives one row can
    # still raise, or truncate, on a collection.
    added = client.post(
        f"/agents/{agent_id}/channels", json=_slack("C0EXAMPLE2"), headers=auth_headers
    )
    assert added.status_code == 201, added.text

    listed = client.get("/agents", headers=auth_headers)
    assert listed.status_code == 200, listed.text
    assert [a["channels"] for a in listed.json()] == [
        [_slack_out("C0EXAMPLE1"), _slack_out("C0EXAMPLE2")]
    ]

    fetched = client.get(f"/agents/{agent_id}", headers=auth_headers)
    assert fetched.status_code == 200, fetched.text
    assert fetched.json()["channels"] == [_slack_out("C0EXAMPLE1"), _slack_out("C0EXAMPLE2")]


def test_listing_agents_does_not_issue_a_query_per_agent(
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
    statement_log: list[str],
) -> None:
    """T14's N+1 half / AC10.

    A relationship loaded per row is correct and unboundedly slow: the list
    endpoint would issue one extra query per agent, so a hundred-agent install
    pays a hundred round trips to render one page. Measured at two sizes and
    asserted EQUAL rather than against a magic number, so the test states the
    property (the cost does not grow with the number of agents) instead of
    pinning an implementation's exact query count, which a legitimate refactor
    could change.
    """

    def _cost(count: int, prefix: str) -> int:
        for index in range(count):
            resp = _create(
                client,
                auth_headers,
                name=f"{prefix}-{index}",
                channel=_slack(f"C0{prefix.upper()}{index:04d}"),
            )
            assert resp.status_code == 201, resp.text
        statement_log.clear()
        listed = client.get("/agents", headers=auth_headers)
        assert listed.status_code == 200, listed.text
        return sum(1 for s in statement_log if "agent_channels" in s)

    small = _cost(2, "few")
    large = _cost(6, "many")
    assert small == large, (
        f"listing 2 agents cost {small} agent_channels queries and listing 8 cost "
        f"{large}: the binding is being loaded per row (N+1), not eagerly"
    )


def test_agent_approval_required_tools_round_trip(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    # Create with permission gates (#245); they come back on reads.
    created = client.post(
        "/agents",
        json={
            "name": "gated-agent",
            "channel": {"kind": "slack", "address": "C000000G01"},
            "approval_required_tools": ["Bash", "mcp__github__create_issue"],
        },
        headers=auth_headers,
    )
    assert created.status_code == 201, created.text
    body = created.json()
    assert body["approval_required_tools"] == ["Bash", "mcp__github__create_issue"]

    # PATCH replaces the set; an explicit empty list clears it (NULL posture).
    patched = client.patch(
        f"/agents/{body['id']}",
        json={"approval_required_tools": ["WebFetch"]},
        headers=auth_headers,
    )
    assert patched.status_code == 200
    assert patched.json()["approval_required_tools"] == ["WebFetch"]

    cleared = client.patch(
        f"/agents/{body['id']}",
        json={"approval_required_tools": []},
        headers=auth_headers,
    )
    assert cleared.json()["approval_required_tools"] is None

    # Omitting the field leaves the gates unchanged.
    repatched = client.patch(
        f"/agents/{body['id']}",
        json={"approval_required_tools": ["Bash"]},
        headers=auth_headers,
    )
    assert repatched.json()["approval_required_tools"] == ["Bash"]
    untouched = client.patch(
        f"/agents/{body['id']}", json={"model": "claude-sonnet-5"}, headers=auth_headers
    )
    assert untouched.json()["approval_required_tools"] == ["Bash"]


def test_agent_approval_required_tools_rejects_bad_names(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    # A comma inside a name would split into two wrong gates on the env wire.
    for bad in (["Bash,Read"], [""], ["  "]):
        resp = client.post(
            "/agents",
            json={
                "name": f"bad-{bad[0].strip() or 'blank'}",
                "channel": {"kind": "slack", "address": "C000000G02"},
                "approval_required_tools": bad,
            },
            headers=auth_headers,
        )
        assert resp.status_code == 422, resp.text


def test_agent_approval_routes_round_trip(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    created = client.post(
        "/agents",
        json={
            "name": "routed-agent",
            "channel": _slack("C0EXAMPLE0"),
            "approval_routes": {"managers": {"resolution": _slack("C0EXAMPLE1")}},
        },
        headers=auth_headers,
    )
    assert created.status_code == 201, created.text
    body = created.json()
    assert body["approval_routes"] == {
        "managers": {
            "resolution": _slack("C0EXAMPLE1"),
            "notification": None,
            "approvers": None,
        }
    }

    # PATCH replaces the map; an explicit empty dict clears it.
    patched = client.patch(
        f"/agents/{body['id']}",
        json={"approval_routes": {"legal": {"resolution": _slack("C0EXAMPLE2")}}},
        headers=auth_headers,
    )
    assert patched.json()["approval_routes"] == {
        "legal": {
            "resolution": _slack("C0EXAMPLE2"),
            "notification": None,
            "approvers": None,
        }
    }
    cleared = client.patch(
        f"/agents/{body['id']}", json={"approval_routes": {}}, headers=auth_headers
    )
    assert cleared.json()["approval_routes"] is None


_ROUTE_AGENT: dict[str, Any] = {"name": "routed-agent", "channel": _slack("C0EXAMPLE0")}


def _managers(binding: dict[str, Any]) -> dict[str, Any]:
    return {"managers": binding}


def _with_approvers(approvers: dict[str, Any]) -> dict[str, Any]:
    return _managers({"resolution": _slack("C0EXAMPLE1"), "approvers": approvers})


@pytest.mark.parametrize(
    ("model", "routes", "reason"),
    [
        # Authority/transport violations, each with its reason.
        pytest.param(AgentCreate, _managers({}), "field required", id="create-missing-resolution"),
        pytest.param(
            AgentCreate,
            _managers({"channel": "C0EXAMPLE1"}),
            "extra inputs are not permitted",
            id="create-retired-channel",
        ),
        pytest.param(
            AgentCreate,
            _managers({"resolution": {"kind": "email", "address": "human@example.com"}}),
            "input should be 'slack'",
            id="create-non-slack-resolution",
        ),
        pytest.param(
            AgentCreate,
            _managers(
                {
                    "resolution": _slack("C0EXAMPLE1"),
                    "notification": {"kind": "email", "address": "human@example.com"},
                }
            ),
            "requires both endpoint and adapter",
            id="create-notification-without-transport",
        ),
        pytest.param(
            AgentCreate,
            _managers(
                {
                    "resolution": _slack("C0EXAMPLE1"),
                    "notification": {
                        "kind": "email",
                        "address": "human@example.com",
                        "endpoint": "https://adapter.example.com/replies",
                    },
                }
            ),
            "half-configured",
            id="create-notification-without-adapter",
        ),
        pytest.param(
            AgentCreate,
            _managers(
                {
                    "resolution": _slack("C0EXAMPLE1"),
                    "notification": {
                        "kind": "email",
                        "address": "human@example.com",
                        "adapter": "mail",
                    },
                }
            ),
            "half-configured",
            id="create-notification-without-endpoint",
        ),
        pytest.param(
            AgentCreate,
            _managers({"resolution": _slack("C0EXAMPLE1"), "notification": _slack("C0EXAMPLE1")}),
            "approval notification must differ",
            id="create-duplicate-target",
        ),
        # The migration-only cutover stays fail closed on PATCH as well.
        pytest.param(AgentUpdate, _managers({}), "field required", id="update-missing-resolution"),
        pytest.param(
            AgentUpdate,
            _managers({"channel": "C0EXAMPLE1"}),
            "extra inputs are not permitted",
            id="update-retired-channel",
        ),
        # A resolution target must carry a Slack channel ID, not a #name; route
        # names must be non-empty.
        pytest.param(
            AgentCreate,
            _managers({"resolution": _slack("#managers")}),
            None,
            id="create-resolution-channel-name",
        ),
        pytest.param(
            AgentCreate,
            {" ": {"resolution": _slack("C0EXAMPLE1")}},
            None,
            id="create-blank-route-name",
        ),
        # #420: every way an approvers block can be meaningless. `{}` restricts
        # nothing; `users: []` would mean "nobody may approve", which as silent
        # config could only ever expire; a @handle or bare name never resolves
        # (#143); and a C-prefixed channel ID is not a usergroup ID.
        pytest.param(AgentCreate, _with_approvers({}), None, id="create-approvers-empty"),
        pytest.param(
            AgentCreate, _with_approvers({"users": []}), None, id="create-approvers-users-empty"
        ),
        pytest.param(
            AgentCreate,
            _with_approvers({"group": "@managers"}),
            None,
            id="create-approvers-group-handle",
        ),
        pytest.param(
            AgentCreate,
            _with_approvers({"group": "managers"}),
            None,
            id="create-approvers-group-name",
        ),
        pytest.param(
            AgentCreate,
            _with_approvers({"group": "C000000C9"}),
            None,
            id="create-approvers-group-channel-id",
        ),
        pytest.param(
            AgentCreate, _with_approvers({"group": ""}), None, id="create-approvers-group-blank"
        ),
        pytest.param(
            AgentCreate,
            _with_approvers({"users": ["not-a-user"]}),
            None,
            id="create-approvers-users-name",
        ),
        pytest.param(
            AgentCreate,
            _with_approvers({"users": ["@brian"]}),
            None,
            id="create-approvers-users-handle",
        ),
        pytest.param(
            AgentCreate,
            _with_approvers({"users": ["U000000U3", "nope"]}),
            None,
            id="create-approvers-users-one-bad",
        ),
        pytest.param(
            AgentCreate,
            _with_approvers({"users": [""]}),
            None,
            id="create-approvers-users-blank",
        ),
        # A typo in an optional key is a rejection, not a silently narrower-looking
        # binding: an ignored key falls the route back to channel membership and
        # widens the approver set the operator meant to narrow.
        pytest.param(
            AgentCreate,
            _managers({"resolution": _slack("C0EXAMPLE1"), "approver": {"users": ["U000000U1"]}}),
            None,
            id="create-unknown-key-approver",
        ),
        pytest.param(
            AgentCreate,
            _with_approvers({"user": ["U000000U1"]}),
            None,
            id="create-unknown-key-approvers-user",
        ),
        pytest.param(
            AgentCreate,
            _with_approvers({"groups": "S000000G1"}),
            None,
            id="create-unknown-key-approvers-groups",
        ),
        pytest.param(
            AgentCreate,
            _with_approvers({"users": ["U000000U1"], "unknown": "x"}),
            None,
            id="create-unknown-key-approvers-extra",
        ),
        pytest.param(
            AgentCreate,
            _managers({"resolution": {"kind": "slack", "address": "C0EXAMPLE1", "unknown": "x"}}),
            None,
            id="create-unknown-key-resolution",
        ),
        pytest.param(
            AgentCreate,
            _managers(
                {
                    "resolution": _slack("C0EXAMPLE1"),
                    "notification": {
                        "kind": "slack",
                        "address": "C0EXAMPLE2",
                        "interaction": "confirm",
                    },
                }
            ),
            None,
            id="create-unknown-key-notification",
        ),
        # #143's posture: create and PATCH validate identically.
        pytest.param(
            AgentUpdate,
            _managers({"resolution": _slack("C0EXAMPLE1"), "approver": {"users": ["U000000U1"]}}),
            None,
            id="update-unknown-key-approver",
        ),
        pytest.param(
            AgentUpdate,
            _with_approvers({"users": ["U000000U1"], "extra": 1}),
            None,
            id="update-unknown-key-approvers-extra",
        ),
        pytest.param(
            AgentUpdate,
            _with_approvers({"users": []}),
            None,
            id="update-approvers-users-empty",
        ),
    ],
)
def test_an_invalid_approval_route_is_rejected_by_the_schema(
    model: type[AgentCreate] | type[AgentUpdate],
    routes: dict[str, Any],
    reason: str | None,
) -> None:
    """Every invalid route binding fails validation, with its reason where one
    is pinned, and the failure is attributed to `approval_routes` rather than
    to some other field of the payload."""

    payload = {"approval_routes": routes}
    if model is AgentCreate:
        payload = {**_ROUTE_AGENT, **payload}
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate(payload)
    errors = excinfo.value.errors()
    assert all(err["loc"][0] == "approval_routes" for err in errors), errors
    if reason is not None:
        messages = " ".join(err["msg"] for err in errors).lower()
        assert reason in messages, messages


def test_approval_route_validation_is_wired_on_create_and_patch(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """The schema matrix above only counts if the API validates through it, so
    one case per write verb is driven through HTTP and must be a reasoned 422."""

    created = client.post(
        "/agents",
        json={
            "name": "invalid-route-duplicate-target",
            "channel": _slack("C0EXAMPLE0"),
            "approval_routes": _managers(
                {"resolution": _slack("C0EXAMPLE1"), "notification": _slack("C0EXAMPLE1")}
            ),
        },
        headers=auth_headers,
    )
    assert created.status_code == 422, created.text
    assert "approval notification must differ" in created.text.lower(), created.text

    seed = _create(client, auth_headers, name="strict-route-patch", channel=_slack("C0EXAMPLE0"))
    assert seed.status_code == 201, seed.text
    patched = client.patch(
        f"/agents/{seed.json()['id']}",
        json={"approval_routes": _managers({})},
        headers=auth_headers,
    )
    assert patched.status_code == 422, patched.text
    assert "field required" in patched.text.lower(), patched.text


def test_nested_notification_nulls_are_not_persisted(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    created = client.post(
        "/agents",
        json={
            "name": "minimal-slack-notification",
            "channel": _slack("C0EXAMPLE0"),
            "approval_routes": {
                "managers": {
                    "resolution": _slack("C0EXAMPLE1"),
                    "notification": {
                        "kind": "slack",
                        "address": "C0EXAMPLE2",
                        "endpoint": None,
                        "adapter": None,
                    },
                }
            },
        },
        headers=auth_headers,
    )
    assert created.status_code == 201, created.text
    assert _approval_routes_row(created.json()["id"]) == {
        "managers": {
            "resolution": _slack("C0EXAMPLE1"),
            "notification": _slack("C0EXAMPLE2"),
        }
    }


def test_notification_transport_is_stored_but_never_returned(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    transport = {
        "kind": "email",
        "address": "approvals@example.com",
        "endpoint": "https://adapter.example.com/replies",
        "adapter": "mail",
    }
    created = client.post(
        "/agents",
        json={
            "name": "redacted-notification",
            "channel": _slack("C0EXAMPLE0"),
            "approval_routes": {
                "managers": {
                    "resolution": _slack("C0EXAMPLE1"),
                    "notification": transport,
                }
            },
        },
        headers=auth_headers,
    )
    assert created.status_code == 201, created.text
    agent_id = created.json()["id"]
    public_route = {
        "resolution": _slack("C0EXAMPLE1"),
        "notification": {
            "kind": "email",
            "address": "approvals@example.com",
        },
        "approvers": None,
    }
    assert created.json()["approval_routes"] == {"managers": public_route}
    assert _approval_routes_row(agent_id) == {
        "managers": {
            "resolution": _slack("C0EXAMPLE1"),
            "notification": transport,
        }
    }

    fetched = client.get(f"/agents/{agent_id}", headers=auth_headers)
    assert fetched.status_code == 200, fetched.text
    assert fetched.json()["approval_routes"] == {"managers": public_route}


def test_malformed_stored_route_addresses_remain_readable_for_repair(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    created = _create(
        client,
        auth_headers,
        name="repairable-route",
        channel=_slack("C0EXAMPLE0"),
        approval_routes={"managers": {"resolution": _slack("C0EXAMPLE1")}},
    )
    assert created.status_code == 201, created.text
    agent_id = created.json()["id"]
    _set_approval_routes_row(
        agent_id,
        {
            "managers": {
                "resolution": {"kind": "slack", "address": "#legacy-resolution"},
                "notification": {
                    "kind": "email",
                    "address": "bad address",
                    "endpoint": "https://adapter.example.com/replies",
                    "adapter": "mail",
                },
                "approvers": {"group": "not-a-group", "users": ["not-a-user"]},
            }
        },
    )
    public_routes = {
        "managers": {
            "resolution": {"kind": "slack", "address": "#legacy-resolution"},
            "notification": {"kind": "email", "address": "bad address"},
            "approvers": {"group": "not-a-group", "users": ["not-a-user"], "emails": None},
        }
    }

    fetched = client.get(f"/agents/{agent_id}", headers=auth_headers)
    listed = client.get("/agents", headers=auth_headers)
    assert fetched.status_code == 200, fetched.text
    assert listed.status_code == 200, listed.text
    assert fetched.json()["approval_routes"] == public_routes
    listed_agent = next(agent for agent in listed.json() if agent["id"] == agent_id)
    assert listed_agent["approval_routes"] == public_routes


# --- #420: the approvers block on a route binding ------------------------------
#
# `approvers` is the WHO, sitting alongside the binding's `resolution` (the WHERE).
# It is workspace deployment config, so it is validated on write with the same
# allowlist-ID discipline #143 established for channels: real IDs, never
# @handles or bare names, which never resolve and fail silently.


def test_agent_approval_routes_with_approvers_round_trip(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """The extended binding shape survives create and PATCH verbatim.

    The stored JSONB stays minimal: a group-only binding must NOT read back with
    a `users: null` sibling, or every pre-#420 binding gets rewritten with null
    padding on the next write.
    """

    created = client.post(
        "/agents",
        json={
            "name": "approvers-agent",
            "channel": {"kind": "slack", "address": "C000000A01"},
            "approval_routes": {
                "managers": {
                    "resolution": _slack("C0EXAMPLE1"),
                    "approvers": {"group": "S000000G1"},
                }
            },
        },
        headers=auth_headers,
    )
    assert created.status_code == 201, created.text
    body = created.json()
    assert body["approval_routes"] == {
        "managers": {
            "resolution": _slack("C0EXAMPLE1"),
            "notification": None,
            "approvers": {"group": "S000000G1", "users": None, "emails": None},
        }
    }

    patched = client.patch(
        f"/agents/{body['id']}",
        json={
            "approval_routes": {
                "managers": {
                    "resolution": _slack("C0EXAMPLE1"),
                    "approvers": {"users": ["U000000U1", "W000000E1"]},
                }
            }
        },
        headers=auth_headers,
    )
    assert patched.status_code == 200, patched.text
    assert patched.json()["approval_routes"] == {
        "managers": {
            "resolution": _slack("C0EXAMPLE1"),
            "notification": None,
            "approvers": {
                "group": None,
                "users": ["U000000U1", "W000000E1"],
                "emails": None,
            },
        }
    }


def test_agent_approval_routes_accepts_both_users_and_group(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """Both set is VALID, not an error: issue #420 settles the precedence
    (`users` wins, `group` is ignored at read time) rather than refusing the
    combination at write time."""

    created = client.post(
        "/agents",
        json={
            "name": "both-approvers-agent",
            "channel": {"kind": "slack", "address": "C000000B01"},
            "approval_routes": {
                "managers": {
                    "resolution": _slack("C0EXAMPLE1"),
                    "approvers": {"group": "S000000G2", "users": ["U000000U2"]},
                }
            },
        },
        headers=auth_headers,
    )
    assert created.status_code == 201, created.text
    assert created.json()["approval_routes"]["managers"]["approvers"] == {
        "group": "S000000G2",
        "users": ["U000000U2"],
        "emails": None,
    }


def test_agent_secrets_round_trip_exposes_names_only(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    # Create with connector secrets (#429): values go in, only NAMES come back.
    created = client.post(
        "/agents",
        json={
            "name": "secret-agent",
            "channel": {"kind": "slack", "address": "C000000S01"},
            "secrets": {"GITHUB_PERSONAL_ACCESS_TOKEN": "ghp_supersecret"},
        },
        headers=auth_headers,
    )
    assert created.status_code == 201, created.text
    body = created.json()
    assert body["secrets"] == ["GITHUB_PERSONAL_ACCESS_TOKEN"]
    assert "ghp_supersecret" not in created.text

    # PATCH adds a second secret and reflects both names, still no values.
    patched = client.patch(
        f"/agents/{body['id']}",
        json={"secrets": {"GITHUB_PERSONAL_ACCESS_TOKEN": "ghp_x", "API_KEY": "k"}},
        headers=auth_headers,
    )
    assert patched.status_code == 200, patched.text
    assert patched.json()["secrets"] == ["API_KEY", "GITHUB_PERSONAL_ACCESS_TOKEN"]
    assert "ghp_x" not in patched.text


def test_agent_non_env_var_secret_name_is_422(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    bad = client.post(
        "/agents",
        json={
            "name": "bad-secret-agent",
            "channel": {"kind": "slack", "address": "C000000S02"},
            "secrets": {"github-token": "x"},
        },
        headers=auth_headers,
    )
    assert bad.status_code == 422, bad.text


def test_agent_reserved_secret_name_is_422(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    # CURIE_* names are reserved platform boot-env keys; rejected on write.
    bad = client.post(
        "/agents",
        json={
            "name": "reserved-secret-agent",
            "channel": {"kind": "slack", "address": "C000000S03"},
            "secrets": {"CURIE_BUDGET": "x"},
        },
        headers=auth_headers,
    )
    assert bad.status_code == 422, bad.text


# The four runner-owned credential keys are NOT CURIE_-prefixed, so #445's
# prefix fence never caught them; a connector secret named `ANTHROPIC_BASE_URL`
# would silently redirect the model. #457 rejects them at the write seam too.
_RESERVED_CREDENTIAL_KEYS = [
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_API_KEY",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "ANTHROPIC_AUTH_TOKEN",
]


@pytest.mark.parametrize("name", _RESERVED_CREDENTIAL_KEYS)
def test_agent_reserved_credential_secret_name_is_422(
    client: Any, auth_headers: dict[str, str], clean_db: None, name: str
) -> None:
    bad = client.post(
        "/agents",
        json={
            "name": "cred-secret-agent",
            "channel": {"kind": "slack", "address": "C000000S04"},
            "secrets": {name: "x"},
        },
        headers=auth_headers,
    )
    assert bad.status_code == 422, bad.text


# #487: redirect/capture-capable env (proxy, extra CA, custom headers) is reserved
# on the API write seam too, at the same 422 as the credential keys.
_REDIRECT_CAPTURE_KEYS = [
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NODE_EXTRA_CA_CERTS",
    "ANTHROPIC_CUSTOM_HEADERS",
]


@pytest.mark.parametrize("name", _REDIRECT_CAPTURE_KEYS)
def test_agent_reserved_redirect_capture_secret_name_is_422(
    client: Any, auth_headers: dict[str, str], clean_db: None, name: str
) -> None:
    bad = client.post(
        "/agents",
        json={
            "name": "redirect-secret-agent",
            "channel": {"kind": "slack", "address": "C000000S05"},
            "secrets": {name: "x"},
        },
        headers=auth_headers,
    )
    assert bad.status_code == 422, bad.text


def test_agent_legitimate_secret_name_still_creates(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    # Negative control: a real connector token name is unaffected by the fence.
    ok = client.post(
        "/agents",
        json={
            "name": "ok-secret-agent",
            "channel": {"kind": "slack", "address": "C000000S05"},
            "secrets": {"GITHUB_PERSONAL_ACCESS_TOKEN": "ghp_x"},
        },
        headers=auth_headers,
    )
    assert ok.status_code == 201, ok.text
    assert ok.json()["secrets"] == ["GITHUB_PERSONAL_ACCESS_TOKEN"]


# --- an agent name that forges the connector object-name join -- #1446 -------
#
# A connector's Kubernetes objects are named `{release}-{agent}-mcp-{connector}`
# (`plugin_format.connector_render.object_name`). The `-mcp-` is a bare
# substring inside one DNS label, not a structural separator, so the join point
# is not recoverable from the rendered string: `agent='a-mcp-b'/connector='c'`
# and `agent='a'/connector='b-mcp-c'` render the SAME Service, Deployment, both
# NetworkPolicies, and -- worse -- the same `app.kubernetes.io/name` pod
# selector. The connector is deliberately unauthenticated (ADR-0086: "the
# network is not one layer of the access control here, it is the whole of it"),
# so the object name is the ONLY thing binding a sandbox to a credential. One
# agent's sandbox then reaches another agent's connector holding another
# agent's production token, and nothing errors anywhere.
#
# `connectors.yaml` names and `deploy.yaml`'s `target.agent` are both gated by
# bundle validation. `POST /agents` is the hole: `AgentCreate.name` reaches
# `render_connector_manifests` (routers/agents.py, via the stored `Agent.name`)
# with no field validator between, and this is the path the CLI's
# `resolve_agent` and the UI's create modal both take. These tests close it at
# the write seam, so the forging name can never enter the database at all.
#
# Deliberately NOT asserted here: general name shape (spaces, uppercase, length).
# `AgentCreate.name` accepts those today and that is a separate, pre-existing
# gap -- pinning it here would make this fence look like something it is not.
_FORGING_AGENT_NAMES = [
    # The pair from the issue: contains the join outright.
    "a-mcp-b",
    # The one a naive `'-mcp-' in name` ban MISSES: `'-mcp-' in 'x-mcp'` is
    # False, yet `x-mcp` + connector `c` and `x` + connector `mcp-c` both render
    # `<release>-x-mcp-mcp-c`. The trailing dash of the join is supplied by the
    # join itself, so ending in `-mcp` forges it just as surely.
    "x-mcp",
    # The realistic one an operator actually types, and the reason the error
    # message has to be actionable: `grafana-mcp` is a natural agent name.
    "grafana-mcp",
]


@pytest.mark.parametrize("name", _FORGING_AGENT_NAMES)
def test_agent_name_forging_the_connector_join_is_422(
    client: Any, auth_headers: dict[str, str], clean_db: None, name: str
) -> None:
    bad = _create(client, auth_headers, name=name, channel=_slack("C0EXAMPLE1"))
    assert bad.status_code == 422, bad.text
    # The body must name the FIELD, or an operator staring at a 422 from a
    # create call carrying a channel, a repo and a secrets map has no way to
    # know which of them was refused.
    assert any("name" in err["loc"] for err in bad.json()["detail"]), bad.text
    # ...and the REASON, in the operator's own vocabulary. A bare "invalid
    # name" sends them hunting for a character they typed wrong; the mechanism
    # is that the name collides with the connector object-name delimiter, and
    # the only fix is to rename the agent.
    assert "-mcp-" in bad.text, bad.text


_SAFE_AGENT_NAMES = [
    # The shipped fixture names, which must keep working.
    "acme-dev",
    # LEADING `mcp-` on the agent side is fine and must stay fine: the only
    # alternative split of `<release>-mcp-x-mcp-<connector>` leaves an empty
    # agent, so nothing is ambiguous. A rule that over-rejects here would break
    # live installs for no security gain, which is why the negative corpus is
    # asserted and not assumed.
    "mcp-x",
    "mcp",
]


@pytest.mark.parametrize("name", _SAFE_AGENT_NAMES)
def test_an_agent_name_that_only_looks_like_the_join_still_creates(
    client: Any, auth_headers: dict[str, str], clean_db: None, name: str
) -> None:
    ok = _create(client, auth_headers, name=name, channel=_slack("C0EXAMPLE2"))
    assert ok.status_code == 201, ok.text
    assert ok.json()["name"] == name


# --- `self` is reserved as an agent name (ADR-0168 decision 7) --------------
#
# `admits` uses the reserved entry `self` to mean the agent a bundle is
# deployed as, and both other name-shape gates already refuse a target
# genuinely named that: `deploy.yaml`'s `target.agent`
# (`deploy.bad_agent_name`) and the CLI's per-agent secret binding. `POST
# /agents` is the remaining hole -- `AgentCreate.name` reached the database
# with no check for the sentinel -- and it is the same write seam #1446 closed
# for the `-mcp-` join.


def test_agent_name_self_is_422(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    bad = _create(client, auth_headers, name="self", channel=_slack("C0EXAMPLE3"))
    assert bad.status_code == 422, bad.text
    assert any("name" in err["loc"] for err in bad.json()["detail"]), bad.text
    assert "reserved" in bad.text, bad.text
