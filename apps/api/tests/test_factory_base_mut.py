"""Mutation-focused coverage for the factory base module.

Every assertion here pins a literal, a branch or a call argument that the
existing vector tests leave unaudited, so a flipped operator, a changed
constant or an emptied message in ``factory_base`` is caught.
"""

from __future__ import annotations

from typing import Any

import pytest
from curie_api.factory_base import (
    REFUSAL_MARKER,
    BaseChoice,
    BaseRefusal,
    ResolvedBase,
    _default,
    _named,
    _single_base,
    bases_for,
    choose_base,
    comment_refusal,
    refusal_body,
    resolve_base,
)
from curie_api.forges.config import RepositoryBindingConfig
from curie_api.forges.errors import Unavailable
from curie_api.forges.types import (
    ReplyTarget,
    RepositoryRef,
    TrackerIssueRef,
)
from curie_api.github_review_events import FeedbackUnavailable


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def _policy(
    bases: tuple[str, ...] = (), *, default_base: str | None = None
) -> RepositoryBindingConfig:
    return RepositoryBindingConfig.model_validate(
        {
            "alias": "example",
            "code_host": "example-code",
            "project_id": "4401",
            "path": "acme-corp/acme-bot",
            "bases": bases,
            "default_base": default_base,
        }
    )


def _repository() -> RepositoryRef:
    return RepositoryRef("github", "github.example", "4401", "acme-corp/acme-bot")


def _issue() -> TrackerIssueRef:
    return TrackerIssueRef("github", "github.example", "4401", "77", display_key="acme-bot#77")


class _CodeHost:
    def __init__(self, *, commit: str | None = None, error: BaseException | None = None) -> None:
        self.commit = commit
        self.error = error
        self.calls: list[tuple[RepositoryRef, str]] = []

    async def branch_head(self, repository: RepositoryRef, branch: str) -> str | None:
        self.calls.append((repository, branch))
        if self.error is not None:
            raise self.error
        return self.commit


class _Comments:
    def __init__(self, *, error: BaseException | None = None) -> None:
        self.error = error
        self.calls: list[tuple[ReplyTarget, str, str]] = []

    async def upsert_marked(self, target: ReplyTarget, marker: str, body: str) -> Any:
        self.calls.append((target, marker, body))
        if self.error is not None:
            raise self.error
        return None


def test_refusal_marker_is_the_core_owned_text() -> None:
    assert REFUSAL_MARKER == "curie-factory-base-refusal"


def test_bases_for_returns_the_same_policy_only_when_it_lists_bases() -> None:
    listed = _policy(("main", "next"))
    empty = _policy()

    assert bases_for(None) is None
    assert bases_for(empty) is None
    assert bases_for(listed) is listed
    assert isinstance(bases_for(listed), RepositoryBindingConfig)


def test_named_strips_the_exact_prefix_and_ignores_other_labels() -> None:
    assert _named({"base:main", "factory", "base:next", "basex:foo"}) == {"main", "next"}
    assert _named({"base:", "factory"}) == {""}
    assert _named({"basebase:main", "base"}) == set()
    assert _named(set()) == set()


def test_default_prefers_the_binding_override_then_the_repository() -> None:
    assert _default(None, "main") == "main"
    assert _default(None, None) is None
    assert _default(_policy(("*",)), "main") == "main"
    assert _default(_policy(("*",), default_base="release/1.0"), "main") == "release/1.0"
    assert _default(_policy(("*",), default_base="release/1.0"), None) == "release/1.0"


def test_single_base_takes_the_named_branch_else_the_default() -> None:
    assert _single_base({"next"}, _policy(("*",)), "main") == "next"
    assert _single_base(set(), _policy(("*",)), "main") == "main"
    assert _single_base(set(), _policy(("*",), default_base="release/1.0"), "main") == "release/1.0"
    assert _single_base(set(), None, None) is None


def test_conflict_message_lists_sorted_branch_labels_and_short_circuits() -> None:
    refused = choose_base({"base:zeta", "base:alpha", "factory"}, None, "main")

    assert isinstance(refused, BaseRefusal)
    assert refused == BaseRefusal(
        "base_conflict",
        "the issue has more than one base label (`base:alpha`, `base:zeta`)",
    )


def test_conflict_is_raised_before_allowance_even_with_no_binding() -> None:
    refused = choose_base({"base:main", "base:next"}, None, "main")

    assert isinstance(refused, BaseRefusal)
    assert refused.code == "base_conflict"
    assert refused.reason == "the issue has more than one base label (`base:main`, `base:next`)"


def test_a_missing_repository_default_asks_again_with_the_named_code() -> None:
    with pytest.raises(FeedbackUnavailable) as unavailable:
        choose_base(set(), None, None)

    assert unavailable.value.code == "repository_unavailable"
    assert str(unavailable.value) == "repository_unavailable"


def test_an_empty_labelled_branch_is_refused_not_treated_as_absent() -> None:
    chosen = choose_base({"base:"}, None, "main")

    assert isinstance(chosen, BaseRefusal)
    assert chosen.code == "base_not_allowed"
    assert chosen.reason == "base `` is not an allowed base for this deployment"


def test_an_empty_repository_default_is_refused_not_treated_as_absent() -> None:
    chosen = choose_base(set(), None, "")

    assert isinstance(chosen, BaseRefusal)
    assert chosen.code == "base_not_allowed"
    assert chosen.reason == "base `` is not an allowed base for this deployment"


def test_label_source_and_default_source_are_labeled_precisely() -> None:
    policy = _policy(("*",), default_base="release/1.0")

    assert choose_base({"base:main"}, policy, "main") == BaseChoice("main", "label")
    assert choose_base({"factory"}, policy, "main") == BaseChoice("release/1.0", "default")


@pytest.mark.parametrize("policy", [None, _policy()])
def test_no_label_and_no_bases_takes_the_repository_default(
    policy: RepositoryBindingConfig | None,
) -> None:
    assert choose_base(set(), policy, "main") == BaseChoice("main", "default")
    assert choose_base({"factory"}, policy, "release/9.0") == BaseChoice("release/9.0", "default")


def test_refused_branch_message_names_the_code_span_branch() -> None:
    chosen = choose_base({"base:next"}, _policy(("main",)), "main")

    assert isinstance(chosen, BaseRefusal)
    assert chosen.code == "base_not_allowed"
    assert chosen.reason == "base `next` is not an allowed base for this deployment"


@pytest.mark.anyio
async def test_resolve_base_returns_a_choice_refusal_without_reading() -> None:
    host = _CodeHost(commit="deadbeef")

    result = await resolve_base(
        policy=None,
        labels={"base:main", "base:next"},
        default_branch="main",
        code_host=host,  # type: ignore[arg-type]
        repository=_repository(),
    )

    assert isinstance(result, BaseRefusal)
    assert result.code == "base_conflict"
    assert host.calls == []


@pytest.mark.anyio
async def test_resolve_base_reads_the_chosen_label_branch_from_the_given_repository() -> None:
    host = _CodeHost(commit="abc123")
    repository = _repository()

    result = await resolve_base(
        policy=_policy(("*",)),
        labels={"base:release/1.0", "factory"},
        default_branch="main",
        code_host=host,  # type: ignore[arg-type]
        repository=repository,
    )

    assert result == ResolvedBase("release/1.0", "label", "abc123")
    assert host.calls == [(repository, "release/1.0")]


@pytest.mark.anyio
async def test_resolve_base_reads_the_binding_default_and_marks_the_source() -> None:
    host = _CodeHost(commit="c0ffee")
    repository = _repository()

    result = await resolve_base(
        policy=_policy(("*",), default_base="release/2.0"),
        labels={"factory"},
        default_branch="main",
        code_host=host,  # type: ignore[arg-type]
        repository=repository,
    )

    assert result == ResolvedBase("release/2.0", "default", "c0ffee")
    assert host.calls == [(repository, "release/2.0")]


@pytest.mark.anyio
async def test_resolve_base_ignores_a_policy_with_no_bases() -> None:
    host = _CodeHost(commit="abc123")

    result = await resolve_base(
        policy=_policy(),
        labels={"base:next"},
        default_branch="main",
        code_host=host,  # type: ignore[arg-type]
        repository=_repository(),
    )

    assert isinstance(result, BaseRefusal)
    assert result.code == "base_not_allowed"
    assert host.calls == []


@pytest.mark.anyio
async def test_resolve_base_without_a_binding_reads_the_repository_default() -> None:
    host = _CodeHost(commit="feedface")
    repository = _repository()

    result = await resolve_base(
        policy=None,
        labels={"factory"},
        default_branch="main",
        code_host=host,  # type: ignore[arg-type]
        repository=repository,
    )

    assert result == ResolvedBase("main", "default", "feedface")
    assert host.calls == [(repository, "main")]


@pytest.mark.anyio
async def test_resolve_base_missing_branch_refusal_names_the_branch() -> None:
    host = _CodeHost(commit=None)

    result = await resolve_base(
        policy=_policy(("*",)),
        labels={"base:release/1.0"},
        default_branch="main",
        code_host=host,  # type: ignore[arg-type]
        repository=_repository(),
    )

    assert result == BaseRefusal(
        "base_missing",
        "base `release/1.0` does not exist in the repository",
    )


@pytest.mark.anyio
async def test_resolve_base_forge_error_becomes_base_unavailable_without_cause() -> None:
    host = _CodeHost(error=Unavailable("transport"))

    with pytest.raises(FeedbackUnavailable) as unavailable:
        await resolve_base(
            policy=_policy(("*",)),
            labels={"base:main"},
            default_branch="main",
            code_host=host,  # type: ignore[arg-type]
            repository=_repository(),
        )

    assert unavailable.value.code == "base_unavailable"
    assert str(unavailable.value) == "base_unavailable"
    assert unavailable.value.__cause__ is None
    assert unavailable.value.__suppress_context__ is True


@pytest.mark.anyio
async def test_resolve_base_lets_non_forge_errors_propagate() -> None:
    host = _CodeHost(error=RuntimeError("boom"))

    with pytest.raises(RuntimeError, match="boom"):
        await resolve_base(
            policy=_policy(("*",)),
            labels={"base:main"},
            default_branch="main",
            code_host=host,  # type: ignore[arg-type]
            repository=_repository(),
        )


def test_refusal_body_is_the_exact_fixed_paragraph() -> None:
    assert refusal_body(BaseRefusal("base_missing", "base `next` does not exist")) == (
        "Curie refused this base selection: base `next` does not exist. Fix the `base:` label"
        " or the deployment's allowed bases. Queued work retries on a later pass; after a run"
        " finishes, re-add the factory label to request another attempt."
    )


@pytest.mark.anyio
async def test_comment_refusal_upserts_the_marker_and_exact_body() -> None:
    comments = _Comments()
    issue = _issue()
    refusal = BaseRefusal("base_conflict", "two labels")

    await comment_refusal(comments, issue, refusal)  # type: ignore[arg-type]

    expected_target = ReplyTarget.on_issue(issue)
    assert comments.calls == [(expected_target, REFUSAL_MARKER, refusal_body(refusal))]
    target = comments.calls[0][0]
    assert target.kind == "issue"
    assert target.issue == issue
    assert target.pull_request is None
    assert target.thread_id is None


@pytest.mark.anyio
async def test_comment_refusal_forge_error_becomes_base_refusal_unavailable() -> None:
    comments = _Comments(error=Unavailable("transport"))

    with pytest.raises(FeedbackUnavailable) as unavailable:
        await comment_refusal(comments, _issue(), BaseRefusal("base_missing", "x"))

    assert unavailable.value.code == "base_refusal_unavailable"
    assert str(unavailable.value) == "base_refusal_unavailable"
    assert unavailable.value.__cause__ is None
    assert unavailable.value.__suppress_context__ is True


@pytest.mark.anyio
async def test_comment_refusal_lets_non_forge_errors_propagate() -> None:
    comments = _Comments(error=ValueError("bad target"))

    with pytest.raises(ValueError, match="bad target"):
        await comment_refusal(comments, _issue(), BaseRefusal("base_missing", "x"))
