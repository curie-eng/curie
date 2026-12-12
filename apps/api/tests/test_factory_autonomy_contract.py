"""The factory autonomy contract shapes: frozen, with the closed value sets the design names."""

from __future__ import annotations

import dataclasses
from typing import get_args
from uuid import uuid4

import pytest
from curie_api import factory_autonomy as fa
from curie_api.forges.types import Actor, RepositoryRef

REPO = RepositoryRef(kind="github", host="github.com", project_id="1", path="o/r")
ACTOR = Actor(id="1", login="a")
DECISION = fa.Decision(
    work_item_id=uuid4(),
    question_id=uuid4(),
    question_version=1,
    choice="once",
    displayed_level=fa.AutonomyLevel.GUIDED,
    actor=ACTOR,
    receipt=fa.DecisionReceipt(surface="github", source_id="x"),
)
WRAPPER = fa.WrapperRun(workflow_id=1, run_id=2, attempt=1, cron="0 6 * * *")
CHILD = fa.ChildRun(workflow_id=3, run_id=4, attempt=1)
TEST = fa.FailingTest(job="unit", assertion="test_a")
NIGHTLY = fa.FullNightly(
    workflow_id=3,
    run_id=5,
    attempt=1,
    head_sha="abc",
    origin="scheduled_wrapper",
    conclusion="failure",
    required_job="failure",
    failed_jobs=("unit",),
)
ALWAYS_DECISION = dataclasses.replace(DECISION, choice="always")
ONCE = fa.AllowedOnce(decision=DECISION)


def _frozen_instances() -> list[object]:
    return [
        WRAPPER,
        fa.ScheduledSource(
            workflow=fa.BoundWorkflow(repository=REPO, workflow_id=1),
            cron="0 6 * * *",
            target_ref="refs/heads/next",
            child_workflow_id=3,
            job="unit",
            test_step="Run tests",
        ),
        fa.ScheduledExclusion(repository=REPO, wrapper_run_id=2, reason="no_child"),
        fa.ScheduledAdmission(
            repository=REPO,
            wrapper=WRAPPER,
            target_ref="refs/heads/next",
            child=CHILD,
            head_sha="abc",
            failing_test=TEST,
            work_item_key="k",
        ),
        ONCE,
        fa.AlwaysAllowed(decision=ALWAYS_DECISION, policy_version=2),
        fa.DecisionRefused(reason="actor_not_eligible"),
        fa.DecisionStale(question_version=1, required_level="unknown"),
        fa.DecisionSuperseded(by=ONCE),
        NIGHTLY,
        fa.Verification(
            head_sha="abc",
            run_id=1,
            job_id=2,
            attempt=1,
            original_assertion="failed",
            full_nightly=NIGHTLY,
        ),
    ]


@pytest.mark.parametrize("obj", _frozen_instances(), ids=lambda o: type(o).__name__)
def test_contract_shapes_are_frozen(obj: object) -> None:
    field = dataclasses.fields(obj)[0].name  # type: ignore[arg-type]
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(obj, field, None)


def test_exclusion_reasons_are_the_closed_set() -> None:
    assert get_args(fa.ExclusionReason.__value__) == (
        "not_scheduled",
        "wrapper_rerun",
        "cron_not_selected",
        "wrong_branch",
        "no_child",
        "job_not_failed",
        "failed_before_tests",
        "no_assertion",
        "too_many_failures",
        "already_fixed",
        "unresolved",
    )


def test_decision_result_covers_the_five_outcomes() -> None:
    assert set(get_args(fa.DecisionResult.__value__)) == {
        fa.AllowedOnce,
        fa.AlwaysAllowed,
        fa.DecisionRefused,
        fa.DecisionStale,
        fa.DecisionSuperseded,
    }


def test_decision_displays_unknown_like_a_stale_answer() -> None:
    """Unknown scope offers "allow once", so an answer may carry the unknown level."""

    fields = {f.name: f.type for f in dataclasses.fields(fa.Decision)}
    stale = {f.name: f.type for f in dataclasses.fields(fa.DecisionStale)}
    assert fields["displayed_level"] == stale["required_level"]
    assert set(get_args(fields["displayed_level"])) == {
        fa.AutonomyLevel,
        get_args(stale["required_level"])[1],
    }
    unknown = dataclasses.replace(DECISION, displayed_level="unknown")
    assert fa.AllowedOnce(decision=unknown).decision.displayed_level == "unknown"


def test_refusal_reasons_and_nightly_literals() -> None:
    def literal(cls: type, name: str) -> tuple[object, ...]:
        return get_args({f.name: f.type for f in dataclasses.fields(cls)}[name])

    assert literal(fa.DecisionRefused, "reason") == (
        "actor_not_eligible",
        "authority_unavailable",
        "choice_not_offered",
    )
    assert literal(fa.FullNightly, "origin") == ("factory_dispatch", "scheduled_wrapper")
    assert literal(fa.FullNightly, "required_job") == ("success", "failure", "skipped", "missing")
    assert literal(fa.FullNightly, "conclusion") == ("success", "failure", "incomplete")


def test_verification_full_nightly_is_required_and_optional_valued() -> None:
    names = [f.name for f in dataclasses.fields(fa.Verification)]
    assert names[-1] == "full_nightly"
    with pytest.raises(TypeError):
        fa.Verification(  # type: ignore[call-arg]
            head_sha="a", run_id=1, job_id=2, attempt=1, original_assertion="passed"
        )
    assert fa.Verification("a", 1, 2, 1, "passed", None).full_nightly is None


def test_scheduled_admission_carries_wrapper_and_target() -> None:
    adm = _frozen_instances()[3]
    assert isinstance(adm, fa.ScheduledAdmission)
    assert adm.wrapper.cron == "0 6 * * *" and adm.target_ref == "refs/heads/next"


def test_admission_refuses_a_wrapper_rerun() -> None:
    rerun = dataclasses.replace(WRAPPER, attempt=2)
    with pytest.raises(ValueError, match="wrapper_rerun"):
        fa.ScheduledAdmission(
            repository=REPO,
            wrapper=rerun,
            target_ref="refs/heads/next",
            child=CHILD,
            head_sha="abc",
            failing_test=TEST,
            work_item_key="k",
        )


def test_allowed_once_requires_choice_once() -> None:
    with pytest.raises(ValueError, match="AllowedOnce"):
        fa.AllowedOnce(decision=ALWAYS_DECISION)


def test_always_allowed_requires_choice_always() -> None:
    with pytest.raises(ValueError, match="AlwaysAllowed"):
        fa.AlwaysAllowed(decision=DECISION, policy_version=1)


def test_verification_requires_full_nightly_on_the_same_head() -> None:
    other = dataclasses.replace(NIGHTLY, head_sha="different")
    with pytest.raises(ValueError, match="head_sha"):
        fa.Verification("abc", 1, 2, 1, "failed", other)


def test_superseded_wraps_the_winning_decision() -> None:
    assert fa.DecisionSuperseded(by=ONCE).by is ONCE
    assert fa.DecisionStale(2, fa.AutonomyLevel.TRUSTED) != fa.DecisionStale(2, "unknown")
