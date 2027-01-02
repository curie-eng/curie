"""Operator-facing sentences for factory terminus causes.

The API status comment and the worker Slack progress lane both import
``cause_text`` from here. The worker cannot import the API package.
"""

from __future__ import annotations

from .budget_stop import budget_stop
from .factory_draft import REVIEW_NOT_APPROVED

# A ticket settled by a person's answer with no code change (#6456). It is a
# completed outcome, never a failure.
SETTLED_NO_CHANGE = "settled_no_change"
PERSONAL_RESUME_RUNTIME_LIVE = "Curie is still stopping the previous run. Try again shortly."
PERSONAL_RESUME_STEPS = (
    "The owner can reconnect or replace the enrollment on the Claude plan page if needed. "
    "To resume, the owner can remove and reapply the issue's trigger label, or mention the app "
    "in the run's Slack thread if the run has an open pull request."
)

# What ``stop_cause`` narrows ``budget_exceeded`` to. They only select a sentence:
# the recorded cause, and every comparison with it, stays ``budget_exceeded``.
COST_LIMIT_REACHED = "budget_exceeded:cost"
OUTPUT_TOKEN_LIMIT_REACHED = "budget_exceeded:output_tokens"
# True with and without a pull request: the label starts the run over, or continues
# an open pull request (ADR 0208).
_LABEL_AGAIN = "then remove the factory label and add it again."

# The operator-facing sentence for each terminus cause (#3073). The raw code
# still appears on the comment, but never as its headline.
_CAUSE_TEXT = {
    "model_credit_exhausted": (
        "the model provider refused the request because the account has run "
        "out of credits. This may be temporary while other runs hold part of the "
        "balance; if it keeps happening, please add credits or raise the key's limit. To "
        "restart, please remove the factory label and add it again; the new run starts from "
        "the beginning."
    ),
    "model_usage_limited": (
        "the model provider's usage limit for this credential was reached; "
        "please add the label again after the limit resets."
    ),
    "model_credential_rejected": (
        "the model provider rejected the configured API key. Please check the model "
        "credential, then retry."
    ),
    "model_rate_limited": (
        "the model provider kept rate limiting the request. Please retry later or raise "
        "the provider limit."
    ),
    "model_error": "the model provider returned an error the run could not recover from.",
    "model_unreachable": (
        "the model provider could not be reached. Please check the runner's network path "
        "to the model endpoint, then retry."
    ),
    "budget_exceeded": (
        "the run reached a budget limit before it finished. Please raise the agent's budget, "
        f"{_LABEL_AGAIN}"
    ),
    COST_LIMIT_REACHED: (
        "the run reached its cost limit before it finished. Please raise the limit with "
        f"curie cluster budget <agent> --limit <usd>, {_LABEL_AGAIN}"
    ),
    OUTPUT_TOKEN_LIMIT_REACHED: (
        "the run reached its output token limit before it finished. Please raise the limit with "
        f"curie cluster budget <agent> --output-tokens <tokens>, {_LABEL_AGAIN}"
    ),
    "runner_timeout": "the run took longer than its time limit.",
    "sandbox_terminated": (
        "the sandbox terminated before the run finished. Please check the Kubernetes "
        "reason below, then retry after addressing the sandbox failure."
    ),
    "workspace_error": "the repository workspace could not be prepared for the run.",
    # Resource exhaustion the substrate positively identified (#5427). A clean
    # run retries automatically once the named limit delivered is larger.
    "sandbox_memory_exhausted": (
        "the runner ran out of memory. Please raise the agent's memory limit with "
        "curie cluster overrides <agent> --runner-resources; the automatic retry "
        "starts once the limit delivered to the sandbox is larger."
    ),
    "sandbox_storage_exhausted": (
        "the sandbox ran out of ephemeral storage. Please raise the agent's ephemeral-storage "
        "limit with curie cluster overrides <agent> --runner-resources; the automatic "
        "retry starts once the limit delivered to the sandbox is larger."
    ),
    "sandbox_scratch_exhausted": (
        "a sandbox scratch volume filled up. Please raise that volume's size limit in the "
        "chart's agentSandbox.resourceProfiles; the automatic retry starts once the "
        "size delivered to the sandbox is larger."
    ),
    "sandbox_node_disrupted": (
        "the Kubernetes node running the sandbox was disrupted. A run with no side "
        "effects is retried automatically."
    ),
    "history_capacity": (
        "conversation history capacity exceeded. Please raise api.transcriptMaxThreadBytes "
        "(TRANSCRIPT_MAX_THREAD_BYTES); a run with no side effects retries automatically "
        "once the cap is larger. If work may have happened, please inspect the result and retry."
    ),
    "runner_escalated": "the run stopped on an error and was handed to a person.",
    "runner_error": "the runner reported an error the run could not recover from.",
    "pull_request_not_adopted": (
        "an earlier pull request on this issue could not be continued. "
        "Please close or merge it, then add the label again."
    ),
    "unclassified": (
        "the run failed and Curie could not name a more specific cause. "
        "Please read the worker log for the provider message, then retry or hand it to a person."
    ),
    "max_turns": (
        "the run used its whole turn budget. Please raise worker.workItemMaxTurns "
        "(CURIE_WORK_ITEM_MAX_TURNS); a run with no side effects retries automatically "
        "once the budget is larger. If work may have happened, please inspect the result and retry."
    ),
    "runner_failed": "the run ended without a result.",
    "approval_create_failed": (
        "the publication request was refused, so no pull request was opened. "
        "Please read the details for the reason, fix it, then retry."
    ),
    "early_stop": "the agent stopped before doing any work on the issue.",
    "no_pull_request": "the run ended without publishing a pull request.",
    SETTLED_NO_CHANGE: (
        "a person's answer on the ticket settled it and nothing needs to change. "
        "Please close the ticket if that is right."
    ),
    # The question ending and its round cap (#5785).
    "questions_asked": (
        "the run posted its questions on the ticket and ended. Please answer in a plain comment on "
        "the ticket to start the next attempt."
    ),
    "question_rounds_exhausted": (
        "the ticket's three question rounds are used, so the run could not ask again. "
        "Please add the missing details to the ticket, then add the label again."
    ),
    "revision_unchanged": (
        "the existing pull request is unchanged because this revision published nothing."
    ),
    "execution_deadline": "the run did not finish before its deadline.",
    "capacity_wait_expired": "sandbox admission did not complete before the wait expired.",
    "maintenance_refused": "maintenance repair was refused before it started.",
    "retry_condition_expired": (
        "the automatic retry was still blocked on its named condition when its wait expired."
    ),
    "start_failed": "the sandbox did not start.",
    "owner_lost": "the worker running this request stopped responding.",
    # Personal Claude execution (#5377, ADR 0268 section 3).
    "enrollment_fenced": (
        "the run was stopped because its owner replaced or disconnected their personal "
        f"Claude enrollment. The work is kept. {PERSONAL_RESUME_STEPS}"
    ),
    "authentication_required": (
        "the owner's personal Claude grant was missing or refused by the model provider. "
        f"The work is kept. {PERSONAL_RESUME_STEPS}"
    ),
    "issue_cancelled": "the request was canceled.",
    "issue_deleted": "the tracker issue no longer exists.",
    "publication_denied": "a person denied the request to open the pull request.",
    "publication_expired": (
        "the request to open the pull request expired before anyone approved it."
    ),
    "publication_failed": (
        "publishing the pull request failed. A branch or pull request from this run may still "
        "exist; please check the repository before retrying."
    ),
    "publication_unrecorded": (
        "the agent tried to publish its change, but no valid publication was recorded. "
        "The Details line below gives the reason; the pull request, if any, is unchanged."
    ),
    # A policy refusal of the snapshot is terminal and buys no recovery (#5429).
    "publication_refused": (
        "publication policy refused the finished change, so no pull request was opened. "
        "Please read the details for the reason, fix it, then retry."
    ),
    # Publication recovery from a retained candidate (#5429).
    "publication_recovery_refused": (
        "Curie did not publish the retained change, because its base, its content or the "
        "current publication policy no longer allows it. No model ran and no pull request "
        "was opened. The Details line below gives the reason."
    ),
    "ci_failed": (
        "the pull request's checks still failed after 3 rounds of fixes. The pull "
        "request stays open for a person."
    ),
    "ci_timeout": (
        "the pull request's checks did not finish before the CI wait ran out. The "
        "pull request stays open."
    ),
    "ci_unverified": (
        "the pull request's CI could not be verified, so the run did not complete. "
        "The Reason line below says why. The pull "
        "request stays open; please check it yourself."
    ),
    "merge_conflict": (
        "the pull request has merge conflicts with its base branch, so GitHub ran "
        "no pull request checks. The pull request stays open; please resolve the conflicts "
        "to continue."
    ),
    "nightly_dispatch_refused": (
        "GitHub refused the nightly dispatch for this scheduled repair, so the repair "
        "could not be verified and the run did not complete. The factory GitHub App "
        "most likely lacks Actions: Read and write. Please raise that permission in the App "
        "settings, accept it on the installation, then retry. The pull request stays "
        "open; please check it yourself."
    ),
    "pr_closed": "a person closed the pull request without merging it during the CI wait.",
    "ci_fix_unpublished": (
        "a CI fix round ended without pushing a fix. The pull request stays open."
    ),
    # Both fix turns of a CI round were dead-lettered (#6545).
    "ci_fix_not_started": (
        "the pull request's checks still fail, and the automatic fix could not be run in two "
        "tries. The pull request stays open. Please ask for the fix in a comment on the pull "
        "request, or push a fix yourself."
    ),
    # A finished change that used up its reviews (ADR 0321).
    REVIEW_NOT_APPROVED: (
        "review did not approve the change, so it was opened as a draft pull request. "
        "The open findings are at the top of its description. Please fix them there, "
        "ask for the fix in a comment on the pull request, or close it."
    ),
    "scope_widened_after_decision": (
        "the cumulative CI repair scope exceeded what was authorized. "
        "No new revision was published, and the pull request stays open."
    ),
}


def stop_cause(cause: str | None, detail: str | None) -> str | None:
    """``cause``, narrowed to the limit ``detail`` names when a budget ended the run.

    Only for choosing a sentence below. Never store it or compare it with a
    recorded cause.
    """

    if cause != "budget_exceeded":
        return cause
    stop = budget_stop(detail)
    if stop is None:
        return cause
    return COST_LIMIT_REACHED if stop.limit == "cost" else OUTPUT_TOKEN_LIMIT_REACHED


def cause_text(cause: str) -> str:
    """A plain sentence for a terminus cause; unknown codes get a generic one."""

    return _CAUSE_TEXT.get(cause, "the run stopped for a reason Curie did not recognize.")


# The same causes for a Slack notice, which says what happened, then what to do,
# then gives the link. Only the causes with something clearer to say are here.
_NOTICE_TEXT = {
    "no_pull_request": "There's no pull request yet.",
    SETTLED_NO_CHANGE: (
        "Nothing needs to change; a person's answer on the ticket settled it."
    ),
    "model_credit_exhausted": (
        "This may clear up by itself once other runs finish. If it happens again, please add "
        "credits or raise the key's limit."
    ),
    "model_rate_limited": "This may clear up by itself after a while.",
    "runner_failed": "An internal error ended the run before it had a result.",
    "runner_timeout": "It reached the time limit before it finished.",
    "execution_deadline": "It reached the time limit before it finished.",
    "budget_exceeded": "It reached its budget for one run before it finished.",
    COST_LIMIT_REACHED: "It reached the cost limit for one run before it finished.",
    OUTPUT_TOKEN_LIMIT_REACHED: (
        "It reached the output token limit for one run before it finished."
    ),
    "ci_failed": "The pull request is open, but some checks still fail after 3 rounds of fixes.",
    "ci_timeout": "The pull request is open, but its checks did not finish in time.",
    "ci_unverified": "The pull request is open, but its checks could not be confirmed.",
    "ci_fix_unpublished": (
        "The pull request is open, but a failing check could not be fixed automatically."
    ),
    "ci_fix_not_started": (
        "The pull request is open, but its checks still fail, and the automatic fix could not "
        "be run."
    ),
    "merge_conflict": "The pull request is open, but it conflicts with its base branch.",
    REVIEW_NOT_APPROVED: (
        "A draft pull request is open, but review did not approve it. The open findings are at "
        "the top of its description."
    ),
    "question_rounds_exhausted": (
        "All three rounds of questions are used, and the ticket still needs more detail."
    ),
}
# The first line of a notice, when it is not the general one.
NOTICE_HEADLINES = {
    SETTLED_NO_CHANGE: "This ticket is settled.",
    "model_credit_exhausted": "This run is paused because the model account is low on credit.",
    "model_rate_limited": "This run is paused because the model provider is limiting requests.",
}
_RESTART = (
    "To restart, please remove the factory label from the ticket and add it back. The run will "
    "start from the beginning"
)
_RAISE_AND_LABEL = (
    "Please ask an administrator to raise the limit, then remove the factory label from the "
    "ticket and add it back"
)
# What to do on the ticket, and what to do on the pull request, without the final
# punctuation: a link follows when the message may show one.
NOTICE_TICKET_ASKS = {
    "model_credit_exhausted": _RESTART,
    "model_rate_limited": _RESTART,
    "budget_exceeded": _RAISE_AND_LABEL,
    COST_LIMIT_REACHED: _RAISE_AND_LABEL,
    OUTPUT_TOKEN_LIMIT_REACHED: _RAISE_AND_LABEL,
    "question_rounds_exhausted": (
        "Please add the missing details to the ticket, then add the factory label again"
    ),
}
# The causes whose text asks for the factory label again: the notice's own ask above,
# or the sentence it takes from the ticket. A mention in the run's thread restarts
# them too. Not ``pull_request_not_adopted``: a run with a pull request is never
# started over.
RESTART_CAUSES = frozenset({*NOTICE_TICKET_ASKS, "model_usage_limited"})
_RAISE_AND_COMMENT = (
    "Please ask an administrator to raise the limit, then ask for the rest in a comment on the "
    "pull request"
)
NOTICE_PULL_REQUEST_ASKS = {
    # These are also ticket asks: a budget can end a run before or after its pull request.
    "budget_exceeded": _RAISE_AND_COMMENT,
    COST_LIMIT_REACHED: _RAISE_AND_COMMENT,
    OUTPUT_TOKEN_LIMIT_REACHED: _RAISE_AND_COMMENT,
    "ci_failed": "Please take a look at the pull request",
    "ci_timeout": "Please take a look at the pull request",
    "ci_unverified": "Please check them before you merge the pull request",
    "ci_fix_unpublished": "Please take a look at the pull request",
    "ci_fix_not_started": "Please ask for the fix in a comment on the pull request",
    "merge_conflict": "Please resolve the conflict on the pull request",
    REVIEW_NOT_APPROVED: (
        "Please fix them there, ask for the fix in a comment on the pull request, or close it"
    ),
}


def notice_cause_text(cause: str) -> str:
    """What happened, for a Slack notice; the ticket's sentence when there is no clearer one."""

    if cause in _NOTICE_TEXT:
        return _NOTICE_TEXT[cause]
    # Outside the ticket, "below" means the ticket.
    return f"Reason: {cause_text(cause).replace(' below', ' on the ticket')}"
