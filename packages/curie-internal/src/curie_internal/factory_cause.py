"""Operator-facing sentences for factory terminus causes.

The API status comment and the worker Slack progress lane both import
``cause_text`` from here. The worker cannot import the API package.
"""

from __future__ import annotations

PERSONAL_RESUME_RUNTIME_LIVE = "Curie is still stopping the previous run. Try again shortly."
PERSONAL_RESUME_STEPS = (
    "The owner can reconnect or replace the enrollment on the Claude plan page if needed. "
    "To resume, the owner can remove and reapply the issue's trigger label, or mention the app "
    "in the run's Slack thread if the run has an open pull request."
)

# The operator-facing sentence for each terminus cause (#3073). The raw code
# still appears on the comment, but never as its headline.
_CAUSE_TEXT = {
    "model_credit_exhausted": (
        "the model provider refused the request because the account has run "
        "out of credits. This may be temporary while other runs hold part of the "
        "balance; if it keeps happening, add credits or raise the key's limit. To "
        "restart, remove the factory label and add it again; the new run starts from "
        "the beginning."
    ),
    "model_usage_limited": (
        "the model provider's usage limit for this credential was reached; "
        "re-add the label after the limit resets."
    ),
    "model_credential_rejected": (
        "the model provider rejected the configured API key. Check the model "
        "credential, then retry."
    ),
    "model_rate_limited": (
        "the model provider kept rate limiting the request. Retry later or raise "
        "the provider limit."
    ),
    "model_error": "the model provider returned an error the run could not recover from.",
    "model_unreachable": (
        "the model provider could not be reached. Check the runner's network path "
        "to the model endpoint, then retry."
    ),
    "budget_exceeded": "the run reached a budget limit before it finished.",
    "runner_timeout": "the run took longer than its time limit.",
    "sandbox_terminated": (
        "the sandbox terminated before the run finished. Check the Kubernetes "
        "reason below, then retry after addressing the sandbox failure."
    ),
    "workspace_error": "the repository workspace could not be prepared for the run.",
    # Resource exhaustion the substrate positively identified (#5427). A clean
    # run retries automatically once the named limit delivered is larger.
    "sandbox_memory_exhausted": (
        "the runner ran out of memory. Raise the agent's memory limit with "
        "curie cluster overrides <agent> --runner-resources; the automatic retry "
        "starts once the limit delivered to the sandbox is larger."
    ),
    "sandbox_storage_exhausted": (
        "the sandbox ran out of ephemeral storage. Raise the agent's ephemeral-storage "
        "limit with curie cluster overrides <agent> --runner-resources; the automatic "
        "retry starts once the limit delivered to the sandbox is larger."
    ),
    "sandbox_scratch_exhausted": (
        "a sandbox scratch volume filled up. Raise that volume's size limit in the "
        "chart's agentSandbox.resourceProfiles; the automatic retry starts once the "
        "size delivered to the sandbox is larger."
    ),
    "sandbox_node_disrupted": (
        "the Kubernetes node running the sandbox was disrupted. A run with no side "
        "effects is retried automatically."
    ),
    "history_capacity": (
        "conversation history capacity exceeded. Raise api.transcriptMaxThreadBytes "
        "(TRANSCRIPT_MAX_THREAD_BYTES); a run with no side effects retries automatically "
        "once the cap is larger. If work may have happened, inspect the result and retry."
    ),
    "runner_escalated": "the run stopped on an error and was handed to a person.",
    "runner_error": "the runner reported an error the run could not recover from.",
    "pull_request_not_adopted": (
        "an earlier pull request on this issue could not be continued. "
        "A person should close or merge it, then re-add the label."
    ),
    "unclassified": (
        "the run failed and Curie could not name a more specific cause. "
        "Read the worker log for the provider message, then retry or hand it to a person."
    ),
    "max_turns": (
        "the run used its whole turn budget. Raise worker.workItemMaxTurns "
        "(CURIE_WORK_ITEM_MAX_TURNS); a run with no side effects retries automatically "
        "once the budget is larger. If work may have happened, inspect the result and retry."
    ),
    "runner_failed": "the run ended without a result.",
    "approval_create_failed": (
        "the publication request was refused, so no pull request was opened. "
        "Read the details for the reason, fix it, then retry."
    ),
    "early_stop": "the agent stopped before doing any work on the issue.",
    "no_pull_request": "the run ended without publishing a pull request.",
    # The question ending and its round cap (#5785).
    "questions_asked": (
        "the run posted its questions on the ticket and ended. Answer in a plain comment on "
        "the ticket to start the next attempt."
    ),
    "question_rounds_exhausted": (
        "the ticket's three question rounds are used, so the run could not ask again. "
        "Make the ticket buildable, then re-add the label."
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
    "issue_cancelled": "the request was cancelled.",
    "issue_deleted": "the tracker issue no longer exists.",
    "publication_denied": "a person denied the request to open the pull request.",
    "publication_expired": (
        "the request to open the pull request expired before anyone approved it."
    ),
    "publication_failed": (
        "publishing the pull request failed. A branch or pull request from this run may still "
        "exist; check the repository before retrying."
    ),
    "publication_unrecorded": (
        "the agent tried to publish its change, but no valid publication was recorded. "
        "The Details line below gives the reason; the pull request, if any, is unchanged."
    ),
    # A policy refusal of the snapshot is terminal and buys no recovery (#5429).
    "publication_refused": (
        "publication policy refused the finished change, so no pull request was opened. "
        "Read the details for the reason, fix it, then retry."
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
        "request stays open; check it yourself."
    ),
    "merge_conflict": (
        "the pull request has merge conflicts with its base branch, so GitHub ran "
        "no pull request checks. The pull request stays open; resolve the conflicts "
        "to continue."
    ),
    "nightly_dispatch_refused": (
        "GitHub refused the nightly dispatch for this scheduled repair, so the repair "
        "could not be verified and the run did not complete. The factory GitHub App "
        "most likely lacks Actions: Read and write. Raise that permission in the App "
        "settings, accept it on the installation, then retry. The pull request stays "
        "open; check it yourself."
    ),
    "pr_closed": "a person closed the pull request without merging it during the CI wait.",
    "ci_fix_unpublished": (
        "a CI fix round ended without pushing a fix. The pull request stays open."
    ),
    "scope_widened_after_decision": (
        "the cumulative CI repair scope exceeded what was authorized. "
        "No new revision was published, and the pull request stays open."
    ),
}


def cause_text(cause: str) -> str:
    """A plain sentence for a terminus cause; unknown codes get a generic one."""

    return _CAUSE_TEXT.get(cause, "the run stopped for a reason Curie did not recognize.")


# How Curie says a cause to a person in Slack, where it speaks as a teammate.
# Only the causes with something shorter or kinder to say are here.
_CHAT_TEXT = {
    "no_pull_request": "I couldn't finish it, so there's no pull request yet.",
    "model_credit_exhausted": (
        "Our model account doesn't have enough credit right now. That can clear up by itself "
        "when other runs finish. If it keeps happening, please add credits or raise the key's "
        "limit. To start me again, remove the factory label and add it back. I'll begin from "
        "the start."
    ),
    "model_rate_limited": (
        "The model provider kept asking me to slow down. Please start me again in a little while."
    ),
    "runner_failed": "Something went wrong on my side, and I ended without a result.",
    "runner_timeout": "I ran out of time before I could finish.",
    "execution_deadline": "I ran out of time before I could finish.",
    "budget_exceeded": "I reached my budget before I could finish.",
    "ci_failed": "I opened a pull request, but its checks still fail after 3 rounds of fixes.",
    "ci_timeout": "I opened a pull request, but its checks took longer than I could wait.",
    "ci_unverified": (
        "I opened a pull request, but I couldn't confirm its checks. Could you take a look?"
    ),
    "ci_fix_unpublished": "I opened a pull request, but I couldn't fix a failing check.",
    "merge_conflict": (
        "My pull request conflicts with its base branch. Once the conflict is resolved, its "
        "checks can run."
    ),
    "question_rounds_exhausted": (
        "I've asked three rounds of questions, and I still can't build this. Could you add what's "
        "missing to the ticket and put the label back?"
    ),
}


def chat_cause_text(cause: str) -> str:
    """A cause as Curie says it in Slack; the ticket's sentence when there is no other one."""

    if cause in _CHAT_TEXT:
        return _CHAT_TEXT[cause]
    # Outside the ticket, "below" means the ticket.
    return f"This is what happened: {cause_text(cause).replace(' below', ' on the ticket')}"
