# 324. One factory ticket has one cost limit and keeps its work when it stops

Date: 2026-12-31

Status: Draft

This Draft authorizes no implementation. If accepted, it would partly amend two records:

1. [ADR 0269](0269-factory-failure-retries-share-a-bounded-fresh-request-allowance.md), "Request identity, allowance and time", clause 6: there would be a dollar limit per ticket. Its two automatic retries stay, and a stop at a cost limit still gets none.
2. [ADR 0251](0251-a-failed-factory-run-keeps-a-private-recovery-checkpoint-that-only-explicit-restoration-reads.md), section 1 (24 hours), the section 7 capture and section 8 (who may restore): only for a stop at this limit, as clauses 5 and 6 below say.

[ADR 0214](0214-one-factory-agent-serves-every-github-repository-bound-to-it.md) clause 6 speaks of a daily budget that an agent's repositories share. No such budget exists in the code. This record doesn't add one.

## Context

The dollar limit of today covers one run. A new label, a retry, a CI fix or a comment on the pull request starts from zero, so a ticket has no limit at all. That limit also uses the agent SDK's own price guess. The SDK gives every model it doesn't know the same price, which is many times too high for cheap models and too low for expensive ones.

We read the cost lines on public tickets of this repository from 2026-12-15 on: 50 tickets, 95 runs, 238 USD.

| | Median | 90% stay below | Highest |
|---|---:|---:|---:|
| One run | 1.82 USD | 5.62 USD | 11.03 USD |
| One ticket, all its runs | 2.28 USD | 14.66 USD | 28.69 USD |

Reviewers were 83% of the cost. [#6340](https://github.com/curie-eng/curie/issues/6340) had the highest cost: five runs in three days, 28.69 USD and no pull request. Each run published nothing, so the next one started over.

What exists on 2027-01-01, on `main` at 1f353f6aa and `next` at ff87a59d5:

1. The platform prices reported tokens from a public price list and can add them up per ticket. A run reports them when a turn ends, so a run of several hours shows nothing in between.
2. On `main`, the runner already learns the full token counts of every call of the implementer and the reviewers as soon as the call ends ([#6575](https://github.com/curie-eng/curie/pull/6575), [#6577](https://github.com/curie-eng/curie/pull/6577)). It uses them only for the output token limit.
3. A ticket has one active request at a time (ADR 0162).
4. Work that review rejected can open as a draft pull request ([ADR 0321](0321-unapproved-work-may-open-a-draft-that-is-never-a-completed-run.md)).
5. A failed run can save its files as a private checkpoint. That is off by default. Restoring one isn't built ([#5146](https://github.com/curie-eng/curie/issues/5146)).

## Decision

1. **One limit per ticket, in estimated real prices.** The default is 15 USD. Every model call on the WorkItem counts: implementer, reviewers, retries, CI fixes, repairs, answers and revisions. Setting the label again doesn't reset it. The limit that applies is stored on the WorkItem at its first run. Prices are fixed when a run starts, so a changed or unreachable price list can't change a run that is going.
2. **The platform decides between turns, the runner during one.** The platform asks one question before any turn that can use a model: may this ticket spend more? That covers new runs, queued comments, retries, CI fixes, repairs and resumed approvals. During a turn the runner counts every model call, reviewers included, and reports the running total. Live and final numbers are compared per sandbox and never added together.
3. **A run wraps up before it stops.** The platform tells the run when 1.50 USD is left. What the run then does is its bundle's policy (ADR 0222); the dark factory would do one last review and publish what it may. At the limit, only a checkout that review already cleared may still be published. Shortly after that, the runner ends the turn. A publication that has already started settles first. The limit is a target: calls in flight are paid, so a ticket can pass it by about a dollar. The credit limit on the provider key stays the hard stop.
4. **A limit applies only where the cost is known.** When a model has no price or the calls can't be counted, the ticket shows "at least" and today's limit per run stays as it is. A run on a person's own model login is shown and not stopped. Where the ticket limit does apply, the limit per run is only a backstop.
5. **Unfinished work is kept.** A change that review read and called safe to show opens as a draft, by the rules of ADR 0321. Anything else, and any work on a pull request that is already open, goes to a private checkpoint for 7 days. The platform never turns a checkpoint into a draft by itself. A comment that waits in the queue must not prevent the capture, which it does today.
6. **A person can add money and go on.** Someone who may start the ticket today can add 15 USD, twice per ticket. More than that is for an administrator. The same action restores the one checkpoint that the stop message names. The new run gets the files and the open findings. It gets no approval, and its change is reviewed again. The person never receives the files. If the checkpoint is gone or refused, nothing starts, and the person chooses whether to begin again.
7. **Show first, stop later.** An install first only shows where a ticket would have stopped. We turn the limit on for our own factory after 20 tickets, and then for new installs.

## Options we weighed

| Question | Options | Choice |
|---|---|---|
| Default limit | 10 USD stops 7 of the 50 tickets, and 2 of the 22 that finished needed more. 15 USD stops 4, and 1 needed more. 25 USD stops only #6340. | 15 USD |
| At the limit | Stop at once. Finish the run and refuse the next one. Wrap up with a reserve. | Wrap up. The first can lose work one step before it is published. With the second, one run can still cost 11 USD more. |
| Unfinished work | Always a draft. Always private. Split by review. | Split. Unreviewed code can hold a secret, and a push can't be taken back. |
| Who may add money | Administrators. People who may start the ticket, twice. The same people without a bound. | Twice. Today the same people get a full new budget with every label. |
| Rollout | Stop from the first day. Show first. Ship it turned off. | Show first, because a wrong count would stop good work. |

We also rejected two technical choices. Turning the remaining real money into the SDK's prices fails because the ratio depends on the models and on how much was cached. Reserving money before every call would make the limit exact, but it costs more than the dollar it saves.

## Consequences

1. With only the check between turns, #6340 would have stopped after its fourth run, at 17.66 USD.
2. Some tickets will stop and wait for a person who would have let them go on.
3. Saved code can hold a secret for 7 days instead of one. Only administrators can read it, and the storage limit of ADR 0251 still applies.
4. There is still no limit over all tickets.
5. The API has to be upgraded before the runner. An older runner reports no running total, so for it the limit works only between turns.

## Not proven

1. The running count was only tried against a stand-in for the model provider. There, the counts that the runner on `main` already has matched the final total of 13 calls. Small side requests of the SDK, such as titles, are not in them.
2. 1.50 USD for the last review and the publication is an estimate. We haven't measured what one review costs.
3. Restoring saved work, and how well a run wraps up when it is told to. The second needs evals.
4. The 50 tickets are what a search returned, all from this repository. Other repositories can differ.
5. 15 USD fits runs with a cheap implementer, which is what we measured. With Claude as the implementer, one run comes to 3 to 21 USD by calculation ([#6577](https://github.com/curie-eng/curie/pull/6577)), so such an install needs a higher default. We have no measured number for it.
6. Costs come from public prices. We haven't compared them with an invoice.
