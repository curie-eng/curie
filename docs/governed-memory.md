# How Curie memory works

Curie keeps two forms of co-worker memory for different purposes. Agent and
channel facts help a co-worker remember information between conversations.
Learned rules carry engineering conventions into later work only after a
person accepts them. Neither mechanism is a general semantic search engine
or an automatic summary of every conversation.

## Facts that a co-worker may keep

When an operator enables memory writes, the co-worker gets tools to remember,
update, and forget a fact. Editable guidance tells it what belongs in memory.
The default guidance limits channel facts to durable information about how
work happens there and tells the co-worker to keep agent memory empty unless
an operator changes that guidance. The platform stores each fact with its
author and time, then loads agent facts and the current channel's facts at
session start. It does not copy facts between agents in the same channel.

This is a bounded, explicit write and load mechanism. Curie does not currently
run a default extraction algorithm over every turn or select facts through
vector retrieval. The [memory interface](interfaces/memory/INTERFACE.md) and
[accepted design](adr/0167-agent-and-channel-memory-are-written-by-the-agent-guided-by-editable-guidance.md)
describe storage, scope, credentials, and guidance.

## Rules learned from review

For the software development AI co-worker, an eligible revision following review
feedback may propose one reusable repository rule. The proposal remains
hidden until the pull request merges. Closing it without a merge discards the
candidate; merging makes the newest candidate visible for a person's decision.
The person may accept, reject, or later remove the rule. Only accepted rules
can enter a model's context. Proposal generation is off until an operator
enables it for the co-worker.

At admission, Curie selects accepted rules for the co-worker and exact
repository scope in acceptance order. It allows at most 16 accepted rules per
scope and caps the canonical snapshot at 4,096 bytes. It serializes the
selection in a fixed order, records its SHA-256 digest, and pins the snapshot
to the work item. A later acceptance or removal changes the next admitted
work item, not one already running. If the selection cannot be represented
within its bounds, admission refuses it rather than silently dropping a rule.
The runner acknowledges the digest it applied, so the work record can
distinguish an applied selection from a failed load. See the
[selection implementation](../packages/curie-internal/src/curie_internal/memory_rules.py),
[admission pin](../apps/api/src/curie_api/memory_rules_admission.py), and
[accepted rule design](adr/0287-learned-rules-are-a-memory-kind-that-applies-only-after-a-person-accepts-it.md).

These bounds and pins are the current algorithmic story: scoped selection,
human promotion, stable context for each task, and evidence of what was
applied. The proposed scheduled transcript compaction design is still a
[draft](adr/0111-the-default-memory-compaction-algorithm.md) and is not a
current product feature. Team-wide memory reuse is also outside the current
software development workflow.
