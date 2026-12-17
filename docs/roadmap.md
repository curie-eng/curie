# Curie roadmap

These are proposed improvements, ordered by how directly they move Curie toward
AI co-workers that pick up work, carry it forward, and involve people only when
their judgment is needed. Each link points to the issue that owns the work.
The [supported workflows](capabilities.md) describe what to use today.

## 1. Keep engineering work moving

- [Trigger and work type model](https://github.com/curie-eng/curie/issues/6334): make eligible issues, CI failures, schedules, and other signals map cleanly to owned work.
- [Follow up on unanswered asks](https://github.com/curie-eng/curie/issues/6345): remind the right person and escalate a blocked question under an agreed policy.
- [Autonomy policy](https://github.com/curie-eng/curie/issues/6335): make team defaults, work type rules, and the policy used for each run inspectable.
- [Approval model](https://github.com/curie-eng/curie/issues/6338): clarify who decides, at which scope, and how a decision moves work forward.

## 2. Improve co-workers with evidence

- [Evals from real work](https://github.com/curie-eng/curie/issues/26): turn observed behavior into test cases and stronger evaluation suites.
- [Model routing](https://github.com/curie-eng/curie/issues/473): choose a model through explicit task policy and measured cost and quality criteria.
- [Team memory](https://github.com/curie-eng/curie/issues/6333): give co-workers controlled access to memory that belongs to their team.
- [Team analytics](https://github.com/curie-eng/curie/issues/6337): define work flow, outcomes, human input, and cost measures before adding an Analytics view.

## 3. Make connected work clear

- [Connection records](https://github.com/curie-eng/curie/issues/6330): show configured installations and the evidence behind their status.
- [Source routing](https://github.com/curie-eng/curie/issues/6331): make tracker, code host, and communication routes to a co-worker unambiguous.
- [External identities](https://github.com/curie-eng/curie/issues/6332): show app and bot identities with verification provenance.
- [Linear intake](https://github.com/curie-eng/curie/issues/6111): add a supported issue-tracker path for teams using Linear.

## 4. Make adoption and review easier

- [Lighter local deployment](https://github.com/curie-eng/curie/issues/6323): reduce the laptop footprint and evaluate the local Kubernetes path, including k3s.
- [First-run experience](https://github.com/curie-eng/curie/issues/5217): simplify the path from installation to a first reviewable result.
- [Developer landing](https://github.com/curie-eng/curie/issues/4541): keep the README and repository entry points aligned with the co-worker experience.
- [Per-commit review guides](https://github.com/curie-eng/curie/issues/6340): explain each published change and attach before-and-after UI evidence when relevant.
