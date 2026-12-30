# Improve a co-worker with evals

Curie runs cases supplied with a co-worker bundle and records the result for
the bundle version and model used. Evals help a person compare candidate
behavior and cost before choosing a new configuration. They do not currently
choose a model by work type, optimize context, or automatically deploy a
winning configuration.

## Start with a behavior worth protecting

The software development bundle includes cases for parts of its workflow that
a single eval turn can observe, including issue access, execution bounds,
credential refusal, ambiguity, publication restraint, and review loop behavior.
See its [eval suite](../../examples/dark-factory/README.md#evals). Add cases
for a concrete failure or regression before changing a bundle. A case that
only matches a phrase in the final answer is weak evidence that the underlying
work happened; use the [CLI eval commands](../../cli/README.md) where
the behavior depends on a tool call or other observed action.

## Compare candidates

Run the bundle's eval suite with a real model. The CLI supports a model sweep
and repeated samples; the platform matrix groups results by bundle version
and model, including pass counts and estimated cost. See the
[CLI reference](../../cli/README.md) and the
[technical eval reference](../evaluating-curie.md). Compare the same cases
and grading criteria across candidates. Record model, bundle version,
completed cases, failures, variance, and cost coverage. Missing or unpriced
usage is not a zero cost result.

## Decide and observe

A person reviews failures, picks a candidate, and changes the co-worker's
implementation or reviewer model or deploys a new bundle version. Repeat
the evals after that change and inspect a bounded real work cohort. The
[outcome guide](measuring-factory-outcomes.md) shows how to count accepted
changes, human effort, and estimated spend. An eval pass does not certify a
real pull request or establish developer attention saved.

Eval-guided context selection and automatic model routing remain future work.
A credible implementation would compare quality and cost across representative
work types, preserve a minimum quality bar for each cohort, and require a
person to approve the configuration promoted to production. The
[model routing design](../adr/0037-opt-in-binding-hook-and-pareto-model-routing.md)
records one proposed approach; it is not the current runtime path.
