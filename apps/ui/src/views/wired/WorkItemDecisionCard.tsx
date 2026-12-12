import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { C } from "../../tokens";
import { Button } from "../../primitives";
import {
  WorkItemDecisionRefusal,
  decideWorkItem,
  getFactoryAutonomy,
  type FactoryAutonomy,
  type WorkItemDecision,
  type WorkItemDecisionChoice,
} from "../../api/client";

// A factory work item's decision (ADR 0299): a governed repair above its
// workflow's autonomy level stops and asks. Every name and description shown
// here comes from the API; the console holds no copy of the levels. Who decides
// is the API's call (a linked GitHub account with write access to the
// repository), so a refusal is explained, never pre-empted.

const BOX_STYLE = {
  border: "1px solid " + C.border,
  borderRadius: 6,
  padding: "10px 12px",
  background: C.darkest,
  display: "flex",
  flexDirection: "column",
  gap: 8,
} as const;

const LABEL = { color: C.muted, fontSize: 11, marginBottom: 3 } as const;
const META = { fontSize: 12, color: C.muted, lineHeight: 1.45 } as const;

const LINK_NEEDED =
  "Deciding needs a GitHub account linked to you that has write access to this repository.";

type Notice = { tone: "ok" | "warn" | "error"; text: string };

function humanCategory(category: string): string {
  return category.replace(/_/g, " ");
}

function formatWhen(iso: string): string {
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

function outcomeText(decision: WorkItemDecision): string | null {
  if (decision.state === "binding_removed") {
    return "Closed because the repository binding was removed.";
  }
  const o = decision.outcome;
  if (!o) return null;
  const what = o.choice === "always" ? "Always allowed" : "Allowed once";
  return `${what} by ${o.actor.login} on ${o.surface}, ${formatWhen(o.resolved_at)}`;
}

function refusalNotice(e: unknown): Notice {
  if (e instanceof WorkItemDecisionRefusal) {
    switch (e.code) {
      case "link_required":
      case "not_eligible":
        return { tone: "error", text: LINK_NEEDED };
      case "link_ambiguous":
        return {
          tone: "error",
          text: `${LINK_NEEDED} More than one GitHub account on this host is linked to you; exactly one must be.`,
        };
      case "stale":
        return {
          tone: "warn",
          text: "This decision changed since it was shown. The current offer is below; review it and answer again.",
        };
      case "already_decided": {
        const done = e.decision ? outcomeText(e.decision) : null;
        return { tone: "warn", text: done ? `Already decided. ${done}.` : "Already decided." };
      }
      default:
        return { tone: "error", text: e.message };
    }
  }
  return { tone: "error", text: e instanceof Error ? e.message : String(e) };
}

function NoticeLine({ notice }: { notice: Notice }) {
  const color = notice.tone === "ok" ? C.text2 : notice.tone === "warn" ? C.warn : C.destructive;
  return (
    <div data-testid="work-item-decision-notice" role={notice.tone === "ok" ? "status" : "alert"} style={{ fontSize: 12.5, color, lineHeight: 1.45 }}>
      {notice.text}
    </div>
  );
}

function sameWorkflow(decision: WorkItemDecision, policy: FactoryAutonomy) {
  const want = decision.workflow;
  return policy.workflows.find(
    (w) =>
      w.workflow_id === want.workflow_id &&
      w.repository.kind === want.repository.kind &&
      w.repository.host === want.repository.host &&
      w.repository.project_id === want.repository.project_id,
  );
}

// After "always allow": the workflow's level as the autonomy policy reads it now.
// An inherited level is the factory default's, so it names who changed the
// default; the workflow row's own actor is named apart, as the workflow setting's.
function WorkflowReadback({ agentId, decision }: { agentId: string; decision: WorkItemDecision }) {
  const query = useQuery({
    queryKey: ["factoryAutonomy", agentId],
    queryFn: () => getFactoryAutonomy(agentId),
  });
  const policy = query.data;
  const workflow = policy ? sameWorkflow(decision, policy) : undefined;
  let text: string;
  if (query.isPending) text = "Loading the workflow's level…";
  else if (query.error) text = `Could not load the workflow's level: ${query.error instanceof Error ? query.error.message : String(query.error)}`;
  else if (!policy || !workflow) text = "This workflow is no longer enrolled in the coworker's autonomy policy.";
  else {
    const name = policy.levels.find((l) => l.level === workflow.effective.level)?.name ?? `Level ${workflow.effective.level}`;
    if (workflow.effective.source === "override") {
      text = `Workflow level now: ${name} (explicit), changed by ${workflow.updated_by.login}`;
    } else {
      const byDefault = policy.default.updated_by
        ? `coworker default changed by ${policy.default.updated_by.login}`
        : "coworker default never changed";
      text = `Workflow level now: ${name} (inherited from the coworker default), ${byDefault}; workflow setting changed by ${workflow.updated_by.login}`;
    }
  }
  return (
    <div data-testid="work-item-decision-readback" style={META}>
      {text}
    </div>
  );
}

export function WorkItemDecisionCard({
  agentId,
  workItemId,
  decision: loaded,
  onChanged,
}: {
  agentId: string;
  workItemId: string;
  decision: WorkItemDecision;
  onChanged: () => void;
}) {
  // A stale or applied answer carries the decision as it now stands; it is
  // shown until the work item is read again. The reloaded decision wins unless
  // the local copy is strictly newer: a higher question version, or the same
  // version resolved locally while the reload still shows it outstanding. A
  // reload that resolved the same version (another surface answered) always wins.
  const [current, setCurrent] = useState<WorkItemDecision | null>(null);
  const [confirming, setConfirming] = useState(false);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState<Notice | null>(null);
  const localIsNewer =
    current !== null &&
    current.id === loaded.id &&
    (current.question_version > loaded.question_version ||
      (current.question_version === loaded.question_version &&
        current.state !== "outstanding" &&
        loaded.state === "outstanding"));
  const decision = localIsNewer ? current : loaded;
  const outstanding = decision.state === "outstanding";
  const proposed = decision.proposed;
  const offersAlways = decision.offered.includes("always") && proposed !== null;
  const workflow = decision.workflow;
  const where = `${workflow.repository.path} workflow ${workflow.workflow_id}`;
  const effectiveHow = decision.effective.source === "override" ? "explicit" : "inherited from the coworker default";

  const answer = async (choice: WorkItemDecisionChoice) => {
    if (busy) return;
    setBusy(true);
    setNotice(null);
    try {
      const applied = await decideWorkItem(agentId, workItemId, {
        decision_id: decision.id,
        question_version: decision.question_version,
        choice,
        displayed_level: decision.required_level,
        request_key: crypto.randomUUID(),
      });
      setCurrent(applied.decision);
      setNotice({
        tone: "ok",
        text:
          applied.result === "always_allowed"
            ? `Always allowed. ${where} is now set to ${proposed?.name ?? "the required level"}, and the run continues.`
            : "Allowed once. The run continues with this repair.",
      });
      onChanged();
    } catch (e) {
      if (e instanceof WorkItemDecisionRefusal && e.decision) setCurrent(e.decision);
      setNotice(refusalNotice(e));
      if (e instanceof WorkItemDecisionRefusal && ["stale", "already_decided", "closed"].includes(e.code)) onChanged();
    } finally {
      setBusy(false);
      setConfirming(false);
    }
  };

  return (
    <div data-testid="work-item-decision" style={BOX_STYLE}>
      <div style={{ display: "flex", alignItems: "baseline", gap: 10, flexWrap: "wrap" }}>
        <span style={{ fontSize: 13, fontWeight: 600, color: C.text }}>
          {outstanding ? "Decision needed" : "Decision"}
        </span>
        <span data-testid="work-item-decision-reference" style={{ fontFamily: C.mono, fontSize: 12, color: C.text2 }}>
          {decision.reference}
        </span>
      </div>
      <div>
        <div style={LABEL}>what is being decided</div>
        <div data-testid="work-item-decision-question" style={{ fontSize: 13, color: C.text, lineHeight: 1.45 }}>
          {proposed
            ? `The proposed repair changes ${humanCategory(decision.category)}, which needs ${proposed.name}.`
            : `The proposed repair's scope (${humanCategory(decision.category)}) could not be classified, so it always asks.`}
        </div>
      </div>
      <div>
        <div style={LABEL}>current level</div>
        <div data-testid="work-item-decision-current" style={{ fontSize: 13, color: C.text2 }}>
          {`${decision.effective.name} (${effectiveHow}) for ${where}`}
        </div>
      </div>

      {outstanding ? (
        <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            <div>
              <Button
                label={busy ? "Saving…" : "Allow once"}
                variant="secondary"
                size="sm"
                testId="work-item-decision-once"
                disabled={busy}
                onClick={() => void answer("once")}
              />
            </div>
            <div style={META}>Covers this repair only. The workflow&apos;s level does not change.</div>
          </div>
          {offersAlways && proposed ? (
            <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
              {confirming ? (
                <div data-testid="work-item-decision-confirm" style={{ display: "flex", flexDirection: "column", gap: 6 }}>
                  <div style={{ fontSize: 12.5, color: C.text, lineHeight: 1.45 }}>
                    {`Set ${where} to ${proposed.name}? From then on it may: ${proposed.permits}`}
                  </div>
                  <div style={{ display: "flex", gap: 8 }}>
                    <Button
                      label={busy ? "Saving…" : `Confirm: always allow ${proposed.name}`}
                      variant="primary"
                      size="sm"
                      testId="work-item-decision-always-confirm"
                      disabled={busy}
                      onClick={() => void answer("always")}
                    />
                    <Button
                      label="Cancel"
                      variant="ghost"
                      size="sm"
                      testId="work-item-decision-always-cancel"
                      disabled={busy}
                      onClick={() => setConfirming(false)}
                    />
                  </div>
                </div>
              ) : (
                <>
                  <div>
                    <Button
                      label="Always allow"
                      variant="secondary"
                      size="sm"
                      testId="work-item-decision-always"
                      disabled={busy}
                      onClick={() => setConfirming(true)}
                    />
                  </div>
                  <div data-testid="work-item-decision-always-text" style={META}>
                    {`Sets ${where} to ${proposed.name}: ${proposed.permits}`}
                  </div>
                </>
              )}
            </div>
          ) : null}
        </div>
      ) : (
        <div data-testid="work-item-decision-outcome" style={{ fontSize: 13, color: C.text2 }}>
          {outcomeText(decision)}
        </div>
      )}

      {notice ? <NoticeLine notice={notice} /> : null}
      {decision.state === "always_allowed" ? <WorkflowReadback agentId={agentId} decision={decision} /> : null}
    </div>
  );
}
