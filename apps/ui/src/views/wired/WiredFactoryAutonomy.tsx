import { useId, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { C } from "../../tokens";
import { Button, Card, Chip, CliHint, Notice, cliCommand } from "../../primitives";
import { useStore } from "../../state/store";
import {
  FactoryAutonomyConflictError,
  getFactoryAutonomy,
  setFactoryAutonomyDefault,
  setFactoryAutonomyWorkflow,
  type FactoryAutonomy,
  type FactoryAutonomyLevel,
  type FactoryAutonomyWorkflow,
} from "../../api/client";

// Factory autonomy (ADR 0299): which engineering decisions this factory may make
// without asking. One factory default, and one row per enrolled CI workflow that
// either inherits the default or carries an explicit override. Level names and
// descriptions, and the always-ask rule, come from the API readback; the console
// holds no copy of them.
//
// Every save is a compare-and-set on the policy version the panel loaded. When the
// policy moved in the meantime the API answers 409 with the current readback, and
// the panel replaces the form with it and says so, never overwriting silently.

type Override = FactoryAutonomyWorkflow["override"];

const CONFLICT_MESSAGE =
  "This policy changed since you loaded it. The current values are shown; review them and save again.";

const queryKey = (agentId: string) => ["factoryAutonomy", agentId] as const;

const SELECT_STYLE = {
  background: C.input,
  border: "1px solid " + C.border,
  borderRadius: 7,
  color: C.text,
  fontSize: 13,
  padding: "5px 8px",
} as const;

const ROW_STYLE = {
  border: "1px solid " + C.border,
  borderRadius: 6,
  padding: "10px 12px",
  background: C.darkest,
  display: "flex",
  flexDirection: "column",
  gap: 8,
} as const;

const META_STYLE = { fontSize: 11.5, color: C.muted, lineHeight: 1.4 } as const;

function formatWhen(iso: string): string {
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

function changedText(by: { login: string } | null, at: string | null): string {
  if (!by) return "Not changed yet";
  return at ? `Changed by ${by.login}, ${formatWhen(at)}` : `Changed by ${by.login}`;
}

function workflowKey(w: FactoryAutonomyWorkflow): string {
  const r = w.repository;
  return `${r.kind}|${r.host}|${r.project_id}|${w.workflow_id}`;
}

function sortedLevels(policy: FactoryAutonomy): FactoryAutonomyLevel[] {
  return [...policy.levels].sort((a, b) => a.level - b.level);
}

function levelName(policy: FactoryAutonomy, level: number): string {
  return policy.levels.find((l) => l.level === level)?.name ?? `Level ${level}`;
}

function sentence(text: string): string {
  const t = text.trim();
  if (t === "") return t;
  const capped = t[0].toUpperCase() + t.slice(1);
  return /[.!?]$/.test(capped) ? capped : `${capped}.`;
}

// Each API description reads "<what this level adds>; ask about <what still
// asks>". The part before "; ask" is what proceeds at that level, and the levels
// build on each other, so what proceeds at a level is that part of every level
// from the lowest acting one up to it. A description without the ask clause is
// shown whole as what proceeds.
const ASK_CLAUSE = /;\s*(ask\b[\s\S]*)$/i;

function splitDescription(description: string): { proceeds: string; asks: string | null } {
  const match = ASK_CLAUSE.exec(description);
  if (!match) return { proceeds: sentence(description), asks: null };
  return { proceeds: sentence(description.slice(0, match.index)), asks: sentence(match[1]) };
}

function ProceedsAndAsks({
  policy,
  level,
  pending,
  testId,
}: {
  policy: FactoryAutonomy;
  level: number;
  pending: boolean;
  testId: string;
}) {
  const levels = sortedLevels(policy);
  const name = levelName(policy, level);
  const lowest = levels[0]?.level ?? 0;
  const current = levels.find((l) => l.level === level);
  const acting = level > lowest;
  const proceeds = acting
    ? levels
        .filter((l) => l.level > lowest && l.level <= level)
        .map((l) => ({ name: l.name, text: splitDescription(l.description).proceeds }))
    : [];
  const asks = acting && current ? splitDescription(current.description).asks : null;

  const label = { fontSize: 11, color: C.text2, fontFamily: C.mono, marginTop: 4 } as const;
  const line = { fontSize: 12, color: C.muted, lineHeight: 1.45 } as const;

  return (
    <div
      data-testid={testId}
      style={{ borderTop: "1px solid " + C.border, paddingTop: 8, display: "flex", flexDirection: "column", gap: 2 }}
    >
      <div style={{ fontSize: 12, color: C.text2, fontWeight: 500 }}>
        {`What proceeds and what asks at ${name}${pending ? " once saved" : ""}`}
      </div>
      {acting ? (
        <>
          <div style={label}>Proceeds without asking</div>
          {proceeds.map((p) => (
            <div key={p.name} style={line}>{`${p.name}: ${p.text}`}</div>
          ))}
          {asks ? (
            <>
              <div style={label}>Asks first</div>
              <div style={line}>{asks}</div>
            </>
          ) : null}
        </>
      ) : (
        <div style={line}>{`${name}: ${current ? sentence(current.description) : "This workflow's signals are left alone."}`}</div>
      )}
      <div style={label}>Always asks</div>
      <div style={line}>{policy.always_ask}</div>
    </div>
  );
}

function RowError({ testId, message }: { testId: string; message: string }) {
  return (
    <div data-testid={testId} role="alert" style={{ fontSize: 11.5, color: C.destructive, lineHeight: 1.4 }}>
      {`Could not save: ${message}`}
    </div>
  );
}

interface SaveHandlers {
  busy: boolean;
  error: { scope: string; message: string } | null;
  saveDefault: (level: number) => void;
  saveWorkflow: (workflow: FactoryAutonomyWorkflow, override: Override) => void;
}

function DefaultRow({ agentId, policy, handlers }: { agentId: string; policy: FactoryAutonomy; handlers: SaveHandlers }) {
  const selectId = useId();
  const saved = policy.default.level;
  const [draft, setDraft] = useState(saved);
  const changed = draft !== saved;
  const selected = policy.levels.find((l) => l.level === draft);

  return (
    <div data-testid="factory-autonomy-default" style={ROW_STYLE}>
      <div style={{ display: "flex", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
        <label htmlFor={selectId} style={{ fontSize: 13, color: C.text, fontWeight: 500 }}>
          Coworker default
        </label>
        <select
          id={selectId}
          data-testid="factory-autonomy-default-select"
          value={String(draft)}
          disabled={handlers.busy}
          onChange={(e) => setDraft(Number(e.target.value))}
          style={SELECT_STYLE}
        >
          {sortedLevels(policy).map((l) => (
            <option key={l.level} value={String(l.level)}>
              {l.name}
            </option>
          ))}
        </select>
        <Button
          label={handlers.busy ? "Saving…" : "Save"}
          variant="secondary"
          size="sm"
          testId="factory-autonomy-default-save"
          disabled={!changed || handlers.busy}
          onClick={() => handlers.saveDefault(draft)}
        />
        <div style={{ marginLeft: "auto", display: "flex", flexWrap: "wrap" }}>
          <CliHint
            label="cluster"
            command={cliCommand("cluster.factory-autonomy", { agent: agentId, default: String(draft), "expected-version": String(policy.version) })}
          />
          <CliHint
            label="local"
            command={cliCommand("local.factory-autonomy", { agent: agentId, default: String(draft), "expected-version": String(policy.version) })}
          />
        </div>
      </div>
      <div data-testid="factory-autonomy-default-description" style={{ fontSize: 12.5, color: C.text2, lineHeight: 1.45 }}>
        {selected ? sentence(selected.description) : ""}
      </div>
      <div data-testid="factory-autonomy-default-changed" style={META_STYLE}>
        {changedText(policy.default.updated_by, policy.default.updated_at)}
      </div>
      {handlers.error?.scope === "default" ? (
        <RowError testId="factory-autonomy-default-error" message={handlers.error.message} />
      ) : null}
    </div>
  );
}

function WorkflowRow({
  agentId,
  policy,
  workflow,
  handlers,
}: {
  agentId: string;
  policy: FactoryAutonomy;
  workflow: FactoryAutonomyWorkflow;
  handlers: SaveHandlers;
}) {
  const selectId = useId();
  const id = workflow.workflow_id;
  const saved = workflow.override;
  const [draft, setDraft] = useState<Override>(saved);
  const changed = draft !== saved;
  const defaultName = levelName(policy, policy.default.level);
  const effective = workflow.effective;
  const explicit = effective.source === "override";
  const effectiveText = `${levelName(policy, effective.level)} (${explicit ? "explicit" : "inherited"})`;
  // What the selection would mean: inherit resolves to the saved factory default.
  const previewLevel = draft === "inherit" ? policy.default.level : draft;
  const r = workflow.repository;

  return (
    <div data-testid={`factory-autonomy-workflow-${id}`} style={ROW_STYLE}>
      <div style={{ display: "flex", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
        <span style={{ fontFamily: C.mono, fontSize: 13, color: C.text }}>{r.path}</span>
        <span style={{ fontFamily: C.mono, fontSize: 11.5, color: C.muted }}>{`workflow ${id} on ${r.host}`}</span>
        <span style={{ marginLeft: "auto" }}>
          <span data-testid={`factory-autonomy-workflow-effective-${id}`}>
            <Chip color={explicit ? C.brand : C.text2}>{effectiveText}</Chip>
          </span>
        </span>
      </div>
      <div style={{ display: "flex", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
        <label htmlFor={selectId} style={{ fontSize: 11, color: C.muted, fontFamily: C.mono }}>
          level
        </label>
        <select
          id={selectId}
          data-testid={`factory-autonomy-workflow-select-${id}`}
          value={String(draft)}
          disabled={handlers.busy}
          onChange={(e) => setDraft(e.target.value === "inherit" ? "inherit" : Number(e.target.value))}
          style={SELECT_STYLE}
        >
          <option value="inherit">{`Inherit (coworker default: ${defaultName})`}</option>
          {sortedLevels(policy).map((l) => (
            <option key={l.level} value={String(l.level)}>
              {l.name}
            </option>
          ))}
        </select>
        <Button
          label={handlers.busy ? "Saving…" : "Save"}
          variant="secondary"
          size="sm"
          testId={`factory-autonomy-workflow-save-${id}`}
          disabled={!changed || handlers.busy}
          onClick={() => handlers.saveWorkflow(workflow, draft)}
        />
        <div style={{ marginLeft: "auto", display: "flex", flexWrap: "wrap" }}>
          <CliHint
            label="cluster"
            command={cliCommand("cluster.factory-autonomy", {
              agent: agentId,
              "workflow-id": String(id),
              "repository-kind": r.kind,
              "repository-host": r.host,
              "repository-id": r.project_id,
              override: String(draft),
              "expected-version": String(policy.version),
            })}
          />
          <CliHint
            label="local"
            command={cliCommand("local.factory-autonomy", {
              agent: agentId,
              "workflow-id": String(id),
              "repository-kind": r.kind,
              "repository-host": r.host,
              "repository-id": r.project_id,
              override: String(draft),
              "expected-version": String(policy.version),
            })}
          />
        </div>
      </div>
      {!explicit ? (
        <div style={META_STYLE}>{`Inherits ${levelName(policy, effective.level)} from the coworker default`}</div>
      ) : null}
      <div data-testid={`factory-autonomy-workflow-changed-${id}`} style={META_STYLE}>
        {changedText(workflow.updated_by, workflow.updated_at)}
      </div>
      {handlers.error?.scope === workflowKey(workflow) ? (
        <RowError testId={`factory-autonomy-workflow-error-${id}`} message={handlers.error.message} />
      ) : null}
      <ProceedsAndAsks
        policy={policy}
        level={previewLevel}
        pending={previewLevel !== effective.level}
        testId={`factory-autonomy-workflow-explain-${id}`}
      />
    </div>
  );
}

function EmptyWorkflows({ agentId }: { agentId: string }) {
  const enroll = {
    agent: agentId,
    enroll: true,
    "workflow-id": "<workflow-id>",
    "repository-kind": "<kind>",
    "repository-host": "<host>",
    "repository-id": "<project-id>",
    "repository-path": "<owner/name>",
  } as const;
  return (
    <div data-testid="factory-autonomy-empty" style={{ ...ROW_STYLE, alignItems: "flex-start" }}>
      <div style={{ fontSize: 12.5, color: C.text2 }}>No CI workflow is enrolled for this coworker.</div>
      <div style={META_STYLE}>
        Enroll its pilot CI workflow from the CLI, then set the workflow&apos;s level here.
      </div>
      <div style={{ display: "flex", flexWrap: "wrap" }}>
        <CliHint label="cluster" command={cliCommand("cluster.factory-autonomy", enroll)} />
        <CliHint label="local" command={cliCommand("local.factory-autonomy", enroll)} />
      </div>
    </div>
  );
}

export function WiredFactoryAutonomy({ agentId }: { agentId: string }) {
  const { dispatch } = useStore();
  const queryClient = useQueryClient();
  const key = queryKey(agentId);
  const query = useQuery({ queryKey: key, queryFn: () => getFactoryAutonomy(agentId) });
  const [busy, setBusy] = useState(false);
  const [conflict, setConflict] = useState(false);
  const [error, setError] = useState<SaveHandlers["error"]>(null);
  const policy = query.data;

  const commit = async (scope: string, write: () => Promise<FactoryAutonomy>, toast: string) => {
    if (busy) return;
    setBusy(true);
    setError(null);
    try {
      const next = await write();
      setConflict(false);
      queryClient.setQueryData(key, next);
      void queryClient.invalidateQueries({ queryKey: key });
      dispatch({ type: "toast", message: toast });
    } catch (e) {
      if (e instanceof FactoryAutonomyConflictError) {
        // Show what is there now: the 409 body's readback replaces the form.
        queryClient.setQueryData(key, e.current);
        setConflict(true);
      } else {
        setError({ scope, message: e instanceof Error ? e.message : String(e) });
      }
    } finally {
      setBusy(false);
    }
  };

  const handlers: SaveHandlers = {
    busy,
    error,
    saveDefault: (level) => {
      if (!policy) return;
      void commit(
        "default",
        () => setFactoryAutonomyDefault(agentId, { level, expected_version: policy.version }),
        `Coworker default set to ${levelName(policy, level)}`,
      );
    },
    saveWorkflow: (workflow, override) => {
      if (!policy) return;
      const r = workflow.repository;
      void commit(
        workflowKey(workflow),
        () =>
          setFactoryAutonomyWorkflow(agentId, {
            repository: { kind: r.kind, host: r.host, project_id: r.project_id },
            workflow_id: workflow.workflow_id,
            override,
            expected_version: policy.version,
          }),
        override === "inherit"
          ? `${r.path} workflow ${workflow.workflow_id} now inherits the coworker default`
          : `${r.path} workflow ${workflow.workflow_id} set to ${levelName(policy, override)}`,
      );
    },
  };

  return (
    <Card>
      <div data-testid="factory-autonomy-panel" style={{ padding: "4px 4px" }}>
        <div style={{ display: "flex", alignItems: "center", gap: 10, marginBottom: 6 }}>
          <div style={{ fontWeight: 600, fontSize: 14, color: C.text2 }}>Coworker autonomy</div>
          <div style={{ marginLeft: "auto", display: "flex", alignItems: "center", gap: 8 }}>
            {policy ? (
              <span data-testid="factory-autonomy-version" style={{ fontSize: 11, color: C.muted, fontFamily: C.mono }}>
                {`version ${policy.version}`}
              </span>
            ) : null}
            <Button
              label="Refresh"
              variant="ghost"
              size="sm"
              disabled={busy}
              onClick={() => {
                setConflict(false);
                setError(null);
                void query.refetch();
              }}
            />
          </div>
        </div>
        <div style={{ color: C.muted, fontSize: 12.5, marginBottom: 12 }}>
          Sets which engineering decisions this coworker may make without asking.
        </div>

        {conflict ? (
          <div
            data-testid="factory-autonomy-conflict"
            role="alert"
            style={{
              border: "1px solid rgba(191,135,0,.35)",
              background: "rgba(191,135,0,.08)",
              borderRadius: 6,
              padding: "8px 12px",
              marginBottom: 10,
              fontSize: 12.5,
              color: C.warn,
              lineHeight: 1.45,
            }}
          >
            {CONFLICT_MESSAGE}
          </div>
        ) : null}

        {query.isPending ? (
          <Notice padding="28px 20px">Loading coworker autonomy…</Notice>
        ) : query.error && !policy ? (
          <div data-testid="factory-autonomy-load-error" style={{ color: C.destructive, fontSize: 12.5, fontFamily: C.mono }}>
            {`Could not load coworker autonomy: ${query.error instanceof Error ? query.error.message : String(query.error)}`}
          </div>
        ) : policy ? (
          // Keyed by version: a new readback (a save, a refresh, or a 409's current
          // value) resets every unsaved selection to what the API now holds.
          <div key={policy.version} style={{ display: "flex", flexDirection: "column", gap: 10 }}>
            <DefaultRow agentId={agentId} policy={policy} handlers={handlers} />
            <div style={{ fontSize: 12, color: C.text2, fontFamily: C.mono, marginTop: 4 }}>CI workflows</div>
            {policy.workflows.length === 0 ? (
              <EmptyWorkflows agentId={agentId} />
            ) : (
              policy.workflows.map((w) => (
                <WorkflowRow key={workflowKey(w)} agentId={agentId} policy={policy} workflow={w} handlers={handlers} />
              ))
            )}
          </div>
        ) : null}
      </div>
    </Card>
  );
}
