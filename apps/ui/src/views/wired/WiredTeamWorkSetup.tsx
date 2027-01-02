import { useId, useState } from "react";
import { C } from "../../tokens";
import { formatWhen, parseInstant } from "../../lib/time";
import { Button, Card, Chip } from "../../primitives";
import { useStore } from "../../state/store";
import {
  CoworkerTeamConflictError,
  CoworkerTeamRefusalError,
  deleteCoworkerWorkType,
  listCoworkerTeams,
  patchCoworkerTeam,
  upsertCoworkerWorkType,
  type CoworkerTeam,
  type CoworkerWorkType,
  type CoworkerWorkTypeIn,
} from "../../api/client";

// Work setup (ADR 0307): the team's default autonomy and question policy, and the
// work types it takes on. A work type carries an objective, an acceptable result,
// its triggers, an admission rule, an optional autonomy override and an optional
// question policy. Level names, level descriptions, the always-ask rule and the
// answer surfaces come from the team readback; the console holds no copy of them.
//
// Every write is a compare-and-set on the team version this panel was given. A
// stale write is handed to `onConflict`, which owns the banner and the swap to
// the server's current readback; a coded refusal is shown beside the form.

type Trigger = CoworkerWorkType["triggers"][number];
type TriggerKind = Trigger["trigger_kind"];
type Override = CoworkerWorkType["autonomy_override"];
type AdmissionMode = CoworkerWorkType["admission_mode"];
type Level = CoworkerTeam["levels"][number];

const FILTERLESS: ReadonlyArray<{ kind: Exclude<TriggerKind, "ci_workflow">; label: string; detail: string }> = [
  { kind: "label", label: "Label", detail: "An issue carries the factory label" },
  { kind: "slack_kickoff", label: "Slack kickoff", detail: "A person starts work from Slack" },
  { kind: "manual_api", label: "Manual API", detail: "An explicit admission request through the API" },
];
type FilterlessKind = (typeof FILTERLESS)[number]["kind"];

const SLUG_PATTERN = /^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$/;
// The API's bounds (schemas/coworker_teams.py and schemas/factory_autonomy.py).
const MAX_TEXT = 1000;
const MAX_NAME = 120;
const MAX_IDENTITY = 512;
const MAX_PATH = 1024;
const MAX_WORKFLOW_ID = 9_007_199_254_740_991;

const FIELD_STYLE = {
  background: C.input,
  border: "1px solid " + C.border,
  borderRadius: 7,
  color: C.text,
  fontSize: 13,
  padding: "6px 8px",
  fontFamily: "inherit",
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
const LABEL_STYLE = { fontSize: 11.5, color: C.text2, fontFamily: C.mono } as const;

function sortedLevels(team: CoworkerTeam): Level[] {
  return [...team.levels].sort((a, b) => a.level - b.level);
}

function levelName(team: CoworkerTeam, level: number): string {
  return team.levels.find((l) => l.level === level)?.name ?? `Level ${level}`;
}

function levelDescription(team: CoworkerTeam, level: number): string {
  return team.levels.find((l) => l.level === level)?.description ?? "";
}

function lowestLevel(team: CoworkerTeam): number {
  return sortedLevels(team)[0]?.level ?? 0;
}

// Levels 1 to 4 govern only work admitted from an enabled scheduled CI workflow
// trigger; every other trigger today applies only Off or on (#6435).
function hasEnabledCiTrigger(workType: CoworkerWorkType): boolean {
  return workType.triggers.some((trigger) => trigger.trigger_kind === "ci_workflow" && trigger.enabled);
}

function hasEnabledNonCiTrigger(workType: CoworkerWorkType): boolean {
  return workType.triggers.some((trigger) => trigger.trigger_kind !== "ci_workflow" && trigger.enabled);
}

// The lowest level means matching signals are not admitted; say so wherever it is chosen or shown.
function levelOptionLabel(team: CoworkerTeam, level: number): string {
  const name = levelName(team, level);
  return level === lowestLevel(team) ? `${name}: matching signals are not admitted` : name;
}

function changedText(by: { login: string } | null, at: string | null): string {
  if (!by) return "Not changed yet";
  const stamp = parseInstant(at) ? `, ${formatWhen(at)}` : "";
  return `Changed by ${by.login}${stamp}`;
}

function describeError(e: unknown): string {
  if (e instanceof CoworkerTeamRefusalError) return e.message;
  return e instanceof Error ? e.message : String(e);
}

function triggerText(t: Trigger): string {
  if (t.trigger_kind === "ci_workflow") {
    const where = t.repository ? `${t.repository.path} workflow ${t.workflow_id}` : `workflow ${t.workflow_id}`;
    return `CI workflow: ${where}`;
  }
  return FILTERLESS.find((f) => f.kind === t.trigger_kind)?.label ?? t.trigger_kind;
}

interface FilterlessDraft {
  present: boolean;
  enabled: boolean;
}

interface CiDraft {
  enabled: boolean;
  kind: string;
  host: string;
  path: string;
  projectId: string;
  workflowId: string;
}

interface Draft {
  slug: string;
  name: string;
  objective: string;
  acceptableResult: string;
  admissionMode: AdmissionMode;
  admissionRule: string;
  override: Override;
  questionPolicy: string;
  filterless: Record<FilterlessKind, FilterlessDraft>;
  ci: CiDraft | null;
}

function blankDraft(): Draft {
  return {
    slug: "",
    name: "",
    objective: "",
    acceptableResult: "",
    admissionMode: "allow",
    admissionRule: "",
    override: "inherit",
    questionPolicy: "",
    filterless: {
      label: { present: false, enabled: false },
      slack_kickoff: { present: false, enabled: false },
      manual_api: { present: false, enabled: false },
    },
    ci: null,
  };
}

function draftOf(workType: CoworkerWorkType): Draft {
  const draft = blankDraft();
  draft.slug = workType.slug;
  draft.name = workType.name;
  draft.objective = workType.objective;
  draft.acceptableResult = workType.acceptable_result;
  draft.admissionMode = workType.admission_mode;
  draft.admissionRule = workType.admission_rule;
  draft.override = workType.autonomy_override;
  draft.questionPolicy = workType.question_policy ?? "";
  for (const t of workType.triggers) {
    if (t.trigger_kind === "ci_workflow") {
      draft.ci = {
        enabled: t.enabled,
        kind: t.repository?.kind ?? "github",
        host: t.repository?.host ?? "",
        path: t.repository?.path ?? "",
        projectId: t.repository?.project_id ?? "",
        workflowId: t.workflow_id === null ? "" : String(t.workflow_id),
      };
    } else {
      draft.filterless[t.trigger_kind] = { present: true, enabled: t.enabled };
    }
  }
  return draft;
}

function ciProblem(ci: CiDraft): string | null {
  const workflowId = ci.workflowId.trim();
  if (!/^[1-9][0-9]*$/.test(workflowId) || Number(workflowId) > MAX_WORKFLOW_ID) {
    return `The CI workflow id must be a whole number from 1 to ${MAX_WORKFLOW_ID}.`;
  }
  if (ci.kind.trim() === "" || ci.host.trim() === "" || ci.path.trim() === "" || ci.projectId.trim() === "") {
    return "The CI workflow needs a repository kind, host, path and project id.";
  }
  return null;
}

// What stops this draft from being saved, in the words shown beside the form.
function draftProblem(draft: Draft, creating: boolean): string | null {
  if (draft.name.trim() === "") return "Give the work type a name.";
  if (creating && !SLUG_PATTERN.test(draft.slug)) {
    return "The slug is lowercase letters, digits and hyphens, starting and ending with a letter or digit. It cannot change later.";
  }
  if (draft.objective.trim() === "") return "Say what the work type is for.";
  if (draft.acceptableResult.trim() === "") return "Say what an acceptable result looks like.";
  if (draft.admissionRule.trim() === "") return "Write the admission rule.";
  if (draft.ci) return ciProblem(draft.ci);
  return null;
}

function inputOf(draft: Draft, expectedVersion: number): CoworkerWorkTypeIn {
  const triggers: CoworkerWorkTypeIn["triggers"] = [];
  for (const { kind } of FILTERLESS) {
    const t = draft.filterless[kind];
    if (t.present || t.enabled) triggers.push({ trigger_kind: kind, enabled: t.enabled });
  }
  if (draft.ci) {
    triggers.push({
      trigger_kind: "ci_workflow",
      enabled: draft.ci.enabled,
      workflow_id: Number(draft.ci.workflowId.trim()),
      repository: {
        kind: draft.ci.kind.trim(),
        host: draft.ci.host.trim(),
        path: draft.ci.path.trim(),
        project_id: draft.ci.projectId.trim(),
      },
    });
  }
  const question = draft.questionPolicy.trim();
  return {
    expected_version: expectedVersion,
    slug: draft.slug,
    name: draft.name.trim(),
    objective: draft.objective.trim(),
    acceptable_result: draft.acceptableResult.trim(),
    triggers,
    admission_mode: draft.admissionMode,
    admission_rule: draft.admissionRule.trim(),
    autonomy_override: draft.override,
    question_policy: question === "" ? null : question,
  };
}

function TextField({
  label,
  value,
  onChange,
  testId,
  disabled,
  multiline,
  mono,
  maxLength = MAX_TEXT,
}: {
  label: string;
  value: string;
  onChange: (v: string) => void;
  testId: string;
  disabled?: boolean;
  multiline?: boolean;
  mono?: boolean;
  maxLength?: number;
}) {
  const id = useId();
  const common = {
    id,
    "data-testid": testId,
    value,
    disabled,
    maxLength,
    style: { ...FIELD_STYLE, fontFamily: mono ? C.mono : "inherit", width: "100%", boxSizing: "border-box" as const },
  };
  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
      <label htmlFor={id} style={LABEL_STYLE}>
        {label}
      </label>
      {multiline ? (
        <textarea {...common} rows={2} onChange={(e) => onChange(e.target.value)} />
      ) : (
        <input {...common} type="text" onChange={(e) => onChange(e.target.value)} />
      )}
    </div>
  );
}

function LevelSelect({
  team,
  label,
  value,
  onChange,
  testId,
  disabled,
  inheritLabel,
}: {
  team: CoworkerTeam;
  label: string;
  value: Override;
  onChange: (v: Override) => void;
  testId: string;
  disabled: boolean;
  inheritLabel?: string;
}) {
  const id = useId();
  return (
    <div style={{ display: "flex", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
      <label htmlFor={id} style={LABEL_STYLE}>
        {label}
      </label>
      <select
        id={id}
        data-testid={testId}
        value={String(value)}
        disabled={disabled}
        onChange={(e) => onChange(e.target.value === "inherit" ? "inherit" : Number(e.target.value))}
        style={FIELD_STYLE}
      >
        {inheritLabel ? <option value="inherit">{inheritLabel}</option> : null}
        {sortedLevels(team).map((l) => (
          <option key={l.level} value={String(l.level)}>
            {levelOptionLabel(team, l.level)}
          </option>
        ))}
      </select>
    </div>
  );
}

export type WorkSection = "all" | "autonomy" | "work-types" | "triggers" | "policies";

function DefaultsCard({ team, busy, run, section = "all" }: { team: CoworkerTeam; busy: boolean; run: Runner; section?: WorkSection }) {
  const [level, setLevel] = useState<number>(team.default_autonomy_level);
  const [policy, setPolicy] = useState(team.default_question_policy);
  const levelChanged = level !== team.default_autonomy_level;
  const policyChanged = policy !== team.default_question_policy;

  const save = () =>
    run("defaults", `Team defaults saved`, () =>
      patchCoworkerTeam(team.id, {
        expected_version: team.version,
        ...(levelChanged ? { default_autonomy_level: level } : {}),
        ...(policyChanged ? { default_question_policy: policy } : {}),
      }),
    );

  return (
    <div data-testid="team-work-defaults" style={ROW_STYLE}>
      <div style={{ fontWeight: 600, fontSize: 13.5, color: C.text2 }}>Team defaults</div>
      {section !== "policies" ? <><LevelSelect
        team={team}
        label="default autonomy"
        value={level}
        onChange={(v) => setLevel(Number(v))}
        testId="team-work-default-level"
        disabled={busy}
      />
      <div data-testid="team-work-default-description" style={{ fontSize: 12.5, color: C.text2, lineHeight: 1.45 }}>
        {levelDescription(team, level)}
      </div></> : null}
      {section !== "autonomy" ? <>
      <TextField
        label="default question policy"
        value={policy}
        onChange={setPolicy}
        testId="team-work-default-question-policy"
        disabled={busy}
        multiline
      />
      <div data-testid="team-work-always-ask" style={META_STYLE}>{`Always asks: ${team.always_ask}`}</div>
      <div data-testid="team-work-answer-surfaces" style={META_STYLE}>
        {team.answer_surfaces.length === 0
          ? "Questions can be answered nowhere yet."
          : `Questions can be answered on ${team.answer_surfaces.join(", ")}. A question blocks its item until answered.`}
      </div>
      </> : null}
      <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
        <Button
          label={busy ? "Saving…" : "Save defaults"}
          variant="secondary"
          size="sm"
          testId="team-work-defaults-save"
          disabled={busy || (!levelChanged && !policyChanged)}
          onClick={save}
        />
        <span style={META_STYLE}>{changedText(team.updated_by, team.updated_at)}</span>
      </div>
    </div>
  );
}

function Editor({
  team,
  workType,
  busy,
  run,
  onCancel,
  section = "all",
}: {
  team: CoworkerTeam;
  workType: CoworkerWorkType | null;
  busy: boolean;
  run: Runner;
  onCancel: () => void;
  section?: WorkSection;
}) {
  const creating = workType === null;
  const [draft, setDraft] = useState<Draft>(() => (workType ? draftOf(workType) : blankDraft()));
  const set = (patch: Partial<Draft>) => setDraft((d) => ({ ...d, ...patch }));
  const problem = draftProblem(draft, creating);
  const defaultName = levelName(team, team.default_autonomy_level);
  const effectiveLevel = draft.override === "inherit" ? team.default_autonomy_level : draft.override;

  const save = () =>
    run(
      "editor",
      creating ? `Work type ${draft.name.trim()} created` : `Work type ${draft.name.trim()} saved`,
      () => upsertCoworkerWorkType(team.id, workType?.id ?? null, inputOf(draft, team.version)),
    );

  return (
    <div data-testid="team-work-editor" style={{ ...ROW_STYLE, borderColor: C.borderStrong }}>
      <div style={{ fontWeight: 600, fontSize: 13.5, color: C.text2 }}>
        {creating ? "New work type" : `Edit ${workType.name}`}
      </div>
      {(section === "all" || section === "work-types") ? <><TextField
        label="name"
        value={draft.name}
        onChange={(name) => set({ name })}
        testId="team-work-name"
        disabled={busy}
        maxLength={MAX_NAME}
      />
      <TextField
        label={creating ? "slug (cannot change later)" : "slug (fixed)"}
        value={draft.slug}
        onChange={(slug) => set({ slug })}
        testId="team-work-slug"
        disabled={busy || !creating}
        mono
      />
      <TextField
        label="objective"
        value={draft.objective}
        onChange={(objective) => set({ objective })}
        testId="team-work-objective"
        disabled={busy}
        multiline
      />
      <TextField
        label="acceptable result"
        value={draft.acceptableResult}
        onChange={(acceptableResult) => set({ acceptableResult })}
        testId="team-work-acceptable-result"
        disabled={busy}
        multiline
      />
      {creating && section === "work-types" ? <TextField
        label="admission rule (description)"
        value={draft.admissionRule}
        onChange={(admissionRule) => set({ admissionRule })}
        testId="team-work-admission-rule"
        disabled={busy}
        multiline
      /> : null}
      </> : null}

      {(section === "all" || section === "triggers") ? <>
      <div style={LABEL_STYLE}>triggers</div>
      {FILTERLESS.map(({ kind, label, detail }) => (
        <label key={kind} style={{ display: "flex", alignItems: "center", gap: 8, fontSize: 12.5, color: C.text }}>
          <input
            type="checkbox"
            data-testid={`team-work-trigger-${kind}`}
            checked={draft.filterless[kind].enabled}
            disabled={busy}
            onChange={(e) =>
              set({ filterless: { ...draft.filterless, [kind]: { ...draft.filterless[kind], enabled: e.target.checked } } })
            }
          />
          <span>{label}</span>
          <span style={META_STYLE}>{detail}</span>
        </label>
      ))}
      {draft.ci ? (
        <CiFields ci={draft.ci} busy={busy} onChange={(ci) => set({ ci })} onRemove={() => set({ ci: null })} />
      ) : (
        <div>
          <Button
            label="Add a CI workflow trigger"
            variant="ghost"
            size="sm"
            testId="team-work-add-ci"
            disabled={busy}
            onClick={() => set({ ci: { enabled: true, kind: "github", host: "", path: "", projectId: "", workflowId: "" } })}
          />
        </div>
      )}

      <div style={LABEL_STYLE}>admission</div>
      <div style={{ display: "flex", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
        <select
          aria-label="admission mode"
          data-testid="team-work-admission-mode"
          value={draft.admissionMode}
          disabled={busy}
          onChange={(e) => set({ admissionMode: e.target.value as AdmissionMode })}
          style={FIELD_STYLE}
        >
          <option value="allow">Allow matching signals</option>
          <option value="deny">Deny: matching signals are not admitted</option>
        </select>
      </div>
      <TextField
        label="admission rule"
        value={draft.admissionRule}
        onChange={(admissionRule) => set({ admissionRule })}
        testId="team-work-admission-rule"
        disabled={busy}
        multiline
      />
      </> : null}

      {(section === "all" || section === "autonomy") ? <>
      <LevelSelect
        team={team}
        label="autonomy"
        value={draft.override}
        onChange={(override) => set({ override })}
        testId="team-work-override"
        disabled={busy}
        inheritLabel={`Inherit (team default: ${defaultName})`}
      />
      <div data-testid="team-work-override-description" style={{ fontSize: 12.5, color: C.text2, lineHeight: 1.45 }}>
        {levelDescription(team, effectiveLevel)}
      </div>
      </> : null}
      {(section === "all" || section === "policies") ?
      <TextField
        label={`question policy (empty inherits: ${workType ? workType.effective_question_policy || "none" : team.default_question_policy || "none"})`}
        value={draft.questionPolicy}
        onChange={(questionPolicy) => set({ questionPolicy })}
        testId="team-work-question-policy"
        disabled={busy}
        multiline
      /> : null}

      {problem ? (
        <div data-testid="team-work-editor-problem" style={META_STYLE}>
          {problem}
        </div>
      ) : null}
      <div style={{ display: "flex", gap: 8 }}>
        <Button
          label={busy ? "Saving…" : creating ? "Create work type" : "Save work type"}
          variant="primary"
          size="sm"
          testId="team-work-save"
          disabled={busy || problem !== null}
          onClick={save}
        />
        <Button label="Cancel" variant="ghost" size="sm" testId="team-work-cancel" disabled={busy} onClick={onCancel} />
      </div>
    </div>
  );
}

function CiFields({
  ci,
  busy,
  onChange,
  onRemove,
}: {
  ci: CiDraft;
  busy: boolean;
  onChange: (ci: CiDraft) => void;
  onRemove: () => void;
}) {
  const field = (label: string, key: keyof Omit<CiDraft, "enabled">, maxLength: number) => (
    <TextField
      label={label}
      value={ci[key]}
      onChange={(v) => onChange({ ...ci, [key]: v })}
      testId={`team-work-ci-${key}`}
      disabled={busy}
      maxLength={maxLength}
      mono
    />
  );
  return (
    <div data-testid="team-work-ci" style={{ ...ROW_STYLE, background: C.card }}>
      <label style={{ display: "flex", alignItems: "center", gap: 8, fontSize: 12.5, color: C.text }}>
        <input
          type="checkbox"
          data-testid="team-work-trigger-ci_workflow"
          checked={ci.enabled}
          disabled={busy}
          onChange={(e) => onChange({ ...ci, enabled: e.target.checked })}
        />
        <span>CI workflow</span>
        <span style={META_STYLE}>One per work type; a signal from this workflow</span>
      </label>
      {field("repository kind", "kind", MAX_IDENTITY)}
      {field("repository host", "host", MAX_IDENTITY)}
      {field("repository path", "path", MAX_PATH)}
      {field("repository project id", "projectId", MAX_IDENTITY)}
      {field("workflow id", "workflowId", 16)}
      <div>
        <Button label="Remove CI workflow trigger" variant="ghost" size="sm" testId="team-work-remove-ci" disabled={busy} onClick={onRemove} />
      </div>
    </div>
  );
}

function WorkTypeRow({
  team,
  workType,
  section = "all",
  busy,
  confirmingDelete,
  onEdit,
  onAskDelete,
  onCancelDelete,
  onDelete,
}: {
  team: CoworkerTeam;
  workType: CoworkerWorkType;
  section?: WorkSection;
  busy: boolean;
  confirmingDelete: boolean;
  onEdit: () => void;
  onAskDelete: () => void;
  onCancelDelete: () => void;
  onDelete: () => void;
}) {
  const effective = workType.effective_autonomy;
  const explicit = effective.source === "override";
  const off = effective.level === lowestLevel(team);
  const denied = workType.admission_mode === "deny";
  return (
    <div data-testid={`team-work-type-${workType.slug}`} style={ROW_STYLE}>
      <div style={{ display: "flex", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
        <span style={{ fontSize: 13.5, color: C.text, fontWeight: 500 }}>{workType.name}</span>
        <span style={{ fontFamily: C.mono, fontSize: 11.5, color: C.muted }}>{workType.slug}</span>
        <span style={{ marginLeft: "auto", display: "flex", gap: 6, flexWrap: "wrap" }}>
          {(section === "all" || section === "autonomy") ? <span data-testid={`team-work-effective-${workType.slug}`}>
            <Chip color={explicit ? C.brand : C.text2}>
              {`${levelName(team, effective.level)} (${explicit ? "explicit" : "inherited"})`}
            </Chip>
          </span> : null}
          {(section === "all" || section === "triggers") && denied ? <Chip color={C.warn}>Denied</Chip> : null}
        </span>
      </div>
      {(section === "all" || section === "autonomy" || section === "triggers") && (off || denied) ? (
        <div data-testid={`team-work-not-admitted-${workType.slug}`} style={{ fontSize: 12, color: C.warn }}>
          {denied ? "Admission is denied: matching signals are not admitted." : "Off: matching signals are not admitted."}
        </div>
      ) : null}
      {(section === "all" || section === "work-types") ? <><div style={{ fontSize: 12.5, color: C.text2, lineHeight: 1.45 }}>{workType.objective}</div><div style={META_STYLE}>{`Acceptable result: ${workType.acceptable_result}`}</div></> : null}
      {(section === "all" || section === "triggers") ? <><div style={META_STYLE}>{`Admission rule: ${workType.admission_rule}`}</div>
      <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
        {workType.triggers.length === 0 ? (
          <span style={META_STYLE}>No triggers: nothing is admitted into this work type.</span>
        ) : (
          workType.triggers.map((t) => (
            <Chip key={t.id} color={t.enabled ? C.text2 : C.muted}>
              {t.enabled ? triggerText(t) : `${triggerText(t)} (disabled)`}
            </Chip>
          ))
        )}
      </div>
      </> : null}
      {(section === "all" || section === "policies") ? <div style={META_STYLE}>{`Question policy: ${workType.effective_question_policy || "none"}`}</div> : null}
      <div style={META_STYLE}>{changedText(workType.updated_by, workType.updated_at)}</div>
      <div style={{ display: "flex", gap: 8 }}>
        <Button label="Edit" variant="secondary" size="sm" testId={`team-work-edit-${workType.slug}`} disabled={busy} onClick={onEdit} />
        {(section === "all" || section === "work-types") ? confirmingDelete ? (
          <>
            <Button label="Confirm delete" variant="danger" size="sm" testId={`team-work-confirm-delete-${workType.slug}`} disabled={busy} onClick={onDelete} />
            <Button label="Keep" variant="ghost" size="sm" disabled={busy} onClick={onCancelDelete} />
          </>
        ) : (
          <Button label="Delete" variant="danger" size="sm" testId={`team-work-delete-${workType.slug}`} disabled={busy} onClick={onAskDelete} />
        ) : null}
      </div>
    </div>
  );
}

type Runner = (scope: string, toast: string, write: () => Promise<CoworkerTeam>) => Promise<boolean>;

const SUMMARY_CELL = { padding: "10px 12px", borderBottom: `1px solid ${C.border}`, color: C.text2, fontSize: 12, textAlign: "left" as const, verticalAlign: "top" as const };

function triggerSource(trigger: Trigger): string {
  if (trigger.trigger_kind === "ci_workflow") return trigger.repository?.path ?? "CI workflow";
  if (trigger.trigger_kind === "label") return "Issue label";
  if (trigger.trigger_kind === "slack_kickoff") return "Slack";
  return "API";
}

export interface WiredTeamWorkSetupProps {
  team: CoworkerTeam;
  section?: WorkSection;
  /** A successful write's readback. */
  onSaved: (team: CoworkerTeam) => void;
  /** A stale write; the caller shows the banner and swaps in `error.current`. */
  onConflict: (error: CoworkerTeamConflictError) => void;
}

type Editing = { kind: "new" } | { kind: "edit"; id: string } | null;

function WorkSetup({ team, onSaved, onConflict, section = "all" }: WiredTeamWorkSetupProps) {
  const { dispatch } = useStore();
  const [busy, setBusy] = useState(false);
  const [editing, setEditing] = useState<Editing>(null);
  const [deleting, setDeleting] = useState<string | null>(null);
  const [error, setError] = useState<{ scope: string; message: string } | null>(null);

  const run: Runner = async (scope, toast, write) => {
    if (busy) return false;
    setBusy(true);
    setError(null);
    try {
      const next = await write();
      onSaved(next);
      dispatch({ type: "toast", message: toast });
      return true;
    } catch (e) {
      if (e instanceof CoworkerTeamConflictError) onConflict(e);
      else setError({ scope, message: describeError(e) });
      return false;
    } finally {
      setBusy(false);
    }
  };

  const editingType = editing?.kind === "edit" ? team.work_types.find((w) => w.id === editing.id) ?? null : null;
  const errorFor = (scope: string) =>
    error?.scope === scope ? (
      <div data-testid={`team-work-error-${scope}`} role="alert" style={{ fontSize: 12, color: C.destructive, lineHeight: 1.4 }}>
        {`Could not save: ${error.message}`}
      </div>
    ) : null;

  if (section === "autonomy") return <AutonomyPanel team={team} onSaved={onSaved} onConflict={onConflict} />;

  if (section === "policies") return <div data-testid="team-work-setup" style={{ display: "grid", gap: 15 }}>
    <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 320px), 1fr))", gap: 15 }}>
      <Card><h2 style={{ color: C.text, fontSize: 15, fontWeight: 550, margin: "0 0 12px" }}>Decision and question policy</h2>
        <p style={{ color: C.text2, fontSize: 12, lineHeight: 1.55, margin: "0 0 13px" }}>The team question policy applies unless a work type has its own policy. The autonomy dial controls which decision layers require a person.</p>
        <DefaultsCard team={team} busy={busy} run={run} section="policies" />{errorFor("defaults")}
        {team.work_types.map((w) => <div key={w.id} style={{ borderTop: `1px solid ${C.border}`, padding: "10px 0", fontSize: 12 }}><strong style={{ color: C.text }}>{w.name}</strong><div style={{ color: C.text2, lineHeight: 1.5, margin: "4px 0" }}>{w.effective_question_policy || "No question policy configured"}</div><Button label={`Edit ${w.name} policy`} variant="ghost" size="sm" onClick={() => { setError(null); setEditing({ kind: "edit", id: w.id }); }} /></div>)}
        <Button label="Open autonomy dial →" variant="ghost" size="sm" onClick={() => dispatch({ type: "go", nav: "autonomy" })} />
      </Card>
      <Card><h2 style={{ color: C.text, fontSize: 15, fontWeight: 550, margin: "0 0 12px" }}>Completion policy</h2>
        <p style={{ color: C.text2, fontSize: 12, lineHeight: 1.55, margin: "0 0 13px" }}>Each work type stores an acceptable result. A completed status alone does not indicate whether that result was achieved.</p>
        {team.work_types.length ? team.work_types.map((w) => <div key={w.id} style={{ display: "grid", gridTemplateColumns: "minmax(105px, .8fr) minmax(0, 1.5fr)", gap: 10, borderTop: `1px solid ${C.border}`, padding: "10px 0", fontSize: 12 }}><span style={{ color: C.muted }}>{w.name}</span><span style={{ color: C.text }}>{w.acceptable_result}</span></div>) : <p style={{ color: C.muted, fontSize: 12 }}>No work types configured.</p>}
        <p style={{ color: C.muted, fontSize: 11, lineHeight: 1.5, margin: "10px 0 0" }}>Edit acceptable results in Work types.</p>
      </Card>
    </div>
    {editingType ? <Card><Editor team={team} workType={editingType} busy={busy} run={run} onCancel={() => setEditing(null)} section="policies" />{errorFor("editor")}</Card> : null}
  </div>;

  return (
    <Card>
      <div data-testid="team-work-setup" style={{ padding: "4px 4px", display: "flex", flexDirection: "column", gap: 10 }}>
        <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
          <div style={{ fontWeight: 600, fontSize: 14, color: C.text2 }}>{section === "all" ? "Work setup" : section === "work-types" ? "Work types" : section[0].toUpperCase() + section.slice(1)}</div>
          <span data-testid="team-work-version" style={{ marginLeft: "auto", fontSize: 11, color: C.muted, fontFamily: C.mono }}>
            {`version ${team.version}`}
          </span>
        </div>
        <div style={{ color: C.muted, fontSize: 12.5 }}>
          {section === "work-types" ? "A work type defines its objective and acceptable result; it does not add board statuses." : section === "triggers" ? "Incoming signals create typed work. Each item retains its source and admission evidence." : "What this team takes on, which signals admit it, and how much each kind of work may decide without asking."}
        </div>

        {section === "all" ? <><DefaultsCard team={team} busy={busy} run={run} section={section} />{errorFor("defaults")}</> : null}

        <div style={{ display: "flex", alignItems: "center", gap: 8, marginTop: 4 }}>
          <div style={{ fontSize: 12, color: C.text2, fontFamily: C.mono }}>{section === "triggers" ? "Autonomous intake rules" : "Types of work"}</div>
          {(section === "all" || section === "work-types") ?
          <span style={{ marginLeft: "auto" }}>
            <Button
              label="Add work type"
              variant="secondary"
              size="sm"
              testId="team-work-add"
              disabled={busy || editing !== null}
              onClick={() => {
                setError(null);
                setDeleting(null);
                setEditing({ kind: "new" });
              }}
            />
          </span> : null}
        </div>

        {team.work_types.length === 0 && editing === null ? (
          <div data-testid="team-work-empty" style={{ ...ROW_STYLE, fontSize: 12.5, color: C.text2 }}>
            This team has no work types yet. Nothing is admitted until one has a matching trigger.
          </div>
        ) : null}

        {editing?.kind === "new" ? (
          <>
            <Editor team={team} workType={null} busy={busy} run={run} onCancel={() => setEditing(null)} section={section} />
            {errorFor("editor")}
          </>
        ) : null}

        {(section === "work-types" || section === "triggers") && team.work_types.length ? <div style={{ overflowX: "auto" }}><table style={{ width: "100%", borderCollapse: "collapse" }}><thead><tr>{(section === "work-types" ? ["Type", "Objective", "Satisfactory result", "Actions"] : ["Signal", "Source", "Creates", "Admission rule", "Actions"]).map((title) => <th key={title} style={{ ...SUMMARY_CELL, color: C.muted, fontWeight: 500 }}>{title}</th>)}</tr></thead><tbody>{section === "work-types" ? team.work_types.map((w) => <tr key={w.id} data-testid={`team-work-type-${w.slug}`}><td style={{ ...SUMMARY_CELL, color: C.text }}>{w.name}</td><td style={SUMMARY_CELL}>{w.objective}</td><td style={SUMMARY_CELL}>{w.acceptable_result}</td><td style={SUMMARY_CELL}><Button label="Edit" size="sm" variant="secondary" testId={`team-work-edit-${w.slug}`} disabled={busy} onClick={() => { setError(null); setDeleting(null); setEditing({ kind: "edit", id: w.id }); }} />{deleting === w.id ? <><Button label="Confirm delete" variant="danger" size="sm" testId={`team-work-confirm-delete-${w.slug}`} disabled={busy} onClick={() => void run(`delete-${w.id}`, `Work type ${w.name} deleted`, () => deleteCoworkerWorkType(team.id, w.id, team.version))} /><Button label="Keep" variant="ghost" size="sm" onClick={() => setDeleting(null)} /></> : <Button label="Delete" variant="ghost" size="sm" testId={`team-work-delete-${w.slug}`} disabled={busy} onClick={() => setDeleting(w.id)} />}{errorFor(`delete-${w.id}`)}</td></tr>) : team.work_types.flatMap((w) => w.triggers.length ? w.triggers.map((trigger) => <tr key={trigger.id} data-testid={`team-trigger-${trigger.id}`}><td style={SUMMARY_CELL}>{triggerText(trigger)}{!trigger.enabled ? " (disabled)" : ""}</td><td style={SUMMARY_CELL}>{triggerSource(trigger)}</td><td style={{ ...SUMMARY_CELL, color: C.text }}>{w.name}</td><td style={SUMMARY_CELL}>{w.admission_mode === "deny" ? "Denied · " : ""}{w.admission_rule}</td><td style={SUMMARY_CELL}><Button label={`Edit ${w.name}`} variant="secondary" size="sm" disabled={busy} onClick={() => { setError(null); setEditing({ kind: "edit", id: w.id }); }} /></td></tr>) : [<tr key={w.id}><td style={SUMMARY_CELL}>No trigger</td><td style={SUMMARY_CELL}>—</td><td style={SUMMARY_CELL}>{w.name}</td><td style={SUMMARY_CELL}>{w.admission_rule}</td><td style={SUMMARY_CELL}><Button label={`Edit ${w.name}`} variant="secondary" size="sm" disabled={busy} onClick={() => { setError(null); setEditing({ kind: "edit", id: w.id }); }} /></td></tr>])}</tbody></table></div> : null}

        {(section === "work-types" || section === "triggers") && editingType ? <><Editor team={team} workType={editingType} busy={busy} run={run} onCancel={() => setEditing(null)} section={section} />{errorFor("editor")}</> : null}

        {section === "all" ? team.work_types.map((w) =>
          editingType?.id === w.id ? (
            <div key={w.id} style={{ display: "flex", flexDirection: "column", gap: 8 }}>
              <Editor team={team} workType={w} busy={busy} run={run} onCancel={() => setEditing(null)} section={section} />
              {errorFor("editor")}
            </div>
          ) : (
            <div key={w.id} style={{ display: "flex", flexDirection: "column", gap: 8 }}>
              <WorkTypeRow
                team={team}
                workType={w}
                section={section}
                busy={busy}
                confirmingDelete={deleting === w.id}
                onEdit={() => {
                  setError(null);
                  setDeleting(null);
                  setEditing({ kind: "edit", id: w.id });
                }}
                onAskDelete={() => {
                  setError(null);
                  setDeleting(w.id);
                }}
                onCancelDelete={() => setDeleting(null)}
                onDelete={() =>
                  void run(`delete-${w.id}`, `Work type ${w.name} deleted`, () =>
                    deleteCoworkerWorkType(team.id, w.id, team.version),
                  )
                }
              />
              {errorFor(`delete-${w.id}`)}
            </div>
          ),
        ) : null}
      </div>
    </Card>
  );
}

const DECISION_LAYERS = [
  { name: "Architecture", detail: "Services, data stores, and public APIs" },
  { name: "Service boundaries", detail: "Contracts, shared dependencies, and pipelines" },
  { name: "Structure in a service", detail: "Modules and major classes" },
  { name: "Implementation detail", detail: "Code, tests, and small fixes" },
] as const;

type DialScope = "scheduled" | "mixed" | "limited" | "team";

// Only an enabled scheduled CI workflow uses levels 1 to 4 today; qualify the
// level tooltip wherever the dial governs or previews other work (#6435).
function levelTooltip(level: Level, off: number, scope: DialScope): string {
  if (scope === "scheduled" || level.level === off) return level.description;
  if (scope === "limited") return "Only Off and on apply today; levels 1–4 govern only scheduled CI repair.";
  if (scope === "mixed") return `${level.description} (levels 1–4 apply only to scheduled CI work)`;
  return `${level.description} (levels 1–4 govern only scheduled CI work)`;
}

function AutonomyDial({ team, value, onChange, inherit = false, label, disabled, scope = "scheduled" }: { team: CoworkerTeam; value: Override; onChange: (value: Override) => void; inherit?: boolean; label: string; disabled: boolean; scope?: DialScope }) {
  const off = lowestLevel(team);
  return <div role="group" aria-label={label} style={{ display: "inline-flex", flexWrap: "wrap", maxWidth: "100%", overflow: "hidden", border: "1px solid " + C.borderStrong, borderRadius: 8, background: C.input }}>
    {inherit ? <button type="button" disabled={disabled} aria-pressed={value === "inherit"} onClick={() => onChange("inherit")} style={dialStyle(value === "inherit", true, false, true)}>Default</button> : null}
    {sortedLevels(team).map((level, index) => <button key={level.level} type="button" disabled={disabled} aria-label={`${label}: ${level.name}`} aria-pressed={value === level.level} title={levelTooltip(level, off, scope)} onClick={() => onChange(level.level)} style={dialStyle(value === level.level, !inherit && index === 0, level.level === off)}>{level.level === off ? "Off" : level.level}</button>)}
  </div>;
}

function dialStyle(active: boolean, first = false, off = false, wide = false) {
  return { minWidth: wide ? 62 : 39, padding: "8px 10px", border: 0, borderLeft: first ? 0 : "1px solid " + C.borderStrong, background: active ? (off ? C.borderStrong : C.card) : "transparent", color: active ? (off ? C.text : C.brand) : C.text2, fontWeight: active ? 700 : 500, fontSize: 13, cursor: "pointer" } as const;
}

function decisionSummary(level: number, off: number): string {
  if (level === off) return "No work is admitted";
  const names = DECISION_LAYERS.slice(0, 5 - level).map((layer) => layer.name.toLowerCase());
  return names.length === 4 ? "Asks about every decision" : `Asks about ${names.join(" and ")}`;
}

const ONLY_OFF_AND_ON_TEXT = "Only Off and on apply today. Levels 1–4 govern only scheduled CI repair.";
const MIXED_LIMIT_TEXT = "Levels 1–4 apply only to its scheduled CI work.";

function workTypeDecisionSummary(team: CoworkerTeam, workType: CoworkerWorkType, effective: number): string {
  if (effective === lowestLevel(team)) return "No work is admitted";
  if (!hasEnabledCiTrigger(workType)) return "Only Off and on apply today.";
  const summary = decisionSummary(effective, lowestLevel(team));
  return hasEnabledNonCiTrigger(workType) ? `${summary}. ${MIXED_LIMIT_TEXT}` : summary;
}

function AutonomyPanel({ team, onSaved, onConflict }: { team: CoworkerTeam; onSaved: (team: CoworkerTeam) => void; onConflict: (error: CoworkerTeamConflictError) => void }) {
  const { dispatch } = useStore();
  const [busy, setBusy] = useState(false);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [draftDefault, setDraftDefault] = useState(team.default_autonomy_level);
  const [overrides, setOverrides] = useState<Record<string, Override>>(() => Object.fromEntries(team.work_types.map((workType) => [workType.id, workType.autonomy_override])));
  const [selectedId, setSelectedId] = useState(team.work_types[0]?.id ?? null);
  const selected = team.work_types.find((workType) => workType.id === selectedId) ?? null;
  const selectedOverride = selected ? overrides[selected.id] ?? selected.autonomy_override : "inherit";
  const previewLevel = selectedOverride === "inherit" ? draftDefault : selectedOverride;
  const dirtyDefault = draftDefault !== team.default_autonomy_level;
  const dirtyTypes = team.work_types.filter((workType) => overrides[workType.id] !== workType.autonomy_override);
  const dirty = dirtyDefault || dirtyTypes.length > 0;
  const setOverride = (id: string, value: Override) => setOverrides((current) => ({ ...current, [id]: value }));
  const discard = () => {
    setDraftDefault(team.default_autonomy_level);
    setOverrides(Object.fromEntries(team.work_types.map((workType) => [workType.id, workType.autonomy_override])));
  };
  const savePolicy = async () => {
    if (busy || !dirty) return;
    setBusy(true);
    setSaveError(null);
    let current = team;
    try {
      if (dirtyDefault) current = await patchCoworkerTeam(team.id, { expected_version: current.version, default_autonomy_level: draftDefault });
      for (const changed of dirtyTypes) {
        const workType = current.work_types.find((row) => row.id === changed.id);
        if (!workType) throw new Error(`${changed.name} is no longer on this team.`);
        current = await upsertCoworkerWorkType(team.id, workType.id, inputOf({ ...draftOf(workType), override: overrides[changed.id] }, current.version));
      }
      onSaved(current);
      dispatch({ type: "toast", message: "Autonomy policy saved" });
    } catch (error) {
      if (error instanceof CoworkerTeamConflictError) onConflict(error);
      else {
        const message = `Could not save autonomy: ${describeError(error)}`;
        setSaveError(message);
        dispatch({ type: "toast", message });
        if (current.version !== team.version) onSaved(current);
        else {
          try {
            const refreshed = (await listCoworkerTeams()).find((row) => row.id === team.id);
            if (refreshed && refreshed.version !== team.version) onSaved(refreshed);
          } catch { /* Keep the unsaved preview visible if refresh is unavailable. */ }
        }
      }
    } finally {
      setBusy(false);
    }
  };

  const selectedCiGoverned = selected ? hasEnabledCiTrigger(selected) : true;
  const selectedMixed = selected !== null && selectedCiGoverned && hasEnabledNonCiTrigger(selected);
  const teamDefaultOnly = selected === null;
  const summary = decisionSummary(previewLevel, lowestLevel(team)).toLowerCase();
  const previewText = selected && !selectedCiGoverned
    ? ONLY_OFF_AND_ON_TEXT
    : selectedMixed
    ? `For its scheduled CI work, at this level the co-worker ${summary}. Questions are routed through the configured identity and channel. ${team.always_ask} Existing PR review and merge rules still apply.`
    : teamDefaultOnly
    ? `For scheduled CI work, at this level the co-worker ${summary}. Questions are routed through the configured identity and channel. ${team.always_ask} Existing PR review and merge rules still apply.`
    : `At this level, the co-worker ${summary}. Questions are routed through the configured identity and channel. ${team.always_ask} Existing PR review and merge rules still apply.`;

  return <div data-testid="team-autonomy" style={{ display: "grid", gap: 15 }}>
    {dirty ? <div style={{ border: "1px solid " + C.warn, background: C.card, borderRadius: 9, padding: "12px 14px", display: "flex", alignItems: "center", justifyContent: "space-between", gap: 14, flexWrap: "wrap", color: C.warn, fontSize: 13 }}>
      <span><strong>Unsaved preview.</strong> The autonomy preview below reflects your changes; saved policy still governs work.</span>
      <div style={{ display: "flex", gap: 8 }}><Button label="Discard" size="sm" variant="ghost" onClick={discard} disabled={busy} /><Button label={busy ? "Saving…" : "Save policy"} size="sm" variant="primary" onClick={() => void savePolicy()} disabled={busy} /></div>
    </div> : null}
    {saveError ? <div role="alert" style={{ color: C.destructive, fontSize: 13 }}>{saveError}</div> : null}
    <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 500px), 1fr))", gap: 15, alignItems: "start" }}>
      <div style={{ display: "grid", gap: 15 }}>
        <Card>
          <h2 style={{ margin: "0 0 8px", fontSize: 15, color: C.text }}>Team default</h2>
          <p style={{ margin: "0 0 14px", fontSize: 13, lineHeight: 1.5, color: C.text2 }}>Applies to work types set to Default. Off does not admit matching signals; levels 1–4 govern only scheduled CI work.</p>
          <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", gap: 10, flexWrap: "wrap" }}>
            <AutonomyDial team={team} value={draftDefault} onChange={(value) => setDraftDefault(Number(value))} label="Team default autonomy" disabled={busy} scope="team" />
            <Chip color={C.brand}>{draftDefault === lowestLevel(team) ? "Off" : `L${draftDefault} · ${levelName(team, draftDefault)}`}</Chip>
          </div>
          <div style={{ display: "flex", gap: 8, flexWrap: "wrap", marginTop: 14 }}>{sortedLevels(team).map((level) => <Chip key={level.level} color={C.text2}>{level.level === lowestLevel(team) ? "Off" : `${level.level} · ${level.name}`}</Chip>)}</div>
          <div data-testid="team-autonomy-default-detail" style={{ marginTop: 12, color: C.text2, fontSize: 13, lineHeight: 1.5 }}>{draftDefault === lowestLevel(team) ? levelDescription(team, draftDefault) : `For scheduled CI work only: ${levelDescription(team, draftDefault)}`}</div>
        </Card>
        <Card>
          <h2 style={{ margin: "0 0 8px", fontSize: 15, color: C.text }}>By work type</h2>
          <p style={{ margin: "0 0 14px", fontSize: 13, lineHeight: 1.5, color: C.text2 }}>Select a work type to inspect its autonomy policy. Set an override or return it to the team default.</p>
          {team.work_types.length === 0 ? <div style={{ color: C.muted, fontSize: 13 }}>No work types yet. Add one in Team setup.</div> : null}
          <div>{team.work_types.map((workType) => {
            const override = overrides[workType.id] ?? workType.autonomy_override;
            const effective = override === "inherit" ? draftDefault : override;
            const dialScope: DialScope = !hasEnabledCiTrigger(workType) ? "limited" : hasEnabledNonCiTrigger(workType) ? "mixed" : "scheduled";
            return <div key={workType.id} style={{ display: "flex", flexWrap: "wrap", gap: "10px 12px", alignItems: "center", padding: "14px 10px", borderTop: "1px solid " + C.border, background: selectedId === workType.id ? C.hover : "transparent", borderRadius: selectedId === workType.id ? 7 : 0 }}>
              <div style={{ flex: "1 1 150px", minWidth: 0 }}><button type="button" onClick={() => setSelectedId(workType.id)} style={{ border: 0, background: "none", padding: 0, color: C.link, fontSize: 13, fontWeight: 600, textAlign: "left", cursor: "pointer" }}>{workType.name} →</button><div style={{ marginTop: 4, color: C.muted, fontSize: 12 }}>{`${override === "inherit" ? "Uses team default" : "Override"} · ${levelName(team, effective)}`}</div></div>
              <AutonomyDial team={team} value={override} onChange={(value) => { setSelectedId(workType.id); setOverride(workType.id, value); }} inherit label={`${workType.name} autonomy`} disabled={busy} scope={dialScope} />
              <div style={{ flex: "1 1 100%", color: C.text2, fontSize: 12, lineHeight: 1.4 }}>{workTypeDecisionSummary(team, workType, effective)}</div>
            </div>;
          })}</div>
        </Card>
      </div>
      <div style={{ display: "grid", gap: 15 }}>
        <Card>
          <h2 style={{ margin: "0 0 8px", fontSize: 15, color: C.text }}>{selected ? `${selected.name} · ${previewLevel === lowestLevel(team) ? "Off" : `Level ${previewLevel} · ${levelName(team, previewLevel)}`}` : `Team default · ${levelName(team, draftDefault)}`}</h2>
          <p style={{ margin: "0 0 14px", color: C.text2, fontSize: 13, lineHeight: 1.5 }}>{selected && !selectedCiGoverned ? "The dial previews the work type's autonomy level; Save policy applies it. Only Off and on apply today; levels 1–4 govern only scheduled CI repair." : selectedMixed ? "Move a dial to preview the decision guidance below. Levels 1–4 apply only to its scheduled CI work." : teamDefaultOnly ? "Move a dial to preview the decision guidance below. Levels 1–4 apply only to scheduled CI work." : "Move a dial to preview which decisions the co-worker makes and which need human input."}</p>
          {previewLevel === lowestLevel(team) ? <div style={{ padding: 14, border: "1px solid " + C.border, borderRadius: 8, color: C.text2, fontSize: 13 }}>Matching signals are not admitted; no work item is created.</div> : selected && !selectedCiGoverned ? <div data-testid="team-autonomy-limit" style={{ padding: 14, border: "1px solid " + C.border, borderRadius: 8, color: C.text2, fontSize: 13, lineHeight: 1.5 }}>{ONLY_OFF_AND_ON_TEXT}</div> : <>
            {selectedMixed || teamDefaultOnly ? <div data-testid="team-autonomy-limit" style={{ marginBottom: 10, padding: "11px 13px", border: "1px solid " + C.warn, background: C.card, borderRadius: 9, color: C.text2, fontSize: 13, lineHeight: 1.5 }}>{selectedMixed ? MIXED_LIMIT_TEXT : "Levels 1–4 apply only to scheduled CI work."}</div> : null}
            <div data-testid="team-autonomy-decision-table" style={{ display: "grid", gap: 5 }}>{DECISION_LAYERS.map((layer, index) => {
              const asks = index < 5 - previewLevel;
              return <div key={layer.name} style={{ border: "1px solid " + (asks ? C.warn : C.brand), borderRadius: 8, padding: 12, display: "flex", flexWrap: "wrap", gap: "4px 12px", alignItems: "center", background: asks ? C.card : C.darkest, fontSize: 13 }}><strong style={{ flex: "0 0 150px", color: C.text }}>{layer.name}</strong><span style={{ flex: "1 1 160px", color: C.muted, fontSize: 12 }}>{layer.detail}</span><span style={{ marginLeft: "auto", color: asks ? C.warn : C.brand, fontSize: 12, whiteSpace: "nowrap" }}>{asks ? "Ask a person" : "Co-worker decides"}</span></div>;
            })}</div>
            <div style={{ marginTop: 14, padding: "11px 13px", border: "1px solid " + C.borderStrong, background: C.card, borderRadius: 9, color: C.text2, fontSize: 13, lineHeight: 1.5 }}>{previewText}</div>
          </>}
        </Card>
      </div>
    </div>
  </div>;
}

export function WiredTeamWorkSetup(props: WiredTeamWorkSetupProps) {
  // Keyed by team and version: a new readback (a save, or a conflict's current
  // value) resets every unsaved edit to what the API now holds.
  return <WorkSetup key={`${props.team.id}:${props.team.version}`} {...props} />;
}
