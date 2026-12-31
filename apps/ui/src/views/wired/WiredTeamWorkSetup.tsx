import { useEffect, useId, useRef, useState } from "react";
import { C } from "../../tokens";
import { Button, Card, Chip } from "../../primitives";
import { useStore } from "../../state/store";
import {
  CoworkerTeamConflictError,
  CoworkerTeamRefusalError,
  deleteCoworkerIntakeRule,
  deleteCoworkerWorkType,
  getSignalCatalog,
  listCoworkerTeams,
  listProviderLabels,
  listProviderOptions,
  listProviderWorkflows,
  patchCoworkerTeam,
  previewIntakeRule,
  upsertCoworkerIntakeRule,
  upsertCoworkerWorkType,
  type CoworkerIntakeRule,
  type CoworkerIntakeRuleDraftIn,
  type CoworkerIntakeRuleIn,
  type CoworkerIntakeRulePreview,
  type CoworkerTeam,
  type CoworkerWorkType,
  type CoworkerWorkTypeIn,
  type ProviderLabels,
  type ProviderOptions,
  type ProviderWorkflows,
  type SignalCatalog,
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

function hasEnabledCiPath(team: CoworkerTeam, workType: CoworkerWorkType): boolean {
  return hasEnabledCiTrigger(workType) || team.intake_rules.some(
    (rule) => rule.work_type_id === workType.id && rule.enabled && rule.signal_key === "ci.scheduled_test_failure",
  );
}

function hasEnabledNonCiPath(team: CoworkerTeam, workType: CoworkerWorkType): boolean {
  return hasEnabledNonCiTrigger(workType) || team.intake_rules.some(
    (rule) => rule.work_type_id === workType.id && rule.enabled && rule.signal_key !== "ci.scheduled_test_failure",
  );
}

function hasEnabledIntakePath(team: CoworkerTeam, workType: CoworkerWorkType): boolean {
  return team.intake_rules.some(
    (rule) => rule.work_type_id === workType.id && rule.enabled && rule.legacy_trigger_id === null,
  ) || workType.triggers.some(
    (trigger) => trigger.enabled && trigger.trigger_kind !== "manual_api",
  );
}

// The lowest level means matching signals are not admitted; say so wherever it is chosen or shown.
function levelOptionLabel(team: CoworkerTeam, level: number): string {
  const name = levelName(team, level);
  return level === lowestLevel(team) ? `${name}: matching signals are not admitted` : name;
}

function changedText(by: { login: string } | null, at: string | null): string {
  if (!by) return "Not changed yet";
  const when = at ? new Date(at) : null;
  const stamp = when && !Number.isNaN(when.getTime()) ? `, ${when.toLocaleString()}` : "";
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


interface RuleConditionDraft {
  field: string;
  operator: string;
  value: string;
}

interface RuleDraft {
  workTypeId: string;
  agentId: string;
  signalKey: string;
  connectionName: string;
  bindingName: string;
  providerKind: string;
  sourceHost: string;
  resourceKind: "repository" | "tracker" | "connection";
  resourceNativeId: string;
  resourceDisplayName: string;
  pickupLabels: string[];
  classificationSample: string[];
  conditions: RuleConditionDraft[];
  notes: string;
  enabled: boolean;
}

function blankRule(team: CoworkerTeam, workTypeId?: string, signalKey = "tracker.issue_selected"): RuleDraft {
  return {
    workTypeId: workTypeId || team.work_types[0]?.id || "",
    agentId: team.members[0]?.agent_id || "",
    signalKey,
    connectionName: "",
    bindingName: "",
    providerKind: "",
    sourceHost: "",
    resourceKind: "repository",
    resourceNativeId: "",
    resourceDisplayName: "",
    pickupLabels: [],
    classificationSample: [],
    conditions: [],
    notes: "",
    enabled: true,
  };
}

function draftOfRule(team: CoworkerTeam, rule: CoworkerIntakeRule): RuleDraft {
  return {
    workTypeId: rule.work_type_id,
    agentId: rule.agent_id || team.members[0]?.agent_id || "",
    signalKey: rule.signal_key,
    connectionName: rule.connection_name,
    bindingName: rule.binding_name,
    providerKind: rule.provider_kind,
    sourceHost: rule.source_host,
    resourceKind: rule.resource_kind,
    resourceNativeId: rule.resource_native_id,
    resourceDisplayName: rule.resource_display_name,
    pickupLabels: [...rule.pickup_labels],
    classificationSample: [],
    conditions: rule.conditions.map((condition) => ({
      field: condition.field,
      operator: condition.operator,
      value: condition.value === null || condition.value === undefined
        ? ""
        : Array.isArray(condition.value)
          ? condition.value.join(", ")
          : String(condition.value),
    })),
    notes: rule.notes,
    enabled: rule.enabled,
  };
}

function ruleSummary(draft: RuleDraft, team: CoworkerTeam): string {
  const workType = team.work_types.find((row) => row.id === draft.workTypeId)?.name || "this work type";
  const where = draft.resourceDisplayName || draft.resourceNativeId || "the selected resource";
  if (draft.signalKey === "tracker.issue_selected") {
    const labels = draft.pickupLabels.length ? draft.pickupLabels.join(", ") : "no label selected";
    let text = `Start ${workType} when an authorized person applies any of ${labels} to an issue in ${where}.`;
    if (draft.conditions.length) {
      text += " Also require " + draft.conditions.map((condition) => `${condition.field} ${condition.operator} ${condition.value}`).join(" and ") + ".";
    }
    return text;
  }
  const workflow = draft.conditions.find((condition) => condition.field === "wrapper_workflow_id")?.value;
  return `Start ${workType} when scheduled workflow ${workflow || "not selected"} fails in ${where}.`;
}

function ruleInputOf(draft: RuleDraft, expectedVersion: number): CoworkerIntakeRuleIn {
  const definition = catalogDefinitionCache.find((item) => item.key === draft.signalKey);
  const fieldTypes = new Map((definition?.fields ?? []).map((field) => [field.name, field.type]));
  const conditions = draft.conditions
    .filter((condition) => condition.field.trim() !== "")
    .map((condition) => {
      let value: unknown = condition.value;
      if (condition.operator === "exists" || condition.operator === "not_exists") value = null;
      else if (condition.operator === "in" || condition.operator === "not_in" || condition.operator === "contains_any" || condition.operator === "contains_all") {
        value = condition.value.split(",").map((part) => part.trim()).filter(Boolean);
      } else if (fieldTypes.get(condition.field) === "integer") {
        value = Number(condition.value);
      }
      return { field: condition.field, operator: condition.operator, value: value as never };
    });
  const base: CoworkerIntakeRuleIn = {
    expected_version: expectedVersion,
    work_type_id: draft.workTypeId,
    agent_id: draft.agentId,
    signal_key: draft.signalKey,
    provider_kind: draft.providerKind,
    source_host: draft.sourceHost,
    connection_name: draft.connectionName,
    binding_name: draft.bindingName,
    resource_kind: draft.resourceKind,
    resource_native_id: draft.resourceNativeId,
    resource_display_name: draft.resourceDisplayName,
    pickup_labels: draft.pickupLabels,
    conditions,
    notes: draft.notes,
    enabled: draft.enabled,
  };
  return base;
}

let catalogDefinitionCache: SignalCatalog["definitions"] = [];

function RuleEditor({
  team,
  rule,
  initialWorkTypeId,
  initialSignalKey,
  busy,
  onSaved,
  onConflict,
  onCancel,
  onToast,
}: {
  team: CoworkerTeam;
  rule: CoworkerIntakeRule | null;
  initialWorkTypeId?: string;
  initialSignalKey?: string;
  busy: boolean;
  onSaved: (team: CoworkerTeam) => void;
  onConflict: (error: CoworkerTeamConflictError) => void;
  onCancel: () => void;
  onToast: (message: string) => void;
}) {
  const [draft, setDraft] = useState<RuleDraft>(() =>
    rule ? draftOfRule(team, rule) : blankRule(team, initialWorkTypeId, initialSignalKey),
  );
  const [catalog, setCatalog] = useState<SignalCatalog | null>(null);
  const [options, setOptions] = useState<ProviderOptions | null>(null);
  const [labels, setLabels] = useState<ProviderLabels | null>(null);
  const [workflows, setWorkflows] = useState<ProviderWorkflows | null>(null);
  const [preview, setPreview] = useState<Array<{ name: string; result: CoworkerIntakeRulePreview }>>([]);
  const [ciPreview, setCiPreview] = useState<CoworkerIntakeRulePreview | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [working, setWorking] = useState(false);
  const [loading, setLoading] = useState(true);
  const [baseVersion] = useState(team.version);
  const isTracker = draft.signalKey === "tracker.issue_selected";
  const set = (patch: Partial<RuleDraft>) => setDraft((current) => ({ ...current, ...patch }));

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    void getSignalCatalog()
      .then((next) => {
        if (!cancelled) {
          catalogDefinitionCache = next.definitions;
          setCatalog(next);
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) setError(describeError(err));
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => { cancelled = true; };
  }, []);

  useEffect(() => {
    let cancelled = false;
    void listProviderOptions(team.id, draft.signalKey)
      .then((next) => {
        if (cancelled) return;
        setOptions(next);
        const first = next.resources.find((item) => item.team_scope) ?? next.resources[0];
        if (first) {
          setDraft((current) => current.resourceNativeId ? current : {
            ...current,
            connectionName: first.connection_name,
            bindingName: first.binding_name,
            providerKind: first.provider_kind,
            sourceHost: first.source_host,
            resourceKind: first.resource_kind,
            resourceNativeId: first.resource_native_id,
            resourceDisplayName: first.display_name,
          });
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) setError(describeError(err));
      });
    return () => { cancelled = true; };
  }, [team.id, draft.signalKey]);

  useEffect(() => {
    let cancelled = false;
    if (!draft.connectionName || !draft.resourceNativeId) {
      setLabels(null);
      setWorkflows(null);
      return;
    }
    if (isTracker) {
      void listProviderLabels(team.id, draft.connectionName, draft.resourceNativeId)
        .then((next) => { if (!cancelled) setLabels(next); })
        .catch((err: unknown) => { if (!cancelled) setLabels({ labels: [], observable: false, limitation: describeError(err) } as ProviderLabels); });
    } else {
      void listProviderWorkflows(team.id, draft.connectionName, draft.resourceNativeId)
        .then((next) => { if (!cancelled) setWorkflows(next); })
        .catch((err: unknown) => { if (!cancelled) setWorkflows({ workflows: [], observable: false, limitation: describeError(err) } as ProviderWorkflows); });
    }
    return () => { cancelled = true; };
  }, [team.id, draft.connectionName, draft.resourceNativeId, isTracker]);

  const definition = catalog?.definitions.find((item) => item.key === draft.signalKey) ?? null;
  const resource = options?.resources.find((item) =>
    item.connection_name === draft.connectionName
    && item.resource_native_id === draft.resourceNativeId
    && item.binding_name === draft.bindingName,
  ) ?? null;
  const unavailableLimitation = isTracker
    ? (labels && !labels.observable ? labels.limitation : resource && !resource.observable ? resource.limitation : options?.limitation ?? null)
    : (resource && !resource.observable ? resource.limitation : null);
  const pickerMissing = isTracker && draft.providerKind !== "" && draft.providerKind !== "github";
  const workflowSelected = draft.conditions.find((condition) => condition.field === "wrapper_workflow_id")?.value ?? "";
  const selectedWorkflow = workflows?.workflows.find((workflow) => String(workflow.id) === workflowSelected) ?? null;
  const workflowBlocked = !isTracker && (
    workflowSelected === ""
    || selectedWorkflow === null
    || !selectedWorkflow.observable
    || workflows?.observable === false
    || workflows === null
  );
  const saveBlocked = draft.enabled && (
    !draft.workTypeId || !draft.agentId || !draft.resourceNativeId
    || (isTracker && (draft.pickupLabels.length === 0 || pickerMissing || labels?.observable === false || (resource?.observable === false)))
    || (!isTracker && workflowBlocked)
  );
  const busyNow = busy || working;

  const updateCondition = (index: number, patch: Partial<RuleConditionDraft>) => {
    setDraft((current) => ({
      ...current,
      conditions: current.conditions.map((condition, at) => (at === index ? { ...condition, ...patch } : condition)),
    }));
  };

  const previewTrackerCombinations = async () => {
    if (draft.pickupLabels.length < 2) return;
    setWorking(true);
    setError(null);
    try {
      const [first, second] = draft.pickupLabels;
      const combos = [
        { name: "Neither label", labels: [] as string[] },
        { name: `Only ${first}`, labels: [first] },
        { name: `Only ${second}`, labels: [second] },
        { name: "Both labels", labels: [first, second] },
      ];
      const ruleDraft: CoworkerIntakeRuleDraftIn = {
        work_type_id: draft.workTypeId,
        agent_id: draft.agentId,
        signal_key: draft.signalKey,
        provider_kind: draft.providerKind,
        source_host: draft.sourceHost,
        connection_name: draft.connectionName,
        binding_name: draft.bindingName,
        resource_kind: draft.resourceKind,
        resource_native_id: draft.resourceNativeId,
        resource_display_name: draft.resourceDisplayName,
        pickup_labels: draft.pickupLabels,
        conditions: ruleInputOf(draft, baseVersion).conditions,
        notes: draft.notes,
        enabled: draft.enabled,
      };
      const results = [];
      for (const combo of combos) {
        const result = await previewIntakeRule(team.id, {
          signal_key: draft.signalKey,
          rule_id: rule?.id ?? null,
          labels: [...combo.labels, ...draft.classificationSample],
          sample: {
            signal_key: draft.signalKey,
            source_system_kind: draft.providerKind,
            source_host: draft.sourceHost,
            resource_native_id: draft.resourceNativeId,
            label: combo.labels[0] ?? "",
          },
          rule: ruleDraft,
        });
        results.push({ name: combo.name, result });
      }
      setPreview(results);
    } catch (err) {
      setError(describeError(err));
    } finally {
      setWorking(false);
    }
  };

  const previewScheduled = async () => {
    setWorking(true);
    setError(null);
    try {
      const result = await previewIntakeRule(team.id, {
        signal_key: draft.signalKey,
        rule_id: rule?.id ?? null,
        sample: {
          signal_key: draft.signalKey,
          source_system_kind: draft.providerKind,
          source_host: draft.sourceHost,
          resource_native_id: draft.resourceNativeId,
          state: "failed",
          wrapper_workflow_id: workflowSelected === "" ? null : Number(workflowSelected),
        },
        rule: {
          work_type_id: draft.workTypeId,
          agent_id: draft.agentId,
          signal_key: draft.signalKey,
          provider_kind: draft.providerKind,
          source_host: draft.sourceHost,
          connection_name: draft.connectionName,
          binding_name: draft.bindingName,
          resource_kind: draft.resourceKind,
          resource_native_id: draft.resourceNativeId,
          resource_display_name: draft.resourceDisplayName,
          pickup_labels: draft.pickupLabels,
          conditions: ruleInputOf(draft, baseVersion).conditions,
          notes: draft.notes,
          enabled: draft.enabled,
        },
      });
      setCiPreview(result);
    } catch (err) {
      setError(describeError(err));
    } finally {
      setWorking(false);
    }
  };

  const save = async () => {
    if (busyNow || saveBlocked) return;
    setWorking(true);
    setError(null);
    try {
      const saved = await upsertCoworkerIntakeRule(team.id, rule?.id ?? null, ruleInputOf(draft, baseVersion));
      onSaved(saved);
      onToast("Intake rule saved");
      onCancel();
    } catch (err) {
      if (err instanceof CoworkerTeamConflictError) onConflict(err);
      else setError(describeError(err));
    } finally {
      setWorking(false);
    }
  };

  const labelChoices = Array.from(new Set([...(labels?.labels.map((item) => item.name) ?? []), ...draft.pickupLabels]));
  const outcomeText = (outcome: CoworkerIntakeRulePreview["outcome"]) => ({
    match: "Match",
    no_match: "No match",
    denied: "Denied",
    conflict: "Conflict · ask a person",
  })[outcome];

  return <div data-testid="team-intake-rule-editor" style={{ ...ROW_STYLE, borderColor: C.borderStrong }}>
    <div style={{ fontWeight: 600, fontSize: 13, color: C.text }}>{rule ? "Edit work intake rule" : "New work intake rule"}</div>
    {loading ? <div style={META_STYLE}>Loading signal catalog…</div> : null}
    <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(190px, 1fr))", gap: 10 }}>
      <label style={LABEL_STYLE}>Signal work type
        <select data-testid="rule-work-type" value={draft.workTypeId} onChange={(event) => set({ workTypeId: event.target.value })} style={FIELD_STYLE}>
          <option value="">Choose a work type</option>
          {team.work_types.map((workType) => <option key={workType.id} value={workType.id}>{workType.name}</option>)}
        </select>
      </label>
      <label style={LABEL_STYLE}>Assigned co-worker
        <select data-testid="rule-agent" value={draft.agentId} onChange={(event) => set({ agentId: event.target.value })} style={FIELD_STYLE}>
          <option value="">Choose a co-worker</option>
          {team.members.map((member) => <option key={member.agent_id} value={member.agent_id}>{member.agent_name}</option>)}
        </select>
      </label>
      <label style={LABEL_STYLE}>Signal
        <select data-testid="rule-signal" value={draft.signalKey} onChange={(event) => set({ signalKey: event.target.value, resourceNativeId: "", connectionName: "", bindingName: "", pickupLabels: [], conditions: [] })} style={FIELD_STYLE}>
          {(catalog?.definitions ?? [{ key: draft.signalKey, name: draft.signalKey }]).map((item) => <option key={item.key} value={item.key}>{item.name}</option>)}
        </select>
      </label>
      <label style={LABEL_STYLE}>Connection and resource
        <select
          data-testid="rule-resource"
          value={draft.resourceNativeId ? `${draft.connectionName}|${draft.resourceNativeId}|${draft.bindingName}` : ""}
          onChange={(event) => {
            const selected = options?.resources.find((item) => `${item.connection_name}|${item.resource_native_id}|${item.binding_name}` === event.target.value);
            if (!selected) return;
            set({
              connectionName: selected.connection_name,
              bindingName: selected.binding_name,
              providerKind: selected.provider_kind,
              sourceHost: selected.source_host,
              resourceKind: selected.resource_kind,
              resourceNativeId: selected.resource_native_id,
              resourceDisplayName: selected.display_name,
              pickupLabels: [],
              conditions: [],
            });
          }}
          style={FIELD_STYLE}
        >
          <option value="">Choose a configured resource</option>
          {(options?.resources ?? []).map((item) => <option key={`${item.connection_name}|${item.resource_native_id}|${item.binding_name}`} value={`${item.connection_name}|${item.resource_native_id}|${item.binding_name}`}>{`${item.display_name}${item.team_scope ? "" : " · outside team scope"}${item.observable ? "" : " · not observable"}`}</option>)}
        </select>
      </label>
    </div>
    {resource && !resource.team_scope ? <div role="alert" style={{ color: C.destructive, fontSize: 12 }}>This resource is outside the team scope. Add it in Scope before saving an enabled rule.</div> : null}
    {isTracker ? <>
      <div style={LABEL_STYLE}>Pickup labels</div>
      <div style={{ fontSize: 12, color: C.text2 }}>Any selected label can start work</div>
      <div role="group" aria-label="Pickup labels" style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
        {labels?.observable && labelChoices.length === 0 ? <span style={META_STYLE}>No labels were returned for this repository.</span> : null}
        {labelChoices.map((label) => <label key={label} style={{ display: "inline-flex", alignItems: "center", gap: 5, fontSize: 12, color: C.text }}>
          <input
            type="checkbox"
            data-testid={`rule-pickup-label-${label}`}
            checked={draft.pickupLabels.includes(label)}
            onChange={(event) => setDraft((current) => ({
              ...current,
              pickupLabels: event.target.checked
                ? [...current.pickupLabels, label]
                : current.pickupLabels.filter((item) => item !== label),
            }))}
          /> {label}
        </label>)}
      </div>
      <div style={LABEL_STYLE}>Preview classification labels</div>
      <div style={META_STYLE}>Choose other labels present on the sample issue to test classification conditions.</div>
      <div role="group" aria-label="Preview classification labels" style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
        {labelChoices.map((label) => <label key={`preview-${label}`} style={{ display: "inline-flex", alignItems: "center", gap: 5, fontSize: 12, color: C.text }}>
          <input
            type="checkbox"
            data-testid={`rule-preview-classification-${label}`}
            checked={draft.classificationSample.includes(label)}
            onChange={(event) => setDraft((current) => ({
              ...current,
              classificationSample: event.target.checked
                ? [...current.classificationSample, label]
                : current.classificationSample.filter((item) => item !== label),
            }))}
          /> {label}
        </label>)}
      </div>
      {!labels && draft.resourceNativeId ? <div style={META_STYLE}>Loading the selected repository’s actual labels…</div> : null}
      {unavailableLimitation || pickerMissing ? <div role="status" data-testid="rule-pickup-limitation" style={{ border: "1px solid " + C.warn, borderRadius: 7, padding: "9px 11px", color: C.warn, fontSize: 12, lineHeight: 1.45 }}>{unavailableLimitation || "Actual label listing is unavailable for this provider; an enabled rule cannot be saved until the provider can observe a selected pickup label."}</div> : null}
      <div style={{ display: "grid", gap: 8 }}>
        <div style={LABEL_STYLE}>Classification conditions (all must match)</div>
        <div style={META_STYLE}>Optional conditions are separate from the any-of pickup labels. They do not require every pickup label.</div>
        {draft.conditions.map((condition, index) => <div key={index} style={{ display: "flex", gap: 6, flexWrap: "wrap", alignItems: "center" }}>
          <select aria-label={`Classification field ${index + 1}`} value={condition.field} onChange={(event) => updateCondition(index, { field: event.target.value })} style={FIELD_STYLE}>
            <option value="">Field</option>
            {(definition?.fields ?? []).map((field) => <option key={field.name} value={field.name}>{field.name}</option>)}
          </select>
          <select aria-label={`Classification operator ${index + 1}`} value={condition.operator} onChange={(event) => updateCondition(index, { operator: event.target.value })} style={FIELD_STYLE}>
            {["eq", "ne", "in", "not_in", "contains", "contains_any", "contains_all", "exists", "not_exists"].map((op) => <option key={op} value={op}>{op}</option>)}
          </select>
          {condition.operator !== "exists" && condition.operator !== "not_exists" ? <input aria-label={`Classification value ${index + 1}`} value={condition.value} onChange={(event) => updateCondition(index, { value: event.target.value })} style={FIELD_STYLE} placeholder="Value" /> : null}
          <Button label="Remove" variant="ghost" size="sm" onClick={() => setDraft((current) => ({ ...current, conditions: current.conditions.filter((_, at) => at !== index) }))} />
        </div>)}
        <div><Button label="Add classification condition" variant="ghost" size="sm" testId="rule-add-condition" onClick={() => setDraft((current) => ({ ...current, conditions: [...current.conditions, { field: "", operator: "eq", value: "" }] }))} /></div>
      </div>
    </> : <>
      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(220px, 1fr))", gap: 10 }}>
        <label style={LABEL_STYLE}>Actual workflow
          <select
            data-testid="rule-workflow"
            value={workflowSelected}
            onChange={(event) => setDraft((current) => ({
              ...current,
              conditions: event.target.value
                ? [{ field: "wrapper_workflow_id", operator: "eq", value: event.target.value }]
                : [],
            }))}
            style={FIELD_STYLE}
          >
            <option value="">Choose an actual workflow</option>
            {(workflows?.workflows ?? []).map((workflow) => <option key={workflow.id} value={String(workflow.id)}>{`${workflow.name} (${workflow.path})${workflow.observable ? "" : " · not observable"}`}</option>)}
          </select>
        </label>
        <div style={{ display: "flex", alignItems: "flex-end" }}>
          <Button label="Preview outcome" variant="secondary" size="sm" testId="rule-preview-workflow" disabled={busyNow || !workflowSelected || workflowBlocked} onClick={() => void previewScheduled()} />
        </div>
      </div>
      {workflows && !workflows.observable ? <div role="status" data-testid="rule-workflow-limitation" style={{ border: "1px solid " + C.warn, borderRadius: 7, padding: "9px 11px", color: C.warn, fontSize: 12 }}>{workflows.limitation || "No scheduled CI source is configured for this repository."}</div> : null}
      {(workflowBlocked || selectedWorkflow?.limitation) ? <div role="status" data-testid="rule-workflow-selected-limitation" style={{ border: "1px solid " + C.warn, borderRadius: 7, padding: "9px 11px", color: C.warn, fontSize: 12 }}>{selectedWorkflow?.limitation || "This actual workflow is not observable by scheduled intake."}</div> : null}
      {ciPreview ? <div data-testid="rule-ci-preview" style={{ ...ROW_STYLE, background: C.card }}>
        <strong style={{ fontSize: 12.5, color: C.text }}>{`Scheduled failure preview: ${outcomeText(ciPreview.outcome)}`}</strong>
        <span style={META_STYLE}>{ciPreview.message}</span>
      </div> : null}
    </>}
    {isTracker ? <div style={{ display: "flex", gap: 8, flexWrap: "wrap", alignItems: "center" }}>
      <Button label="Preview four label combinations" variant="secondary" size="sm" testId="rule-preview-labels" disabled={busyNow || draft.pickupLabels.length < 2 || !draft.resourceNativeId} onClick={() => void previewTrackerCombinations()} />
      {draft.pickupLabels.length < 2 ? <span style={META_STYLE}>Choose two pickup labels to preview neither, each alone, and both.</span> : null}
    </div> : null}
    {preview.length ? <div data-testid="rule-label-previews" style={{ display: "grid", gap: 6 }}>
      {preview.map((row) => <div key={row.name} style={{ ...ROW_STYLE, background: C.card, padding: "8px 10px" }}>
        <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap" }}>
          <strong style={{ fontSize: 12.5, color: C.text }}>{row.name}</strong>
          <Chip color={row.result.outcome === "match" ? C.brand : row.result.outcome === "no_match" ? C.text2 : C.warn}>{outcomeText(row.result.outcome)}</Chip>
        </div>
        <span style={META_STYLE}>{row.result.message}</span>
        {row.result.matches.map((match) => <span key={`${row.name}-${match.work_type_id}-${match.status}`} style={META_STYLE}>{`${match.work_type_name} → ${match.agent_name || "unassigned"} (${match.status})`}</span>)}
      </div>)}
    </div> : null}
    <div style={{ display: "grid", gap: 8 }}>
      <label style={LABEL_STYLE}>Descriptive notes (do not affect matching)
        <textarea data-testid="rule-notes" value={draft.notes} onChange={(event) => set({ notes: event.target.value })} rows={2} maxLength={1000} style={{ ...FIELD_STYLE, resize: "vertical" }} />
      </label>
      <label style={{ display: "inline-flex", alignItems: "center", gap: 7, fontSize: 12.5, color: C.text }}>
        <input data-testid="rule-enabled" type="checkbox" checked={draft.enabled} onChange={(event) => set({ enabled: event.target.checked })} /> Enabled
      </label>
      <div data-testid="rule-summary" style={{ fontSize: 12.5, color: C.text2, lineHeight: 1.5 }}>{ruleSummary(draft, team)}</div>
    </div>
    {error ? <div role="alert" data-testid="rule-error" style={{ fontSize: 12.5, color: C.destructive, lineHeight: 1.4 }}>{`Could not save: ${error}`}</div> : null}
    {saveBlocked && draft.enabled ? <div role="status" data-testid="rule-save-blocked" style={{ fontSize: 12, color: C.warn }}>Resolve the validation or provider limitation before saving an enabled rule.</div> : null}
    <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
      <Button label={busyNow ? "Saving…" : rule ? "Save rule" : "Create rule"} variant="primary" size="sm" testId="rule-save" disabled={busyNow || saveBlocked} onClick={() => void save()} />
      <Button label="Cancel" variant="ghost" size="sm" testId="rule-cancel" disabled={busyNow} onClick={onCancel} />
      <span style={META_STYLE}>Editing a rule never changes provider issue labels.</span>
    </div>
  </div>;
}

export interface WiredTeamWorkSetupProps {
  team: CoworkerTeam;
  section?: WorkSection;
  /** A successful write's readback. */
  onSaved: (team: CoworkerTeam) => void;
  /** A stale write; the caller shows the banner and swaps in `error.current`. */
  onConflict: (error: CoworkerTeamConflictError) => void;
  /** Open the Work intake editor for this work type (Autonomy direct link). */
  focusWorkTypeId?: string;
}

type Editing = { kind: "new" } | { kind: "edit"; id: string } | null;

function WorkSetup({ team, onSaved, onConflict, section = "all", focusWorkTypeId }: WiredTeamWorkSetupProps) {
  const { dispatch } = useStore();
  const [busy, setBusy] = useState(false);
  const [editing, setEditing] = useState<Editing>(null);
  const [deleting, setDeleting] = useState<string | null>(null);
  const [ruleEditing, setRuleEditing] = useState<{ kind: "new"; workTypeId?: string; signalKey?: string } | { kind: "edit"; id: string } | null>(null);
  const [deletingRule, setDeletingRule] = useState<string | null>(null);
  const [error, setError] = useState<{ scope: string; message: string } | null>(null);
  const previousFocus = useRef<string | undefined>(focusWorkTypeId);

  useEffect(() => {
    const hadFocus = previousFocus.current !== undefined;
    previousFocus.current = focusWorkTypeId;
    if (hadFocus && !focusWorkTypeId) {
      setRuleEditing(null);
      return;
    }
    if (section !== "triggers" || !focusWorkTypeId) return;
    const candidates = team.intake_rules.filter(
      (rule) => rule.work_type_id === focusWorkTypeId && rule.legacy_trigger_id === null,
    );
    const existing = candidates.find((rule) => rule.enabled) ?? candidates[0];
    setRuleEditing(existing ? { kind: "edit", id: existing.id } : { kind: "new", workTypeId: focusWorkTypeId });
    setEditing(null);
    setError(null);
  }, [focusWorkTypeId, section, team.id, team.intake_rules]);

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
  const editingRule = ruleEditing?.kind === "edit" ? team.intake_rules.find((rule) => rule.id === ruleEditing.id) ?? null : null;
  const errorFor = (scope: string) =>
    error?.scope === scope ? (
      <div data-testid={`team-work-error-${scope}`} role="alert" style={{ fontSize: 12, color: C.destructive, lineHeight: 1.4 }}>
        {`Could not save: ${error.message}`}
      </div>
    ) : null;

  if (section === "autonomy") return <AutonomyPanel team={team} onSaved={onSaved} onConflict={onConflict} />;

  if (section === "policies") return <div data-testid="team-work-setup" style={{ display: "grid", gap: 15 }}>
    <span data-testid="team-work-version" style={{ fontSize: 11, color: C.muted, fontFamily: C.mono }}>{`version ${team.version}`}</span>
    <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(320px, 1fr))", gap: 15 }}>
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

        {section === "triggers" ? <div data-testid="team-work-intake" style={{ display: "grid", gap: 10 }}>
          <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
            <div style={{ fontSize: 12, color: C.text2, fontFamily: C.mono }}>Work intake</div>
            {!team.intake_rules.some((rule) => rule.signal_key === "ci.scheduled_test_failure") && !team.work_types.some((workType) => workType.triggers.some((trigger) => trigger.trigger_kind === "ci_workflow")) ? (
              <Button
                label="Add Scheduled CI workflow"
                variant="primary"
                size="sm"
                testId="team-work-add-ci-workflow"
                disabled={busy || ruleEditing !== null}
                onClick={() => { setError(null); setDeletingRule(null); setRuleEditing({ kind: "new", workTypeId: team.work_types[0]?.id, signalKey: "ci.scheduled_test_failure" }); }}
              />
            ) : null}
            <Button
              label="Add intake rule"
              variant="secondary"
              size="sm"
              testId="team-work-add-rule"
              disabled={busy || ruleEditing !== null}
              onClick={() => { setError(null); setDeletingRule(null); setRuleEditing({ kind: "new", workTypeId: team.work_types[0]?.id }); }}
            />
          </div>
          {team.intake_rules.length ? <div style={{ overflowX: "auto" }}><table style={{ width: "100%", borderCollapse: "collapse" }}>
            <thead><tr>{["Summary", "Signal", "Creates", "Co-worker", "Status", "Actions"].map((title) => <th key={title} style={{ ...SUMMARY_CELL, color: C.muted, fontWeight: 500 }}>{title}</th>)}</tr></thead>
            <tbody>{team.intake_rules.map((rule) => <tr key={rule.id} data-testid={`team-intake-rule-${rule.id}`}>
              <td style={{ ...SUMMARY_CELL, color: C.text }}>{rule.match_summary}</td>
              <td style={{ ...SUMMARY_CELL, fontFamily: C.mono, fontSize: 11.5 }}>{rule.signal_key}</td>
              <td style={{ ...SUMMARY_CELL, color: C.text }}>{rule.work_type_name}</td>
              <td style={SUMMARY_CELL}>{rule.agent_name || "Unassigned"}</td>
              <td style={SUMMARY_CELL}>{rule.enabled ? <Chip color={C.brand}>Enabled</Chip> : <Chip color={C.text2}>Disabled</Chip>}</td>
              <td style={SUMMARY_CELL}>
                <Button label={`Edit ${rule.work_type_name} rule`} variant="secondary" size="sm" testId={`team-intake-rule-edit-${rule.id}`} disabled={busy} onClick={() => { setError(null); setDeletingRule(null); setRuleEditing({ kind: "edit", id: rule.id }); }} />
                {deletingRule === rule.id ? <>
                  <Button label="Confirm remove" variant="danger" size="sm" testId={`team-intake-rule-confirm-delete-${rule.id}`} disabled={busy} onClick={() => void run(`delete-rule-${rule.id}`, "Intake rule removed", () => deleteCoworkerIntakeRule(team.id, rule.id, team.version))} />
                  <Button label="Keep" variant="ghost" size="sm" onClick={() => setDeletingRule(null)} />
                </> : <Button label="Remove" variant="ghost" size="sm" testId={`team-intake-rule-delete-${rule.id}`} disabled={busy} onClick={() => setDeletingRule(rule.id)} />}
                {errorFor(`delete-rule-${rule.id}`)}
              </td>
            </tr>)}</tbody>
          </table></div> : <div data-testid="team-intake-rules-empty" style={{ ...ROW_STYLE, fontSize: 12.5, color: C.text2 }}>No persisted intake rules yet. Compatibility paths below keep existing behavior; add a rule to choose the signal field, work type and co-worker.</div>}
          {ruleEditing ? <RuleEditor
            key={ruleEditing.kind === "edit" ? ruleEditing.id : `new-${ruleEditing.workTypeId ?? ""}-${ruleEditing.signalKey ?? ""}`}
            team={team}
            rule={editingRule}
            initialWorkTypeId={ruleEditing.kind === "new" ? ruleEditing.workTypeId : undefined}
            initialSignalKey={ruleEditing.kind === "new" ? ruleEditing.signalKey : undefined}
            busy={busy}
            onSaved={(next) => { onSaved(next); dispatch({ type: "clearWorkIntakeFocus" }); }}
            onConflict={onConflict}
            onCancel={() => setRuleEditing(null)}
            onToast={(message) => dispatch({ type: "toast", message })}
          /> : null}
          {team.work_types.some((workType) => workType.triggers.some((trigger) => trigger.trigger_kind === "label" || trigger.trigger_kind === "ci_workflow" || trigger.trigger_kind === "slack_kickoff" || trigger.trigger_kind === "manual_api")) ? <div style={{ ...ROW_STYLE, background: C.card }}>
            <div style={{ fontSize: 12, color: C.text2, fontFamily: C.mono }}>Compatibility paths</div>
            <div style={META_STYLE}>Existing Slack kickoff, Manual API, label and CI workflow routes stay visible and are preserved unless a persisted rule explicitly replaces that work type’s route.</div>
          </div> : null}
        </div> : null}

        {(section === "work-types" || section === "triggers") && team.work_types.length ? <div style={{ overflowX: "auto" }}><table style={{ width: "100%", borderCollapse: "collapse" }}><thead><tr>{(section === "work-types" ? ["Type", "Objective", "Satisfactory result", "Actions"] : ["Signal", "Source", "Creates", "Admission rule", "Actions"]).map((title) => <th key={title} style={{ ...SUMMARY_CELL, color: C.muted, fontWeight: 500 }}>{title}</th>)}</tr></thead><tbody>{section === "work-types" ? team.work_types.map((w) => <tr key={w.id} data-testid={`team-work-type-${w.slug}`}><td style={{ ...SUMMARY_CELL, color: C.text }}>{w.name}</td><td style={SUMMARY_CELL}>{w.objective}</td><td style={SUMMARY_CELL}>{w.acceptable_result}</td><td style={SUMMARY_CELL}><Button label="Edit" size="sm" variant="secondary" testId={`team-work-edit-${w.slug}`} disabled={busy} onClick={() => { setError(null); setDeleting(null); setEditing({ kind: "edit", id: w.id }); }} />{deleting === w.id ? <><Button label="Confirm delete" variant="danger" size="sm" testId={`team-work-confirm-delete-${w.slug}`} disabled={busy} onClick={() => void run(`delete-${w.id}`, `Work type ${w.name} deleted`, () => deleteCoworkerWorkType(team.id, w.id, team.version))} /><Button label="Keep" variant="ghost" size="sm" onClick={() => setDeleting(null)} /></> : <Button label="Delete" variant="ghost" size="sm" testId={`team-work-delete-${w.slug}`} disabled={busy} onClick={() => setDeleting(w.id)} />}{errorFor(`delete-${w.id}`)}</td></tr>) : team.work_types.flatMap((w) => w.triggers.length ? w.triggers.map((trigger) => <tr key={trigger.id} data-testid={`team-trigger-${trigger.id}`}><td style={SUMMARY_CELL}>{triggerText(trigger)}{!trigger.enabled ? " (disabled)" : ""}</td><td style={SUMMARY_CELL}>{triggerSource(trigger)}</td><td style={{ ...SUMMARY_CELL, color: C.text }}>{w.name}</td><td style={SUMMARY_CELL}>{w.admission_mode === "deny" ? "Denied · " : ""}{w.admission_rule}</td><td style={SUMMARY_CELL}><Button label={`Edit ${w.name}`} variant="secondary" size="sm" disabled={busy} onClick={() => { setError(null); setEditing({ kind: "edit", id: w.id }); }} /></td></tr>) : [<tr key={w.id}><td style={SUMMARY_CELL}>No trigger</td><td style={SUMMARY_CELL}>—</td><td style={SUMMARY_CELL}>{w.name}</td><td style={SUMMARY_CELL}>{w.admission_rule}</td><td style={SUMMARY_CELL}><Button label={`Edit ${w.name}`} variant="secondary" size="sm" testId={`team-work-edit-${w.slug}`} disabled={busy} onClick={() => { setError(null); setEditing({ kind: "edit", id: w.id }); }} /></td></tr>])}</tbody></table></div> : null}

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
  return <div role="group" aria-label={label} style={{ display: "inline-flex", maxWidth: "100%", overflow: "hidden", border: "1px solid " + C.borderStrong, borderRadius: 8, background: C.input }}>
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
  if (!hasEnabledCiPath(team, workType)) return "Only Off and on apply today.";
  const summary = decisionSummary(effective, lowestLevel(team));
  return hasEnabledNonCiPath(team, workType) ? `${summary}. ${MIXED_LIMIT_TEXT}` : summary;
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

  const selectedCiGoverned = selected ? hasEnabledCiPath(team, selected) : true;
  const selectedMixed = selected !== null && selectedCiGoverned && hasEnabledNonCiPath(team, selected);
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
            const dialScope: DialScope = !hasEnabledCiPath(team, workType) ? "limited" : hasEnabledNonCiPath(team, workType) ? "mixed" : "scheduled";
            const noIntake = !hasEnabledIntakePath(team, workType);
            return <div key={workType.id} style={{ display: "grid", gridTemplateColumns: "minmax(120px, 1fr) auto minmax(120px, 1.1fr)", gap: 12, alignItems: "center", padding: "14px 10px", borderTop: "1px solid " + C.border, background: selectedId === workType.id ? C.hover : "transparent", borderRadius: selectedId === workType.id ? 7 : 0, overflowX: "auto" }}>
              <div><button type="button" onClick={() => setSelectedId(workType.id)} style={{ border: 0, background: "none", padding: 0, color: C.link, fontSize: 13, fontWeight: 600, cursor: "pointer" }}>{workType.name} →</button><div style={{ marginTop: 4, color: C.muted, fontSize: 12 }}>{`${override === "inherit" ? "Uses team default" : "Override"} · ${levelName(team, effective)}`}</div><Button label="Configure work intake →" variant="ghost" size="sm" testId={`team-autonomy-intake-${workType.slug}`} onClick={() => dispatch({ type: "openWorkIntake", teamId: team.id, workTypeId: workType.id })} /></div>
              <div style={{ display: "grid", gap: 8, justifyItems: "center" }}>
                <AutonomyDial team={team} value={override} onChange={(value) => { setSelectedId(workType.id); setOverride(workType.id, value); }} inherit label={`${workType.name} autonomy`} disabled={busy} scope={dialScope} />
                {noIntake ? <div data-testid={`team-autonomy-no-intake-${workType.slug}`} style={{ border: "1px solid " + C.warn, borderRadius: 7, padding: "8px 10px", color: C.warn, fontSize: 12, lineHeight: 1.4, textAlign: "center" }}>{"No active intake rule. This work type won’t start automatically."}</div> : null}
              </div>
              <div style={{ color: C.text2, fontSize: 12, lineHeight: 1.4 }}>{workTypeDecisionSummary(team, workType, effective)}</div>
            </div>;
          })}</div>
        </Card>
      </div>
      <div style={{ display: "grid", gap: 15 }}>
        <Card>
          <h2 style={{ margin: "0 0 8px", fontSize: 15, color: C.text }}>{selected ? `${selected.name} · ${previewLevel === lowestLevel(team) ? "Off" : `Level ${previewLevel} · ${levelName(team, previewLevel)}`}` : `Team default · ${levelName(team, draftDefault)}`}</h2>
          <p style={{ margin: "0 0 14px", color: C.text2, fontSize: 13, lineHeight: 1.5 }}>{selected && !selectedCiGoverned ? "The dial previews the work type's autonomy level; Save policy applies it. Only Off and on apply today; levels 1–4 govern only scheduled CI repair." : selectedMixed ? "Move a dial to preview the decision guidance below. Levels 1–4 apply only to its scheduled CI work." : teamDefaultOnly ? "Move a dial to preview the decision guidance below. Levels 1–4 apply only to scheduled CI work." : "Move a dial to preview which decisions the co-worker makes and which need human input."}</p>
          {selected && !hasEnabledIntakePath(team, selected) ? <div data-testid="team-autonomy-selected-no-intake" style={{ marginBottom: 12, border: "1px solid " + C.warn, borderRadius: 8, padding: "10px 12px", color: C.warn, fontSize: 12.5, lineHeight: 1.45 }}>{"No active intake rule. This work type won’t start automatically."}</div> : null}
          {selected ? <div style={{ marginBottom: 12 }}><Button label={`Configure ${selected.name} work intake →`} variant="secondary" size="sm" testId="team-autonomy-configure-selected" onClick={() => dispatch({ type: "openWorkIntake", teamId: team.id, workTypeId: selected.id })} /></div> : null}
          {previewLevel === lowestLevel(team) ? <div style={{ padding: 14, border: "1px solid " + C.border, borderRadius: 8, color: C.text2, fontSize: 13 }}>Matching signals are not admitted; no work item is created.</div> : selected && !selectedCiGoverned ? <div data-testid="team-autonomy-limit" style={{ padding: 14, border: "1px solid " + C.border, borderRadius: 8, color: C.text2, fontSize: 13, lineHeight: 1.5 }}>{ONLY_OFF_AND_ON_TEXT}</div> : <>
            {selectedMixed || teamDefaultOnly ? <div data-testid="team-autonomy-limit" style={{ marginBottom: 10, padding: "11px 13px", border: "1px solid " + C.warn, background: C.card, borderRadius: 9, color: C.text2, fontSize: 13, lineHeight: 1.5 }}>{selectedMixed ? MIXED_LIMIT_TEXT : "Levels 1–4 apply only to scheduled CI work."}</div> : null}
            <div data-testid="team-autonomy-decision-table" style={{ display: "grid", gap: 5 }}>{DECISION_LAYERS.map((layer, index) => {
              const asks = index < 5 - previewLevel;
              return <div key={layer.name} style={{ border: "1px solid " + (asks ? C.warn : C.brand), borderRadius: 8, padding: 12, display: "grid", gridTemplateColumns: "minmax(110px, 150px) minmax(0, 1fr) auto", gap: 12, alignItems: "center", background: asks ? C.card : C.darkest, fontSize: 13 }}><strong style={{ color: C.text }}>{layer.name}</strong><span style={{ color: C.muted, fontSize: 12 }}>{layer.detail}</span><span style={{ color: asks ? C.warn : C.brand, fontSize: 12, whiteSpace: "nowrap" }}>{asks ? "Ask a person" : "Co-worker decides"}</span></div>;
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
