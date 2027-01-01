import { useEffect, useMemo, useRef, useState } from "react";
import { C } from "../../tokens";
import { Button, Card, Chip, CliHint, Dot, Notice, cliCommand } from "../../primitives";
import { SkillEditor } from "../../components/SkillEditor";
import { WiredAgentMemory } from "./WiredAgentMemory";
import { WiredAgentState } from "./WiredAgentState";
import { WiredThreadReset } from "./WiredThreadReset";
import { WiredAgentBehaviorPacks } from "./WiredAgentBehaviorPacks";
import { WiredAgentFactoryProgress } from "./WiredAgentFactoryProgress";
import { WiredFactoryAutonomy } from "./WiredFactoryAutonomy";
import { useStore } from "../../state/store";
import { useWired } from "../../state/wired";
import { pickActiveVersion, useAgentVersions, useVersionFiles } from "../../api/hooks";
import { channelIdentityKey, channelNamedIdentity } from "../../lib/format";
import {
  createVersionFromEdits,
  createDeployment,
  getExpectedPrincipal,
  updateAgent,
  patchAgentChannel,
  addAgentSurface,
  removeAgentSurface,
  BundleValidationError,
  ApiError,
  SLACK_ADDRESS_RE,
  type BundleIssue,
  type ChannelBinding,
  type VersionOut,
} from "../../api/client";
import { nextVersionLabel } from "../../api/bundle";
import { formatBundleFileText } from "./bundleFileText";

function isSkillFile(path: string): boolean {
  return path.endsWith("/SKILL.md") || path === "SKILL.md";
}

// Read-only view of a non-SKILL bundle file (manifest, evals/cases.json, …). Only
// SKILL.md files are editable; everything else in the tree is viewable, not edited.
function FileView({ path, content }: { path: string; content: string }) {
  return (
    <div style={{ display: "flex", flexDirection: "column", minHeight: 0 }}>
      <div
        style={{
          padding: "8px 14px",
          borderBottom: "1px solid " + C.border,
          fontFamily: C.mono,
          fontSize: 12,
          color: C.muted,
          display: "flex",
          alignItems: "center",
          gap: 8,
        }}
      >
        <span style={{ color: C.text2 }}>{path}</span>
        <span style={{ marginLeft: "auto", fontSize: 11 }}>read-only</span>
      </div>
      <pre
        data-testid="file-view"
        style={{
          margin: 0,
          padding: "12px 16px",
          height: 360,
          overflow: "auto",
          background: C.darkest,
          color: C.text2,
          fontFamily: C.mono,
          fontSize: 12.5,
          lineHeight: 1.55,
          whiteSpace: "pre",
        }}
      >
        {formatBundleFileText(content)}
      </pre>
    </div>
  );
}

// Everything one channel-binding row owns, held as a single record so the
// per-row fields cannot drift out of lockstep (they are all keyed by the same
// row position and only ever written together).
type ChannelRowState = {
  // The `(kind, address)` pair a save for this row must name as its selector.
  selector: ChannelBinding;
  // The typed address, which diverges from `selector.address` while editing.
  edit: string;
  saving: boolean;
  error: string | null;
  // True once the row has a typed-but-unsaved edit, so a refetch landing from
  // another row's save can never clobber it.
  dirty: boolean;
};

// One agent's unsaved skill edits for one environment. They belong to the version
// they were typed on, so that version stays open while a draft exists.
type SkillDraft = {
  baseId: string;
  // Bundle path -> edited text.
  files: Record<string, string>;
  // Set once these exact edits are a version, so a retried deploy reuses it.
  created?: VersionOut;
};

// How the last deploy ended, shown only with the draft it belongs to.
type DeployOutcome = { draftKey: string; label?: string; error?: string; issues?: BundleIssue[] };

const TEAM_SCOPE_BINDING_KINDS = new Set(["github", "gitlab", "jira"]);

// The wired agent-detail surface (FX2 headline). Opens from the Agents list:
// loads the agent's active version, shows its bundle's skills, lets you edit each
// skills/*/SKILL.md in the same editor as the create modal, and ships a new
// version: POST only the edited files against the active version, then activate a
// deployment. The server carries every other file of the bundle over unchanged.
export function WiredAgentDetail({ agentIdOverride = null, variant = "full" }: { agentIdOverride?: string | null; variant?: "full" | "bundle" | "communication" | "routing" } = {}) {
  const { state, dispatch } = useStore();
  const { agents, refetch } = useWired();
  const agentId = agentIdOverride ?? state.agentDetail;
  const agent = agents.find((a) => a.id === agentId) ?? null;

  const versions = useAgentVersions(agentId);
  const activeVersion = versions.versions.find((v) => v.id === versions.activeVersionId) ?? null;
  const versionLabel = (id: string | null) => versions.versions.find((v) => v.id === id)?.version_label;

  // An edit starts from what runs in the environment it will be deployed to. An
  // environment that runs nothing yet starts from the version the agent serves.
  // The API applies the same rule and refuses any other base.
  const inEnv = versions.deployments.filter((d) => d.status === "active" && d.environment === state.env);
  const deployedId = inEnv.length ? pickActiveVersion(versions.versions, inEnv) : versions.activeVersionId;
  const draftKey = `${agentId}:${state.env}`;
  const [drafts, setDrafts] = useState<Record<string, SkillDraft | undefined>>({});
  const draft = drafts[draftKey];
  const [lastOutcome, setLastOutcome] = useState<DeployOutcome | null>(null);
  // The version made from this draft can be live although its deployment reported
  // an error, when only the answer was lost. Then the draft has done its job.
  const landed =
    draft?.created?.id === deployedId && versions.deployments.some((d) => d.status === "active") ? draft?.created : undefined;
  useEffect(() => {
    if (!landed) return;
    setDrafts((prev) => ({ ...prev, [draftKey]: undefined }));
    setLastOutcome({ draftKey, label: landed.version_label });
  }, [landed, draftKey]);
  // A draft without edits only bridges the time until the versions list is fresh.
  const held = draft && !landed && (Object.keys(draft.files).length > 0 || draft.created || !versionLabel(draft.baseId));
  const baseId = held ? draft.baseId : deployedId;
  const files = useVersionFiles(agentId, baseId);
  const outcome = lastOutcome?.draftKey === draftKey ? lastOutcome : null;
  const deployedLabel = outcome?.label;
  const deployError = outcome?.error;
  const issues = outcome?.issues ?? [];
  const [selectedPath, setSelectedPath] = useState<string | null>(null);
  const [deploying, setDeploying] = useState(false);
  const [confirmingPromote, setConfirmingPromote] = useState(false);
  const [promoting, setPromoting] = useState(false);
  const [promoteError, setPromoteError] = useState<string | null>(null);

  // Editable channel bindings (item 5, ADR-0118): one editor per binding, keyed
  // by ROW POSITION, not by `${kind}:${address}` (finding 3, #1525 review) --
  // that pair is exactly what a save mutates, so keying state by it means the
  // very next save reuses the just-retired selector until a refetch lands.
  // Each row's `selector` starts synced from the agent and is rebased locally
  // the instant a PATCH succeeds, without waiting on the refetch. `dirty` is
  // only ever read through a functional updater, never as an effect dep, so
  // marking a row dirty cannot itself retrigger the reseed effect below.
  const [channelRows, setChannelRows] = useState<Record<number, ChannelRowState>>({});
  const lastAgentIdForChannels = useRef<string | null>(null);
  const [newSurfaceKind, setNewSurfaceKind] = useState("");
  const [newSurfaceAddress, setNewSurfaceAddress] = useState("");
  const [newSurfaceEndpoint, setNewSurfaceEndpoint] = useState("");
  const [newSurfaceAdapter, setNewSurfaceAdapter] = useState("");
  const [surfaceBusy, setSurfaceBusy] = useState(false);
  const [surfaceError, setSurfaceError] = useState<string | null>(null);

  // Editable per-agent model (#254). Seeded from the agent; blank = platform default.
  const [model, setModel] = useState("");
  const [savingModel, setSavingModel] = useState(false);
  const [modelError, setModelError] = useState<string | null>(null);

  // A stable string dep (not the array reference) so the reseed effect only
  // fires when a binding's route actually changes -- the full triple
  // (ADR-0168 decision 3), not only the pair, so a route whose identity
  // changed while its pair stayed put is not mistaken for the same binding.
  const channelsDepKey = (agent?.channels ?? []).map((b) => channelIdentityKey(b)).join(",");

  useEffect(() => {
    const channels = agent?.channels ?? [];
    // A fresh agent starts with no dirty rows -- stale row-index flags from a
    // previous agent must not leak into this one's rows.
    const agentChanged = lastAgentIdForChannels.current !== (agent?.id ?? null);
    lastAgentIdForChannels.current = agent?.id ?? null;
    setChannelRows((prev) => {
      const next: Record<number, ChannelRowState> = {};
      channels.forEach((b, i) => {
        const dirty = agentChanged ? false : (prev[i]?.dirty ?? false);
        next[i] = {
          selector: b,
          // A dirty row keeps its unsaved text; everything else reseeds from
          // the fresh agent (finding 3, #1525 review: a refetch triggered by
          // ANY row's save must not clobber another row's unsaved edit).
          edit: dirty ? (prev[i]?.edit ?? b.address) : b.address,
          saving: prev[i]?.saving ?? false,
          error: null,
          dirty,
        };
      });
      return next;
    });
    // channelsDepKey mirrors agent?.channels; agent?.id covers a fresh agent
    // whose bindings happen to collide with the previous one's row shape.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [agent?.id, channelsDepKey]);

  useEffect(() => {
    setModel(agent?.model ?? "");
    setModelError(null);
  }, [agent?.id, agent?.model]);

  // The bundle's readable files (item 4), not its whole tree: scripts, hooks and
  // binaries are stored but not listed. Only SKILL.md files are editable here.
  const allFiles = files.files ?? [];
  const skillFiles = useMemo(() => (files.files ?? []).filter((f) => isSkillFile(f.path)), [files.files]);

  // The version currently active in dev — the one promote-to-prod ships. Newest
  // active dev deployment whose version still exists; null when there is nothing
  // in dev to promote (the button is then hidden).
  const devActiveVersionId = useMemo(() => {
    const dev = versions.deployments
      .filter((d) => d.status === "active" && d.environment === "dev")
      .sort((a, b) => b.deployed_at.localeCompare(a.deployed_at))
      .find((d) => versions.versions.some((v) => v.id === d.version_id));
    return dev?.version_id ?? null;
  }, [versions.deployments, versions.versions]);

  useEffect(() => {
    // Reset the view whenever another version's files arrive; drafts stay.
    // Prefer a SKILL.md so the edit/deploy path is front and center, else the
    // first file in the tree.
    setSelectedPath(skillFiles[0]?.path ?? files.files?.[0]?.path ?? null);
    // skillFiles is derived from files.files, so files.files is the real dep.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [files.files]);

  const saveChannel = async (rowIndex: number) => {
    // The row record only exists once the reseed effect has run.
    const row = channelRows[rowIndex];
    const binding = row?.selector;
    const value = (row?.edit ?? "").trim();
    if (!agent || !binding || row.saving || value === "") return;
    setChannelRows((prev) => ({ ...prev, [rowIndex]: { ...prev[rowIndex], saving: true, error: null } }));
    try {
      // A channel-move PATCH preserves the binding's existing kind and only
      // replaces the address. `binding` (not the edited value) is
      // the selector -- it names the row being moved, by its CURRENT pair
      // (rebased below on every prior successful save, so this is never the
      // just-retired pair even if a refetch is still in flight).
      //
      const next: ChannelBinding = {
        kind: binding.kind,
        address: value,
      };
      const updated = await patchAgentChannel(agent.id, binding, next);
      // Rebase this row's selector onto the pair just saved (finding 3, #1525
      // review): without this, a second immediate save on the same row still
      // names the retired pair and 404s, because `agent.channels` (and thus
      // `binding` above) does not reflect the move until the refetch below
      // lands. Prefer the response's own record of the saved binding; fall
      // back to the submitted values if the response shape ever omits it.
      // Matched on the full triple (ADR-0168 decision 3), not only the pair,
      // against the CURRENT identity (`binding.adapter`): the move above
      // never touches it, so the saved row still answers under it.
      const saved =
        updated.channels.find(
          (b) => b.kind === next.kind && b.address === next.address && (b.adapter ?? null) === (binding.adapter ?? null),
        ) ?? next;
      setChannelRows((prev) => ({
        ...prev,
        [rowIndex]: { ...prev[rowIndex], selector: saved, dirty: false },
      }));
      refetch(); // refresh the wired agent data so the displayed channel updates
      dispatch({ type: "toast", message: `Channel set to ${value}` });
    } catch (e) {
      setChannelRows((prev) => ({
        ...prev,
        [rowIndex]: {
          ...prev[rowIndex],
          error: e instanceof ApiError ? e.message : e instanceof Error ? e.message : String(e),
        },
      }));
    } finally {
      setChannelRows((prev) => ({ ...prev, [rowIndex]: { ...prev[rowIndex], saving: false } }));
    }
  };

  const addSurface = async () => {
    const kind = newSurfaceKind.trim();
    const address = newSurfaceAddress.trim();
    const endpoint = newSurfaceEndpoint.trim();
    const adapter = newSurfaceAdapter.trim();
    const needsRoute = kind !== "slack";
    if ((variant === "communication" && TEAM_SCOPE_BINDING_KINDS.has(kind)) || (variant === "routing" && !TEAM_SCOPE_BINDING_KINDS.has(kind))) return;
    if (!agent || surfaceBusy || !kind || !address || (needsRoute && (!endpoint || !adapter))) return;
    setSurfaceBusy(true);
    setSurfaceError(null);
    try {
      await addAgentSurface(agent.id, needsRoute ? { kind, address, endpoint, adapter } : { kind, address });
      setNewSurfaceKind("");
      setNewSurfaceAddress("");
      setNewSurfaceEndpoint("");
      setNewSurfaceAdapter("");
      refetch();
      dispatch({ type: "toast", message: `Surface added: ${kind}:${address}` });
    } catch (e) {
      setSurfaceError(e instanceof Error ? e.message : String(e));
    } finally {
      setSurfaceBusy(false);
    }
  };

  const removeSurface = async (surface: ChannelBinding) => {
    if (!agent || surfaceBusy) return;
    setSurfaceBusy(true);
    setSurfaceError(null);
    try {
      await removeAgentSurface(agent.id, surface);
      refetch();
      dispatch({ type: "toast", message: `Surface removed: ${surface.kind}:${surface.address}` });
    } catch (e) {
      setSurfaceError(e instanceof Error ? e.message : String(e));
    } finally {
      setSurfaceBusy(false);
    }
  };

  const saveModel = async () => {
    if (!agent || savingModel) return;
    setSavingModel(true);
    setModelError(null);
    try {
      // A blank box is the clear gesture, and the clear is NULL, not "" (#1355).
      // apply_model_env reads `override if override is not None else config.model`,
      // so an empty string is not None, wins the ternary, and is then falsy: no
      // boot key is emitted and the platform default is skipped, which is the
      // opposite of clearing. Null is the only value that restores it.
      const trimmed = model.trim();
      const next = trimmed === "" ? null : trimmed;
      await updateAgent(agent.id, { model: next });
      refetch();
      dispatch({
        type: "toast",
        message: next === null ? "Model cleared (platform default)" : `Model set to ${next}`,
      });
    } catch (e) {
      setModelError(e instanceof ApiError ? e.message : e instanceof Error ? e.message : String(e));
    } finally {
      setSavingModel(false);
    }
  };

  // Return to the Agents list this detail was opened from. closeAgentDetail's
  // reducer lands on Overview, so navigate explicitly instead.
  const back = () => dispatch({ type: "go", nav: "agents" });

  const edits = held ? draft.files : {};
  const dirty = Object.keys(edits).length > 0;
  // Another version took the base's place.
  const outdated =
    !!held && !deploying && (dirty || !!draft.created) && deployedId !== baseId &&
    versions.deployments.some((d) => d.status === "active");

  const editSkill = (path: string, next: string) => {
    if (!baseId || deploying) return;
    const changed = { ...edits, [path]: next };
    if (next === skillFiles.find((f) => f.path === path)?.content) delete changed[path];
    setDrafts((prev) => ({ ...prev, [draftKey]: { baseId, files: changed } }));
    setLastOutcome(null);
  };

  const deploy = async () => {
    if (!agentId || !baseId || deploying || !files.files) return;
    const expectedPrincipal = getExpectedPrincipal();
    setDeploying(true);
    setLastOutcome(null);
    try {
      let version = held ? draft.created : undefined;
      if (!version) {
        const label = nextVersionLabel(versions.versions.map((v) => v.version_label));
        version = await createVersionFromEdits(
          agentId,
          baseId,
          { version_label: label, created_by: "ui", environment: state.env, files: edits },
          expectedPrincipal,
        );
        const created = version;
        setDrafts((prev) => ({ ...prev, [draftKey]: { baseId, files: edits, created } }));
      }
      await createDeployment(
        { agent_id: agentId, version_id: version.id, environment: state.env, expected_version_id: baseId },
        expectedPrincipal,
      );
      const deployedVersionId = version.id;
      setDrafts((prev) => ({ ...prev, [draftKey]: { baseId: deployedVersionId, files: {} } }));
      setLastOutcome({ draftKey, label: version.version_label });
      dispatch({ type: "toast", message: `Deployed ${version.version_label}` });
    } catch (e) {
      if (e instanceof BundleValidationError) {
        setLastOutcome({ draftKey, issues: e.issues });
      } else {
        setLastOutcome({ draftKey, error: e instanceof Error ? e.message : String(e) });
      }
    } finally {
      setDeploying(false);
      // Also after a failure: another version may be deployed by now, and a
      // version made here takes its label.
      versions.reload();
    }
  };

  // Promote the dev-active version to prod: a single createDeployment (prod gets
  // the server-default active status), then refresh so the Versions/active state
  // reflects the new prod deployment.
  const promote = async () => {
    if (!agentId || promoting || !devActiveVersionId) return;
    setPromoting(true);
    setPromoteError(null);
    try {
      await createDeployment({ agent_id: agentId, version_id: devActiveVersionId, environment: "prod" });
      dispatch({ type: "toast", message: "Promoted dev → prod" });
      setConfirmingPromote(false);
      versions.reload();
    } catch (e) {
      setPromoteError(e instanceof ApiError ? e.message : e instanceof Error ? e.message : String(e));
    } finally {
      setPromoting(false);
    }
  };

  const backLink = variant === "full" ? (
    <button
      type="button"
      onClick={back}
      style={{ background: "none", border: "none", color: C.muted, fontSize: 13, cursor: "pointer", marginBottom: 14, padding: 0 }}
    >
      ← Agents
    </button>
  ) : null;

  if (!agent) {
    return (
      <div>
        {backLink}
        <Notice padding="34px 20px">Agent not found.</Notice>
      </div>
    );
  }

  const teamScopeKind = variant === "communication" && TEAM_SCOPE_BINDING_KINDS.has(newSurfaceKind.trim().toLowerCase());

  return (
    <div data-testid="agent-detail">
      {backLink}
      {variant !== "bundle" ? <div style={{ display: "flex", alignItems: "center", gap: 12, marginBottom: 18 }}>
        {variant === "full" ? <>
        <Dot color={C.brand} size={10} />
        <h1 style={{ fontSize: 22, fontWeight: 500, margin: 0, fontFamily: C.mono }} data-testid="agent-detail-name">
          {agent.name}
        </h1>
        {activeVersion ? (
          <Chip color={C.mutedStatus}>
            active {activeVersion.version_label}
          </Chip>
        ) : null}
        </> : null}
        <div style={{ marginLeft: variant === "full" ? "auto" : 0, display: "flex", flexDirection: "column", alignItems: variant === "full" ? "flex-end" : "flex-start", gap: 4 }}>
          {variant === "communication" && !agent.channels.some((binding) => !TEAM_SCOPE_BINDING_KINDS.has(binding.kind)) ? <span style={{ color: C.muted, fontSize: 12 }}>No communication surfaces are bound to this co-worker.</span> : null}
          {variant === "routing" && !agent.channels.some((binding) => TEAM_SCOPE_BINDING_KINDS.has(binding.kind)) ? <span style={{ color: C.muted, fontSize: 12 }}>No version control or tracker bindings are assigned to this co-worker.</span> : null}
          {(agent.channels ?? []).map((binding, rowIndex) => {
            if (variant === "communication" && TEAM_SCOPE_BINDING_KINDS.has(binding.kind)) return null;
            if (variant === "routing" && !TEAM_SCOPE_BINDING_KINDS.has(binding.kind)) return null;
            // The row's own `selector` (rebased on every successful save) is
            // this row's source of truth once the component has mounted;
            // `binding` from the just-rendered `agent.channels` is only the
            // fallback for the very first render before the reseed effect has
            // run.
            const row = channelRows[rowIndex];
            const effective = row?.selector ?? binding;
            const value = row?.edit ?? effective.address;
            const trimmed = value.trim();
            const blank = trimmed === "";
            // The Slack shape check only applies to slack-kind bindings; other
            // kinds (webhook, ms-teams, …) are governed by the API's generic
            // rule instead.
            const looksOff = effective.kind === "slack" && trimmed !== "" && !SLACK_ADDRESS_RE.test(trimmed);
            const saving = row?.saving ?? false;
            const error = row?.error ?? null;
            const identity = variant === "communication" ? effective.adapter ?? (effective.kind === "slack" ? "default" : null) : channelNamedIdentity(effective);
            return (
              <div key={rowIndex} style={{ display: "flex", flexDirection: "column", alignItems: "flex-end", gap: 4 }}>
                <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
                  <span style={{ fontSize: 11, color: C.muted, fontFamily: C.mono }}>{effective.kind}</span>
                  {identity ? (
                    <span data-testid="channel-identity" style={{ fontSize: 11, color: C.muted, fontFamily: C.mono }}>
                      ({variant === "communication" ? `identity: ${identity}` : identity})
                    </span>
                  ) : null}
                  <input
                    data-testid="channel-input"
                    value={value}
                    onChange={(e) => {
                      const edit = e.target.value;
                      setChannelRows((prev) => ({
                        ...prev,
                        [rowIndex]: {
                          ...(prev[rowIndex] ?? { selector: effective, saving: false }),
                          edit,
                          error: null,
                          dirty: true,
                        },
                      }));
                    }}
                    placeholder="C0123ABCD"
                    style={{
                      background: C.input,
                      border: "1px solid " + (looksOff ? C.warn : C.borderStrong),
                      borderRadius: 7,
                      padding: "5px 9px",
                      color: C.text,
                      fontFamily: C.mono,
                      fontSize: 12.5,
                      width: 150,
                    }}
                  />
                  <Button
                    label={saving ? "Saving…" : "Save"}
                    variant="secondary"
                    size="sm"
                    testId="channel-save"
                    disabled={blank || saving}
                    title={blank ? "Enter the Slack channel ID first" : undefined}
                    onClick={() => void saveChannel(rowIndex)}
                  />
                  <Button
                    label="Remove"
                    variant="secondary"
                    size="sm"
                    testId={`surface-remove-${rowIndex}`}
                    disabled={surfaceBusy}
                    onClick={() => void removeSurface(effective)}
                  />
                </div>
                {looksOff ? (
                  <div data-testid="channel-warn" style={{ fontSize: 11, color: C.warn, maxWidth: 280, textAlign: "right", lineHeight: 1.4 }}>
                    That does not look like a channel ID (C…). Mentions match on the ID, not the name — save anyway if
                    you are using the CLI.
                  </div>
                ) : null}
                {error ? (
                  <div data-testid="channel-error" style={{ fontSize: 11, color: C.destructive, maxWidth: 280, textAlign: "right", lineHeight: 1.4 }}>
                    Could not update channel: {error}
                  </div>
                ) : (
                  <div style={{ fontSize: 10.5, color: C.muted, maxWidth: 280, textAlign: "right", lineHeight: 1.4 }}>
                    Saved to the stored config; the live worker keeps its channel until the next deploy.
                  </div>
                )}
              </div>
            );
          })}
          <div style={{ display: "flex", alignItems: "center", gap: 6, marginTop: 6 }}>
            {variant === "routing" ? <select data-testid="surface-kind-new" aria-label="Source type" value={newSurfaceKind} onChange={(e) => setNewSurfaceKind(e.target.value)} style={{ background: C.input, border: "1px solid " + C.borderStrong, borderRadius: 7, padding: "5px 9px", color: C.text, fontFamily: C.mono, fontSize: 12.5 }}><option value="">Source type</option><option value="github">GitHub</option><option value="gitlab">GitLab</option><option value="jira">Jira</option></select> : <input
              data-testid="surface-kind-new"
              value={newSurfaceKind}
              onChange={(e) => setNewSurfaceKind(e.target.value)}
              placeholder="kind"
              style={{ background: C.input, border: "1px solid " + C.borderStrong, borderRadius: 7, padding: "5px 9px", color: C.text, fontFamily: C.mono, fontSize: 12.5, width: 80 }}
            />}
            <input
              data-testid="surface-address-new"
              value={newSurfaceAddress}
              onChange={(e) => setNewSurfaceAddress(e.target.value)}
              placeholder="address"
              style={{ background: C.input, border: "1px solid " + C.borderStrong, borderRadius: 7, padding: "5px 9px", color: C.text, fontFamily: C.mono, fontSize: 12.5, width: 150 }}
            />
            {newSurfaceKind.trim() !== "slack" && newSurfaceKind.trim() !== "" ? (
              <>
                <input
                  data-testid="surface-endpoint-new"
                  value={newSurfaceEndpoint}
                  onChange={(e) => setNewSurfaceEndpoint(e.target.value)}
                  placeholder="reply endpoint"
                  style={{ background: C.input, border: "1px solid " + C.borderStrong, borderRadius: 7, padding: "5px 9px", color: C.text, fontFamily: C.mono, fontSize: 12.5, width: 220 }}
                />
                <input
                  data-testid="surface-adapter-new"
                  value={newSurfaceAdapter}
                  onChange={(e) => setNewSurfaceAdapter(e.target.value)}
                  placeholder="adapter credential"
                  style={{ background: C.input, border: "1px solid " + C.borderStrong, borderRadius: 7, padding: "5px 9px", color: C.text, fontFamily: C.mono, fontSize: 12.5, width: 150 }}
                />
              </>
            ) : null}
            <Button
              label={surfaceBusy ? "Saving…" : "Add surface"}
              variant="secondary"
              size="sm"
              testId="surface-add"
              disabled={
                surfaceBusy ||
                teamScopeKind ||
                (variant === "routing" && !TEAM_SCOPE_BINDING_KINDS.has(newSurfaceKind.trim())) ||
                !newSurfaceKind.trim() ||
                !newSurfaceAddress.trim() ||
                (newSurfaceKind.trim() !== "slack" && (!newSurfaceEndpoint.trim() || !newSurfaceAdapter.trim()))
              }
              onClick={() => void addSurface()}
            />
          </div>
          {teamScopeKind ? <div style={{ color: C.muted, fontSize: 11 }}>Repository and tracker scopes belong in Team setup.</div> : null}
          {surfaceError ? (
            <div data-testid="surface-error" style={{ fontSize: 11, color: C.destructive, maxWidth: 360, textAlign: "right", lineHeight: 1.4 }}>
              Could not update surfaces: {surfaceError}
            </div>
          ) : null}
          {variant === "full" ? <div style={{ display: "flex", alignItems: "center", gap: 6, marginTop: 6 }}>
            <span style={{ fontSize: 11, color: C.muted, fontFamily: C.mono }}>model</span>
            <input
              data-testid="model-input"
              value={model}
              onChange={(e) => {
                setModel(e.target.value);
                setModelError(null);
              }}
              placeholder="platform default"
              style={{
                background: C.input,
                border: "1px solid " + C.borderStrong,
                borderRadius: 7,
                padding: "5px 9px",
                color: C.text,
                fontFamily: C.mono,
                fontSize: 12.5,
                width: 150,
              }}
            />
            <Button
              label={savingModel ? "Saving…" : "Save"}
              variant="secondary"
              size="sm"
              testId="model-save"
              disabled={savingModel}
              onClick={() => void saveModel()}
            />
          </div> : null}
          {variant === "full" && modelError ? (
            <div data-testid="model-error" style={{ fontSize: 11, color: C.destructive, maxWidth: 280, textAlign: "right", lineHeight: 1.4 }}>
              Could not update model: {modelError}
            </div>
          ) : variant === "full" ? (
            <div style={{ fontSize: 10.5, color: C.muted, maxWidth: 280, textAlign: "right", lineHeight: 1.4 }}>
              Sets CURIE_MODEL at boot; blank uses the platform default.
            </div>
          ) : null}
          {variant === "full" ? <WiredAgentFactoryProgress
            agentId={agent.id}
            channel={agent.factory_slack_channel ?? null}
            channels={agent.channels ?? []}
            onSaved={refetch}
          /> : null}
        </div>
      </div> : null}

      {variant === "full" || variant === "bundle" ? <>
      {devActiveVersionId ? (
        <div style={{ display: "flex", alignItems: "center", gap: 10, marginBottom: 16 }}>
          {confirmingPromote ? (
            <>
              <span style={{ fontSize: 12.5, color: C.text2, fontFamily: C.mono }}>Promote the dev-active version to prod?</span>
              <Button label="Cancel" variant="ghost" size="sm" onClick={() => setConfirmingPromote(false)} />
              {promoting ? (
                <Button label="Promoting…" variant="primary" size="sm" disabled />
              ) : (
                <Button label="Confirm promote" variant="primary" size="sm" onClick={() => void promote()} />
              )}
            </>
          ) : (
            <Button label="Promote to prod" size="sm" onClick={() => setConfirmingPromote(true)} />
          )}
          {promoteError ? (
            <span data-testid="promote-error" style={{ fontSize: 12, color: C.destructive, fontFamily: C.mono }}>
              Promote failed: {promoteError}
            </span>
          ) : null}
        </div>
      ) : null}

      {versions.loading ? (
        <Notice padding="34px 20px">Loading versions…</Notice>
      ) : versions.error ? (
        <Notice padding="34px 20px">{`Could not load versions: ${versions.error}`}</Notice>
      ) : versions.versions.length === 0 ? (
        <Notice padding="34px 20px">No versions yet for this agent.</Notice>
      ) : files.loading ? (
        <Notice padding="34px 20px">Loading skills…</Notice>
      ) : files.noBundle ? (
        <Card>
          <div data-testid="agent-detail-nobundle" style={{ padding: "8px 4px", color: C.text2, fontSize: 13.5 }}>
            <div style={{ fontWeight: 500, marginBottom: 4 }}>No bundle stored for {versionLabel(baseId) ?? "this version"}</div>
            <div style={{ color: C.muted }}>This version has no plugin bundle yet, so there are no skills to edit.</div>
          </div>
        </Card>
      ) : files.error ? (
        <Notice padding="34px 20px">{`Could not load skills: ${files.error}`}</Notice>
      ) : allFiles.length === 0 ? (
        <Card>
          <Notice padding="34px 20px">This bundle has no files.</Notice>
        </Card>
      ) : (
        <div>
          {allFiles.length > 1 ? (
            <div style={{ display: "flex", gap: 8, flexWrap: "wrap", marginBottom: 12 }}>
              {allFiles.map((f) => {
                const editable = isSkillFile(f.path);
                return (
                  <button
                    key={f.path}
                    type="button"
                    data-testid={editable ? "skill-tab" : "file-tab"}
                    onClick={() => setSelectedPath(f.path)}
                    title={editable ? undefined : "read-only"}
                    style={{
                      fontFamily: C.mono,
                      fontSize: 12,
                      padding: "5px 10px",
                      borderRadius: 7,
                      cursor: "pointer",
                      background: f.path === selectedPath ? C.hover : C.card,
                      color: f.path === selectedPath ? C.text : editable ? C.text2 : C.muted,
                      border: "1px solid " + (f.path === selectedPath ? C.borderStrong : C.border),
                    }}
                  >
                    {f.path}
                  </button>
                );
              })}
            </div>
          ) : null}

          <div
            style={{
              border: "1px solid " + C.borderStrong,
              borderRadius: 12,
              overflow: "hidden",
              display: "flex",
              flexDirection: "column",
              marginBottom: 16,
            }}
          >
            {selectedPath && isSkillFile(selectedPath) ? (
              <SkillEditor
                key={selectedPath}
                path={selectedPath}
                value={edits[selectedPath] ?? skillFiles.find((f) => f.path === selectedPath)?.content ?? ""}
                onChange={(next) => editSkill(selectedPath, next)}
                readOnly={deploying}
                testId="skill-editor"
                height={360}
              />
            ) : selectedPath ? (
              <FileView
                key={selectedPath}
                path={selectedPath}
                content={allFiles.find((f) => f.path === selectedPath)?.content ?? ""}
              />
            ) : null}
            {issues.length > 0 ? (
              <div
                data-testid="deploy-errors"
                style={{
                  borderTop: "1px solid rgba(229,77,46,.3)",
                  background: "rgba(229,77,46,.06)",
                  padding: "10px 16px",
                  maxHeight: 140,
                  overflow: "auto",
                }}
              >
                <div style={{ fontSize: 12, fontWeight: 600, color: C.destructive, marginBottom: 6 }}>Bundle validation failed</div>
                {issues.map((issue, i) => (
                  <div key={i} style={{ fontFamily: C.mono, fontSize: 11.5, color: C.text2, marginBottom: 3 }}>
                    <span style={{ color: C.destructive }}>{issue.code}</span>
                    {issue.location ? <span style={{ color: C.muted }}> · {issue.location}</span> : null}
                    <span style={{ color: C.text2 }}> — {issue.message}</span>
                  </div>
                ))}
              </div>
            ) : null}
            {deployError ? (
              <div
                data-testid="deploy-error"
                style={{
                  borderTop: "1px solid rgba(229,77,46,.3)",
                  background: "rgba(229,77,46,.06)",
                  padding: "10px 16px",
                  fontSize: 12.5,
                  color: C.destructive,
                  fontFamily: C.mono,
                }}
              >
                Deploy failed: {deployError}
              </div>
            ) : null}
          </div>

          {outdated ? (
            <div data-testid="draft-outdated" style={{ display: "flex", alignItems: "center", gap: 12, marginBottom: 12, fontSize: 12.5, color: C.warn }}>
              <span>
                {`${versionLabel(deployedId) ?? "Another version"} is now deployed. Your edits start from ${versionLabel(baseId) ?? "an older version"}: copy them, then open the deployed version and apply them there.`}
              </span>
              <Button
                label="Discard edits and open it"
                variant="ghost"
                size="sm"
                onClick={() => {
                  setDrafts((prev) => ({ ...prev, [draftKey]: undefined }));
                  setLastOutcome(null);
                }}
              />
            </div>
          ) : null}
          <div style={{ display: "flex", alignItems: "center", gap: 12 }}>
            {deployedLabel ? (
              <span data-testid="deploy-success" style={{ fontSize: 12.5, color: C.brand, fontFamily: C.mono }}>
                ✓ Deployed {deployedLabel}
              </span>
            ) : (
              <span style={{ fontSize: 12, color: C.muted, fontFamily: C.mono }}>
                {`${versionLabel(baseId) ?? "version"} → ${state.env} · ${dirty ? "unsaved edits" : "no changes"}`}
              </span>
            )}
            <div style={{ marginLeft: "auto", display: "flex", alignItems: "center", gap: 8 }}>
              <CliHint command={cliCommand(state.env === "prod" ? "cluster.deploy" : "local.deploy")} />
              {deploying ? (
                <Button label="Deploying…" variant="primary" disabled />
              ) : (
                <Button label="Deploy new version" variant="primary" onClick={() => void deploy()} />
              )}
            </div>
          </div>
        </div>
      )}

      </> : null}

      {variant === "full" && agentId ? (
        <div style={{ marginTop: 16 }}>
          <WiredFactoryAutonomy key={agentId} agentId={agentId} />
        </div>
      ) : null}

      {variant === "full" && agentId ? (
        <div style={{ marginTop: 16 }}>
          <WiredAgentMemory agentId={agentId} />
        </div>
      ) : null}

      {variant === "full" && agentId ? (
        <div style={{ marginTop: 16 }}>
          <WiredAgentState agentId={agentId} />
        </div>
      ) : null}

      {variant === "full" && agentId ? (
        <div style={{ marginTop: 16 }}>
          <WiredThreadReset agentId={agentId} agentName={agent.name} />
        </div>
      ) : null}

      {variant === "full" && agentId ? (
        <div style={{ marginTop: 16 }}>
          <WiredAgentBehaviorPacks agentId={agentId} />
        </div>
      ) : null}
    </div>
  );
}
