import { useMemo, useState, type ReactNode } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { C } from "../../tokens";
import { servedDeployment } from "../../state/env";
import { Button, Card, Notice, SectionTitle, Tabs } from "../../primitives";
import { useWired } from "../../state/wired";
import { useAgentVersions, useVersionFiles } from "../../api/hooks";
import { deleteAgent, updateAgent, type AgentOut, type BundleFile, type CoworkerTeam } from "../../api/client";
import { isSkillPath, isSubagentPath, readFrontMatter } from "./bundleFrontMatter";
import { WiredFactoryAgent } from "./WiredFactoryAgent";
import { WiredAgentDetail } from "./WiredAgentDetail";
import { WiredThreadReset } from "./WiredThreadReset";
import { WiredAgentBehaviorPacks } from "./WiredAgentBehaviorPacks";
import { VersionsTable } from "./WiredVersions";
import { WiredMemoryPage } from "./WiredMemoryPage";
import { WiredAgentFactoryProgress } from "./WiredAgentFactoryProgress";
import { WiredFactoryOnItsOwn } from "./WiredFactoryOnItsOwn";
import { EvalResultsMatrix } from "./WiredEvals";
import { RealCost } from "../obs/RealCost";
import { isTrackerSource } from "./trackerSources";

type DetailTab = "overview" | "agent-logic" | "evals" | "sandbox" | "communication" | "schedules" | "memory" | "versions" | "cost";
const DETAIL_TABS = [["overview", "Overview"], ["agent-logic", "Agent logic"], ["evals", "Evals"], ["sandbox", "Sandbox"], ["communication", "Communication"], ["schedules", "Schedules"], ["memory", "Memory"], ["versions", "Versions"], ["cost", "Cost"]] as const;
const EMPTY_FILES: BundleFile[] = [];

export function bundleManifest(files: BundleFile[]): { name?: string; description?: string } | null {
  const manifest = files.find((file) => file.path === ".claude-plugin/plugin.json");
  if (!manifest) return null;
  try {
    const value: unknown = JSON.parse(manifest.content);
    if (typeof value !== "object" || value === null) return null;
    const record = value as Record<string, unknown>;
    return { name: typeof record.name === "string" ? record.name : undefined, description: typeof record.description === "string" ? record.description : undefined };
  } catch {
    return null;
  }
}

function mcpNames(files: BundleFile[]): string[] | null {
  const declaration = files.find((file) => file.path === ".mcp.json");
  if (!declaration) return null;
  try {
    const value: unknown = JSON.parse(declaration.content);
    if (typeof value !== "object" || value === null) return null;
    const servers = (value as Record<string, unknown>).mcpServers;
    return typeof servers === "object" && servers !== null ? Object.keys(servers) : null;
  } catch {
    return null;
  }
}

interface EvalSuite { path: string; name: string; description: string | null; cases: string[] }

export function evalSuitesFromBundle(files: BundleFile[]): EvalSuite[] {
  return files.flatMap((file) => {
    if (!/^evals\/[^/]+\.json$/.test(file.path)) return [];
    try {
      const value: unknown = JSON.parse(file.content);
      if (typeof value !== "object" || value === null) return [];
      const record = value as Record<string, unknown>;
      if (!Array.isArray(record.cases)) return [];
      const cases = record.cases.flatMap((row) =>
        typeof row === "object" && row !== null && typeof (row as Record<string, unknown>).id === "string"
          ? [(row as { id: string }).id] : []);
      const fallback = file.path.split("/").at(-1)!.replace(/\.json$/, "").replace(/-cases$/, "").replace(/-/g, " ");
      return [{ path: file.path, name: typeof record.name === "string" && record.name.trim() ? record.name : fallback === "cases" ? "Default suite" : fallback, description: typeof record.description === "string" ? record.description : null, cases }];
    } catch {
      return [];
    }
  }).sort((a, b) => a.path.localeCompare(b.path));
}

type BadgeTone = "green" | "amber";

function DetailBadge({ children, tone }: { children: ReactNode; tone: BadgeTone }) {
  const colors = {
    green: { color: C.brand, border: C.brand, background: C.card },
    amber: { color: C.warn, border: C.warn, background: C.card },
  }[tone];
  return <span style={{ display: "inline-flex", alignItems: "center", borderRadius: 16, border: `1px solid ${colors.border}`, color: colors.color, background: colors.background, padding: "4px 8px", fontFamily: C.mono, fontSize: 10, whiteSpace: "nowrap" }}>{children}</span>;
}

function Fact({ label, value }: { label: ReactNode; value: ReactNode }) {
  return <div style={{ display: "grid", gridTemplateColumns: "minmax(120px, .8fr) minmax(0, 1.5fr)", gap: 10, alignItems: "center", padding: "10px 0", borderTop: "1px solid " + C.border, fontSize: 12 }}><span style={{ color: C.muted }}>{label}</span><span style={{ color: C.text, overflowWrap: "anywhere" }}>{value}</span></div>;
}

function DetailCard({ title, children }: { title: string; children: ReactNode }) {
  return <Card><h2 style={{ margin: "0 0 14px", fontSize: 15, fontWeight: 550, color: C.text }}>{title}</h2>{children}</Card>;
}

function BundleLink({ children, onClick }: { children: ReactNode; onClick: () => void }) {
  return <button type="button" onClick={onClick} style={{ border: 0, background: "none", padding: "4px 0", color: C.link, fontSize: 12, textAlign: "left", cursor: "pointer" }}>{children}</button>;
}

function ModelSettings({ agent, defaultModel, onSaved }: { agent: AgentOut | null; defaultModel: string | null; onSaved: (agent: AgentOut) => void }) {
  const [editing, setEditing] = useState(false);
  const [primary, setPrimary] = useState("");
  const [reviewer, setReviewer] = useState("");
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const begin = () => { setPrimary(agent?.model ?? ""); setReviewer(agent?.reviewer_model ?? ""); setError(null); setEditing(true); };
  const save = async () => {
    if (!agent || saving) return;
    setSaving(true);
    setError(null);
    try {
      const updated = await updateAgent(agent.id, { model: primary.trim() || null, reviewer_model: reviewer.trim() || null });
      onSaved(updated);
      setEditing(false);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setSaving(false);
    }
  };
  if (!editing) return <>
    <Fact label="Model" value={agent?.model || (defaultModel ? `${defaultModel} (platform default)` : "Platform default unavailable")} />
    <Fact label="Reviewer model" value={agent?.reviewer_model ?? "Credential default"} />
    {agent ? <BundleLink onClick={begin}>Edit models →</BundleLink> : null}
  </>;
  return <div style={{ borderTop: `1px solid ${C.border}`, paddingTop: 12, display: "grid", gap: 10 }}>
    <label style={{ display: "grid", gap: 4, color: C.muted, fontSize: 12 }}>Model
      <input aria-label="Model override" value={primary} onChange={(event) => setPrimary(event.target.value)} placeholder={defaultModel ? `Platform default: ${defaultModel}` : "Platform default"} style={{ background: C.input, border: `1px solid ${C.borderStrong}`, borderRadius: 6, padding: "7px 9px", color: C.text, fontFamily: C.mono }} />
    </label>
    <label style={{ display: "grid", gap: 4, color: C.muted, fontSize: 12 }}>Reviewer model
      <input aria-label="Reviewer model override" value={reviewer} onChange={(event) => setReviewer(event.target.value)} placeholder="Credential default" style={{ background: C.input, border: `1px solid ${C.borderStrong}`, borderRadius: 6, padding: "7px 9px", color: C.text, fontFamily: C.mono }} />
    </label>
    <span style={{ color: C.muted, fontSize: 11 }}>Leave a field blank to use its default.</span>
    {error ? <Notice>Could not update models: {error}</Notice> : null}
    <div style={{ display: "flex", gap: 12 }}><BundleLink onClick={() => void save()}>{saving ? "Saving…" : "Save models"}</BundleLink><BundleLink onClick={() => setEditing(false)}>Cancel</BundleLink></div>
  </div>;
}

export function CoWorkerDetails({ team, agentId, onBack }: { team: CoworkerTeam | null; agentId: string; onBack: () => void }) {
  const queryClient = useQueryClient();
  const { agents, defaultModel, refetch } = useWired();
  const [idCopied, setIdCopied] = useState(false);
  const [savedAgent, setSavedAgent] = useState<AgentOut | null>(null);
  const agent = (savedAgent?.id === agentId ? savedAgent : null) ?? agents.find((row) => row.id === agentId) ?? null;
  const communicationBindings = agent?.channels.filter((channel) => !isTrackerSource(channel.kind)) ?? [];
  const member = team?.members.find((row) => row.agent_id === agentId);
  const [tab, setTab] = useState<DetailTab>("overview");
  const [bundleView, setBundleView] = useState<{ path: string | null; caseId: string | null; from: DetailTab } | null>(null);
  const [bundleEditing, setBundleEditing] = useState(false);
  const [behaviorOpen, setBehaviorOpen] = useState(false);
  const [selectedSuitePath, setSelectedSuitePath] = useState<string | null>(null);
  const [evalView, setEvalView] = useState<"cases" | "results">("cases");
  const [resultsSuite, setResultsSuite] = useState("default");
  const [appliedSuite, setAppliedSuite] = useState("default");
  const [deleteConfirm, setDeleteConfirm] = useState(false);
  const [deleting, setDeleting] = useState(false);
  const [deleteError, setDeleteError] = useState<string | null>(null);
  const { versions, deployments, activeVersionId, loading, error } = useAgentVersions(agentId);
  const bundle = useVersionFiles(agentId, activeVersionId);
  const files = bundle.files ?? EMPTY_FILES;
  const version = versions.find((row) => row.id === activeVersionId);
  const deployment = deployments.find((row) => row.status === "active" && row.version_id === activeVersionId);
  // "prod", "dev" or "prod and dev": every environment serving this version now.
  const deployedTo = (["prod", "dev"] as const).filter((env) => activeVersionId !== null && servedDeployment(deployments, env)?.version_id === activeVersionId).join(" and ");
  const manifest = useMemo(() => bundleManifest(files), [files]);
  const subagents = useMemo(() => files.filter((file) => isSubagentPath(file.path)), [files]);
  const skills = useMemo(() => files.filter((file) => isSkillPath(file.path)), [files]);
  const mcp = useMemo(() => mcpNames(files), [files]);
  const noMcp = bundle.loading ? "Loading…" : bundle.files === null ? "Not available" : files.some((file) => file.path === ".mcp.json") ? "The .mcp.json could not be read" : "No .mcp.json in the active bundle";
  const evalSuites = useMemo(() => evalSuitesFromBundle(files), [files]);
  const suite = evalSuites.find((item) => item.path === selectedSuitePath) ?? evalSuites[0];
  const sourceStatus = loading || bundle.loading ? "Loading deployed definition…" : error || bundle.error ? `Could not read deployed definition: ${error ?? bundle.error}` : !deployment ? "No active deployment found" : bundle.noBundle ? "Active version has no stored bundle" : null;
  const openBundle = (path: string | null = null, caseId: string | null = null) => { setBundleEditing(false); setBundleView({ path, caseId, from: tab }); };
  const removeAgent = async () => {
    if (deleting) return;
    setDeleting(true);
    setDeleteError(null);
    try {
      await deleteAgent(agentId);
      refetch();
      void queryClient.invalidateQueries({ queryKey: ["coworkerTeams"] });
      onBack();
    } catch (cause) {
      setDeleteError(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setDeleting(false);
    }
  };

  if (behaviorOpen) return <div data-testid="coworker-behavior">
    <BundleLink onClick={() => setBehaviorOpen(false)}>← Agent logic</BundleLink>
    <SectionTitle title={`${member?.agent_name ?? agent?.name ?? "Co-worker"} · behavior packs`} sub="Optional responses and messages configured for this co-worker." eyebrow={team ? undefined : "Installation · Co-workers"} />
    <WiredAgentBehaviorPacks agentId={agentId} />
  </div>;

  if (bundleView) return <div data-testid="coworker-bundle">
    <button type="button" onClick={() => { setBundleView(null); setBundleEditing(false); }} style={{ display: "block", border: 0, padding: 0, marginBottom: 15, background: "none", color: C.link, fontSize: 12, cursor: "pointer" }}>{bundleView.from === "evals" ? "← Evals" : "← Agent logic"}</button>
    <SectionTitle title={`${member?.agent_name ?? agent?.name ?? "Co-worker"} · deployed bundle`} sub={bundleEditing ? "Edit a skill and deploy it as a new version." : "Browse the manifest, skills, subagents, evals and .mcp.json of the active version. Its other files, such as scripts and hooks, are stored but not listed."} eyebrow={team ? undefined : "Installation · Co-workers"} right={<DetailBadge tone={deployment ? "green" : "amber"}>{deployment ? `Deployed ${version?.version_label ?? "version"}` : "No active deployment"}</DetailBadge>} />
    {bundleEditing ? <><BundleLink onClick={() => setBundleEditing(false)}>← Browse files</BundleLink><WiredAgentDetail agentIdOverride={agentId} variant="bundle" /></> : <><div style={{ marginBottom: 12 }}><BundleLink onClick={() => setBundleEditing(true)}>Edit skills and deploy new version →</BundleLink></div><WiredFactoryAgent key={`${bundleView.path ?? "all"}:${bundleView.caseId ?? ""}`} agentId={agentId} initialPath={bundleView.path} initialCaseId={bundleView.caseId} showSummary={false} /></>}
  </div>;

  return <div data-testid="coworker-detail">
    <button type="button" onClick={onBack} style={{ display: "block", border: 0, padding: 0, marginBottom: 15, background: "none", color: C.link, fontSize: 12, cursor: "pointer" }}>← All co-workers</button>
    <SectionTitle title={member?.agent_name ?? agent?.name ?? "Co-worker"} sub={member && team ? `A co-worker in the ${team.name} team.` : team ? "This co-worker is not assigned to the selected team." : "This co-worker has not been assigned to a team."} eyebrow={team ? undefined : "Installation · Co-workers"} right={<DetailBadge tone={deployment ? "green" : "amber"}>{deployment ? `Deployed ${version?.version_label ?? "version"}${deployedTo ? ` to ${deployedTo}` : ""}` : "No active deployment"}</DetailBadge>} />
    <Tabs tabs={DETAIL_TABS} active={tab} onSelect={(next) => { setTab(next); setBundleView(null); setBehaviorOpen(false); }} />
    {sourceStatus ? <Notice>{sourceStatus}</Notice> : null}
    {tab === "overview" ? <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(320px, 1fr))", gap: 15 }}>
      <DetailCard title="Current deployment">
        <Fact label="Status" value={<DetailBadge tone={deployment ? "green" : "amber"}>{deployment ? `Active${deployedTo ? ` in ${deployedTo}` : ""}` : "No active deployment"}</DetailBadge>} />
        <Fact label="Deployed version" value={deployment ? version?.version_label ?? "Version label unavailable" : "Not deployed"} />
        <Fact label="Team" value={member && team ? team.name : "Not assigned to a team"} />
        <Fact label="Co-worker ID" value={<span style={{ display: "inline-flex", alignItems: "center", gap: 8 }}><code style={{ fontFamily: C.mono, fontSize: 11 }}>{agentId}</code><button type="button" aria-label="Copy co-worker ID" title="Copy co-worker ID" onClick={() => { void navigator.clipboard.writeText(agentId).then(() => { setIdCopied(true); window.setTimeout(() => setIdCopied(false), 2000); }); }} style={{ border: 0, background: "none", color: C.link, cursor: "pointer", fontSize: 15, padding: 2 }}>⧉</button>{idCopied ? <span style={{ color: C.muted, fontSize: 11 }}>Copied</span> : null}</span>} />
        <div style={{ borderTop: `1px solid ${C.border}`, paddingTop: 12, marginTop: 10 }}>
          {deleteConfirm ? <div style={{ display: "grid", gap: 9 }}><span style={{ color: C.warn, fontSize: 12 }}>Delete {agent?.name ?? member?.agent_name}? This removes its versions and deployment history and cannot be undone. Stop active deployments first.</span><div style={{ display: "flex", gap: 8 }}><Button label={deleting ? "Deleting…" : "Confirm delete co-worker"} size="sm" variant="danger" disabled={deleting} onClick={() => void removeAgent()} /><Button label="Cancel" size="sm" variant="ghost" disabled={deleting} onClick={() => setDeleteConfirm(false)} /></div></div> : <Button label="Delete co-worker" size="sm" variant="ghost" onClick={() => setDeleteConfirm(true)} />}
          {deleteError ? <p role="alert" style={{ color: C.destructive, fontSize: 12 }}>{deleteError}</p> : null}
        </div>
      </DetailCard>
      <DetailCard title="Responsibilities">
        <p style={{ color: C.text2, fontSize: 13, lineHeight: 1.5, margin: 0 }}>{manifest?.description ?? "Purpose is not available from the stored bundle manifest."}</p>
        <p style={{ color: C.muted, fontSize: 12, lineHeight: 1.5, margin: "12px 0 0" }}>Read from the active version’s bundle. Open Agent logic for its stored definition.</p>
        <button type="button" onClick={() => setTab("evals")} style={{ display: "block", border: 0, background: "none", padding: "4px 0", marginTop: 13, color: C.link, fontSize: 12, cursor: "pointer" }}>Inspect evals →</button>
        <BundleLink onClick={() => setTab("memory")}>Inspect memory →</BundleLink>
      </DetailCard>
    </div> : null}
    {tab === "agent-logic" ? <div style={{ display: "grid", gap: 15 }}>
      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(320px, 1fr))", gap: 15 }}>
        <DetailCard title="Agent logic">
          <p style={{ color: C.text2, fontSize: 12, lineHeight: 1.55, margin: "0 0 13px" }}>The active bundle declares the primary agent and its subagents. Select a role to inspect its stored definition.</p>
          <Fact label="Primary agent" value={<BundleLink onClick={() => openBundle(files.some((file) => file.path === ".claude-plugin/plugin.json") ? ".claude-plugin/plugin.json" : null)}>{manifest?.name ?? agent?.name ?? "Not declared in stored manifest"} →</BundleLink>} />
          <ModelSettings agent={agent} defaultModel={defaultModel} onSaved={(updated) => { setSavedAgent(updated); refetch(); }} />
          {subagents.length ? subagents.map((file) => { const meta = readFrontMatter(file.content); const name = meta?.name ?? file.path.split("/").pop()?.replace(/\.md$/, "") ?? file.path; return <Fact key={file.path} label={<BundleLink onClick={() => openBundle(file.path)}>{name} →</BundleLink>} value={<>{meta?.description ?? "Description not declared"}{meta?.model ? <span style={{ display: "block", color: C.muted, fontSize: 11, marginTop: 3 }}>Model: {meta.model}</span> : null}</>} />; }) : <Fact label="Subagents" value={bundle.loading ? "Loading…" : "None declared in the active bundle"} />}
          <div style={{ marginTop: 14 }}><BundleLink onClick={() => openBundle()}>View deployed bundle files →</BundleLink></div>
          <div><BundleLink onClick={() => setBehaviorOpen(true)}>Configure behavior packs →</BundleLink></div>
        </DetailCard>
        <DetailCard title="Skills and tools">
          <p style={{ color: C.text2, fontSize: 12, lineHeight: 1.55, margin: "0 0 13px" }}>Skills and MCP servers are declared in the deployed definition. Open a declaration to inspect its source file.</p>
          {skills.length ? skills.map((file) => { const meta = readFrontMatter(file.content); return <Fact key={file.path} label={<BundleLink onClick={() => openBundle(file.path)}>{meta?.name ?? file.path.split("/").at(-2) ?? file.path} →</BundleLink>} value={meta?.description ?? "Description not declared"} />; }) : <Fact label="Skills" value={bundle.loading ? "Loading…" : "None declared in the active bundle"} />}
          <Fact label="MCP servers" value={mcp === null ? noMcp : mcp.length ? <BundleLink onClick={() => openBundle(".mcp.json")}>{mcp.join(", ")} →</BundleLink> : "None declared"} />
          <p style={{ color: C.muted, fontSize: 12, lineHeight: 1.5, margin: "12px 0 0" }}>Runtime tool availability is not reported by the bundle API.</p>
        </DetailCard>
      </div>
    </div> : null}
    {tab === "evals" ? <div>
      <Tabs tabs={[["cases", "Cases"], ["results", "Results"]] as const} active={evalView} onSelect={setEvalView} />
      {evalView === "cases" ? <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(320px, 1fr))", gap: 15 }}>
      <DetailCard title="Evaluation suites">
        <p style={{ color: C.text2, fontSize: 12, lineHeight: 1.55, margin: "0 0 13px" }}>Versioned with the deployed co-worker definition. Select a suite to inspect its cases.</p>
        {evalSuites.length ? evalSuites.map((item) => <button key={item.path} type="button" aria-pressed={suite?.path === item.path} onClick={() => setSelectedSuitePath(item.path)} style={{ display: "block", width: "100%", textAlign: "left", background: C.input, border: `1px solid ${suite?.path === item.path ? C.brand : C.border}`, borderRadius: 9, color: C.text, padding: 13, marginTop: 9, cursor: "pointer" }}>
          <strong style={{ display: "block", fontSize: 12 }}>{item.name}</strong>
          <small style={{ display: "block", color: C.muted, fontSize: 11, marginTop: 5, lineHeight: 1.4 }}>{item.path} · {item.cases.length} {item.cases.length === 1 ? "case" : "cases"}</small>
        </button>) : <p style={{ color: C.muted, fontSize: 13, margin: 0 }}>No readable eval suites in this deployed bundle.</p>}
      </DetailCard>
      {suite ? <DetailCard title={suite.name}>
        {suite.description ? <p style={{ color: C.text2, fontSize: 12, lineHeight: 1.55, margin: "0 0 12px" }}>{suite.description}</p> : null}
        <Fact label="Definition" value={<BundleLink onClick={() => openBundle(suite.path)}>{suite.path} →</BundleLink>} />
        <Fact label="Active version" value={version?.version_label ?? "Version label unavailable"} />
        <h3 style={{ color: C.text, fontSize: 13, margin: "16px 0 9px" }}>Cases · {suite.cases.length}</h3>
        {suite.cases.length ? <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(190px, 1fr))", gap: 6, maxHeight: 290, overflow: "auto" }}>
          {suite.cases.map((id) => <button key={id} type="button" onClick={() => openBundle(suite.path, id)} aria-label={`View ${id} in deployed bundle`} style={{ fontFamily: C.mono, fontSize: 11, color: C.link, background: C.input, border: `1px solid ${C.border}`, borderRadius: 6, padding: 8, textAlign: "left", overflowWrap: "anywhere", cursor: "pointer" }}>{id} →</button>)}
        </div> : <p style={{ color: C.muted, fontSize: 12 }}>No case IDs declared in this suite.</p>}
      </DetailCard> : null}
      </div> : <div style={{ display: "grid", gap: 13 }}>
        <form onSubmit={(event) => { event.preventDefault(); if (resultsSuite.trim()) setAppliedSuite(resultsSuite.trim()); }} style={{ display: "flex", gap: 9, alignItems: "end", flexWrap: "wrap" }}>
          <label style={{ display: "grid", gap: 5, color: C.muted, fontSize: 12.5 }}>Suite<input aria-label="Results suite" value={resultsSuite} onChange={(event) => setResultsSuite(event.target.value)} style={{ background: C.input, border: `1px solid ${C.border}`, borderRadius: 7, padding: "7px 10px", color: C.text, fontFamily: C.mono, fontSize: 12.5 }} /></label>
          <Button label="Show results" size="sm" variant="secondary" disabled={!resultsSuite.trim()} onClick={() => { if (resultsSuite.trim()) setAppliedSuite(resultsSuite.trim()); }} />
        </form>
        <EvalResultsMatrix key={appliedSuite} suite={appliedSuite} />
      </div>}
    </div> : null}
    {tab === "sandbox" ? <div style={{ display: "grid", gap: 15 }}><div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(320px, 1fr))", gap: 15 }}>
      <DetailCard title="Image and resources">
        <Fact label="Runner image" value="Not exposed by the current deployment API" />
        <Fact label="Resource override" value={agent?.runner_resources ? JSON.stringify(agent.runner_resources) : "No agent override recorded"} />
        <Fact label="Effective run image" value="Requires a run observation" />
      </DetailCard>
      <DetailCard title="Network and verification">
        <Fact label="Network policy" value="Not exposed by the current deployment API" />
        <Fact label="Egress rules" value="Not exposed by the current deployment API" />
        <Fact label="Verification results" value="Requires a run observation" />
      </DetailCard>
    </div><WiredThreadReset agentId={agentId} agentName={agent?.name ?? member?.agent_name ?? "Co-worker"} /></div> : null}
    {tab === "communication" ? <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(320px, 1fr))", gap: 15 }}>
      <DetailCard title="External identities">
        <p style={{ color: C.text2, fontSize: 12, lineHeight: 1.55, margin: "0 0 13px" }}>Communication bindings stored for this co-worker.</p>
        {communicationBindings.length ? communicationBindings.map((channel) => <div key={`${channel.kind}:${channel.adapter ?? ""}:${channel.address}`}>
          <Fact label="Surface" value={channel.kind === "slack" ? "Slack" : channel.kind} />
          <Fact label="Address" value={channel.address} />
          <Fact label="Identity selector" value={channel.adapter ?? (channel.kind === "slack" ? "default" : "None stored")} />
        </div>) : <p style={{ color: C.muted, fontSize: 12, margin: 0 }}>No communication bindings stored.</p>}
      </DetailCard>
      <DetailCard title="Progress channel">
        <p style={{ color: C.text2, fontSize: 12, lineHeight: 1.55, margin: "0 0 13px" }}>Slack channel used for this co-worker’s run updates.</p>
        {agent ? <WiredAgentFactoryProgress agentId={agentId} channel={agent.factory_slack_channel ?? null} channels={agent.channels} onSaved={refetch} showCliHints={false} /> : <p style={{ color: C.muted, fontSize: 12 }}>Co-worker configuration is unavailable.</p>}
      </DetailCard>
    </div> : null}
    {tab === "schedules" ? <div style={{ display: "grid", gap: 13 }}><p style={{ color: C.muted, fontSize: 12, margin: 0 }}>Watched CI workflows and scheduled tasks for this co-worker.</p><WiredFactoryOnItsOwn agentId={agentId} /></div> : null}
    {tab === "memory" ? <WiredMemoryPage agentId={agentId} /> : null}
    {tab === "versions" ? <VersionsTable agentId={agentId} /> : null}
    {tab === "cost" ? <RealCost agentId={agentId} /> : null}
  </div>;
}
