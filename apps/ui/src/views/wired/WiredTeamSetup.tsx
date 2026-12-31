import { useEffect, useRef, useState, type CSSProperties, type ReactNode } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { C } from "../../tokens";
import { Button, Card, Chip, Modal, Notice, SectionTitle, Tabs } from "../../primitives";
import { useWired } from "../../state/wired";
import { useStore } from "../../state/store";
import {
  CoworkerTeamConflictError,
  createCoworkerTeam,
  getConsoleSession,
  listCoworkerTeams,
  patchCoworkerTeam,
  patchAgentChannel,
  addAgentSurface,
  removeAgentSurface,
  type ChannelBinding,
  type CoworkerTeam,
  type CoworkerTeamPatchIn,
} from "../../api/client";
import { CoWorkerDetails, bundleManifest } from "./CoWorkerDetails";
import { useAgentVersions, useVersionFiles } from "../../api/hooks";
import type { AgentOut } from "../../api/client";
import { WiredTeamWorkSetup } from "./WiredTeamWorkSetup";
import { useOptionalTeam } from "../../state/team";
import { NewAgentModal } from "../../components/modals/NewAgentModal";
import { trackerNames } from "./teamTrackers";
import { unassignedCoworkers } from "./coworkerMembership";

// Team setup edits scope, routes, membership, work types, triggers and policies.

type Tab = "scope" | "work-types" | "triggers" | "policies";
const TABS = [
  ["scope", "Scope"],
  ["work-types", "Work types"],
  ["triggers", "Work intake"],
  ["policies", "Policies"],
] as const;

type ScopeRow = NonNullable<CoworkerTeamPatchIn["scopes"]>[number];
type ScopeKind = ScopeRow["resource_kind"];
const SCOPE_KINDS: readonly Exclude<ScopeKind, "connection">[] = ["repository", "tracker"];

const CONFLICT_MESSAGE =
  "This team changed since you loaded it. The current values are shown; review them and save again.";
const TEAMS_KEY = ["coworkerTeams"] as const;

const FIELD: CSSProperties = {
  background: C.input,
  border: "1px solid " + C.border,
  borderRadius: 7,
  color: C.text,
  fontSize: 13,
  padding: "6px 8px",
};
const ROW: CSSProperties = {
  border: "1px solid " + C.border,
  borderRadius: 6,
  padding: "8px 12px",
  background: C.darkest,
  display: "flex",
  alignItems: "center",
  gap: 10,
  flexWrap: "wrap",
};
const LABEL: CSSProperties = { fontSize: 12, color: C.muted, display: "flex", flexDirection: "column", gap: 4 };

function slugify(name: string): string {
  return name
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 48);
}

function failure(err: unknown): string {
  return err instanceof Error ? err.message : "The request failed.";
}

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <label style={LABEL}>
      {label}
      {children}
    </label>
  );
}

function ScopeFact({ label, value }: { label: string; value: string }) {
  return <div style={{ display: "grid", gridTemplateColumns: "110px minmax(0, 1fr)", gap: 10, alignItems: "start", borderTop: `1px solid ${C.border}`, padding: "10px 0", fontSize: 12 }}><span style={{ color: C.muted }}>{label}</span><span style={{ color: C.text, overflowWrap: "anywhere" }}>{value}</span></div>;
}

export function WiredTeamSetup({ mode = "setup" }: { mode?: "setup" | "coworkers" | "autonomy" }) {
  const queryClient = useQueryClient();
  const { state } = useStore();
  const selection = useOptionalTeam();
  const teams = useQuery({ queryKey: TEAMS_KEY, queryFn: () => listCoworkerTeams() });
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [tab, setTab] = useState<Tab>(() => (state.workIntakeFocus ? "triggers" : "scope"));
  const [banner, setBanner] = useState<string | null>(null);

  const list = teams.data ?? [];
  const activeId = selection?.selectedId ?? selectedId;
  const team = list.find((t) => t.id === activeId) ?? list[0] ?? null;
  const intakeFocus =
    state.workIntakeFocus && team && (!state.workIntakeFocus.teamId || state.workIntakeFocus.teamId === team.id)
      ? state.workIntakeFocus.workTypeId
      : undefined;

  useEffect(() => {
    if (intakeFocus) setTab("triggers");
  }, [intakeFocus]);

  const replace = (next: CoworkerTeam) =>
    queryClient.setQueryData<CoworkerTeam[]>(TEAMS_KEY, (cur) => {
      const rows = cur ?? [];
      return rows.some((t) => t.id === next.id) ? rows.map((t) => (t.id === next.id ? next : t)) : [...rows, next];
    });
  const onSaved = (next: CoworkerTeam) => {
    setBanner(null);
    replace(next);
  };
  const onConflict = (error: CoworkerTeamConflictError) => {
    setBanner(CONFLICT_MESSAGE);
    replace(error.current);
  };

  return (
    <div data-testid="team-setup">
      {mode === "coworkers" ? teams.isLoading || teams.error ? <SectionTitle title="Co-workers" /> : null : <SectionTitle
        title={mode === "autonomy" ? "Autonomy" : "Team setup"}
        sub={mode === "autonomy" ? "Turn up or down how much this team may decide on its own, with a default and an override for each work type." : "Define the team's scope, work types, triggers, and policies."}
      />}
      {teams.isLoading ? <Notice>Loading teams…</Notice> : null}
      {teams.error ? <Notice>{`Could not load teams: ${failure(teams.error)}`}</Notice> : null}
      {!teams.isLoading && !teams.error ? (
        <>
          {mode === "setup" ? <TeamPicker
            teams={list}
            showSelector={!selection}
            selectedId={team?.id ?? null}
            onSelect={(id) => {
              selection?.select(id);
              setSelectedId(id);
              setBanner(null);
            }}
            onCreated={(created) => {
              replace(created);
              selection?.select(created.id);
              setSelectedId(created.id);
              setBanner(null);
            }}
          /> : null}
          {banner ? (
            <div role="alert" data-testid="team-conflict-banner" style={{ ...ROW, borderColor: C.warn, marginBottom: 16 }}>
              {banner}
            </div>
          ) : null}
          {team ? (
            <>
              {mode === "setup" ? <Tabs tabs={TABS} active={tab} onSelect={setTab} /> : null}
              {mode === "setup" && tab === "scope" ? (
                <ScopeTab key={team.id} team={team} teams={list} onSaved={onSaved} onConflict={onConflict} />
              ) : null}
              {mode === "setup" && tab !== "scope" ? <WiredTeamWorkSetup team={team} section={tab} onSaved={onSaved} onConflict={onConflict} focusWorkTypeId={intakeFocus} /> : null}
              {mode === "autonomy" ? <WiredTeamWorkSetup team={team} section="autonomy" onSaved={onSaved} onConflict={onConflict} /> : null}
              {mode === "coworkers" ? <CoWorkersPage team={team} teams={list} /> : null}
            </>
          ) : (
            mode === "coworkers" ? <CoWorkersPage team={null} teams={list} /> : <Notice>{mode === "setup" ? "Create your first co-worker team using the form above." : "No co-worker team exists yet. Create one in Team setup."}</Notice>
          )}
        </>
      ) : null}
    </div>
  );
}

function TeamPicker({
  teams,
  showSelector = true,
  selectedId,
  onSelect,
  onCreated,
}: {
  teams: CoworkerTeam[];
  showSelector?: boolean;
  selectedId: string | null;
  onSelect: (id: string) => void;
  onCreated: (team: CoworkerTeam) => void;
}) {
  const [creating, setCreating] = useState(teams.length === 0);
  const [name, setName] = useState("");
  const [slug, setSlug] = useState("");
  const [slugEdited, setSlugEdited] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (teams.length === 0) setCreating(true);
  }, [teams.length]);

  const create = async () => {
    setBusy(true);
    setError(null);
    try {
      onCreated(await createCoworkerTeam({ name: name.trim(), slug }));
      setName("");
      setSlug("");
      setSlugEdited(false);
      setCreating(false);
    } catch (err) {
      setError(failure(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div style={{ display: "flex", gap: 12, alignItems: "flex-end", flexWrap: "wrap", marginBottom: 16 }}>
      {teams.length > 0 && showSelector ? (
        <Field label="Team">
          <select
            data-testid="team-select"
            style={FIELD}
            value={selectedId ?? ""}
            onChange={(e) => onSelect(e.target.value)}
          >
            {teams.map((t) => (
              <option key={t.id} value={t.id}>
                {t.name}
              </option>
            ))}
          </select>
        </Field>
      ) : null}
      {!creating ? <Button label="New team" size="sm" testId="team-new" onClick={() => setCreating(true)} /> : null}
      {creating ? (
        <form
          data-testid="team-create"
          style={{ display: "flex", gap: 12, alignItems: "flex-end", flexWrap: "wrap" }}
          onSubmit={(e) => {
            e.preventDefault();
            if (!busy && name.trim() && slug) void create();
          }}
        >
          <Field label="Team name">
            <input
              style={FIELD}
              value={name}
              onChange={(e) => {
                setName(e.target.value);
                if (!slugEdited) setSlug(slugify(e.target.value));
              }}
            />
          </Field>
          <Field label="Slug (fixed after create)">
            <input
              style={{ ...FIELD, fontFamily: C.mono }}
              value={slug}
              onChange={(e) => {
                setSlug(e.target.value);
                setSlugEdited(true);
              }}
            />
          </Field>
          <Button label="Create team" variant="primary" size="sm" testId="team-create-submit" disabled={busy || !name.trim() || !slug} onClick={() => void create()} />
          {teams.length > 0 ? <Button label="Cancel" variant="ghost" size="sm" onClick={() => setCreating(false)} /> : null}
          {error ? (
            <span role="alert" data-testid="team-create-error" style={{ color: C.destructive, fontSize: 12.5 }}>
              {error}
            </span>
          ) : null}
        </form>
      ) : null}
    </div>
  );
}

interface TabProps {
  team: CoworkerTeam;
  onSaved: (team: CoworkerTeam) => void;
  onConflict: (error: CoworkerTeamConflictError) => void;
}

// One compare-and-set write: a conflict hands the caller the current team, any
// other refusal comes back as text for the tab to show.
async function save(team: CoworkerTeam, patch: Omit<CoworkerTeamPatchIn, "expected_version">, { onSaved, onConflict }: TabProps) {
  try {
    onSaved(await patchCoworkerTeam(team.id, { ...patch, expected_version: team.version }));
    return null;
  } catch (err) {
    if (err instanceof CoworkerTeamConflictError) {
      onConflict(err);
      return null;
    }
    return failure(err);
  }
}

function scopeKey(s: ScopeRow): string {
  return [s.resource_kind, s.provider_kind, s.host ?? "", s.external_id].join("|");
}

function ScopeTab(props: TabProps & { teams: CoworkerTeam[] }) {
  const { team } = props;
  const { dispatch } = useStore();
  const session = useQuery({ queryKey: ["consoleSession"], queryFn: getConsoleSession, staleTime: 60_000 });
  const me = session.data?.principal ?? null;
  const [name, setName] = useState(team.name);
  const [description, setDescription] = useState(team.description);
  const [owners, setOwners] = useState(team.owners);
  const [scopes, setScopes] = useState<ScopeRow[]>(
    team.scopes.map(({ resource_kind, provider_kind, host, external_id, display_name }) => ({
      resource_kind,
      provider_kind,
      host,
      external_id,
      display_name,
    })),
  );
  const [draft, setDraft] = useState({ kind: "repository" as ScopeKind, provider: "", host: "", externalId: "", displayName: "" });
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [editing, setEditing] = useState(false);
  const lastReadback = useRef(`${team.id}:${team.version}`);

  useEffect(() => {
    const current = `${team.id}:${team.version}`;
    if (lastReadback.current === current) return;
    lastReadback.current = current;
    setName(team.name);
    setDescription(team.description);
    setOwners(team.owners);
    setScopes(team.scopes.map(({ resource_kind, provider_kind, host, external_id, display_name }) => ({ resource_kind, provider_kind, host, external_id, display_name })));
    setError(null);
  }, [team]);

  const canAdd = draft.provider.trim() !== "" && draft.externalId.trim() !== "";
  const addScope = () => {
    const next: ScopeRow = {
      resource_kind: draft.kind,
      provider_kind: draft.provider.trim(),
      host: draft.host.trim(),
      external_id: draft.externalId.trim(),
      display_name: draft.displayName.trim() || draft.externalId.trim(),
    };
    if (!scopes.some((s) => scopeKey(s) === scopeKey(next))) setScopes([...scopes, next]);
    setDraft({ ...draft, externalId: "", displayName: "" });
  };

  const sameScopes =
    scopes.length === team.scopes.length && scopes.every((s, i) => scopeKey(s) === scopeKey(team.scopes[i] as ScopeRow));
  const sameOwners =
    owners.length === team.owners.length && owners.every((o, i) => o.principal_id === team.owners[i].principal_id);
  const dirty = name !== team.name || description !== team.description || !sameScopes || !sameOwners;

  const submit = async () => {
    setBusy(true);
    const patch: Omit<CoworkerTeamPatchIn, "expected_version"> = {};
    if (name !== team.name) patch.name = name.trim();
    if (description !== team.description) patch.description = description;
    if (!sameOwners) patch.owner_principal_ids = owners.map((o) => o.principal_id);
    if (!sameScopes) patch.scopes = scopes;
    setError(await save(team, patch, props));
    setBusy(false);
  };

  return (
    <div data-testid="team-scope" style={{ display: "flex", flexDirection: "column", gap: 16 }}>
      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(320px, 1fr))", gap: 15 }}>
        <Card><h2 style={{ color: C.text, fontSize: 15, fontWeight: 550, margin: "0 0 13px" }}>Team scope</h2>
          <ScopeFact label="Trackers" value={trackerNames(team.scopes).join(", ") || "None selected"} />
          <ScopeFact label="Repositories" value={team.scopes.filter((scope) => scope.resource_kind === "repository").map((scope) => scope.display_name).join(", ") || "None selected"} />
          <ScopeFact label="Human owners" value={team.owners.map((owner) => owner.display_name || owner.email || owner.principal_id).join(", ") || "None assigned"} />
          <p style={{ color: C.muted, fontSize: 12, lineHeight: 1.5, margin: "14px 0 0" }}>If two teams can see the same signal, intake needs an explicit ownership rule.</p>
          <div style={{ marginTop: 12 }}><Button label={editing ? "Hide scope editor" : "Edit team scope →"} variant="ghost" size="sm" onClick={() => setEditing((open) => !open)} /></div>
        </Card>
        <Card><h2 style={{ color: C.text, fontSize: 15, fontWeight: 550, margin: "0 0 13px" }}>Work sources and communication</h2>
          <p style={{ color: C.text2, fontSize: 12, lineHeight: 1.55, margin: "0 0 13px" }}>A tracker or repository can be in this team’s scope without being routed to a co-worker. Routes below show which co-worker receives each source. Communication channels are configured on the co-worker.</p>
          <p style={{ color: C.muted, fontSize: 12, lineHeight: 1.5, margin: "0 0 13px" }}>Shared app identities and service configuration belong in Connections.</p>
          <Button label="Inspect connections →" variant="ghost" size="sm" onClick={() => dispatch({ type: "go", nav: "connections" })} />
        </Card>
      </div>
      <RoutingTab team={team} />
      <TeamMembers {...props} />
      {editing ? <><h2 style={{ color: C.text, fontSize: 15, fontWeight: 550, margin: "5px 0 0" }}>Edit team details and scope</h2>
      <Card>
        <div style={{ display: "flex", gap: 12, flexWrap: "wrap" }}>
          <Field label="Name">
            <input data-testid="team-name" style={FIELD} value={name} onChange={(e) => setName(e.target.value)} />
          </Field>
          <Field label="Slug">
            <span data-testid="team-slug" style={{ fontFamily: C.mono, fontSize: 13, padding: "6px 0" }}>
              {team.slug}
            </span>
          </Field>
          <Field label="Reserved memory key (read-only)">
            <span data-testid="team-memory-scope" style={{ fontFamily: C.mono, fontSize: 13, padding: "6px 0" }}>
              {team.memory_scope_key}
            </span>
          </Field>
        </div>
        <div style={{ marginTop: 12 }}>
          <Field label="Description">
            <textarea
              data-testid="team-description"
              style={{ ...FIELD, minHeight: 56, resize: "vertical" }}
              value={description}
              onChange={(e) => setDescription(e.target.value)}
            />
          </Field>
        </div>
      </Card>

      <Card>
        <div style={{ fontSize: 14, marginBottom: 10 }}>Owners</div>
        <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          {owners.length === 0 ? <span style={{ color: C.muted, fontSize: 13 }}>No owner is set.</span> : null}
          {owners.map((o) => (
            <div key={o.principal_id} data-testid="team-owner" style={ROW}>
              <span>{o.display_name ?? o.email ?? o.principal_id}</span>
              {o.display_name && o.email ? <span style={{ color: C.muted, fontSize: 12 }}>{o.email}</span> : null}
              <span style={{ marginLeft: "auto" }}>
                <Button label="Remove" variant="ghost" size="sm" onClick={() => setOwners(owners.filter((x) => x.principal_id !== o.principal_id))} />
              </span>
            </div>
          ))}
          {me && !owners.some((o) => o.principal_id === me.id) ? (
            <div>
              <Button
                label="Add me as owner"
                size="sm"
                testId="team-owner-add-me"
                onClick={() => setOwners([...owners, { principal_id: me.id, display_name: me.display_name, email: me.email }])}
              />
            </div>
          ) : null}
        </div>
      </Card>

      <Card>
        <div style={{ fontSize: 14, marginBottom: 10 }}>Repositories and trackers</div>
        <p style={{ color: C.muted, fontSize: 12, lineHeight: 1.5, margin: "0 0 12px" }}>Select the work sources this team owns. App identities and credentials are managed outside the console.</p>
        <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          {scopes.filter((scope) => scope.resource_kind !== "connection").length === 0 ? <span style={{ color: C.muted, fontSize: 13 }}>Nothing is in scope yet.</span> : null}
          {scopes.filter((scope) => scope.resource_kind !== "connection").map((s) => (
            <div key={scopeKey(s)} data-testid="team-scope-row" style={ROW}>
              <Chip>{s.resource_kind}</Chip>
              <span style={{ fontFamily: C.mono, fontSize: 12.5 }}>{s.display_name}</span>
              <span style={{ color: C.muted, fontSize: 12 }}>{[s.provider_kind, s.host].filter(Boolean).join(" ")}</span>
              <span style={{ marginLeft: "auto" }}>
                <Button label="Remove" variant="ghost" size="sm" onClick={() => setScopes(scopes.filter((x) => scopeKey(x) !== scopeKey(s)))} />
              </span>
            </div>
          ))}
        </div>
        <div style={{ display: "flex", gap: 10, flexWrap: "wrap", alignItems: "flex-end", marginTop: 14 }}>
          <Field label="Kind">
            <select data-testid="scope-kind" style={FIELD} value={draft.kind} onChange={(e) => setDraft({ ...draft, kind: e.target.value as ScopeKind })}>
              {SCOPE_KINDS.map((k) => (
                <option key={k} value={k}>
                  {k}
                </option>
              ))}
            </select>
          </Field>
          <Field label="Provider">
            <input data-testid="scope-provider" style={FIELD} value={draft.provider} onChange={(e) => setDraft({ ...draft, provider: e.target.value })} />
          </Field>
          <Field label="Host (optional)">
            <input data-testid="scope-host" style={FIELD} value={draft.host} onChange={(e) => setDraft({ ...draft, host: e.target.value })} />
          </Field>
          <Field label="Identifier">
            <input data-testid="scope-external-id" style={FIELD} value={draft.externalId} onChange={(e) => setDraft({ ...draft, externalId: e.target.value })} />
          </Field>
          <Field label="Display name (optional)">
            <input data-testid="scope-display-name" style={FIELD} value={draft.displayName} onChange={(e) => setDraft({ ...draft, displayName: e.target.value })} />
          </Field>
          <Button label="Add" size="sm" testId="scope-add" disabled={!canAdd} onClick={addScope} />
        </div>
      </Card>

      <div style={{ display: "flex", gap: 12, alignItems: "center", flexWrap: "wrap" }}>
        <Button label={busy ? "Saving…" : "Save"} variant="primary" testId="team-scope-save" disabled={!dirty || busy || name.trim() === ""} onClick={() => void submit()} />
        <span data-testid="team-version" style={{ color: C.muted, fontSize: 12 }}>
          {`Version ${team.version}`}
          {team.updated_by ? `, last changed by ${team.updated_by.login}` : ""}
        </span>
        {error ? (
          <span role="alert" data-testid="team-scope-error" style={{ color: C.destructive, fontSize: 12.5 }}>
            {error}
          </span>
        ) : null}
      </div>
      </> : null}
    </div>
  );
}

const ROUTE_KINDS = ["github", "gitlab", "jira"];
const ROUTE_CELL: CSSProperties = { padding: "9px 10px", borderBottom: `1px solid ${C.border}`, fontSize: 12, color: C.text2 };

function TeamMembers(props: TabProps & { teams: CoworkerTeam[] }) {
  const { team, teams } = props;
  const { agents } = useWired();
  const [choice, setChoice] = useState("");
  const [creating, setCreating] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const assigned = new Set(teams.flatMap((row) => row.members.map((member) => member.agent_id)));
  const available = agents.filter((agent) => !assigned.has(agent.id));
  const ids = team.members.map((member) => member.agent_id);
  const write = async (memberIds: string[]) => {
    setBusy(true);
    setError(await save(team, { member_agent_ids: memberIds }, props));
    setBusy(false);
    setChoice("");
  };
  return <div data-testid="team-members"><Card style={{ display: "grid", gap: 13 }}>
    <div>
      <h2 style={{ color: C.text, fontSize: 15, fontWeight: 550, margin: "0 0 5px" }}>Co-workers on this team</h2>
      <p style={{ color: C.muted, fontSize: 12, margin: 0 }}>Assign an existing co-worker or create one. Unassigning keeps its versions and deployments.</p>
    </div>
    {team.members.length ? team.members.map((member) => <div key={member.agent_id} style={{ ...ROW, justifyContent: "space-between" }}>
      <span style={{ color: C.text, fontSize: 13 }}>{member.agent_name}</span>
      <Button label="Unassign" size="sm" variant="ghost" disabled={busy} onClick={() => void write(ids.filter((id) => id !== member.agent_id))} />
    </div>) : <p style={{ color: C.muted, fontSize: 12, margin: 0 }}>No co-workers assigned.</p>}
    <div style={{ display: "flex", gap: 9, alignItems: "end", flexWrap: "wrap" }}>
      <Field label="Assign existing co-worker"><select data-testid="team-member-select" style={FIELD} value={choice} onChange={(event) => setChoice(event.target.value)}><option value="">Choose a co-worker</option>{available.map((agent) => <option key={agent.id} value={agent.id}>{agent.name}</option>)}</select></Field>
      <Button label="Assign" size="sm" testId="team-member-assign" disabled={busy || !choice} onClick={() => void write([...ids, choice])} />
      <Button label="Create co-worker" size="sm" variant="secondary" onClick={() => setCreating(true)} />
    </div>
    {error ? <p role="alert" style={{ color: C.destructive, fontSize: 12, margin: 0 }}>{error}</p> : null}
    {creating ? <Modal onClose={() => setCreating(false)}><NewAgentModal onClose={() => setCreating(false)} onCreated={(agentId) => { setCreating(false); void write([...ids, agentId]); }} /></Modal> : null}
  </Card></div>;
}

function RouteRow({ agentId, coworker, binding, onChanged }: { agentId: string; coworker: string; binding: ChannelBinding; onChanged: () => void }) {
  const [address, setAddress] = useState(binding.address);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  useEffect(() => { setAddress(binding.address); setError(null); }, [binding.address]);
  const save = async () => {
    const next = address.trim();
    if (!next || busy || next === binding.address) return;
    setBusy(true); setError(null);
    try {
      await patchAgentChannel(agentId, binding, { kind: binding.kind, address: next });
      onChanged();
    } catch (cause) { setError(cause instanceof Error ? cause.message : String(cause)); }
    finally { setBusy(false); }
  };
  const remove = async () => {
    if (busy) return;
    setBusy(true); setError(null);
    try { await removeAgentSurface(agentId, binding); onChanged(); }
    catch (cause) { setError(cause instanceof Error ? cause.message : String(cause)); }
    finally { setBusy(false); }
  };
  return <tr data-testid="routing-row">
    <td style={ROUTE_CELL}>{binding.kind === "github" ? "GitHub" : binding.kind === "gitlab" ? "GitLab" : "Jira"}</td>
    <td style={ROUTE_CELL}><input aria-label={`${coworker} ${binding.kind} address`} value={address} onChange={(event) => setAddress(event.target.value)} style={{ ...FIELD, width: "min(100%, 230px)", fontFamily: C.mono }} /></td>
    <td style={ROUTE_CELL}>{coworker}</td>
    <td style={ROUTE_CELL}><div style={{ display: "flex", gap: 6, alignItems: "center" }}><Button label={busy ? "Saving…" : "Save"} size="sm" variant="secondary" disabled={busy || !address.trim() || address.trim() === binding.address} onClick={() => void save()} /><Button label="Remove" size="sm" variant="ghost" disabled={busy} onClick={() => void remove()} /></div>{error ? <div role="alert" style={{ color: C.destructive, marginTop: 5 }}>{error}</div> : null}</td>
  </tr>;
}

function RoutingTab({ team }: { team: CoworkerTeam }) {
  const { agents, refetch } = useWired();
  const queryClient = useQueryClient();
  const refresh = () => { refetch(); void queryClient.invalidateQueries({ queryKey: TEAMS_KEY }); };
  const [kind, setKind] = useState("github");
  const [address, setAddress] = useState("");
  const [agentId, setAgentId] = useState("");
  const [endpoint, setEndpoint] = useState("");
  const [adapter, setAdapter] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const routes = team.members.flatMap((member) => {
    const agent = agents.find((row) => row.id === member.agent_id);
    return (agent?.channels ?? []).filter((binding) => ROUTE_KINDS.includes(binding.kind)).map((binding) => ({ binding, agentId: member.agent_id, coworker: member.agent_name }));
  });
  const add = async () => {
    if (busy || !agentId || !address.trim() || !endpoint.trim() || !adapter.trim()) return;
    setBusy(true); setError(null);
    try {
      await addAgentSurface(agentId, { kind, address: address.trim(), endpoint: endpoint.trim(), adapter: adapter.trim() });
      setAddress(""); setEndpoint(""); setAdapter(""); refresh();
    } catch (cause) { setError(cause instanceof Error ? cause.message : String(cause)); }
    finally { setBusy(false); }
  };
  return <div data-testid="team-routing" style={{ display: "grid", gap: 15 }}>
    <p style={{ color: C.muted, fontSize: 12.5, lineHeight: 1.5, margin: 0 }}>Route version control and tracker sources to co-workers. Team repositories and trackers are listed in Scope; work type intake rules and compatibility triggers are configured in Work intake.</p>
    <Card><h2 style={{ color: C.text, fontSize: 15, fontWeight: 550, margin: "0 0 12px" }}>Routing</h2>
      <div style={{ overflowX: "auto" }}><table style={{ width: "100%", borderCollapse: "collapse" }}><thead><tr>{["Source", "Address", "Co-worker", "Actions"].map((heading) => <th key={heading} style={{ ...ROUTE_CELL, textAlign: "left", color: C.muted, fontWeight: 500 }}>{heading}</th>)}</tr></thead><tbody>{routes.map((route, index) => <RouteRow key={`${route.agentId}:${route.binding.kind}:${route.binding.address}:${route.binding.adapter ?? ""}:${index}`} {...route} onChanged={refresh} />)}
        {!routes.length ? <tr><td colSpan={4} style={ROUTE_CELL}>No version control or tracker routes are configured.</td></tr> : null}</tbody></table></div>
      <div style={{ borderTop: `1px solid ${C.border}`, marginTop: 15, paddingTop: 15 }}><h3 style={{ color: C.text2, fontSize: 13, fontWeight: 550, margin: "0 0 10px" }}>Add route</h3>
        <div style={{ display: "flex", flexWrap: "wrap", gap: 8, alignItems: "end" }}>
          <label style={{ display: "grid", gap: 4, color: C.muted, fontSize: 11 }}>Source<select aria-label="New route source" value={kind} onChange={(event) => setKind(event.target.value)} style={FIELD}><option value="github">GitHub</option><option value="gitlab">GitLab</option><option value="jira">Jira</option></select></label>
          <label style={{ display: "grid", gap: 4, color: C.muted, fontSize: 11 }}>Address<input aria-label="New route address" value={address} onChange={(event) => setAddress(event.target.value)} style={FIELD} /></label>
          <label style={{ display: "grid", gap: 4, color: C.muted, fontSize: 11 }}>Co-worker<select aria-label="New route co-worker" value={agentId} onChange={(event) => setAgentId(event.target.value)} style={FIELD}><option value="">Select co-worker</option>{team.members.map((member) => <option key={member.agent_id} value={member.agent_id}>{member.agent_name}</option>)}</select></label>
          <label style={{ display: "grid", gap: 4, color: C.muted, fontSize: 11 }}>Reply endpoint<input aria-label="New route endpoint" value={endpoint} onChange={(event) => setEndpoint(event.target.value)} style={FIELD} /></label>
          <label style={{ display: "grid", gap: 4, color: C.muted, fontSize: 11 }}>Adapter<input aria-label="New route adapter" value={adapter} onChange={(event) => setAdapter(event.target.value)} style={FIELD} /></label>
          <Button label={busy ? "Adding…" : "Add route"} size="sm" variant="secondary" disabled={busy || !agentId || !address.trim() || !endpoint.trim() || !adapter.trim()} onClick={() => void add()} />
        </div>
        <p style={{ color: C.muted, fontSize: 11, lineHeight: 1.5, margin: "10px 0 0" }}>The existing API requires a reply endpoint and adapter when adding a route. It does not return the endpoint for existing routes.</p>
        {error ? <p role="alert" style={{ color: C.destructive, fontSize: 12 }}>{error}</p> : null}
      </div>
    </Card>
  </div>;
}

type CoWorkerScope = "team" | "unassigned";
const scopeFromUrl = (): CoWorkerScope => new URLSearchParams(window.location.search).get("coworkerScope") === "unassigned" ? "unassigned" : "team";

function CoWorkersPage({ team, teams }: { team: CoworkerTeam | null; teams: CoworkerTeam[] }) {
  const { agents, loading, error } = useWired();
  const [agentId, setAgentId] = useState<string | null>(() => new URLSearchParams(window.location.search).get("coworker"));
  const [requestedScope, setRequestedScope] = useState<CoWorkerScope>(scopeFromUrl);
  useEffect(() => {
    const onHistory = () => {
      setAgentId(new URLSearchParams(window.location.search).get("coworker"));
      setRequestedScope(scopeFromUrl());
    };
    window.addEventListener("popstate", onHistory);
    return () => window.removeEventListener("popstate", onHistory);
  }, []);
  useEffect(() => { setAgentId(new URLSearchParams(window.location.search).get("coworker")); }, [team?.id]);
  const unassigned = unassignedCoworkers(agents, teams);
  const unassignedIds = new Set(unassigned.map((agent) => agent.id));
  const scope: CoWorkerScope = !team || requestedScope === "unassigned" || (agentId !== null && unassignedIds.has(agentId)) ? "unassigned" : "team";
  const navigate = (id: string | null) => {
    const url = new URL(window.location.href);
    if (id) url.searchParams.set("coworker", id);
    else {
      url.searchParams.delete("coworker");
      if (scope === "unassigned") url.searchParams.set("coworkerScope", "unassigned");
      setRequestedScope(scope);
    }
    window.history.pushState({ ...window.history.state, nav: "co-workers" }, "", url);
    setAgentId(id);
  };
  const selectScope = (next: CoWorkerScope) => {
    const url = new URL(window.location.href);
    if (next === "unassigned") url.searchParams.set("coworkerScope", next);
    else url.searchParams.delete("coworkerScope");
    url.searchParams.delete("coworker");
    window.history.pushState({ ...window.history.state, nav: "co-workers" }, "", url);
    setRequestedScope(next);
    setAgentId(null);
  };
  const active = agents.find((agent) => agent.id === agentId && (scope === "unassigned" ? unassignedIds.has(agent.id) : team?.members.some((member) => member.agent_id === agent.id)));
  return active ? <CoWorkerDetails key={active.id} team={scope === "team" ? team : null} agentId={active.id} onBack={() => navigate(null)} /> : <>
    <SectionTitle title="Co-workers" sub={scope === "unassigned" ? "Co-workers with no membership in any team." : "Co-workers assigned to the selected team."} eyebrow={scope === "unassigned" ? "Installation · Co-workers" : undefined} />
    <div role="tablist" aria-label="Co-worker scope" onKeyDown={(event) => {
      if (!team || !["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
      event.preventDefault();
      const next: CoWorkerScope = event.key === "Home" ? "team" : event.key === "End" ? "unassigned" : scope === "team" ? "unassigned" : "team";
      selectScope(next);
      document.getElementById(next === "team" ? "team-coworkers-tab" : "unassigned-coworkers-tab")?.focus();
    }} style={{ display: "flex", gap: 4, width: "fit-content", border: `1px solid ${C.borderStrong}`, borderRadius: 9, padding: 4, background: C.sidebar, marginBottom: 18 }}>
      {team ? <button id="team-coworkers-tab" type="button" role="tab" aria-selected={scope === "team"} aria-controls="team-coworkers" onClick={() => selectScope("team")} style={{ ...COWORKER_SCOPE_BUTTON, background: scope === "team" ? C.hover : "transparent", color: scope === "team" ? C.text : C.text2 }}>This team <span style={{ color: scope === "team" ? C.brand : C.muted, marginLeft: 6 }}>{loading ? "…" : team.members.length}</span></button> : null}
      <button id="unassigned-coworkers-tab" type="button" role="tab" aria-selected={scope === "unassigned"} aria-controls="unassigned-coworkers" onClick={() => selectScope("unassigned")} style={{ ...COWORKER_SCOPE_BUTTON, background: scope === "unassigned" ? C.hover : "transparent", color: scope === "unassigned" ? C.text : C.text2 }}>Unassigned <span style={{ color: scope === "unassigned" ? C.brand : C.muted, marginLeft: 6 }}>{loading || error ? "…" : unassigned.length}</span></button>
    </div>
    {loading ? <Notice>Loading co-workers…</Notice> : error ? <Notice>{`Could not load co-workers: ${error}`}</Notice> : <CoworkersTab team={team} scope={scope} unassigned={unassigned} agents={agents} onInspect={navigate} />}
  </>;
}

const COWORKER_SCOPE_BUTTON: CSSProperties = { border: 0, borderRadius: 6, padding: "9px 15px", fontSize: 12, cursor: "pointer" };

const COWORKER_CELL: CSSProperties = { padding: "11px 9px", borderBottom: "1px solid " + C.border, verticalAlign: "top", fontSize: 12, color: C.text2 };
type CoWorkerRowData = { id: string; name: string; agent: AgentOut | undefined };

function useCoworkerSummary(agentId: string, agent: AgentOut | undefined) {
  const { versions, deployments, activeVersionId, loading } = useAgentVersions(agentId);
  const bundle = useVersionFiles(agentId, activeVersionId);
  const version = versions.find((row) => row.id === activeVersionId);
  const deployed = deployments.some((row) => row.status === "active" && row.version_id === activeVersionId);
  const purpose = bundleManifest(bundle.files ?? [])?.description;
  const channels = Object.entries((agent?.channels ?? []).reduce<Record<string, number>>((counts, channel) => {
    const kind = channel.kind.toLowerCase();
    counts[kind] = (counts[kind] ?? 0) + 1;
    return counts;
  }, {})).map(([kind, count]) => `${count} ${kind === "github" ? "GitHub" : kind === "slack" ? "Slack" : kind}`);
  return { purpose: purpose ?? (bundle.loading ? "Loading purpose…" : "Purpose not declared in stored bundle"), versionLabel: loading ? "Loading…" : deployed ? version?.version_label ?? "Active version" : "No active deployment", channels: channels.length ? channels.join(" · ") : "No channels" };
}

function CoWorkerRow({ row, onInspect, testId }: { row: CoWorkerRowData; onInspect: () => void; testId: string }) {
  const summary = useCoworkerSummary(row.id, row.agent);
  return <tr data-testid={testId} tabIndex={0} role="button" aria-label={`Open ${row.name}`} onClick={onInspect} onKeyDown={(event) => { if (event.key === "Enter" || event.key === " ") { event.preventDefault(); onInspect(); } }} style={{ cursor: "pointer" }} onMouseEnter={(event) => { event.currentTarget.style.background = C.hover; }} onMouseLeave={(event) => { event.currentTarget.style.background = "transparent"; }}>
    <td style={COWORKER_CELL}><strong style={{ color: C.text, fontWeight: 600 }}>{row.name}</strong></td>
    <td style={COWORKER_CELL}><span title={summary.purpose} style={{ display: "-webkit-box", overflow: "hidden", WebkitLineClamp: 2, WebkitBoxOrient: "vertical" }}>{summary.purpose}</span></td>
    <td style={COWORKER_CELL}>{summary.versionLabel}</td>
    <td style={COWORKER_CELL}>{summary.channels}</td>
    <td style={{ ...COWORKER_CELL, whiteSpace: "nowrap" }}>Open details →</td>
  </tr>;
}

function CoWorkerMobileCard({ row, onInspect }: { row: CoWorkerRowData; onInspect: () => void }) {
  const summary = useCoworkerSummary(row.id, row.agent);
  return <button type="button" className="coworker-mobile-card" aria-label={`Inspect ${row.name}`} onClick={onInspect} style={{ display: "grid", gap: 8, textAlign: "left", width: "100%", background: C.darkest, color: C.text, border: `1px solid ${C.border}`, borderRadius: 8, padding: 12 }}>
    <strong>{row.name}</strong>
    <span style={{ color: C.text2, fontSize: 12 }}>{summary.purpose}</span>
    <span style={{ fontSize: 12 }}><span style={{ color: C.muted }}>Deployed version · </span>{summary.versionLabel}</span>
    <span style={{ fontSize: 12 }}><span style={{ color: C.muted }}>Channels · </span>{summary.channels}</span>
    <span style={{ color: C.link, fontSize: 12 }}>Open details →</span>
  </button>;
}

function CoWorkerRows({ rows, onInspect, testId }: { rows: CoWorkerRowData[]; onInspect: (agentId: string) => void; testId: string }) {
  return <>
    <div className="coworker-desktop-table" style={{ overflowX: "auto" }}><table style={{ width: "100%", minWidth: 760, tableLayout: "fixed", borderCollapse: "collapse", fontSize: 12 }}><colgroup><col style={{ width: "17%" }} /><col style={{ width: "35%" }} /><col style={{ width: "16%" }} /><col style={{ width: "16%" }} /><col style={{ width: "16%" }} /></colgroup><thead><tr>{["Co-worker", "Purpose", "Deployed version", "Channels", "Details"].map((heading) => <th key={heading} scope="col" style={{ textAlign: "left", color: C.muted, fontWeight: 500, padding: 9, borderBottom: "1px solid " + C.border }}>{heading}</th>)}</tr></thead><tbody>{rows.map((row) => <CoWorkerRow key={row.id} row={row} testId={testId} onInspect={() => onInspect(row.id)} />)}</tbody></table></div>
    <div className="coworker-mobile-cards">{rows.map((row) => <CoWorkerMobileCard key={row.id} row={row} onInspect={() => onInspect(row.id)} />)}</div>
  </>;
}

function CoworkersTab({ team, scope, unassigned, agents, onInspect }: { team: CoworkerTeam | null; scope: CoWorkerScope; unassigned: AgentOut[]; agents: AgentOut[]; onInspect: (agentId: string) => void }) {
  const rows: CoWorkerRowData[] = scope === "team" && team
    ? team.members.map((member) => ({ id: member.agent_id, name: member.agent_name, agent: agents.find((agent) => agent.id === member.agent_id) }))
    : unassigned.map((agent) => ({ id: agent.id, name: agent.name, agent }));
  const isTeam = scope === "team";
  return <div id={isTeam ? "team-coworkers" : "unassigned-coworkers"} role="tabpanel" aria-labelledby={isTeam ? "team-coworkers-tab" : "unassigned-coworkers-tab"} data-testid={isTeam ? "team-coworkers" : "unassigned-coworkers"}>
    <div style={{ marginBottom: 10 }}><Chip color={C.brand}>{isTeam ? `${rows.length} assigned to this team` : `${rows.length} without a team`}</Chip></div>
    <Card>
      <h2 style={{ margin: "0 0 6px", fontSize: 15, fontWeight: 550 }}>{isTeam ? "Active co-workers" : "Unassigned co-workers"}</h2>
      {!isTeam ? <p style={{ color: C.muted, fontSize: 12, margin: "0 0 14px" }}>These co-workers do not belong to the selected team or any other team.</p> : null}
      {rows.length ? <CoWorkerRows rows={rows} onInspect={onInspect} testId={isTeam ? "team-member" : "unassigned-coworker"} /> : <Notice>{isTeam ? "No co-worker is assigned to this team." : "No unassigned co-workers."}</Notice>}
    </Card>
    {!isTeam ? <p style={{ color: C.muted, fontSize: 12, marginTop: 12 }}>Assign a co-worker to a team in Team setup. Co-workers assigned to another team appear with that team, not here.</p> : null}
  </div>;
}
