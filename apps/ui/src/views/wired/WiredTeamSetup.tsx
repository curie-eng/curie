import { useEffect, useState, type CSSProperties, type ReactNode } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { C } from "../../tokens";
import { Button, Card, Chip, Notice, SectionTitle, Tabs } from "../../primitives";
import { useWired } from "../../state/wired";
import {
  CoworkerTeamConflictError,
  createCoworkerTeam,
  getConsoleSession,
  listCoworkerTeams,
  patchCoworkerTeam,
  type CoworkerTeam,
  type CoworkerTeamPatchIn,
} from "../../api/client";
import { WiredFactoryAgent } from "./WiredFactoryAgent";
import { WiredTeamWorkSetup } from "./WiredTeamWorkSetup";

// Team setup (ADR 0307, section 6): the real co-worker team entity across three
// tabs. Scope edits the human owners and the repositories, trackers and
// connections the team works in; Work setup is WiredTeamWorkSetup; Co-workers
// assigns agents. Every write sends the team version it was read at. A stale
// write is refused with 409 and the current team, which replaces the form with a
// banner, never overwriting silently.

type Tab = "scope" | "work" | "coworkers";
const TABS = [
  ["scope", "Scope"],
  ["work", "Work setup"],
  ["coworkers", "Co-workers"],
] as const;

type ScopeRow = NonNullable<CoworkerTeamPatchIn["scopes"]>[number];
type ScopeKind = ScopeRow["resource_kind"];
const SCOPE_KINDS: readonly ScopeKind[] = ["repository", "tracker", "connection"];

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

export function WiredTeamSetup() {
  const queryClient = useQueryClient();
  const teams = useQuery({ queryKey: TEAMS_KEY, queryFn: () => listCoworkerTeams() });
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [tab, setTab] = useState<Tab>("scope");
  const [banner, setBanner] = useState<string | null>(null);

  const list = teams.data ?? [];
  const team = list.find((t) => t.id === selectedId) ?? list[0] ?? null;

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
      <SectionTitle
        title="Team setup"
        sub="Who the team is, what it works in, and which co-workers belong to it."
      />
      {teams.isLoading ? <Notice>Loading teams…</Notice> : null}
      {teams.error ? <Notice>{`Could not load teams: ${failure(teams.error)}`}</Notice> : null}
      {!teams.isLoading && !teams.error ? (
        <>
          <TeamPicker
            teams={list}
            selectedId={team?.id ?? null}
            onSelect={(id) => {
              setSelectedId(id);
              setBanner(null);
            }}
            onCreated={(created) => {
              replace(created);
              setSelectedId(created.id);
              setBanner(null);
            }}
          />
          {banner ? (
            <div role="alert" data-testid="team-conflict-banner" style={{ ...ROW, borderColor: C.warn, marginBottom: 16 }}>
              {banner}
            </div>
          ) : null}
          {team ? (
            <>
              <Tabs tabs={TABS} active={tab} onSelect={setTab} />
              {tab === "scope" ? (
                <ScopeTab key={`${team.id}:${team.version}`} team={team} onSaved={onSaved} onConflict={onConflict} />
              ) : null}
              {tab === "work" ? <WiredTeamWorkSetup team={team} onSaved={onSaved} onConflict={onConflict} /> : null}
              {tab === "coworkers" ? <CoworkersTab team={team} teams={list} onSaved={onSaved} onConflict={onConflict} /> : null}
            </>
          ) : (
            <Notice>No team exists yet. Create one above.</Notice>
          )}
        </>
      ) : null}
    </div>
  );
}

function TeamPicker({
  teams,
  selectedId,
  onSelect,
  onCreated,
}: {
  teams: CoworkerTeam[];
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
      {teams.length > 0 ? (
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

function ScopeTab(props: TabProps) {
  const { team } = props;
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
          <Field label="Memory scope (read-only)">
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
        <div style={{ fontSize: 14, marginBottom: 10 }}>Repositories, trackers and connections</div>
        <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          {scopes.length === 0 ? <span style={{ color: C.muted, fontSize: 13 }}>Nothing is in scope yet.</span> : null}
          {scopes.map((s) => (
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
    </div>
  );
}

function CoworkersTab(props: TabProps & { teams: CoworkerTeam[] }) {
  const { team, teams } = props;
  const { agents } = useWired();
  const [inspecting, setInspecting] = useState<string | null>(null);
  const [choice, setChoice] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const taken = new Set(teams.flatMap((t) => t.members.map((m) => m.agent_id)));
  const available = agents.filter((a) => !taken.has(a.id));
  const ids = team.members.map((m) => m.agent_id);

  const write = async (memberIds: string[]) => {
    setBusy(true);
    setError(await save(team, { member_agent_ids: memberIds }, props));
    setBusy(false);
    setChoice("");
  };

  return (
    <div data-testid="team-coworkers" style={{ display: "flex", flexDirection: "column", gap: 12 }}>
      {team.members.length === 0 ? <Notice>No co-worker is assigned to this team.</Notice> : null}
      {team.members.map((m) => {
        const agent = agents.find((a) => a.id === m.agent_id);
        return (
          <Card key={m.agent_id}>
            <div data-testid="team-member" style={{ display: "flex", gap: 12, alignItems: "center", flexWrap: "wrap" }}>
              <span style={{ fontFamily: C.mono }}>{m.agent_name}</span>
              <span style={{ color: C.muted, fontSize: 12 }}>{agent?.model ?? "platform default"}</span>
              <span style={{ marginLeft: "auto", display: "flex", gap: 8 }}>
                <Button
                  label={inspecting === m.agent_id ? "Hide" : "Inspect"}
                  size="sm"
                  onClick={() => setInspecting(inspecting === m.agent_id ? null : m.agent_id)}
                />
                <Button label="Unassign" variant="danger" size="sm" disabled={busy} onClick={() => void write(ids.filter((id) => id !== m.agent_id))} />
              </span>
            </div>
            {inspecting === m.agent_id ? (
              <div style={{ marginTop: 14 }}>
                <WiredFactoryAgent agentId={m.agent_id} />
                <div data-testid="team-member-sandbox" style={{ color: C.muted, fontSize: 12.5, marginTop: 12 }}>
                  Sandbox and network access: managed by deployment.
                </div>
              </div>
            ) : null}
          </Card>
        );
      })}
      <div style={{ display: "flex", gap: 10, alignItems: "flex-end", flexWrap: "wrap" }}>
        <Field label="Assign a co-worker">
          <select data-testid="team-member-select" style={FIELD} value={choice} onChange={(e) => setChoice(e.target.value)}>
            <option value="">Choose a co-worker</option>
            {available.map((a) => (
              <option key={a.id} value={a.id}>
                {a.name}
              </option>
            ))}
          </select>
        </Field>
        <Button label="Assign" size="sm" testId="team-member-assign" disabled={busy || choice === ""} onClick={() => void write([...ids, choice])} />
        {error ? (
          <span role="alert" data-testid="team-coworkers-error" style={{ color: C.destructive, fontSize: 12.5 }}>
            {error}
          </span>
        ) : null}
      </div>
    </div>
  );
}
