import { lazy } from "react";
import { C } from "../../tokens";
import { Button, Card, Chip, Notice, SectionTitle } from "../../primitives";
import { useStore } from "../../state/store";
import { useOptionalTeam } from "../../state/team";
import { trackerNames } from "./teamTrackers";
import { WiredOverview } from "./WiredOverview";

const WiredConnections = lazy(() => import("./WiredStubs").then((m) => ({ default: m.WiredConnections })));

export function TeamOverview() {
  const selection = useOptionalTeam();
  const { dispatch } = useStore();
  const team = selection?.team;
  const triggerCount = team?.work_types.reduce((total, workType) => total + workType.triggers.length, 0) ?? 0;
  const scopes = (kind: "repository") => team?.scopes.filter((scope) => scope.resource_kind === kind) ?? [];
  const ownerNames = team?.owners.map((owner) => owner.display_name || owner.email || owner.principal_id).join(", ");
  const go = (nav: "team" | "work" | "autonomy" | "co-workers") => dispatch({ type: "go", nav });
  if (!team) {
    if (selection?.error) return <div><SectionTitle title="Overview" /><Notice>Could not load co-worker teams: {selection.error}</Notice></div>;
    // Not the no-team page yet: it would show another page's numbers, and its
    // run history error, until the teams answer.
    if (selection?.loading) return <div><SectionTitle title="Overview" /><Notice>Loading your team…</Notice></div>;
    return <>
      <Notice>No co-worker team yet. Create one in Team setup.</Notice>
      <WiredOverview />
    </>;
  }
  return <div>
    <SectionTitle title={team ? team.name : "Overview"} sub="A team of AI co-workers that finds, performs, and delivers work." />
    {selection?.loading ? <Notice>Loading team…</Notice> : null}
    {selection?.error ? <Notice>{`Could not load teams: ${selection.error}`}</Notice> : null}
    {team ? <>
      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(180px, 1fr))", gap: 12, marginBottom: 16 }}>
        {[
          { label: "Active co-workers", count: team.members.length, detail: team.members.map((member) => member.agent_name).join(", ") || "None assigned" },
          { label: "Work types", count: team.work_types.length, detail: "Shared four-status lifecycle" },
          { label: "Triggers", count: triggerCount, detail: "Configured intake signals" },
        ].map((metric) => <Card key={metric.label}>
          <div style={{ color: C.muted, fontSize: 12 }}>{metric.label}</div>
          <div style={{ color: C.text, fontSize: 26, margin: "6px 0" }}>{metric.count}</div>
          <div style={{ color: C.muted, fontSize: 12 }}>{metric.detail}</div>
        </Card>)}
      </div>
      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(300px, 1fr))", gap: 14 }}>
        <Card>
          <h2 style={{ color: C.text, fontSize: 15, margin: "0 0 12px" }}>What this team owns</h2>
          <div style={{ display: "grid", gap: 10 }}>
            <TeamFact label="Trackers" value={trackerNames(team.scopes).join(", ") || "None configured"} />
            <TeamFact label="Repositories" value={scopes("repository").map((scope) => scope.display_name || scope.external_id).join(", ") || "None configured"} />
            <TeamFact label="Memory" value="Shared team memory is not available yet" />
            <TeamFact label="Human owners" value={ownerNames || "None assigned"} />
          </div>
          <div style={{ marginTop: 14 }}><Button label="Inspect scopes and triggers →" size="sm" variant="ghost" onClick={() => go("team")} /></div>
        </Card>
        <Card>
          <h2 style={{ color: C.text, fontSize: 15, margin: "0 0 12px" }}>How work moves</h2>
          <p style={{ color: C.text2, fontSize: 13, lineHeight: 1.5, margin: "0 0 14px" }}>Triggers admit work into a type. Every item moves through the same four statuses; its activities and outcome are recorded on the item.</p>
          <div style={{ display: "flex", alignItems: "center", gap: 7, flexWrap: "wrap" }}>
            {["Queued", "Working", "Needs human input", "Completed"].map((status, index) => <span key={status} style={{ display: "inline-flex", alignItems: "center", gap: 7 }}><Chip color={index === 2 ? C.warn : index === 3 ? C.brand : C.text2}>{status}</Chip>{index < 3 ? <span style={{ color: C.muted }}>→</span> : null}</span>)}
          </div>
          <div style={{ display: "flex", gap: 8, flexWrap: "wrap", marginTop: 18 }}>
            <Button label="Open work board →" size="sm" variant="ghost" onClick={() => go("work")} />
            <Button label="Set autonomy →" size="sm" variant="ghost" onClick={() => go("autonomy")} />
          </div>
        </Card>
      </div>
    </> : null}
  </div>;
}
function TeamFact({ label, value }: { label: string; value: string }) {
  return <div style={{ display: "grid", gridTemplateColumns: "100px minmax(0, 1fr)", gap: 12, fontSize: 12.5, lineHeight: 1.4, borderBottom: "1px solid " + C.border, paddingBottom: 8 }}><span style={{ color: C.muted }}>{label}</span><span style={{ color: C.text2, overflowWrap: "anywhere" }}>{value}</span></div>;
}

export function TeamConnections() {
  return <div>
    <SectionTitle title="Connections" sub="External app setup for this Curie installation." />
    <p style={{ fontSize: 12, color: C.muted, lineHeight: 1.5, margin: "0 0 14px" }}>Slack and GitHub app setup lives outside the console. Curie does not currently return their installation status or external app identities here.</p>
    <WiredConnections showTitle={false} />
  </div>;
}

export function TeamMemory() {
  const selection = useOptionalTeam();
  const team = selection?.team;
  return <div data-testid="team-memory">
    <SectionTitle title="Team memory" sub="Shared memory for a co-worker team is planned." />
    {selection?.loading ? <Notice>Loading team…</Notice> : null}
    {selection?.error ? <Notice>Could not load team: {selection.error}</Notice> : null}
    {team ? <Card><h2 style={{ color: C.text, fontSize: 15, margin: "0 0 10px" }}>Shared team memory is not available yet</h2>
      <p style={{ color: C.muted, fontSize: 12.5, lineHeight: 1.5, marginBottom: 0 }}>Curie reserves a memory key for {team.name}, but does not yet read or write memory shared by the team. Open a co-worker’s Memory tab to inspect that agent’s learned rules, facts, and durable state.</p>
    </Card> : !selection?.loading ? <Notice>Select or create a co-worker team to inspect its memory status.</Notice> : null}
  </div>;
}
