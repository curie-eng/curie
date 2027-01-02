import { C } from "../../tokens";
import { Card, SectionTitle, Button, CliHint, Dot, Notice, cliCommand } from "../../primitives";
import { hoverBg } from "../../lib/style";
import { channelIdentityLabel, formatLatency } from "../../lib/format";
import { useStore } from "../../state/store";
import { useOptionalConsoleSession } from "../../state/session";
import { useWired } from "../../state/wired";
import { useMetricsSummary, useTraces, useAllDeployments } from "../../api/hooks";
import { hiddenAgentIdsForEnv } from "../../state/env";
import { ConnectSlackPanel } from "../../components/ConnectSlackPanel";
import { AgentMetricsLine } from "./AgentMetricsLine";
import type { AgentOut, RawTrace } from "../../api/client";

// Honest post-deploy panel: the real next step, not a fictional "replied in 42ms".
function DeployedPanel({ name, channel }: { name: string; channel: string }) {
  return (
    <div
      data-testid="deployed-panel"
      style={{
        background: "rgba(62,207,142,.07)",
        border: "1px solid rgba(62,207,142,.3)",
        borderRadius: 14,
        padding: "18px 20px",
        marginBottom: 20,
        display: "flex",
        alignItems: "flex-start",
        gap: 14,
      }}
    >
      <div
        style={{
          width: 34,
          height: 34,
          borderRadius: 9,
          background: "rgba(62,207,142,.15)",
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          color: C.brand,
          fontSize: 16,
          flexShrink: 0,
        }}
      >
        ✓
      </div>
      <div>
        <div style={{ fontSize: 15, fontWeight: 500, marginBottom: 3 }}>
          <span style={{ fontFamily: C.mono, color: C.brand }}>{name}</span> is deployed
        </div>
        <div style={{ fontSize: 13.5, color: C.text2, lineHeight: 1.5 }}>
          Next: invite your Slack bot to <span style={{ fontFamily: C.mono, color: C.text }}>{channel}</span> and mention
          it there. Its runs show up under Recent activity as soon as it handles a message.
        </div>
      </div>
    </div>
  );
}

function Onboarding() {
  const { dispatch } = useStore();
  return (
    <div>
      <SectionTitle title="Welcome to Curie" sub="Get your first co-worker live in Slack." />
      <div style={{ display: "flex", flexDirection: "column", gap: 16, maxWidth: 720 }}>
        <ConnectSlackPanel />
        <Card>
          <div style={{ display: "flex", alignItems: "center", gap: 16 }}>
            <div style={{ flex: 1 }}>
              <div style={{ fontSize: 15, fontWeight: 500, marginBottom: 3 }}>Create your first co-worker</div>
              <div style={{ fontSize: 13, color: C.muted }}>
                Write a skill.md, pick a channel, and deploy. You will see it here the moment it exists.
              </div>
            </div>
            <Button label="Create co-worker" variant="primary" icon="+" onClick={() => dispatch({ type: "openModal", modal: "new-agent" })} />
          </div>
        </Card>
      </div>
    </div>
  );
}

function traceMsg(t: RawTrace): string {
  const name = t["name"];
  const input = t["input"];
  if (typeof name === "string" && name) return name;
  if (typeof input === "string" && input) return input;
  return String(t["id"] ?? "trace");
}

function LiveOverview({
  agents,
  summary,
  traces,
  deps,
}: {
  agents: AgentOut[];
  summary: ReturnType<typeof useMetricsSummary>;
  traces: ReturnType<typeof useTraces>;
  deps: ReturnType<typeof useAllDeployments>;
}) {
  const { state, dispatch } = useStore();
  const { justDeployed } = useWired();
  // Agents visible in the selected environment: hide only those deployed
  // exclusively to the other env (undeployed agents stay visible). Fall back to
  // the full list until deployments load so the count does not flash to zero.
  const hiddenIds = deps.data ? hiddenAgentIdsForEnv(deps.data, state.env) : new Set<string>();
  const scoped = deps.data ? agents.filter((a) => !hiddenIds.has(a.id)) : agents;
  const elsewhere = agents.length - scoped.length;

  const stat = (label: string, value: string) => (
    <Card key={label} style={{ padding: "16px 18px" }}>
      <div style={{ fontSize: 12, color: C.muted, marginBottom: 6 }}>{label}</div>
      <div style={{ fontSize: 24, fontWeight: 400, fontFamily: C.mono }}>{value}</div>
    </Card>
  );
  const s = summary.data;
  // A telemetry fetch failure must not read as "0 runs" — show a neutral dash so
  // an observability outage is never reported as no traffic.
  const metric = (fmt: (d: NonNullable<typeof s>) => string): string =>
    s ? fmt(s) : summary.loading ? "…" : "—";
  const stats: [string, string][] = [
    ["Co-workers", String(scoped.length)],
    ["Runs (7d)", metric((d) => String(d.runs))],
    ["Latency p95", metric((d) => formatLatency(d.latency_p95_ms))],
    ["Cost (7d)", metric((d) => "$" + d.cost_usd.toFixed(2))],
  ];
  const recent = traces.data ?? [];

  return (
    <div>
      {justDeployed ? <DeployedPanel name={justDeployed.name} channel={justDeployed.channel} /> : null}
      <SectionTitle
        title="Overview"
        sub={`${scoped.length} ${scoped.length === 1 ? "co-worker" : "co-workers"} · ${state.env} · live data`}
        right={<CliHint command={cliCommand(state.env === "prod" ? "cluster.status" : "local.status")} />}
      />
      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 130px), 1fr))", gap: 14, marginBottom: 22 }}>
        {stats.map((x) => stat(x[0], x[1]))}
      </div>
      <div style={{ display: "flex", flexWrap: "wrap", gap: 16, alignItems: "stretch" }}>
        <Card style={{ flex: "1.5 1 320px", minWidth: 0 }}>
          <div style={{ display: "flex", alignItems: "center", marginBottom: 8 }}>
            <div style={{ fontSize: 14, fontWeight: 500 }}>Recent activity</div>
          </div>
          {traces.loading ? (
            <Notice>Loading…</Notice>
          ) : traces.error ? (
            <Notice>{traces.error}</Notice>
          ) : recent.length === 0 ? (
            <Notice>No runs in the last 7 days. Mention a co-worker in Slack to start one.</Notice>
          ) : (
            recent.slice(0, 5).map((t, i) => (
              <div
                key={String(t["id"] ?? i)}
                style={{
                  display: "flex",
                  alignItems: "center",
                  gap: 10,
                  padding: "11px 0",
                  borderTop: i ? "1px solid " + C.border : "none",
                }}
              >
                <Dot color={C.success} size={7} />
                <span style={{ flex: 1, fontSize: 13, color: C.text2, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>
                  {traceMsg(t)}
                </span>
              </div>
            ))
          )}
        </Card>
        <Card style={{ flex: "1 1 320px", minWidth: 0 }}>
          <div style={{ fontSize: 14, fontWeight: 500, marginBottom: 14 }}>Co-workers</div>
          {scoped.length === 0 ? (
            <Notice>
              {`No co-worker is active in ${state.env}. Switch to ${state.env === "prod" ? "DEV" : "PROD"} at the top of the page to see ${elsewhere} ${elsewhere === 1 ? "co-worker" : "co-workers"}.`}
            </Notice>
          ) : null}
          {scoped.map((a, i) => (
            <button
              key={a.id}
              type="button"
              onClick={() => dispatch({ type: "go", nav: "agents" })}
              style={{
                display: "flex",
                alignItems: "center",
                gap: 10,
                padding: "10px 0",
                width: "100%",
                textAlign: "left",
                background: "transparent",
                border: "none",
                borderTop: i ? "1px solid " + C.border : "none",
                cursor: "pointer",
                color: C.text,
              }}
              {...hoverBg("transparent", C.hover)}
            >
              <Dot color={C.success} size={8} />
              <span style={{ flex: 1, fontFamily: C.mono, fontSize: 13 }}>{a.name}</span>
              <AgentMetricsLine agent={a} />
              <span style={{ fontSize: 12, color: C.muted, fontFamily: C.mono }}>
                {a.channels.map((c) => channelIdentityLabel(c)).join(", ")}
              </span>
            </button>
          ))}
        </Card>
      </div>
    </div>
  );
}

function PrincipalSessionNotice() {
  const session = useOptionalConsoleSession();
  if (session?.kind !== "principal") return null;
  const name = session.principal?.display_name?.trim() || session.principal?.email?.trim() || "your account";
  return (
    <div
      data-testid="console-principal-notice"
      style={{
        border: "1px solid " + C.border,
        borderLeft: "3px solid " + C.brand,
        borderRadius: 6,
        padding: "8px 10px",
        color: C.text2,
        fontSize: 13,
        marginBottom: 16,
      }}
    >
      Signed in as {name}. This session also works with `curie cluster subscription`.
    </div>
  );
}

export function WiredOverview() {
  const { state } = useStore();
  const { agents, loading, error, wired } = useWired();
  // Start Overview telemetry and deployment queries in parallel with GET /agents
  // once session auth has mounted the wired shell. None of these three requests
  // depend on the /agents payload; once /agents settles to an empty workspace or
  // error, keep them disabled during Onboarding.
  const overviewDataEnabled = wired && (loading || agents.length > 0);
  const summary = useMetricsSummary(overviewDataEnabled, { environment: state.env });
  const traces = useTraces(overviewDataEnabled);
  const deps = useAllDeployments(overviewDataEnabled);

  const body = loading ? (
    <Notice>Loading your workspace…</Notice>
  ) : error ? (
    <Notice>Could not reach the backend: {error}</Notice>
  ) : agents.length === 0 ? (
    <Onboarding />
  ) : (
    <LiveOverview agents={agents} summary={summary} traces={traces} deps={deps} />
  );
  return (
    <div>
      <PrincipalSessionNotice />
      {body}
    </div>
  );
}
