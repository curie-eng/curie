import { useMemo, useState, type ReactNode } from "react";
import { useQuery } from "@tanstack/react-query";
import { C, R } from "../../tokens";
import { errorText } from "../../lib/errors";
import { instantMs } from "../../lib/time";
import { Card, Dot, EmptyState, Notice, Tabs, CliHint, cliCommand } from "../../primitives";
import { useStore } from "../../state/store";
import { useWired } from "../../state/wired";
import { listWorkItems, type WorkItemOutcome } from "../../api/client";
import type { FactoryTab } from "../../state/types";
import { FactoryDetail } from "./FactoryDetail";
import { WiredFactoryAutonomy } from "./WiredFactoryAutonomy";
import { WiredFactoryAgent } from "./WiredFactoryAgent";
import { WiredFactoryOnItsOwn, WaitingLink } from "./WiredFactoryOnItsOwn";
import { WiredWorkItems } from "./WiredWorkItems";
import {
  ExtLink,
  LANES,
  OriginChip,
  REFETCH_MS,
  STAGE_COLOR,
  STATE_LANE,
  ApprovalsLink,
  StatePill,
  causeText,
  isSettledNoChange,
  issueRef,
  type LaneId,
  type State,
} from "./factoryParts";

// Factory: the one console page for factory work (#6201). A tab row over one
// agent selector. State and cause strings come straight from the API and are
// rendered verbatim; the console only groups them.

// Adding a tab is one line here, plus its case in `FactoryTabs`.
const TABS: [FactoryTab, string][] = [
  ["overview", "Overview"],
  ["on-its-own", "On its own"],
  ["autonomy", "Autonomy"],
  ["work-items", "Work items"],
  ["agent", "Agent"],
];

const SHIPPED_CAP = 10;
const WEEK_MS = 7 * 24 * 3_600_000;

const byNewest = (a: WorkItemOutcome, b: WorkItemOutcome) => instantMs(b.updated_at) - instantMs(a.updated_at);

// Needs-you states in the order the KPI breakdown lists them.
const NEEDS_YOU_STATES: State[] = ["failed", "expired", "awaiting_approval", "completed_unpublished"];

function byLane(items: WorkItemOutcome[]) {
  const lanes: Record<LaneId, WorkItemOutcome[]> = { queued: [], running: [], "needs-you": [], shipped: [] };
  let cancelled = 0;
  for (const item of items) {
    if (isSettledNoChange(item)) {
      lanes.shipped.push(item);
      continue;
    }
    const lane = STATE_LANE[item.state];
    if (lane) lanes[lane].push(item);
    else cancelled += 1;
  }
  lanes.shipped.sort(byNewest);
  return { lanes, cancelled };
}

export function WiredFactory() {
  const { state, dispatch } = useStore();
  const { agents } = useWired();
  const [picked, setPicked] = useState<string | null>(null);

  // The unfiltered list only picks the default agent; the page itself reads its
  // agent's items, so another agent's newer items never crowd them out.
  const defaultQuery = useQuery({
    queryKey: ["factory", "workItems"],
    queryFn: () => listWorkItems(),
    refetchInterval: REFETCH_MS,
  });

  const sorted = useMemo(() => [...agents].sort((a, b) => a.name.localeCompare(b.name)), [agents]);
  // The agent of the newest work item, else the first by name. Fixed once the
  // list first settles, so a later refresh never moves the page under an open editor.
  const [defaulted, setDefaulted] = useState<string | null>(null);
  const settled = defaultQuery.isSuccess && sorted.length > 0;
  if (defaulted === null && settled) {
    const newest = [...(defaultQuery.data?.items ?? [])]
      .sort(byNewest)
      .find((i) => sorted.some((a) => a.id === i.agent_id));
    setDefaulted(newest?.agent_id ?? sorted[0].id);
  }
  const known = (id: string | null) => (id && sorted.some((a) => a.id === id) ? id : null);
  // While the list is unavailable (failed) or the fixed default was removed, the
  // first agent by name keeps the page usable; a later successful list still locks.
  const agentId = known(picked) ?? known(defaulted) ?? (defaultQuery.isPending ? null : (sorted[0]?.id ?? null));

  const listQuery = useQuery({
    queryKey: ["factory", "workItems", agentId],
    enabled: agentId !== null,
    queryFn: () => listWorkItems({ agentId: agentId ?? undefined }),
    refetchInterval: REFETCH_MS,
  });
  const items = useMemo(() => listQuery.data?.items ?? [], [listQuery.data]);

  return (
    <div>
      <div style={{ display: "flex", alignItems: "flex-start", gap: 16, flexWrap: "wrap", marginBottom: 18 }}>
        <div style={{ minWidth: 0 }}>
          <h1 style={{ fontSize: 20, fontWeight: 600, color: C.text, margin: "0 0 4px" }}>Coworker</h1>
          <div style={{ fontSize: 13, color: C.muted }}>
            Admin view. Engineers work with the coworker in GitHub and Slack and never need this page.
          </div>
        </div>
        <div style={{ marginLeft: "auto", display: "flex", alignItems: "center", gap: 10 }}>
          {sorted.length > 1 ? (
            <select
              aria-label="Agent"
              value={agentId ?? ""}
              onChange={(e) => setPicked(e.target.value)}
              style={{
                background: C.input,
                border: "1px solid " + C.border,
                borderRadius: 7,
                color: C.text,
                fontSize: 13,
                padding: "6px 8px",
              }}
            >
              {sorted.map((a) => (
                <option key={a.id} value={a.id}>
                  {a.name}
                </option>
              ))}
            </select>
          ) : null}
          <CliHint
            command={cliCommand(state.env === "prod" ? "cluster.work-items" : "local.work-items")}
            label={cliCommand(state.env === "prod" ? "cluster.work-items" : "local.work-items")}
          />
        </div>
      </div>

      {sorted.length === 0 ? (
        <Notice>No agents yet.</Notice>
      ) : agentId === null ? (
        <Notice>Loading work items…</Notice>
      ) : (
        <>
          <Tabs tabs={TABS} active={state.factoryTab} onSelect={(tab) => dispatch({ type: "setFactoryTab", tab })} />
          <FactoryTabs
            tab={state.factoryTab}
            agentId={agentId}
            items={items}
            query={listQuery}
            onMemory={() => dispatch({ type: "go", nav: "memory" })}
          />
        </>
      )}
    </div>
  );
}

function FactoryTabs({
  tab,
  agentId,
  items,
  query,
  onMemory,
}: {
  tab: FactoryTab;
  agentId: string;
  items: WorkItemOutcome[];
  query: { isPending: boolean; error: unknown; dataUpdatedAt: number; data?: { truncated?: boolean; limit?: number } };
  onMemory: () => void;
}) {
  switch (tab) {
    case "autonomy":
      return (
        <div>
          <WiredFactoryAutonomy key={agentId} agentId={agentId} />
          <div style={{ marginTop: 16 }}>
            <button
              type="button"
              onClick={onMemory}
              style={{ background: "none", border: "none", padding: 0, color: C.link, fontSize: 13, cursor: "pointer" }}
            >
              Learned rules
            </button>
          </div>
        </div>
      );
    case "on-its-own":
      return <WiredFactoryOnItsOwn key={agentId} agentId={agentId} />;
    case "work-items":
      return <WiredWorkItems key={agentId} agentId={agentId} />;
    case "agent":
      return <WiredFactoryAgent key={agentId} agentId={agentId} />;
    default:
      return <Overview key={agentId} items={items} query={query} />;
  }
}

function Overview({ items, query }: { items: WorkItemOutcome[]; query: Parameters<typeof FactoryTabs>[0]["query"] }) {
  const [selectedId, setSelectedId] = useState<string | null>(null);

  return (
    <>
      {query.data?.truncated ? (
        <div
          data-testid="factory-truncated"
          style={{ marginBottom: 12, padding: "8px 12px", textAlign: "center", color: C.muted, fontSize: 13 }}
        >
          {`Showing the first ${query.data.limit} work items; more exist than fit this view.`}
        </div>
      ) : null}
      {query.isPending ? <Notice>Loading work items…</Notice> : null}
      {query.error ? <Notice>{`Could not load work items: ${errorText(query.error)}`}</Notice> : null}
      {!query.isPending && !query.error && items.length === 0 ? (
        <EmptyState title="No coworker work items yet" sub="Once the coworker picks up a GitHub issue, it shows up here." />
      ) : null}
      {items.length > 0 ? (
        <Board items={items} fetchedAt={query.dataUpdatedAt} selectedId={selectedId} onSelect={setSelectedId} />
      ) : null}
    </>
  );
}

function Board({
  items,
  fetchedAt,
  selectedId,
  onSelect,
}: {
  items: WorkItemOutcome[];
  fetchedAt: number;
  selectedId: string | null;
  onSelect: (id: string) => void;
}) {
  const { lanes, cancelled } = useMemo(() => byLane(items), [items]);
  // "Shipped, 7d" is measured from when this list was fetched, so the render stays pure.
  const shipped7d = lanes.shipped.filter((i) => fetchedAt - instantMs(i.updated_at) <= WEEK_MS).length;
  const running = lanes.running.length;
  const queued = lanes.queued.length;
  const needsYou = lanes["needs-you"];
  const breakdown = NEEDS_YOU_STATES.map((s) => [s, needsYou.filter((i) => i.state === s).length] as const)
    .filter(([, n]) => n > 0)
    .map(([s, n]) => `${n} ${s.replace(/_/g, " ")}`)
    .join(", ");

  return (
    <>
      <div
        style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 130px), 1fr))", gap: 12, marginBottom: 16 }}
      >
        <Kpi testId="factory-kpi-in-flight" label="In flight" value={running + queued} detail={`${running} running, ${queued} queued`} />
        <Kpi testId="factory-kpi-needs-you" label="Needs you" value={needsYou.length} detail={breakdown || "nothing waiting on you"} alert />
        <Kpi testId="factory-kpi-shipped" label="Shipped, 7d" value={shipped7d} detail="PRs published" />
      </div>

      <div style={{ display: "flex", flexWrap: "wrap", gap: 16, alignItems: "flex-start" }}>
        <div style={{ flex: "1 1 520px", minWidth: 0 }}>
          <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 120px), 1fr))", gap: 10 }}>
            {LANES.map((lane) => {
              const all = lanes[lane.id];
              const shown = lane.id === "shipped" ? all.slice(0, SHIPPED_CAP) : all;
              const more = all.length - shown.length;
              return (
                <section
                  key={lane.id}
                  data-testid={`factory-lane-${lane.id}`}
                  style={{
                    background: C.darkest,
                    border: "1px solid " + (lane.id === "needs-you" ? C.warn : C.border),
                    borderRadius: R.card,
                    padding: 10,
                    minHeight: 420,
                  }}
                >
                  <h3
                    style={{
                      fontSize: 12,
                      margin: "2px 4px 10px",
                      display: "flex",
                      alignItems: "center",
                      gap: 6,
                      fontWeight: 600,
                      color: C.text2,
                    }}
                  >
                    <Dot color={lane.color} size={7} />
                    {lane.label}
                    <span style={{ marginLeft: "auto", fontFamily: C.mono, color: C.muted, fontWeight: 400 }}>
                      {all.length}
                    </span>
                  </h3>
                  {shown.map((item) => (
                    <LaneCard
                      key={item.id}
                      item={item}
                      lane={lane.id}
                      selected={item.id === selectedId}
                      onSelect={() => onSelect(item.id)}
                    />
                  ))}
                  {more > 0 ? (
                    <div
                      data-testid="factory-shipped-more"
                      style={{ textAlign: "center", color: C.muted, fontSize: 11, padding: 6 }}
                    >
                      {`${more} more`}
                    </div>
                  ) : null}
                </section>
              );
            })}
          </div>
          {cancelled > 0 ? (
            <div data-testid="factory-cancelled" style={{ marginTop: 10, fontSize: 12, color: C.muted }}>
              {`${cancelled} canceled`}
            </div>
          ) : null}
        </div>

        <div style={{ flex: "0 1 420px", minWidth: 0, maxWidth: "100%" }}>
          {selectedId ? (
            <FactoryDetail id={selectedId} />
          ) : (
            <Card style={{ padding: 18 }}>
              <Notice>Select a card to see its stages, outcome, and cost.</Notice>
            </Card>
          )}
        </div>
      </div>
    </>
  );
}

function Kpi({
  testId,
  label,
  value,
  detail,
  alert,
}: {
  testId: string;
  label: string;
  value: number;
  detail: string;
  alert?: boolean;
}) {
  return (
    <Card style={{ padding: "14px 16px", border: "1px solid " + (alert ? C.warn : C.border) }}>
      <div data-testid={testId}>
        <div style={{ color: C.muted, fontSize: 11, textTransform: "uppercase", letterSpacing: ".04em" }}>{label}</div>{" "}
        <div
          style={{
            fontSize: 24,
            fontWeight: 600,
            marginTop: 6,
            fontVariantNumeric: "tabular-nums",
            color: alert && value > 0 ? C.warn : C.text,
          }}
        >
          {value}
        </div>{" "}
        <div style={{ fontSize: 11, color: C.muted, marginTop: 2 }}>{detail}</div>
      </div>
    </Card>
  );
}

function LaneCard({
  item,
  lane,
  selected,
  onSelect,
}: {
  item: WorkItemOutcome;
  lane: LaneId;
  selected: boolean;
  onSelect: () => void;
}) {
  const ref = issueRef(item);
  const stages = item.progress?.stages ?? [];
  return (
    <div
      role="button"
      tabIndex={0}
      aria-label={`Open ${ref}`}
      aria-pressed={selected}
      data-testid="factory-card"
      onClick={onSelect}
      onKeyDown={(e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          onSelect();
        }
      }}
      style={{
        background: C.card,
        border: "1px solid " + (selected ? C.brand : C.border),
        boxShadow: selected ? `inset 0 0 0 1px ${C.brand}` : undefined,
        borderRadius: 10,
        padding: 10,
        marginBottom: 8,
        cursor: "pointer",
        color: C.text,
        fontSize: 13,
        overflowWrap: "anywhere",
      }}
    >
      <ExtLink href={item.tracker.url} style={{ fontFamily: C.mono, fontSize: 11 }}>
        {ref}
      </ExtLink>
      <div style={{ margin: "4px 0 8px", lineHeight: 1.35 }}>{item.title ?? ref}</div>
      {lane === "needs-you" ? (
        <div style={{ fontSize: 11, color: C.warn, margin: "-2px 0 8px", lineHeight: 1.35 }}>{causeText(item)}</div>
      ) : isSettledNoChange(item) ? (
        <div style={{ fontSize: 11, color: C.text2, margin: "-2px 0 8px", lineHeight: 1.35 }}>{causeText(item)}</div>
      ) : null}
      {stages.length > 0 ? (
        <div data-testid="factory-card-track" style={{ display: "flex", gap: 3, marginBottom: 8 }}>
          {stages.map((s) => (
            <b
              key={s.id}
              data-state={s.state}
              title={`${s.label}: ${s.state}`}
              style={{ flex: 1, height: 4, borderRadius: 2, background: STAGE_COLOR[s.state] }}
            />
          ))}
        </div>
      ) : null}
      <Meta>
        <StatePill state={item.state} settled={isSettledNoChange(item)} />
        <OriginChip item={item} />
        {lane === "needs-you" && item.state === "awaiting_approval" ? <><ApprovalsLink /><WaitingLink item={item} /></> : null}
        {lane === "shipped" && item.pr ? (
          <ExtLink href={item.pr.url} style={{ fontSize: 11 }}>{`PR #${item.pr.number}`}</ExtLink>
        ) : null}
      </Meta>
    </div>
  );
}

function Meta({ children }: { children: ReactNode }) {
  return (
    <div style={{ display: "flex", gap: 8, alignItems: "center", fontSize: 11, color: C.muted, flexWrap: "wrap" }}>
      {children}
    </div>
  );
}
