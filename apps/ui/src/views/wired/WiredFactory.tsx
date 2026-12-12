import { useMemo, useState, type ReactNode } from "react";
import { useQuery } from "@tanstack/react-query";
import { C, R } from "../../tokens";
import { Card, EmptyState, Notice, Tabs, CliHint, cliCommand } from "../../primitives";
import { useStore } from "../../state/store";
import { useWired } from "../../state/wired";
import { listWorkItems, type WorkItemOutcome } from "../../api/client";
import type { FactoryTab } from "../../state/types";
import { FactoryDetail } from "./FactoryDetail";
import { WiredFactoryAutonomy } from "./WiredFactoryAutonomy";
import { WiredFactoryAgent } from "./WiredFactoryAgent";
import { WiredFactoryOnItsOwn, WaitingLink } from "./WiredFactoryOnItsOwn";
import { WiredWorkItems } from "./WiredWorkItems";
import { ExtLink, OriginChip, REFETCH_MS, StatePill, issueRef, type State } from "./factoryParts";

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

const RUNNING: State[] = ["running", "cancellation_requested", "publishing"];
const QUEUED: State[] = ["queued", "waiting"];
const ATTENTION: State[] = ["failed", "expired", "completed_unpublished"];

function ago(from: number, iso: string): string {
  const mins = Math.max(0, Math.floor((from - Date.parse(iso)) / 60_000));
  if (mins < 60) return `${mins}m`;
  if (mins < 48 * 60) return `${Math.floor(mins / 60)}h`;
  return `${Math.floor(mins / (24 * 60))}d`;
}

const byNewest = (a: WorkItemOutcome, b: WorkItemOutcome) => Date.parse(b.updated_at) - Date.parse(a.updated_at);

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
  const fetchedAt = query.dataUpdatedAt;
  const g = useMemo(() => {
    const is = (i: WorkItemOutcome, set: State[]) => set.includes(i.state);
    const published = items.filter((i) => i.state === "published").sort(byNewest);
    return {
      shipped7d: published.filter((i) => fetchedAt - Date.parse(i.updated_at) <= WEEK_MS).length,
      running: items.filter((i) => is(i, RUNNING)),
      queued: items.filter((i) => is(i, QUEUED)),
      openPrs: items.filter((i) => i.pr?.status === "open").length,
      waiting: items.filter((i) => i.state === "awaiting_approval").sort(byNewest),
      attention: items.filter((i) => is(i, ATTENTION)).sort(byNewest),
      shipped: published.slice(0, SHIPPED_CAP),
      cancelled: items.filter((i) => i.state === "cancelled").length,
    };
  }, [items, fetchedAt]);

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
      {query.error ? <Notice>{`Could not load work items: ${String(query.error)}`}</Notice> : null}
      {query.data !== undefined ? (
        <div
          style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(150px, 1fr))", gap: 12, marginBottom: 16 }}
        >
          <Kpi testId="factory-count-shipped" label="shipped · 7 days" value={g.shipped7d} />
          <Kpi testId="factory-count-running" label="running now" value={g.running.length} />
          <Kpi testId="factory-count-prs" label="published pull requests" value={g.openPrs} />
          <Kpi testId="factory-count-waiting" label="waiting on a person" value={g.waiting.length} alert />
        </div>
      ) : null}
      {!query.isPending && !query.error && items.length === 0 ? (
        <EmptyState title="No coworker work items yet" sub="Once the coworker picks up a GitHub issue, it shows up here." />
      ) : null}
      {items.length > 0 ? (
        <>
          <div
            style={{
              display: "grid",
              gridTemplateColumns: selectedId ? "repeat(auto-fit, minmax(min(100%, 340px), 1fr))" : "minmax(0, 1fr)",
              gap: 16,
              alignItems: "start",
            }}
          >
            <div style={{ minWidth: 0 }}>
              {g.waiting.length > 0 ? (
                <section
                  data-testid="factory-waiting"
                  style={{ border: "1px solid " + C.warn, borderRadius: R.card, padding: "12px 14px", marginBottom: 16 }}
                >
                  <div style={{ display: "flex", gap: 12, flexWrap: "wrap", alignItems: "baseline", marginBottom: 6 }}>
                    <h3 style={{ fontSize: 14, fontWeight: 600, color: C.text, margin: 0 }}>Waiting on people</h3>
                    <span style={{ fontSize: 12, color: C.muted }}>
                      asked where they work; shown here in case one was missed
                    </span>
                  </div>
                  {g.waiting.map((i) => (
                    <Line key={i.id} item={i} selected={i.id === selectedId} onSelect={setSelectedId}>
                      <span style={{ color: C.muted, fontSize: 12 }}>{`${i.actionable_cause} · ${ago(fetchedAt, i.updated_at)}`}</span>
                      <WaitingLink item={i} />
                    </Line>
                  ))}
                </section>
              ) : null}
              {g.attention.length > 0 ? (
                <Group testId="factory-attention" title="Needs attention" count={g.attention.length}>
                  {g.attention.map((i) => (
                    <Line key={i.id} item={i} selected={i.id === selectedId} onSelect={setSelectedId}>
                      <span style={{ color: C.warn, fontSize: 12 }}>{i.actionable_cause}</span>
                    </Line>
                  ))}
                </Group>
              ) : null}
              {g.running.length + g.queued.length > 0 ? (
                <Group testId="factory-running" title="Running" count={g.running.length}>
                  {g.running.map((i) => (
                    <Line key={i.id} item={i} selected={i.id === selectedId} onSelect={setSelectedId} />
                  ))}
                  {g.queued.map((i) => (
                    <Line key={i.id} item={i} selected={i.id === selectedId} onSelect={setSelectedId}>
                      <span style={{ color: C.muted, fontSize: 12 }}>queued</span>
                    </Line>
                  ))}
                </Group>
              ) : null}
              {g.shipped.length > 0 ? (
                <Group testId="factory-shipped" title="Shipped" count={g.shipped.length}>
                  {g.shipped.map((i) => (
                    <Line key={i.id} item={i} selected={i.id === selectedId} onSelect={setSelectedId}>
                      {i.pr ? <ExtLink href={i.pr.url} style={{ fontSize: 12 }}>{`PR #${i.pr.number}`}</ExtLink> : null}
                    </Line>
                  ))}
                </Group>
              ) : null}
              {g.cancelled > 0 ? (
                <div data-testid="factory-cancelled" style={{ fontSize: 12, color: C.muted }}>
                  {`${g.cancelled} cancelled`}
                </div>
              ) : null}
            </div>
            {selectedId ? <FactoryDetail id={selectedId} /> : null}
          </div>
        </>
      ) : null}
    </>
  );
}

function Group({ testId, title, count, children }: { testId: string; title: string; count: number; children: ReactNode }) {
  return (
    <section data-testid={testId} style={{ marginBottom: 16 }}>
      <h3 style={{ fontSize: 14, fontWeight: 600, color: C.text, margin: "0 0 8px" }}>
        {title} <span style={{ color: C.muted, fontWeight: 400, fontFamily: C.mono, fontSize: 12 }}>{count}</span>
      </h3>
      <Card style={{ padding: "2px 14px" }}>{children}</Card>
    </section>
  );
}

function Line({
  item,
  selected,
  onSelect,
  children,
}: {
  item: WorkItemOutcome;
  selected: boolean;
  onSelect: (id: string) => void;
  children?: ReactNode;
}) {
  const ref = issueRef(item);
  return (
    <div
      role="button"
      tabIndex={0}
      aria-label={`Open ${ref}`}
      aria-pressed={selected}
      data-testid="factory-line"
      onClick={() => onSelect(item.id)}
      onKeyDown={(e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          onSelect(item.id);
        }
      }}
      style={{
        display: "flex",
        gap: "4px 12px",
        flexWrap: "wrap",
        alignItems: "baseline",
        padding: "8px 0",
        borderTop: "1px solid " + C.border,
        cursor: "pointer",
        color: C.text,
        fontSize: 13,
        outline: selected ? `1px solid ${C.brand}` : undefined,
      }}
    >
      <ExtLink href={item.tracker.url} style={{ fontFamily: C.mono, fontSize: 12 }}>
        {ref}
      </ExtLink>
      <span style={{ minWidth: 0, overflowWrap: "anywhere" }}>{item.title ?? ref}</span>
      <StatePill state={item.state} />
      <OriginChip item={item} />
      {children}
    </div>
  );
}

function Kpi({ testId, label, value, alert }: { testId: string; label: string; value: number; alert?: boolean }) {
  return (
    <Card style={{ padding: "14px 16px", border: "1px solid " + (alert && value > 0 ? C.warn : C.border) }}>
      <div data-testid={testId}>
        <div style={{ fontSize: 24, fontWeight: 600, fontVariantNumeric: "tabular-nums", color: alert && value > 0 ? C.warn : C.text }}>
          {value}
        </div>
        <div style={{ color: C.muted, fontSize: 11, marginTop: 2 }}>{label}</div>
      </div>
    </Card>
  );
}
