import { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { C, R } from "../../tokens";
import { Card, Chip, EmptyState, Notice } from "../../primitives";
import { listWorkItems, type WorkItemOutcome } from "../../api/client";
import { FactoryDetail } from "./FactoryDetail";
import { OriginChip, REFETCH_MS, issueRef } from "./factoryParts";
import { NotAvailableYet, StatusBreakdown, TriggerBreakdown, WorkTypeBreakdown, WorkTypesCard, isTyped } from "./WorkBreakdown";
import { useFactoryAgent } from "./useFactoryAgent";
import { WORK_STATUSES, isDimmed, sourceText, workOutcome, workStatus } from "./workStatus";

// Work: one board of an agent's work items in four statuses. Status and outcome
// strings come from the API through the map in workStatus.ts and are rendered as
// the API reports them; the console only groups them.

const byNewest = (a: WorkItemOutcome, b: WorkItemOutcome) => Date.parse(b.updated_at) - Date.parse(a.updated_at);

export function WiredWork() {
  const { agents, agentId, pick } = useFactoryAgent();
  const [selectedId, setSelectedId] = useState<string | null>(null);

  const list = useQuery({
    queryKey: ["work", "items", agentId],
    enabled: agentId !== null,
    queryFn: () => listWorkItems({ agentId: agentId ?? undefined }),
    refetchInterval: REFETCH_MS,
  });
  const items = useMemo(() => [...(list.data?.items ?? [])].sort(byNewest), [list.data]);
  const typed = useMemo(() => items.filter(isTyped), [items]);
  const untyped = useMemo(() => items.filter((i) => !isTyped(i)), [items]);
  const selected = items.find((i) => i.id === selectedId) ?? null;

  return (
    <div>
      <div style={{ display: "flex", alignItems: "flex-start", gap: 16, flexWrap: "wrap", marginBottom: 18 }}>
        <div style={{ minWidth: 0 }}>
          <h1 style={{ fontSize: 20, fontWeight: 600, color: C.text, margin: "0 0 4px" }}>Work</h1>
          <div style={{ fontSize: 13, color: C.muted }}>Every item is in one of four statuses. The outcome says what happened.</div>
        </div>
        {agents.length > 1 ? (
          <select
            aria-label="Agent"
            value={agentId ?? ""}
            onChange={(e) => {
              pick(e.target.value);
              setSelectedId(null);
            }}
            style={{
              marginLeft: "auto",
              background: C.input,
              border: "1px solid " + C.border,
              borderRadius: 7,
              color: C.text,
              fontSize: 13,
              padding: "6px 8px",
            }}
          >
            {agents.map((a) => (
              <option key={a.id} value={a.id}>
                {a.name}
              </option>
            ))}
          </select>
        ) : null}
      </div>

      {agents.length === 0 ? (
        <Notice>No agents yet.</Notice>
      ) : agentId === null || list.isPending ? (
        <Notice>Loading work items…</Notice>
      ) : list.error ? (
        <Notice>{`Could not load work items: ${String(list.error)}`}</Notice>
      ) : (
        <>
          {list.data?.truncated ? (
            <div
              data-testid="work-truncated"
              style={{ marginBottom: 12, padding: "8px 12px", textAlign: "center", color: C.muted, fontSize: 13 }}
            >
              {`Showing the first ${list.data.limit} work items; more exist than fit this view.`}
            </div>
          ) : null}
          {items.length === 0 ? (
            <EmptyState title="No work items yet" sub="Once the coworker picks up an issue, it shows up here." />
          ) : (
            <>
              <div
                style={{
                  display: "grid",
                  gridTemplateColumns: selectedId ? "repeat(auto-fit, minmax(min(100%, 380px), 1fr))" : "minmax(0, 1fr)",
                  gap: 16,
                  alignItems: "start",
                }}
              >
                <Board items={items} selectedId={selectedId} onSelect={setSelectedId} />
                {selectedId ? (
                  <div style={{ display: "grid", gap: 12, alignContent: "start" }}>
                    {selected ? <IntakeDetail item={selected} /> : null}
                    <FactoryDetail key={selectedId} id={selectedId} />
                  </div>
                ) : null}
              </div>
              <div
                style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(240px, 1fr))", gap: 12, marginTop: 16 }}
              >
                {typed.length > 0 ? <WorkTypeBreakdown items={typed} /> : <WorkTypesCard />}
                {untyped.length > 0 ? (
                  <>
                    <StatusBreakdown items={untyped} untypedOnly={typed.length > 0} />
                    <TriggerBreakdown items={untyped} untypedOnly={typed.length > 0} />
                  </>
                ) : null}
              </div>
              <NotAvailableYet />
            </>
          )}
        </>
      )}
    </div>
  );
}

function Board({
  items,
  selectedId,
  onSelect,
}: {
  items: WorkItemOutcome[];
  selectedId: string | null;
  onSelect: (id: string) => void;
}) {
  return (
    <div
      data-testid="work-board"
      style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(190px, 1fr))", gap: 12, alignItems: "start" }}
    >
      {WORK_STATUSES.map((status) => {
        const lane = items.filter((i) => workStatus(i) === status.id);
        return (
          <section
            key={status.id}
            data-testid={`work-lane-${status.id}`}
            aria-label={status.label}
            style={{ border: "1px solid " + C.border, borderRadius: R.card, padding: 12, minWidth: 0 }}
          >
            <h3 style={{ display: "flex", justifyContent: "space-between", fontSize: 13, fontWeight: 600, color: C.text, margin: "0 0 10px" }}>
              {status.label}
              <span data-testid={`work-count-${status.id}`} style={{ color: C.muted, fontWeight: 400, fontFamily: C.mono, fontSize: 12 }}>
                {lane.length}
              </span>
            </h3>
            {lane.map((item) => (
              <WorkCard key={item.id} item={item} selected={item.id === selectedId} onSelect={onSelect} />
            ))}
          </section>
        );
      })}
    </div>
  );
}

function WorkCard({ item, selected, onSelect }: { item: WorkItemOutcome; selected: boolean; onSelect: (id: string) => void }) {
  const ref = issueRef(item);
  const outcome = workOutcome(item);
  return (
    <div
      role="button"
      tabIndex={0}
      aria-label={`Open ${ref}`}
      aria-pressed={selected}
      data-testid="work-card"
      data-state={item.state}
      onClick={() => onSelect(item.id)}
      onKeyDown={(e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          onSelect(item.id);
        }
      }}
      style={{ marginBottom: 8, cursor: "pointer", opacity: isDimmed(item) ? 0.6 : 1 }}
    >
      <Card style={{ padding: "10px 12px", outline: selected ? `1px solid ${C.brand}` : undefined }}>
        <div style={{ fontFamily: C.mono, fontSize: 11, color: C.link }}>{ref}</div>
        <div style={{ fontSize: 13, fontWeight: 600, color: C.text, margin: "4px 0", overflowWrap: "anywhere" }}>{item.title ?? ref}</div>
        <div style={{ fontSize: 11, color: C.muted, overflowWrap: "anywhere" }}>{sourceText(item)}</div>
        {workStatus(item) === "queued" || workStatus(item) === "working" ? null : (
          <div data-testid="work-card-cause" style={{ fontSize: 11, color: C.text2, marginTop: 4, overflowWrap: "anywhere" }}>
            {item.actionable_cause}
          </div>
        )}
        <div style={{ display: "flex", gap: 6, flexWrap: "wrap", marginTop: 8 }}>
          <OriginChip item={item} />
          {outcome ? <Chip color={C.text}>{outcome}</Chip> : null}
          <WorkTypeChips item={item} />
        </div>
      </Card>
    </div>
  );
}

// The work type the API stamped on the item. A derived type was inferred from
// the item's history when types were introduced, not decided at admission, and
// is marked so it is not read as an admission decision.
function WorkTypeChips({ item }: { item: Pick<WorkItemOutcome, "work_type"> }) {
  if (!item.work_type) return null;
  return (
    <>
      <span data-testid="work-type-chip">
        <Chip>{item.work_type.name}</Chip>
      </span>
      {item.work_type.source === "derived_backfill" ? (
        <span data-testid="work-type-derived" title="Derived from the item's history, not stamped at admission">
          <Chip color={C.muted}>derived</Chip>
        </span>
      ) : null}
    </>
  );
}

// What the API recorded when the item was taken on. Items admitted before work
// types existed carry neither value and say so.
function IntakeDetail({ item }: { item: WorkItemOutcome }) {
  const level = item.autonomy_level_at_intake;
  return (
    <Card style={{ padding: "12px 18px" }}>
      <div data-testid="work-intake" style={{ display: "grid", gap: 6, fontSize: 12, color: C.text2 }}>
        <div style={{ display: "flex", gap: 10 }}>
          <span style={{ width: 130, color: C.muted }}>Work type</span>
          <span data-testid="work-intake-type">
            {item.work_type ? (
              <>
                {item.work_type.name}
                {item.work_type.source === "derived_backfill" ? <span style={{ color: C.muted }}> (derived from history)</span> : null}
              </>
            ) : (
              <span style={{ color: C.muted }}>Not recorded</span>
            )}
          </span>
        </div>
        <div style={{ display: "flex", gap: 10 }}>
          <span style={{ width: 130, color: C.muted }}>Autonomy at intake</span>
          <span data-testid="work-intake-level">
            {level == null ? <span style={{ color: C.muted }}>Not recorded</span> : `Level ${level}`}
          </span>
        </div>
      </div>
    </Card>
  );
}
