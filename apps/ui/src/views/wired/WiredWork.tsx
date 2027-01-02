import { useEffect, useMemo, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { C, R } from "../../tokens";
import { errorText } from "../../lib/errors";
import { instantMs } from "../../lib/time";
import { Card, Chip, Dot, EmptyState, Notice, TeamEyebrow } from "../../primitives";
import { listWorkItems, type WorkItemOutcome } from "../../api/client";
import { FactoryDetail } from "./FactoryDetail";
import { WaitingLink } from "./WiredFactoryOnItsOwn";
import { ApprovalsLink, ExtLink, OriginChip, REFETCH_MS, STAGE_COLOR, StatePill, causeText, isSettledNoChange, issueRef } from "./factoryParts";
import { useFactoryAgent } from "./useFactoryAgent";
import { useOptionalTeam } from "../../state/team";
import { WORK_STATUSES, isDimmed, sourceText, triggerLabel, workOutcome, workStatus } from "./workStatus";

// Work: one board of an agent's work items in four statuses. Status and outcome
// strings come from the API through the map in workStatus.ts and are rendered as
// the API reports them; the console only groups them.

const byNewest = (a: WorkItemOutcome, b: WorkItemOutcome) => instantMs(b.updated_at) - instantMs(a.updated_at);
const FILTER_STYLE = { background: C.input, border: "1px solid " + C.border, borderRadius: 7, color: C.text, padding: "7px 10px", fontSize: 12.5, cursor: "pointer" } as const;
const ALL = "all";

export function WiredWork() {
  const { agents, agentId, pick } = useFactoryAgent();
  const teamSelection = useOptionalTeam();
  const team = teamSelection?.team;
  const teamAgentIds = team?.members.map((m) => m.agent_id) ?? [];
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const selectionActivationRef = useRef(0);
  const [pendingReveal, setPendingReveal] = useState<number | null>(null);
  const [view, setView] = useState<"board" | "list">("board");
  const [filtersOpen, setFiltersOpen] = useState(false);
  const filterMenuRef = useRef<HTMLDivElement>(null);
  const [statusFilter, setStatusFilter] = useState(ALL);
  const [typeFilter, setTypeFilter] = useState(ALL);
  const [triggerFilter, setTriggerFilter] = useState(ALL);
  const [coworkerFilter, setCoworkerFilter] = useState(ALL);
  const [search, setSearch] = useState("");

  useEffect(() => {
    if (!filtersOpen) return;
    const closeOnOutsideClick = (event: PointerEvent) => {
      if (event.target instanceof Node && !filterMenuRef.current?.contains(event.target)) setFiltersOpen(false);
    };
    const closeOnEscape = (event: KeyboardEvent) => {
      if (event.key === "Escape") setFiltersOpen(false);
    };
    document.addEventListener("pointerdown", closeOnOutsideClick);
    document.addEventListener("keydown", closeOnEscape);
    return () => {
      document.removeEventListener("pointerdown", closeOnOutsideClick);
      document.removeEventListener("keydown", closeOnEscape);
    };
  }, [filtersOpen]);

  const list = useQuery({
    queryKey: ["work", "items", team?.id ?? null, teamAgentIds.join(","), agentId],
    enabled: team ? teamAgentIds.length > 0 : agentId !== null,
    queryFn: async () => {
      if (!team) return listWorkItems({ agentId: agentId ?? undefined });
      const lists = await Promise.all(teamAgentIds.map((id) => listWorkItems({ agentId: id })));
      return { items: lists.flatMap((result) => result.items), truncated: lists.some((result) => result.truncated), limit: lists.reduce((total, result) => total + result.limit, 0) };
    },
    refetchInterval: REFETCH_MS,
  });
  const items = useMemo(() => [...(list.data?.items ?? [])].sort(byNewest), [list.data]);
  const types = useMemo(() => [...new Set(items.map((i) => i.work_type?.name).filter((name): name is string => Boolean(name)))].sort(), [items]);
  const triggers = useMemo(() => [...new Set(items.map((i) => i.origin))], [items]);
  const coworkers = useMemo(() => [...new Set(items.map((i) => i.agent_id))], [items]);
  const agentNames = useMemo(() => new Map(agents.map((agent) => [agent.id, agent.name])), [agents]);
  const visible = useMemo(() => items.filter((item) => (statusFilter === ALL || workStatus(item) === statusFilter) && (typeFilter === ALL || item.work_type?.name === typeFilter) && (triggerFilter === ALL || item.origin === triggerFilter) && (coworkerFilter === ALL || item.agent_id === coworkerFilter) && (!search || `${item.title ?? ""} ${issueRef(item)}`.toLowerCase().includes(search.trim().toLowerCase()))), [items, statusFilter, typeFilter, triggerFilter, coworkerFilter, search]);
  const activeFilters = Number(statusFilter !== ALL) + Number(typeFilter !== ALL) + Number(triggerFilter !== ALL) + Number(coworkerFilter !== ALL);
  const clearFilters = () => { setStatusFilter(ALL); setTypeFilter(ALL); setTriggerFilter(ALL); setCoworkerFilter(ALL); setSearch(""); };
  const selectCard = (id: string) => {
    const next = selectionActivationRef.current + 1;
    selectionActivationRef.current = next;
    setSelectedId(id);
    setPendingReveal(next);
  };
  const selected = visible.find((i) => i.id === selectedId) ?? null;
  const shownSelectedId = selected?.id ?? null;
  useEffect(() => {
    if (!shownSelectedId) setPendingReveal(null);
  }, [shownSelectedId]);
  const queued = visible.filter((item) => workStatus(item) === "queued").length;
  const working = visible.filter((item) => workStatus(item) === "working").length;
  const waiting = visible.filter((item) => workStatus(item) === "waiting-on-people").length;
  const completed = visible.filter((item) => workStatus(item) === "completed").length;

  return (
    <div>
      <div style={{ display: "flex", alignItems: "flex-start", gap: 16, flexWrap: "wrap", marginBottom: 18 }}>
        <div style={{ minWidth: 0 }}>
          <TeamEyebrow />
          <h1 style={{ fontSize: 23, fontWeight: 560, letterSpacing: "-0.035em", color: C.text, margin: "0 0 6px" }}>Work</h1>
          <div style={{ fontSize: 13, lineHeight: 1.5, color: C.muted }}>Every item uses the same four statuses. Work type and trigger explain what it is; activity and outcome explain what happened.</div>
        </div>
        {!team && agents.length > 1 ? (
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
      <div style={{ display: "flex", gap: 12, flexWrap: "wrap", alignItems: "center", justifyContent: "space-between", marginBottom: 10 }}>
        <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap" }}>
          <strong style={{ color: C.text, fontSize: 13 }}>All work</strong>
          <span style={{ color: C.muted, fontSize: 12 }}>{visible.length} items</span>
          <input aria-label="Search work" placeholder="Search work" value={search} onChange={(e) => setSearch(e.target.value)} style={{ ...FILTER_STYLE, width: 190 }} />
          <div ref={filterMenuRef} style={{ position: "relative" }}>
            <button type="button" aria-expanded={filtersOpen} aria-controls="work-filters" onClick={() => setFiltersOpen(!filtersOpen)} style={{ ...FILTER_STYLE, borderColor: activeFilters ? C.brand : C.border, color: activeFilters ? C.brand : C.text }}>Filters{activeFilters ? ` (${activeFilters})` : ""} ▾</button>
            {filtersOpen ? <div id="work-filters" style={{ position: "absolute", top: "calc(100% + 6px)", left: 0, zIndex: 5, width: 260, padding: 14, background: C.card, border: "1px solid " + C.borderStrong, borderRadius: R.card, display: "grid", gap: 12 }}>
              <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}><strong style={{ fontSize: 13 }}>Filter work</strong><button type="button" onClick={clearFilters} style={{ border: 0, background: "none", color: C.link, cursor: "pointer", fontSize: 12 }}>Clear all</button></div>
              <label style={{ display: "grid", gap: 5, color: C.muted, fontSize: 12 }}>Status<select aria-label="Filter status" value={statusFilter} onChange={(e) => setStatusFilter(e.target.value)} style={FILTER_STYLE}><option value={ALL}>All statuses</option>{WORK_STATUSES.map((status) => <option key={status.id} value={status.id}>{status.label}</option>)}</select></label>
              <label style={{ display: "grid", gap: 5, color: C.muted, fontSize: 12 }}>Work type<select aria-label="Filter work type" value={typeFilter} onChange={(e) => setTypeFilter(e.target.value)} style={FILTER_STYLE}><option value={ALL}>All work types</option>{types.map((type) => <option key={type} value={type}>{type}</option>)}</select></label>
              <label style={{ display: "grid", gap: 5, color: C.muted, fontSize: 12 }}>Trigger<select aria-label="Filter trigger" value={triggerFilter} onChange={(e) => setTriggerFilter(e.target.value)} style={FILTER_STYLE}><option value={ALL}>All triggers</option>{triggers.map((trigger) => <option key={trigger} value={trigger}>{triggerLabel(trigger)}</option>)}</select></label>
              {coworkers.length > 1 ? <label style={{ display: "grid", gap: 5, color: C.muted, fontSize: 12 }}>Co-worker<select aria-label="Filter co-worker" value={coworkerFilter} onChange={(e) => setCoworkerFilter(e.target.value)} style={FILTER_STYLE}><option value={ALL}>All co-workers</option>{coworkers.map((id) => <option key={id} value={id}>{agentNames.get(id) ?? id}</option>)}</select></label> : null}
            </div> : null}
          </div>
        </div>
        <div role="group" aria-label="Work view" style={{ display: "flex", gap: 2, border: "1px solid " + C.border, borderRadius: 7, padding: 2 }}>
          <button type="button" aria-pressed={view === "board"} onClick={() => setView("board")} style={{ ...FILTER_STYLE, border: 0, color: view === "board" ? C.brand : C.muted, background: view === "board" ? C.input : "transparent" }}>Board</button>
          <button type="button" aria-pressed={view === "list"} onClick={() => setView("list")} style={{ ...FILTER_STYLE, border: 0, color: view === "list" ? C.brand : C.muted, background: view === "list" ? C.input : "transparent" }}>List</button>
        </div>
      </div>
      {activeFilters || search ? <div aria-label="Active filters" style={{ display: "flex", gap: 6, flexWrap: "wrap", alignItems: "center", marginBottom: 16 }}>
        {statusFilter !== ALL ? <FilterChip label={`Status: ${WORK_STATUSES.find((status) => status.id === statusFilter)?.label ?? statusFilter}`} onClear={() => setStatusFilter(ALL)} /> : null}
        {typeFilter !== ALL ? <FilterChip label={`Work type: ${typeFilter}`} onClear={() => setTypeFilter(ALL)} /> : null}
        {triggerFilter !== ALL ? <FilterChip label={`Trigger: ${triggerLabel(triggerFilter as WorkItemOutcome["origin"])}`} onClear={() => setTriggerFilter(ALL)} /> : null}
        {coworkerFilter !== ALL ? <FilterChip label={`Co-worker: ${agentNames.get(coworkerFilter) ?? coworkerFilter}`} onClear={() => setCoworkerFilter(ALL)} /> : null}
        {search ? <FilterChip label={`Search: ${search}`} onClear={() => setSearch("")} /> : null}
        <button type="button" onClick={clearFilters} style={{ border: 0, background: "none", color: C.link, cursor: "pointer", fontSize: 12 }}>Clear all</button>
      </div> : <div style={{ marginBottom: 16 }} />}

      {team && teamAgentIds.length === 0 ? (
        <Notice>No co-workers are assigned to this team yet.</Notice>
      ) : !team && agents.length === 0 ? (
        <Notice>No agents yet.</Notice>
      ) : (!team && agentId === null) || list.isPending ? (
        <Notice>Loading work items…</Notice>
      ) : list.error ? (
        <Notice>{`Could not load work items: ${errorText(list.error)}`}</Notice>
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
          {visible.length === 0 ? (
            <EmptyState title={items.length ? "No matching work items" : "No work items yet"} sub={items.length ? "Clear a filter or try another search." : "Once a co-worker picks up work, it shows up here."} />
          ) : (
            <>
              {view === "board" ? <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 130px), 1fr))", gap: 12, marginBottom: 16 }}>
                <WorkKpi label="In flight" value={queued + working} detail={`${working} working, ${queued} queued`} />
                <WorkKpi label="Needs human input" value={waiting} detail={waiting ? "Questions and approvals" : "nothing needs attention"} alert />
                <WorkKpi label="Completed" value={completed} detail="Finished work and outcomes" />
              </div> : null}
              <div style={{ display: "flex", flexWrap: "wrap", gap: 16, alignItems: "stretch" }}>
                <div style={{ flex: "1 1 520px", minWidth: 0 }}>
                  {view === "board" ? <Board items={visible} selectedId={shownSelectedId} onSelect={selectCard} /> : <WorkList items={visible} selectedId={shownSelectedId} onSelect={selectCard} />}
                </div>
                <div style={{ flex: "0 1 420px", minWidth: 0, maxWidth: "100%", display: "flex", flexDirection: "column", gap: 12 }}>
                  {shownSelectedId ? <>{selected ? <IntakeDetail item={selected} /> : null}<FactoryDetail key={shownSelectedId} id={shownSelectedId} scrollable revealToken={pendingReveal} onRevealed={() => setPendingReveal(null)} /></> : <Card style={{ padding: 18 }}><Notice>Select a card to see its stages, outcome, and cost.</Notice></Card>}
                </div>
              </div>
            </>
          )}
        </>
      )}
    </div>
  );
}

function FilterChip({ label, onClear }: { label: string; onClear: () => void }) {
  return <button type="button" onClick={onClear} aria-label={`Remove ${label} filter`} style={{ ...FILTER_STYLE, padding: "4px 8px", borderRadius: 20, color: C.text2 }}>{label} ×</button>;
}

function WorkKpi({ label, value, detail, alert = false }: { label: string; value: number; detail: string; alert?: boolean }) {
  return <Card style={{ padding: "14px 16px", border: "1px solid " + (alert ? C.warn : C.border) }}>
    <div style={{ color: C.muted, fontSize: 11, textTransform: "uppercase", letterSpacing: ".04em" }}>{label}</div>
    <div style={{ fontSize: 24, fontWeight: 600, marginTop: 6, fontVariantNumeric: "tabular-nums", color: alert && value > 0 ? C.warn : C.text }}>{value}</div>
    <div style={{ fontSize: 11, color: C.muted, marginTop: 2 }}>{detail}</div>
  </Card>;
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
      style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 120px), 1fr))", gap: 10 }}
    >
      {WORK_STATUSES.map((status) => {
        const lane = items.filter((i) => workStatus(i) === status.id);
        return (
          <section
            key={status.id}
            data-testid={`work-lane-${status.id}`}
            aria-label={status.label}
            style={{ background: C.darkest, border: "1px solid " + (status.id === "waiting-on-people" ? C.warn : C.border), borderRadius: R.card, padding: 10, minHeight: 420, minWidth: 0 }}
          >
            <h3 style={{ display: "flex", alignItems: "center", gap: 6, fontSize: 12, fontWeight: 600, color: C.text2, margin: "2px 4px 10px" }}>
              <Dot color={status.id === "queued" ? C.mutedStatus : status.id === "working" ? C.brand : status.id === "waiting-on-people" ? C.warn : C.success} size={7} />
              {status.label}
              <span data-testid={`work-count-${status.id}`} style={{ marginLeft: "auto", color: C.muted, fontWeight: 400, fontFamily: C.mono }}>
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

function WorkList({ items, selectedId, onSelect }: { items: WorkItemOutcome[]; selectedId: string | null; onSelect: (id: string) => void }) {
  return <div data-testid="work-list" style={{ border: "1px solid " + C.border, borderRadius: R.card, overflowX: "auto" }}>
    <table style={{ width: "100%", borderCollapse: "collapse", color: C.text, fontSize: 12, textAlign: "left" }}>
      <thead><tr style={{ color: C.muted, borderBottom: "1px solid " + C.border }}><th style={{ padding: "11px 12px" }}>Work item</th><th style={{ padding: "11px 12px" }}>Work type</th><th style={{ padding: "11px 12px" }}>Status</th><th style={{ padding: "11px 12px" }}>Trigger</th><th style={{ padding: "11px 12px" }}>Outcome</th></tr></thead>
      <tbody>{items.map((item) => <tr key={item.id} style={{ borderBottom: "1px solid " + C.border, background: selectedId === item.id ? C.input : undefined }}><td style={{ padding: "10px 12px", minWidth: 220 }}><button type="button" onClick={() => onSelect(item.id)} aria-label={`Open ${issueRef(item)}`} style={{ background: "none", border: 0, color: C.text, cursor: "pointer", textAlign: "left", padding: 0 }}><span style={{ color: C.link, fontFamily: C.mono, display: "block" }}>{issueRef(item)}</span><span>{item.title ?? issueRef(item)}</span></button></td><td style={{ padding: "10px 12px" }}>{item.work_type?.name ?? "Not recorded"}</td><td style={{ padding: "10px 12px" }}>{WORK_STATUSES.find((status) => status.id === workStatus(item))?.label ?? workStatus(item)}</td><td style={{ padding: "10px 12px" }}>{triggerLabel(item.origin)}</td><td style={{ padding: "10px 12px" }}>{workOutcome(item) ?? "—"}</td></tr>)}</tbody>
    </table>
  </div>;
}

function WorkCard({ item, selected, onSelect }: { item: WorkItemOutcome; selected: boolean; onSelect: (id: string) => void }) {
  const ref = issueRef(item);
  const stages = item.progress?.stages ?? [];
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
      style={{ background: C.card, border: "1px solid " + (selected ? C.brand : C.border), boxShadow: selected ? `inset 0 0 0 1px ${C.brand}` : undefined, borderRadius: 10, padding: 10, marginBottom: 8, cursor: "pointer", color: C.text, fontSize: 13, overflowWrap: "anywhere", opacity: isDimmed(item) ? 0.6 : 1 }}
    >
        <ExtLink href={item.tracker.url} style={{ fontFamily: C.mono, fontSize: 11 }}>{ref}</ExtLink>
        <div style={{ margin: "4px 0 8px", lineHeight: 1.35 }}>{item.title ?? ref}</div>
        <div style={{ fontSize: 11, color: C.muted }}>{sourceText(item)}</div>
        {workStatus(item) === "waiting-on-people" ? (
          <div data-testid="work-card-cause" style={{ fontSize: 11, color: workStatus(item) === "waiting-on-people" ? C.warn : C.text2, margin: "4px 0 8px", lineHeight: 1.35 }}>
            {causeText(item)}
          </div>
        ) : isSettledNoChange(item) ? (
          <div data-testid="work-card-cause" style={{ fontSize: 11, color: C.text2, margin: "4px 0 8px", lineHeight: 1.35 }}>
            {causeText(item)}
          </div>
        ) : null}
        {stages.length > 0 ? <div data-testid="work-card-track" style={{ display: "flex", gap: 3, margin: "8px 0" }}>{stages.map((stage) => <b key={stage.id} data-state={stage.state} title={`${stage.label}: ${stage.state}`} style={{ flex: 1, height: 4, borderRadius: 2, background: STAGE_COLOR[stage.state] }} />)}</div> : null}
        <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", marginTop: 8, fontSize: 11, color: C.muted }}>
          <StatePill state={item.state} settled={isSettledNoChange(item)} />
          <OriginChip item={item} />
          {workStatus(item) === "waiting-on-people" && item.state === "awaiting_approval" ? <><ApprovalsLink /><WaitingLink item={item} /></> : null}
          {workStatus(item) === "completed" && item.pr ? <ExtLink href={item.pr.url} style={{ fontSize: 11 }}>{`PR #${item.pr.number}`}</ExtLink> : null}
          <WorkTypeChips item={item} />
        </div>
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
