import { useEffect, useRef, type ReactNode, type RefObject } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { C } from "../../tokens";
import { errorText } from "../../lib/errors";
import { Card, Notice } from "../../primitives";
import {
  ApiError,
  getWorkItem,
  getWorkItemUsage,
  type WorkItemOutcome,
  type WorkItemStage,
  type WorkItemUsage,
} from "../../api/client";
import { usd } from "./usd";
import { ApprovalsLink, ExtLink, REFETCH_MS, STAGE_COLOR, StatePill, causeText, issueRef, plainCode } from "./factoryParts";
import { WorkItemDecisionCard } from "./WorkItemDecisionCard";

// Work detail and usage refetch every 15 seconds while active. Decisions can be
// answered from the selected item, using the existing versioned decision card.

type Found<T> = { value: T | null; notFound: boolean };

async function orNotFound<T>(load: () => Promise<T>): Promise<Found<T>> {
  try {
    return { value: await load(), notFound: false };
  } catch (e) {
    if (e instanceof ApiError && e.status === 404) return { value: null, notFound: true };
    throw e;
  }
}

const TERMINAL_STATES: ReadonlySet<WorkItemOutcome["state"]> = new Set([
  "published",
  "failed",
  "expired",
  "cancelled",
]);

function isTerminalDetail(data: Found<WorkItemOutcome> | undefined): boolean {
  if (!data) return false;
  if (data.notFound) return true;
  return data.value !== null && TERMINAL_STATES.has(data.value.state);
}

export function FactoryDetail({
  id,
  scrollable = false,
  revealToken,
  onRevealed,
}: {
  id: string;
  scrollable?: boolean;
  revealToken?: number | null;
  onRevealed?: () => void;
}) {
  const headingRef = useRef<HTMLHeadingElement>(null);
  const noticeRef = useRef<HTMLDivElement>(null);
  const queryClient = useQueryClient();
  const detail = useQuery({
    queryKey: ["factory", "workItem", id],
    queryFn: () => orNotFound(() => getWorkItem(id)),
    refetchInterval: (query) => (isTerminalDetail(query.state.data) ? false : REFETCH_MS),
  });
  const terminal = isTerminalDetail(detail.data);
  const usage = useQuery({
    queryKey: ["factory", "workItemUsage", id],
    queryFn: () => orNotFound(() => getWorkItemUsage(id)),
    refetchInterval: terminal ? false : REFETCH_MS,
  });

  const item = detail.data?.value ?? null;
  const itemId = item?.id;

  const settled = !detail.isPending;
  useEffect(() => {
    if (revealToken == null || !settled) return;
    const frame = requestAnimationFrame(() => {
      (headingRef.current ?? noticeRef.current)?.scrollIntoView?.({ block: "nearest", inline: "nearest" });
      onRevealed?.();
    });
    return () => cancelAnimationFrame(frame);
  }, [revealToken, settled, itemId, detail.data?.notFound, detail.error, onRevealed]);

  return (
    <Card
      style={{
        padding: 18,
        position: "sticky",
        top: scrollable ? 64 : 16,
        ...(scrollable ? { maxHeight: "calc(100vh - 80px)", overflowY: "auto" } : {}),
      }}
    >
      <div ref={noticeRef}>
        {detail.isPending ? <Notice>Loading work item…</Notice> : null}
        {detail.error ? <Notice>{`Could not load work item: ${errorText(detail.error)}`}</Notice> : null}
        {detail.data?.notFound ? <Notice>This work item no longer exists.</Notice> : null}
      </div>
      {item ? <>
        {item.decision ? <WorkItemDecisionCard key={item.decision.id} agentId={item.agent_id} workItemId={item.id} decision={item.decision} onChanged={() => {
          void queryClient.invalidateQueries({ queryKey: ["factory", "workItem", id] });
          void queryClient.invalidateQueries({ queryKey: ["work", "items"] });
          void queryClient.invalidateQueries({ queryKey: ["factory", "workItems"] });
        }} /> : null}
        <DetailBody item={item} usage={usage} headingRef={headingRef} />
      </> : null}
    </Card>
  );
}

function DetailBody({
  item,
  usage,
  headingRef,
}: {
  item: WorkItemOutcome;
  usage: { data?: Found<WorkItemUsage>; isPending: boolean; error: unknown };
  headingRef: RefObject<HTMLHeadingElement | null>;
}) {
  const stages = item.progress?.stages ?? [];
  const note = item.progress?.note;
  const showCause =
    item.state === "failed" ||
    item.state === "expired" ||
    item.waiting_on_people ||
    item.state === "awaiting_approval";
  return (
    <div data-testid="factory-detail">
      <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
        <ExtLink href={item.tracker.url} style={{ fontFamily: C.mono, fontSize: 12 }}>
          {issueRef(item)}
        </ExtLink>
        <StatePill state={item.state} />
      </div>
      <h2 ref={headingRef} style={{ fontSize: 15, fontWeight: 600, margin: "6px 0 2px", lineHeight: 1.35, color: C.text }}>
        {item.title ?? issueRef(item)}
      </h2>

      <Section label="Stages">
        {stages.length > 0 ? <StageTrack stages={stages} /> : <Muted>No stage reports yet.</Muted>}
        {note ? (
          <div style={{ fontSize: 12, color: C.text2, marginTop: 10, fontStyle: "italic" }}>{`"${note}"`}</div>
        ) : null}
      </Section>

      <Section label="Outcome">
        {showCause && item.actionable_cause ? (
          <div
            data-testid="work-detail-cause"
            style={{ fontSize: 12, lineHeight: 1.4, color: C.warn, marginBottom: 8 }}
          >
            {causeText(item)}{" "}
            {item.state === "awaiting_approval" ? <ApprovalsLink /> : null}
          </div>
        ) : null}
        <Row label="Pull request">
          {item.pr ? (
            <span>
              <ExtLink href={item.pr.url}>#{item.pr.number}</ExtLink> {item.pr.status}
            </span>
          ) : (
            <Muted>none</Muted>
          )}
        </Row>
        <Row label="CI">
          {item.ci ? (
            <span>
              {plainCode(item.ci.state)}
              {item.ci.reason ? <Muted>{` (${plainCode(item.ci.reason)})`}</Muted> : null}
            </span>
          ) : (
            <Muted>no observation yet</Muted>
          )}
        </Row>
        <Row label="Correctness">
          <Muted>owned by the bundle</Muted>
        </Row>
      </Section>

      <Section label="Cost">
        <div data-testid="factory-cost">
          <CostBody usage={usage} active={!TERMINAL_STATES.has(item.state)} />
        </div>
      </Section>

      <Section label="Requests">
        <div data-testid="factory-requests">
          {item.requests.length === 0 ? <Muted>No requests yet.</Muted> : null}
          {item.requests.map((r) => (
            <div key={r.sequence} style={{ display: "flex", gap: 10, fontSize: 12, padding: "4px 0", color: C.text2 }}>
              <span style={{ fontFamily: C.mono, fontSize: 11, color: C.muted, width: 42, flex: "none" }}>
                #{r.sequence}
              </span>
              <span>
                {plainCode(r.status)}
                {r.terminal_cause && r.terminal_cause !== r.status ? <Muted>{` (${plainCode(r.terminal_cause)})`}</Muted> : null}
              </span>
            </div>
          ))}
        </div>
      </Section>
    </div>
  );
}

function money(value: string | null | undefined): string {
  return usd(value) || "no estimate";
}

/** The total of every run on the ticket, in the words of the line on the ticket itself. */
function ticketTotal(u: WorkItemUsage): string {
  if (u.runs === 0) return "no runs yet";
  const amount = usd(u.estimated_cost_usd);
  const known = amount !== "" && (amount !== "$0.00" || u.cost_complete);
  const total = `${u.cost_complete ? "" : "at least "}${amount}`;
  // An API from before `runs` existed.
  if (u.runs === undefined) return known ? total : "cost unknown";
  const runs = u.runs === 1 ? "1 run" : `${u.runs} runs`;
  return known ? `${total} in ${runs}` : `${runs}, cost unknown`;
}

function CostBody({
  usage,
  active,
}: {
  usage: { data?: Found<WorkItemUsage>; isPending: boolean; error: unknown };
  active: boolean;
}) {
  if (usage.isPending) return <Muted>Loading cost…</Muted>;
  if (usage.error) return <Muted>{`Could not load cost: ${errorText(usage.error)}`}</Muted>;
  const u = usage.data?.value;
  if (!u) return <Muted>No usage reported.</Muted>;
  return (
    <>
      <Row label="This ticket so far">{ticketTotal(u)}</Row>
      {u.models.map((m) => (
        <div key={`${m.role}:${m.model}`} data-testid="factory-cost-model">
          <Row label={m.model}>
            <span style={{ fontFamily: C.mono }}>{money(m.estimated_cost_usd)}</span>
          </Row>
        </div>
      ))}
      {u.cost_complete || u.runs === 0 ? null : (
        <div style={{ fontSize: 11, color: C.warn, marginTop: 4 }}>
          {active
            ? "The cost of a run is added when it ends. A model without a price adds nothing."
            : "Some usage has no known cost."}
        </div>
      )}
    </>
  );
}

function StageTrack({ stages }: { stages: WorkItemStage[] }) {
  const hasRound = stages.some((s) => s.round_label);
  return (
    <div
      data-testid="factory-stage-track"
      style={{
        display: "flex",
        alignItems: "flex-start",
        justifyContent: "space-between",
        position: "relative",
        padding: "0 6px",
        marginTop: hasRound ? 14 : 0,
      }}
    >
      <div
        aria-hidden="true"
        style={{ position: "absolute", left: 18, right: 18, top: 10, height: 2, background: C.borderStrong }}
      />
      {stages.map((s) => {
        const color = STAGE_COLOR[s.state];
        const filled = s.state === "done" || s.state === "blocked";
        return (
          <div
            key={s.id}
            data-testid="factory-stage"
            data-state={s.state}
            style={{
              position: "relative",
              textAlign: "center",
              width: 70,
              fontSize: 10,
              color: s.state === "current" ? C.text : C.muted,
            }}
          >
            {s.round_label ? (
              <span
                style={{
                  position: "absolute",
                  top: -15,
                  left: "50%",
                  transform: "translateX(-50%)",
                  whiteSpace: "nowrap",
                  fontFamily: C.mono,
                  fontSize: 9,
                  color: C.page,
                  background: C.warn,
                  borderRadius: 8,
                  padding: "0 4px",
                }}
              >
                {s.round_label}
              </span>
            ) : null}
            <i
              style={{
                display: "block",
                width: 20,
                height: 20,
                boxSizing: "border-box",
                borderRadius: "50%",
                margin: "0 auto 6px",
                background: filled ? color : C.card,
                border: "2px solid " + color,
                boxShadow: s.state === "current" ? `0 0 0 3px ${C.brand}33` : undefined,
                position: "relative",
              }}
            />
            {s.label}
          </div>
        );
      })}
    </div>
  );
}

function Section({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div style={{ borderTop: "1px solid " + C.border, marginTop: 14, paddingTop: 12 }}>
      <div style={{ color: C.muted, fontSize: 11, marginBottom: 8 }}>{label}</div>
      {children}
    </div>
  );
}

function Row({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div style={{ display: "flex", justifyContent: "space-between", gap: 12, padding: "4px 0", fontSize: 12 }}>
      <span style={{ color: C.text2 }}>{label}</span>
      <span style={{ color: C.text, textAlign: "right" }}>{children}</span>
    </div>
  );
}

function Muted({ children }: { children: ReactNode }) {
  return <span style={{ color: C.muted }}>{children}</span>;
}
