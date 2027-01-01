import { useState, type ReactNode } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { C } from "../../tokens";
import { errorText } from "../../lib/errors";
import { formatWhen, instantMs } from "../../lib/time";
import { Button, Card, Notice } from "../../primitives";
import {
  ApiError,
  getFactoryAutonomy,
  getWorkItem,
  listSchedules,
  listWorkItems,
  setSchedulePaused,
  type FactoryAutonomy,
  type ScheduleHook,
  type WorkItemOutcome,
} from "../../api/client";
import { FactoryDetail } from "./FactoryDetail";
import { ExtLink, REFETCH_MS, StatePill, issueRef } from "./factoryParts";

// Factory > On its own (#6202): what the factory starts without being asked.
// Watched CI workflows with their unfinished CI-found items, and the agent's
// scheduled routines. Read-only except Pause and Resume.

const FINISHED: WorkItemOutcome["state"][] = ["published", "cancelled"];

// Plain words for each hook run reason; an unlisted value shows raw.
const REASONS: Record<string, string> = {
  turn_error: "turn failed",
  target_unbound: "no target bound",
  approval_gate_targetless: "approval gate has no target",
  agent_killed: "agent stopped",
  budget_exhausted: "budget exhausted",
  run_in_flight: "a run was in flight",
  catch_up_expired: "catch-up window passed",
  deferred_expired: "deferral expired",
  reply_undeliverable: "reply not deliverable",
  prior_side_effect: "an earlier run left side effects",
  deployment_missing: "no deployment",
  hook_paused: "paused",
  live_session: "a live session was open",
  enqueue_failed: "could not queue",
  claim_expired: "claim expired",
  identity_refused: "identity refused",
};

export function reasonText(reason: string): string {
  return REASONS[reason] ?? reason;
}

function ago(now: number, iso: string): string {
  const mins = Math.max(0, Math.floor((now - instantMs(iso)) / 60_000));
  if (mins < 60) return `${mins}m ago`;
  if (mins < 48 * 60) return `${Math.floor(mins / 60)}h ago`;
  return `${Math.floor(mins / (24 * 60))}d ago`;
}

const TH = { textAlign: "left", fontWeight: 400, color: C.muted, fontSize: 12, padding: "0 12px 10px 0", whiteSpace: "nowrap" } as const;
const TD = { padding: "10px 12px 10px 0", borderTop: "1px solid " + C.border, fontSize: 13, verticalAlign: "top" } as const;

// A table that scrolls inside its own box so the page never scrolls sideways.
function Scroller({ testId, children }: { testId: string; children: ReactNode }) {
  return (
    <div data-testid={testId} style={{ overflowX: "auto", maxWidth: "100%" }}>
      <table style={{ borderCollapse: "collapse", width: "100%", minWidth: 560, color: C.text }}>{children}</table>
    </div>
  );
}

export function WiredFactoryOnItsOwn({ agentId }: { agentId: string }) {
  const [openId, setOpenId] = useState<string | null>(null);
  return (
    <div style={{ display: "grid", gap: 24, gridTemplateColumns: "minmax(0, 1fr)", minWidth: 0 }}>
      <Watching agentId={agentId} onOpen={setOpenId} />
      <Routines agentId={agentId} />
      {openId ? <FactoryDetail id={openId} /> : null}
    </div>
  );
}

function Heading({ children }: { children: ReactNode }) {
  return <h3 style={{ fontSize: 14, fontWeight: 600, color: C.text, margin: "0 0 8px" }}>{children}</h3>;
}

function levelName(policy: FactoryAutonomy, level: number): string {
  return policy.levels.find((l) => l.level === level)?.name ?? `Level ${level}`;
}

function Watching({ agentId, onOpen }: { agentId: string; onOpen: (id: string) => void }) {
  const policyQuery = useQuery({
    queryKey: ["factory", "autonomy", agentId],
    queryFn: async (): Promise<FactoryAutonomy | null> => {
      try {
        return await getFactoryAutonomy(agentId);
      } catch (e) {
        if (e instanceof ApiError && e.status === 404) return null;
        throw e;
      }
    },
    refetchInterval: REFETCH_MS,
  });
  // Same key as the Factory page, so the list is shared, not fetched twice.
  const listQuery = useQuery({
    queryKey: ["factory", "workItems", agentId],
    queryFn: () => listWorkItems({ agentId }),
    refetchInterval: REFETCH_MS,
  });
  const policy = policyQuery.data;
  const items = listQuery.data?.items ?? [];
  // A page that was cut short can hide open items, so zero is never claimed from it.
  const truncated = listQuery.data?.truncated === true;

  return (
    <section data-testid="on-its-own-watching" style={{ minWidth: 0 }}>
      <Heading>Watching CI</Heading>
      {policyQuery.isPending ? <Notice>Loading…</Notice> : null}
      {policyQuery.error ? <Notice>{`Could not load the watched workflows: ${errorText(policyQuery.error)}`}</Notice> : null}
      {policyQuery.isSuccess && (!policy || policy.workflows.length === 0) ? (
        <div style={{ color: C.muted, fontSize: 13 }}>No CI workflows are watched yet. Enroll one under Autonomy.</div>
      ) : null}
      {policy && policy.workflows.length > 0 ? (
        <Card style={{ padding: "14px 16px 4px", minWidth: 0 }}>
          <Scroller testId="on-its-own-watching-table">
            <thead>
              <tr>
                <th style={TH}>Repository</th>
                <th style={TH}>Workflow</th>
                <th style={TH}>Level</th>
                <th style={TH}>Open items</th>
              </tr>
            </thead>
            <tbody>
              {policy.workflows.map((w) => {
                const open = items.filter(
                  (i) => i.origin === "ci_signal" && i.origin_workflow_id === w.workflow_id && !FINISHED.includes(i.state),
                );
                return (
                  <tr key={`${w.repository.host}/${w.repository.project_id}/${w.workflow_id}`} data-testid="on-its-own-workflow">
                    <td style={{ ...TD, fontFamily: C.mono, fontSize: 12 }}>{w.repository.path}</td>
                    <td style={{ ...TD, fontFamily: C.mono, fontSize: 12 }}>{w.workflow_id}</td>
                    <td style={TD}>{levelName(policy, w.effective.level)}</td>
                    <td style={TD}>
                      {listQuery.data === undefined ? (
                        <span style={{ color: C.muted }}>
                          {listQuery.error ? `could not load items: ${errorText(listQuery.error)}` : "loading…"}
                        </span>
                      ) : open.length === 0 ? (
                        <span style={{ color: C.muted }}>
                          {truncated ? `none in the first ${listQuery.data.limit} items; see Work items` : "nothing open"}
                        </span>
                      ) : (
                        open.map((i) => (
                          <button
                            key={i.id}
                            type="button"
                            data-testid="on-its-own-item"
                            aria-label={`Open ${issueRef(i)}`}
                            onClick={() => onOpen(i.id)}
                            style={{
                              display: "flex",
                              gap: 8,
                              alignItems: "baseline",
                              background: "none",
                              border: "none",
                              padding: "0 0 4px",
                              color: C.link,
                              fontSize: 13,
                              cursor: "pointer",
                              textAlign: "left",
                            }}
                          >
                            <span style={{ fontFamily: C.mono, fontSize: 12 }}>{issueRef(i)}</span>
                            <StatePill state={i.state} />
                          </button>
                        ))
                      )}
                      {open.length > 0 && truncated ? (
                        <div style={{ color: C.muted, fontSize: 12 }}>{`at least ${open.length}; more may be on Work items`}</div>
                      ) : null}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </Scroller>
        </Card>
      ) : null}
    </section>
  );
}

function Routines({ agentId }: { agentId: string }) {
  const queryClient = useQueryClient();
  const key = ["factory", "schedules", agentId];
  const query = useQuery({ queryKey: key, queryFn: () => listSchedules(agentId), refetchInterval: REFETCH_MS });
  const [error, setError] = useState<string | null>(null);
  const entry = query.data?.[0];
  const hooks = entry?.hooks ?? [];

  async function toggle(hook: ScheduleHook) {
    const next = !hook.paused;
    setError(null);
    const apply = (paused: boolean) =>
      queryClient.setQueryData(key, (old: typeof query.data) =>
        old?.map((a) => ({ ...a, hooks: a.hooks.map((h) => (h.name === hook.name ? { ...h, paused } : h)) })),
      );
    apply(next);
    try {
      await setSchedulePaused(agentId, hook.name, next);
    } catch (e) {
      apply(hook.paused);
      setError(`Could not ${next ? "pause" : "resume"} ${hook.name}: ${e instanceof Error ? e.message : String(e)}`);
    }
  }

  const now = query.dataUpdatedAt;
  return (
    <section data-testid="on-its-own-routines" style={{ minWidth: 0 }}>
      <Heading>Routines</Heading>
      {query.isPending ? <Notice>Loading…</Notice> : null}
      {query.error ? <Notice>{`Could not load routines: ${errorText(query.error)}`}</Notice> : null}
      {error ? (
        <div role="alert" data-testid="on-its-own-routine-error" style={{ color: C.destructive, fontSize: 12.5, marginBottom: 8 }}>
          {error}
        </div>
      ) : null}
      {entry?.bundle_error ? (
        <div style={{ color: C.warn, fontSize: 13 }}>{`Routines unavailable: ${entry.bundle_error}`}</div>
      ) : null}
      {query.isSuccess && !entry?.bundle_error && hooks.length === 0 ? (
        <div style={{ color: C.muted, fontSize: 13 }}>This agent declares no scheduled routines.</div>
      ) : null}
      {hooks.length > 0 && !entry?.bundle_error ? (
        <Card style={{ padding: "14px 16px 4px", minWidth: 0 }}>
          <Scroller testId="on-its-own-routines-table">
            <thead>
              <tr>
                <th style={TH}>Routine</th>
                <th style={TH}>Schedule</th>
                <th style={TH}>Last fire</th>
                <th style={TH}>Outcome</th>
                <th style={TH} />
              </tr>
            </thead>
            <tbody>
              {hooks.map((h) => (
                <tr key={h.name} data-testid="on-its-own-routine">
                  <td style={{ ...TD, fontFamily: C.mono, fontSize: 12 }}>{h.name}</td>
                  <td style={{ ...TD, fontFamily: C.mono, fontSize: 12, whiteSpace: "nowrap" }}>{`${h.schedule} ${h.zone}`}</td>
                  <td style={{ ...TD, whiteSpace: "nowrap" }}>
                    {h.last_fire_at ? (
                      <>
                        <time dateTime={h.last_fire_at}>{formatWhen(h.last_fire_at)}</time>
                        <span style={{ color: C.muted }}>{` · ${ago(now, h.last_fire_at)}`}</span>
                      </>
                    ) : (
                      <span style={{ color: C.muted }}>never</span>
                    )}
                  </td>
                  <td style={TD}>
                    {h.last_outcome ? (
                      <>
                        {h.last_outcome}
                        {h.last_reason ? <span style={{ color: C.muted }}>{` · ${reasonText(h.last_reason)}`}</span> : null}
                      </>
                    ) : (
                      <span style={{ color: C.muted }}>none yet</span>
                    )}
                  </td>
                  <td style={TD}>
                    <Button
                      label={h.paused ? "Resume" : "Pause"}
                      size="sm"
                      testId={`on-its-own-toggle-${h.name}`}
                      onClick={() => void toggle(h)}
                    />
                  </td>
                </tr>
              ))}
            </tbody>
          </Scroller>
        </Card>
      ) : null}
    </section>
  );
}

// The waiting strip's link (#6202): the ask on GitHub when the detail names it,
// else the issue. The list read carries `decision: null`, so the detail is loaded.
export function WaitingLink({ item }: { item: WorkItemOutcome }) {
  const detail = useQuery({ queryKey: ["factory", "waitingDetail", item.id], queryFn: () => getWorkItem(item.id), refetchInterval: REFETCH_MS });
  const url = detail.data?.decision?.url;
  return url ? (
    <ExtLink href={url} style={{ fontSize: 12 }}>
      open the ask on GitHub
    </ExtLink>
  ) : (
    <ExtLink href={item.tracker.url} style={{ fontSize: 12 }}>
      open the issue
    </ExtLink>
  );
}
