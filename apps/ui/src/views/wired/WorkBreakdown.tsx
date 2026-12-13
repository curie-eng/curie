import type { ReactNode } from "react";
import { C } from "../../tokens";
import { Card } from "../../primitives";
import type { WorkItemOutcome } from "../../api/client";
import { WORK_STATUSES, countByStatus, countByTrigger, triggerLabel } from "./workStatus";

// The Work view's breakdown cards. Each is its own small component so a later
// breakdown by work type can replace one without touching the others.

function Bars({ testId, rows, total }: { testId: string; rows: { label: string; count: number }[]; total: number }) {
  return (
    <div data-testid={testId}>
      {rows.map((row) => (
        <div key={row.label} style={{ display: "flex", alignItems: "center", gap: 10, padding: "4px 0", fontSize: 12 }}>
          <span style={{ width: 130, color: C.text2 }}>{row.label}</span>
          <span aria-hidden="true" style={{ flex: 1, height: 6, background: C.borderStrong, borderRadius: 3 }}>
            <span
              style={{
                display: "block",
                height: 6,
                borderRadius: 3,
                background: C.brand,
                width: total > 0 ? `${(row.count / total) * 100}%` : 0,
              }}
            />
          </span>
          <span style={{ fontFamily: C.mono, color: C.muted, width: 28, textAlign: "right" }}>{row.count}</span>
        </div>
      ))}
    </div>
  );
}

function Panel({ title, children }: { title: string; children: ReactNode }) {
  return (
    <Card style={{ padding: "14px 16px" }}>
      <div style={{ fontSize: 11, color: C.muted, marginBottom: 8 }}>{title}</div>
      {children}
    </Card>
  );
}

export function TriggerBreakdown({ items }: { items: WorkItemOutcome[] }) {
  const rows = countByTrigger(items).map((r) => ({ label: triggerLabel(r.key), count: r.count }));
  return (
    <Panel title="By trigger">
      {rows.length === 0 ? (
        <span style={{ fontSize: 12, color: C.muted }}>No work items yet.</span>
      ) : (
        <Bars testId="work-breakdown-trigger" rows={rows} total={items.length} />
      )}
    </Panel>
  );
}

export function StatusBreakdown({ items }: { items: WorkItemOutcome[] }) {
  const labels = new Map(WORK_STATUSES.map((s) => [s.id, s.label]));
  const rows = countByStatus(items).map((r) => ({ label: labels.get(r.key) ?? r.key, count: r.count }));
  return (
    <Panel title="By status">
      <Bars testId="work-breakdown-status" rows={rows} total={items.length} />
    </Panel>
  );
}

export function WorkTypesCard() {
  return (
    <Panel title="Work types">
      <div data-testid="work-types-card" style={{ fontSize: 13, color: C.text }}>
        Work types: not recorded
      </div>
      <div style={{ fontSize: 12, color: C.muted, marginTop: 4 }}>
        Every item is an implementation run, so there is nothing to break down by type yet.
      </div>
    </Panel>
  );
}

export function NotAvailableYet() {
  return (
    <details data-testid="work-not-available" style={{ marginTop: 16, fontSize: 12, color: C.text2 }}>
      <summary style={{ cursor: "pointer", color: C.muted }}>Not available yet</summary>
      <ul style={{ margin: "8px 0 0", paddingLeft: 18, lineHeight: 1.7 }}>
        <li>Autonomy level at the time an item was taken on</li>
        <li>Human time spent on an item</li>
        <li>How many questions an item asked</li>
        <li>Whether a delivered pull request was accepted</li>
        <li>Whether a merged change was later reverted</li>
      </ul>
    </details>
  );
}
