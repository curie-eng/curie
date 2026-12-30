import type { ReactNode } from "react";
import { C } from "../../tokens";
import { Card } from "../../primitives";
import type { WorkItemOutcome } from "../../api/client";
import { WORK_STATUSES, countByStatus, countByTrigger, triggerLabel } from "./workStatus";

// The Work view's breakdown cards. Items that carry a work type are counted by
// work type; the by trigger and by status cards cover only the items that carry
// none, and are not rendered when every item is typed.

export function isTyped(item: Pick<WorkItemOutcome, "work_type">): boolean {
  return item.work_type != null;
}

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

const UNTYPED_NOTE = " (no work type)";

export function TriggerBreakdown({ items, untypedOnly = false }: { items: WorkItemOutcome[]; untypedOnly?: boolean }) {
  const rows = countByTrigger(items).map((r) => ({ label: triggerLabel(r.key), count: r.count }));
  return (
    <Panel title={"By trigger" + (untypedOnly ? UNTYPED_NOTE : "")}>
      {rows.length === 0 ? (
        <span style={{ fontSize: 12, color: C.muted }}>No work items yet.</span>
      ) : (
        <Bars testId="work-breakdown-trigger" rows={rows} total={items.length} />
      )}
    </Panel>
  );
}

export function StatusBreakdown({ items, untypedOnly = false }: { items: WorkItemOutcome[]; untypedOnly?: boolean }) {
  const labels = new Map(WORK_STATUSES.map((s) => [s.id, s.label]));
  const rows = countByStatus(items).map((r) => ({ label: labels.get(r.key) ?? r.key, count: r.count }));
  return (
    <Panel title={"By status" + (untypedOnly ? UNTYPED_NOTE : "")}>
      <Bars testId="work-breakdown-status" rows={rows} total={items.length} />
    </Panel>
  );
}

// One row per work type, counted from the typed items the API returned. The
// name is the API's own; two types with the same name stay two rows.
export function WorkTypeBreakdown({ items }: { items: WorkItemOutcome[] }) {
  const byId = new Map<string, { label: string; count: number }>();
  for (const item of items) {
    if (!item.work_type) continue;
    const row = byId.get(item.work_type.id) ?? { label: item.work_type.name, count: 0 };
    row.count += 1;
    byId.set(item.work_type.id, row);
  }
  const rows = [...byId.values()].sort((a, b) => b.count - a.count || a.label.localeCompare(b.label));
  return (
    <Panel title="By work type">
      <Bars testId="work-breakdown-type" rows={rows} total={items.length} />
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
        These work items do not have a recorded work type, so there is nothing to break down by type yet.
      </div>
    </Panel>
  );
}

export function NotAvailableYet() {
  return (
    <details data-testid="work-not-available" style={{ marginTop: 16, fontSize: 12, color: C.text2 }}>
      <summary style={{ cursor: "pointer", color: C.muted }}>Not available yet</summary>
      <ul style={{ margin: "8px 0 0", paddingLeft: 18, lineHeight: 1.7 }}>
        <li>Human time spent on an item</li>
        <li>How many questions an item asked</li>
        <li>Whether a delivered pull request was accepted</li>
        <li>Whether a merged change was later reverted</li>
      </ul>
    </details>
  );
}
