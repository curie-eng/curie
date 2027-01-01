import type { ReactNode } from "react";
import { C } from "../tokens";
import { hoverBg } from "../lib/style";

export interface TableRow {
  key: string;
  cells: ReactNode[];
  onClick?: () => void;
  /** Left accent rail color (e.g. a failed trace), optional. */
  accent?: string;
}

// Grid-based table used by the fleet, versions, traces, and cost views. The
// design renders tables as CSS grids (not <table>) so column widths follow a
// gridTemplateColumns string; this primitive centralizes that pattern.
export function Table({
  columns,
  headers,
  rows,
  className,
}: {
  /** Names the table for a phone rule in styles.css that drops columns. */
  className?: string;
  columns: string;
  headers: string[];
  rows: TableRow[];
}) {
  // A row with an accent rail is inset from it. Every row and the header take the
  // same inset, or the header would not line up with the cells below it.
  const inset = {
    paddingLeft: rows.some((r) => r.accent) ? 12 : 0,
    borderLeft: "2px solid transparent",
  };
  return (
    <div className={className}>
      <div
        style={{
          ...inset,
          display: "grid",
          gridTemplateColumns: columns,
          gap: 12,
          paddingBottom: 12,
          fontSize: 12,
          color: C.muted,
          borderBottom: "1px solid " + C.border,
        }}
      >
        {headers.map((hdr, i) => (
          <div key={i}>{hdr}</div>
        ))}
      </div>
      {rows.map((r) => {
        const clickable = !!r.onClick;
        const base = {
          ...inset,
          display: "grid",
          gridTemplateColumns: columns,
          gap: 12,
          paddingTop: 13,
          paddingBottom: 13,
          paddingRight: 0,
          alignItems: "center",
          borderBottom: "1px solid " + C.border,
          background: "transparent",
          width: "100%",
          textAlign: "left" as const,
          color: C.text,
          fontSize: 13.5,
          borderLeft: "2px solid " + (r.accent ?? "transparent"),
        };
        if (!clickable) {
          return (
            <div key={r.key} style={base}>
              {r.cells.map((c, i) => (
                <div key={i} style={{ minWidth: 0 }}>
                  {c}
                </div>
              ))}
            </div>
          );
        }
        return (
          <button
            key={r.key}
            type="button"
            onClick={r.onClick}
            style={{ ...base, borderTop: 0, borderRight: 0, cursor: "pointer" }}
            {...hoverBg("transparent", C.hover)}
          >
            {r.cells.map((c, i) => (
              <div key={i} style={{ minWidth: 0 }}>
                {c}
              </div>
            ))}
          </button>
        );
      })}
    </div>
  );
}
