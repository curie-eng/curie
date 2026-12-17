import type { ReactNode } from "react";
import { C } from "../tokens";
import { useOptionalTeam } from "../state/team";

// View heading follows the team prototype's 23px title and compact subtitle.
// `right` renders a trailing control (e.g. a CliHint) on the title row.
export function TeamEyebrow() {
  const team = useOptionalTeam()?.team;
  if (!team) return null;
  return <div data-testid="team-eyebrow" style={{ color: C.brand, fontFamily: C.mono, fontSize: 11, textTransform: "uppercase", letterSpacing: "0.08em", marginBottom: 8 }}>{`AI co-worker team · ${team.name}`}</div>;
}

export function SectionTitle({ title, sub, right, eyebrow }: { title: string; sub?: string; right?: ReactNode; eyebrow?: string }) {
  return (
    <div style={{ marginBottom: 20 }}>
      {eyebrow ? <div data-testid="section-eyebrow" style={{ color: C.brand, fontFamily: C.mono, fontSize: 11, textTransform: "uppercase", letterSpacing: "0.08em", marginBottom: 8 }}>{eyebrow}</div> : <TeamEyebrow />}
      <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
        <h1 style={{ fontSize: 23, fontWeight: 560, letterSpacing: "-0.035em", color: C.text, margin: "0 0 6px" }}>{title}</h1>
        {right ? <div style={{ marginLeft: "auto" }}>{right}</div> : null}
      </div>
      {sub ? <p style={{ fontSize: 13, lineHeight: 1.5, color: C.muted, margin: 0 }}>{sub}</p> : null}
    </div>
  );
}
