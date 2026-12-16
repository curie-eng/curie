import { C } from "../tokens";
import { Dot } from "../primitives";
import { hoverBg } from "../lib/style";
import { useStore } from "../state/store";
import { useWired } from "../state/wired";
import type { Nav } from "../state/types";
import { useOptionalTeam } from "../state/team";

const ITEMS: [Nav, string][] = [
  ["overview", "Overview"],
  ["work", "Work"],
  ["observability", "Approvals"],
  ["autonomy", "Autonomy"],
  ["co-workers", "Co-workers"],
  ["team", "Team setup"],
  ["connections", "Connections"],
  ["memory", "Memory"],
  ["settings", "Settings"],
];

export function Sidebar() {
  const { state, dispatch } = useStore();
  const wired = useWired();
  const selection = useOptionalTeam();
  // The only real count is the agent list; evals/connections have no backend
  // count yet, so no fictional badges leak.
  const badges: Partial<Record<Nav, string | number>> = {
    "co-workers": selection?.team?.members.length || undefined,
  };
  return (
    <div
      className="app-sidebar"
      style={{
        width: 220,
        flexShrink: 0,
        background: C.sidebar,
        borderRight: "1px solid " + C.border,
        display: "flex",
        flexDirection: "column",
        padding: "16px 10px",
        position: "sticky",
        top: 0,
        alignSelf: "flex-start",
        height: "100vh",
      }}
    >
      <div style={{ display: "flex", alignItems: "center", gap: 8, padding: "4px 8px 16px" }}>
        <Dot color={C.brand} size={9} />
        <span style={{ fontSize: 16, fontWeight: 600, letterSpacing: -0.3 }}>Curie</span>
      </div>

      <button
        type="button"
        style={{
          display: "flex",
          alignItems: "center",
          gap: 8,
          width: "100%",
          textAlign: "left",
          background: C.card,
          border: "1px solid " + C.border,
          borderRadius: 8,
          padding: "8px 10px",
          cursor: "pointer",
          color: C.text,
          marginBottom: 14,
        }}
        {...hoverBg(C.card, C.hover)}
      >
        <div
          style={{
            width: 20,
            height: 20,
            borderRadius: 5,
            background: C.sel,
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            fontSize: 11,
            color: C.text2,
          }}
        >
          A
        </div>
        <div style={{ flex: 1, minWidth: 0 }}>
          <div style={{ fontSize: 13, fontWeight: 500, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>
            {wired.orgName}
          </div>
          <div style={{ fontSize: 11, color: C.muted }}>production</div>
        </div>
        <span style={{ color: C.muted, fontSize: 11 }}>⌄</span>
      </button>

      {selection ? (
        <div style={{ padding: "0 8px 14px" }}>
          <label htmlFor="team-switcher" style={{ display: "block", fontSize: 11, color: C.muted, marginBottom: 6 }}>AI co-worker team</label>
          <select
            id="team-switcher"
            aria-label="AI co-worker team"
            aria-invalid={Boolean(selection.error)}
            value={selection.selectedId ?? ""}
            onChange={(event) => selection.select(event.target.value)}
            style={{ width: "100%", background: C.card, border: "1px solid " + C.border, borderRadius: 7, color: C.text, padding: "8px" }}
          >
            {selection.teams.length === 0 ? <option value="">{selection.error ? "Could not load teams" : selection.loading ? "Loading teams…" : "No teams yet"}</option> : null}
            {selection.teams.map((team) => <option key={team.id} value={team.id}>{team.name}</option>)}
          </select>
          {selection.error ? <div role="alert" style={{ color: C.destructive, fontSize: 11, marginTop: 6 }}>Could not load teams. Try reloading.</div> : null}
        </div>
      ) : null}
      <nav className="app-nav" style={{ display: "flex", flexDirection: "column", gap: 2 }}>
        {ITEMS.map(([id, label]) => {
          const active = (state.nav === id ||
            (id === "work" && ["factory", "work-items"].includes(state.nav)) ||
            (id === "co-workers" && ["agents", "versions", "cost"].includes(state.nav))) && !state.agentDetail;
          const badge = badges[id];
          return (
            <button
              key={id}
              type="button"
              onClick={() => dispatch({ type: "go", nav: id })}
              aria-current={active ? "page" : undefined}
              style={{
                display: "flex",
                alignItems: "center",
                gap: 10,
                width: "100%",
                textAlign: "left",
                background: active ? C.hover : "transparent",
                border: "none",
                borderRadius: 7,
                padding: "7px 10px 7px 12px",
                cursor: "pointer",
                color: active ? C.text : C.text2,
                fontSize: 14,
                fontWeight: active ? 500 : 400,
                position: "relative",
                transition: "background .1s",
              }}
              {...(active ? {} : hoverBg("transparent", C.hover))}
            >
              {active ? (
                <span
                  style={{
                    position: "absolute",
                    left: 0,
                    top: 6,
                    bottom: 6,
                    width: 2.5,
                    borderRadius: 2,
                    background: C.brand,
                  }}
                />
              ) : null}
              <span style={{ flex: 1 }}>{label}</span>
              {badge ? (
                <span
                  style={{
                    fontSize: 11,
                    fontFamily: C.mono,
                    color: C.muted,
                    background: C.card,
                    border: "1px solid " + C.border,
                    borderRadius: 20,
                    padding: "0px 7px",
                    minWidth: 20,
                    textAlign: "center",
                  }}
                >
                  {badge}
                </span>
              ) : null}
            </button>
          );
        })}
      </nav>

      <div style={{ marginTop: "auto", padding: "8px", fontSize: 11, color: C.disabled, fontFamily: C.mono }}>
        v0 · open source
      </div>
    </div>
  );
}
