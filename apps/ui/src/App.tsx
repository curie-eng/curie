import { lazy, Suspense } from "react";
import { C } from "./tokens";
import { useStore } from "./state/store";
import { Sidebar } from "./components/Sidebar";
import { Topbar, DevBanner } from "./components/Topbar";
import { ModalHost } from "./components/ModalHost";
import { Confetti } from "./components/Confetti";
import { Notice, Toast } from "./primitives";
import { TeamProvider } from "./state/team";
import { TeamOverview, TeamConnections, TeamMemory } from "./views/wired/TeamPages";


const Observability = lazy(() =>
  import("./views/Observability").then((m) => ({ default: m.Observability })),
);
const WiredAgents = lazy(() =>
  import("./views/wired/WiredAgents").then((m) => ({ default: m.WiredAgents })),
);
const WiredAgentDetail = lazy(() =>
  import("./views/wired/WiredAgentDetail").then((m) => ({ default: m.WiredAgentDetail })),
);
const WiredFactory = lazy(() =>
  import("./views/wired/WiredFactory").then((m) => ({ default: m.WiredFactory })),
);
const WiredWork = lazy(() =>
  import("./views/wired/WiredWork").then((m) => ({ default: m.WiredWork })),
);
const WiredSignals = lazy(() =>
  import("./views/wired/WiredSignals").then((m) => ({ default: m.WiredSignals })),
);
const WiredTeamSetup = lazy(() =>
  import("./views/wired/WiredTeamSetup").then((m) => ({ default: m.WiredTeamSetup })),
);
const WiredSettings = lazy(() =>
  import("./views/wired/WiredStubs").then((m) => ({ default: m.WiredSettings })),
);
const WiredEvals = lazy(() =>
  import("./views/wired/WiredEvals").then((m) => ({ default: m.WiredEvals })),
);
const WiredVersions = lazy(() =>
  import("./views/wired/WiredVersions").then((m) => ({ default: m.WiredVersions })),
);
const RealCost = lazy(() =>
  import("./views/obs/RealCost").then((m) => ({ default: m.RealCost })),
);

// The console is always backed by the live API. Each nav renders its
// backend-driven view; views that are not wired yet render an honest
// "Coming Soon" stub rather than demo data. Overview stays eager so the
// landing path does not wait on a view chunk; every other view is a
// separate async chunk behind the single Suspense boundary below.
function Main() {
  const { state } = useStore();
  if (state.agentDetail) return <WiredAgentDetail />;
  switch (state.nav) {
    case "overview":
      return <TeamOverview />;
    case "agents":
      return <WiredAgents />;
    case "work-items":
    case "factory":
      return <WiredFactory />;
    case "work":
      return <WiredWork />;
    case "signals":
      return <WiredSignals />;
    case "autonomy":
      return <WiredTeamSetup mode="autonomy" />;
    case "co-workers":
      return <WiredTeamSetup mode="coworkers" />;
    case "cost":
      return <><h1 style={{ fontSize: 23, margin: "0 0 18px" }}>Co-worker costs</h1><RealCost /></>;
    case "team":
      return <WiredTeamSetup />;
    case "memory":
      return <TeamMemory />;
    case "communication":
      return <TeamConnections />;
    case "evals":
      return <WiredEvals />;
    case "observability":
      return <Observability />;
    case "versions":
      return <WiredVersions />;
    case "connections":
      return <TeamConnections />;
    case "settings":
      return <WiredSettings />;
    default:
      return <TeamOverview />;
  }
}

export function App() {
  const { envDev } = useStore();
  return (
    <TeamProvider>
    <div style={{ fontFamily: C.sans, color: C.text, minHeight: "100vh", background: C.page }}>
      <div className="app-shell" style={{ display: "flex", minHeight: "100vh" }}>
        <Sidebar />
        <div style={{ flex: 1, minWidth: 0, display: "flex", flexDirection: "column" }}>
          <Topbar />
          {envDev ? <DevBanner /> : null}
          <div className="app-main" style={{ flex: 1, padding: "28px 36px", maxWidth: 1280, width: "100%", margin: "0 auto" }}>
            <Suspense fallback={<Notice>Loading…</Notice>}>
              <Main />
            </Suspense>
          </div>
        </div>
      </div>
      <ModalHost />
      <Toast />
      <Confetti />
    </div>
    </TeamProvider>
  );
}
