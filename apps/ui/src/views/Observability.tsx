import { lazy } from "react";
import { SectionTitle, Tabs } from "../primitives";
import { useStore } from "../state/store";
import type { ObsTab } from "../state/types";

const RealCost = lazy(() =>
  import("./obs/RealCost").then((m) => ({ default: m.RealCost })),
);
const RealApprovals = lazy(() =>
  import("./obs/RealApprovals").then((m) => ({ default: m.RealApprovals })),
);

const TABS: [ObsTab, string][] = [
  ["approvals", "Approvals"],
  ["cost", "Cost"],
];

// The sidebar's Approvals page: durable approvals, and per-agent cost, budget
// and the kill switch. The nav key stays "observability" so a saved history
// entry from before the Traces, Logs, Metrics and Usage views were removed
// still opens this page.
export function Observability() {
  const { state, dispatch } = useStore();
  const tab = state.obsTab;
  return (
    <div>
      <SectionTitle
        title="Approvals"
        sub="Resolve durable approvals, and watch per-agent cost with its budget and kill switch."
      />
      <Tabs
        tabs={TABS}
        active={tab}
        onSelect={(id) => dispatch({ type: "setObsTab", tab: id })}
      />
      {tab === "cost" ? <RealCost /> : <RealApprovals />}
    </div>
  );
}
