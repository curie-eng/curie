import { lazy } from "react";
import { SectionTitle } from "../primitives";

const RealApprovals = lazy(() =>
  import("./obs/RealApprovals").then((m) => ({ default: m.RealApprovals })),
);

// The Work area's Approvals page. The nav key stays "observability" so a saved history
// entry from before the Traces, Logs, Metrics and Usage views were removed
// still opens this page.
export function Observability() {
  return (
    <div>
      <SectionTitle
        title="Approvals"
        sub="Review and resolve durable requests from co-workers."
      />
      <RealApprovals />
    </div>
  );
}
