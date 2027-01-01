import { useQuery } from "@tanstack/react-query";
import { C } from "../../tokens";
import { Card, Chip } from "../../primitives";
import { getWorkItemCostSummary, type WorkItemCostSummary } from "../../api/client";

// Cost per merged pull request over the last 30 days (#6515). The card always
// covers everything the signed-in person can see: no agent or team filter is
// applied in the API or on the page (Decision 6).

const DAYS = 30;
// The card reads the whole request history, so refresh it less often than the
// live Work list and detail queries.
const COST_SUMMARY_REFETCH_MS = 5 * 60_000;

function usd(value: string | number | null | undefined): string {
  if (value == null) return "";
  const raw = typeof value === "number" ? String(value) : value.trim();
  if (!/^-?\d+(?:\.\d+)?$/.test(raw)) return "";
  const negative = raw.startsWith("-");
  const unsigned = negative ? raw.slice(1) : raw;
  const [whole, fraction = ""] = unsigned.split(".");
  const cents = (fraction + "00").slice(0, 2);
  let scaled = BigInt(whole) * BigInt(100) + BigInt(cents);
  // The API rounds with decimal ROUND_HALF_UP; match it instead of binary floats.
  if (fraction.length > 2 && Number(fraction[2]) >= 5) scaled += BigInt(1);
  const digits = scaled.toString().padStart(3, "0");
  const integer = digits.slice(0, -2).replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  return `${negative ? "-$" : "$"}${integer}.${digits.slice(-2)}`;
}

function summaryText(summary: WorkItemCostSummary): string {
  const tickets = summary.tickets;
  const pullRequests = summary.pull_requests;
  const merged = summary.merged_pull_requests;
  const incomplete = summary.incomplete_cost_tickets;
  const total = usd(summary.total_estimated_cost_usd);
  const average = usd(summary.average_per_merged_pull_request_usd);
  // "At least $0.00" says nothing. With no cost known at all, say that; with some
  // tickets known, the figure is what they cost so far.
  const zeroLooking = incomplete > 0 && total === "$0.00";
  const unknownTotal = zeroLooking && incomplete === tickets && Number(summary.total_estimated_cost_usd) === 0;
  const sentences: string[] = [];
  if (merged > 0 && average !== "" && average !== "$0.00") {
    sentences.push(
      `${incomplete > 0 ? "At least" : "About"} ${average} per merged pull request.`,
    );
  } else if (merged === 0) {
    sentences.push("No merged pull requests yet.");
  }
  const forTickets = `for ${tickets} ${tickets === 1 ? "ticket" : "tickets"}.`;
  sentences.push(
    unknownTotal
      ? `No cost is known yet ${forTickets}`
      : zeroLooking
        ? `${total} so far ${forTickets}`
        : `${incomplete > 0 ? "At least " : ""}${total} ${forTickets}`,
  );
  sentences.push(
    `${pullRequests} ${pullRequests === 1 ? "pull request" : "pull requests"}, ${merged} merged.`,
  );
  if (incomplete > 0 && !unknownTotal) {
    sentences.push(
      `${incomplete} ${incomplete === 1 ? "ticket has" : "tickets have"} incomplete cost.`,
    );
  }
  return sentences.join(" ");
}

export function CostPerMergedPullRequestCard() {
  const summary = useQuery({
    queryKey: ["work", "cost-summary", DAYS],
    queryFn: () => getWorkItemCostSummary(DAYS),
    refetchInterval: COST_SUMMARY_REFETCH_MS,
  });
  const summaryValue = summary.error
    ? "Cost is not available right now"
    : summary.data
      ? summaryText(summary.data)
      : summary.isPending && summary.fetchStatus !== "paused"
        ? "Loading cost…"
        : "Cost is not available right now";
  return (
    <div data-testid="work-cost-card">
      <Card style={{ padding: "14px 16px", marginBottom: 16 }}>
        <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
          <div
            style={{
              color: C.muted,
              fontSize: 11,
              textTransform: "uppercase",
              letterSpacing: ".04em",
            }}
          >
            Cost per merged pull request
          </div>
          <Chip>Estimated</Chip>
          <span style={{ color: C.muted, fontSize: 11 }}>
            Last {DAYS} days, all teams
          </span>
        </div>
        <div
          data-testid="work-cost-summary"
          style={{ marginTop: 6, fontSize: 13, color: C.text }}
        >
          {summaryValue}
        </div>
      </Card>
    </div>
  );
}
