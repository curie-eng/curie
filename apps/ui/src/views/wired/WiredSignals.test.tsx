import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { WiredSignals } from "./WiredSignals";
import { getSignalCatalog, type SignalCatalog } from "../../api/client";

vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return { ...actual, getSignalCatalog: vi.fn() };
});

const CATALOG: SignalCatalog = {
  schema_version: "1",
  families: [
    {
      key: "tracker",
      name: "Tracker",
      description: "Tracker observations",
      signals: [],
    },
    {
      key: "ci",
      name: "CI",
      description: "CI observations",
      signals: [],
    },
  ],
  definitions: [
    {
      key: "tracker.issue_selected",
      family: "tracker",
      name: "Tracker issue selected",
      description: "A verified person selected an issue.",
      schema_version: "1",
      status: "implemented" as const,
      state: "selected",
      logical_work_key: "tracker-qualified issue identity",
      fields: [
        { name: "label", type: "string", meaning: "Label whose addition selected the issue.", required: true },
      ],
      sample: { label: "curie-factory" },
    },
  ],
  providers: [
    {
      provider_kind: "github",
      provider_name: "GitHub",
      signal_key: "tracker.issue_selected",
      schema_version: "1",
      status: "implemented" as const,
      adapter: "curie_api.forges.github.tracker",
      notes: "Verified label-add intake.",
    },
  ],
  provider_pairs: [],
};
CATALOG.provider_pairs = CATALOG.providers;

beforeEach(() => {
  vi.mocked(getSignalCatalog).mockResolvedValue(CATALOG as never);
});

afterEach(() => {
  vi.clearAllMocks();
});

function renderSignals() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <WiredSignals />
    </QueryClientProvider>,
  );
}

describe("WiredSignals", () => {
  it("shows only the implemented catalog pairs, fields and sample values", async () => {
    renderSignals();
    expect(await screen.findByRole("heading", { name: "Signals" })).toBeInTheDocument();
    expect(await screen.findByText("Tracker issue selected")).toBeInTheDocument();
    expect(screen.getAllByText("GitHub").length).toBeGreaterThan(0);
    expect(screen.getAllByText("tracker.issue_selected").length).toBeGreaterThan(0);
    expect(screen.getByText("label")).toBeInTheDocument();
    expect(screen.getByText("Label whose addition selected the issue.")).toBeInTheDocument();
    expect(screen.queryByText(/proposed/i)).not.toBeInTheDocument();
  });
});