import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { App } from "../App";
import { StoreProvider, initialState, navForPath, reducer } from "./store";
import { WiredProvider } from "./wired";
import { getAgents, getConfig, listDeployments } from "../api/client";
import type { Nav } from "./types";

// The Observability page (Traces, Metrics, Logs, Approvals, Usage, Cost) was
// removed from the console. A saved route or history entry that still names it
// must land on Overview, never on a blank page or an error.

vi.mock("../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api/client")>();
  return { ...actual, getAgents: vi.fn(), getConfig: vi.fn(), listDeployments: vi.fn() };
});

const REMOVED = "observability" as unknown as Nav;

beforeEach(() => {
  vi.mocked(getAgents).mockResolvedValue([]);
  vi.mocked(getConfig).mockResolvedValue({ org_name: "Globex Corporation" });
  vi.mocked(listDeployments).mockResolvedValue([]);
});

afterEach(() => {
  window.history.replaceState(null, "", "/");
  vi.clearAllMocks();
});

describe("removed route: Observability", () => {
  it("a deep link path falls back to Overview", () => {
    for (const path of ["/observability", "/observability/traces", "/traces", "/logs", "/cost", "/approvals"]) {
      expect(navForPath(path)).toBe("overview");
    }
  });

  it("a saved history entry naming it opens Overview on first paint", () => {
    window.history.replaceState({ nav: "observability" }, "", "/");
    expect(initialState().nav).toBe("overview");
  });

  it("a Back or Forward move to a history entry naming it lands on Overview", () => {
    const s = reducer(
      { ...initialState(), nav: "agents" },
      { type: "locate", pathname: "/", nav: REMOVED },
    );
    expect(s.nav).toBe("overview");
  });

  it("a saved route renders the Overview page with only Overview marked current", async () => {
    window.history.replaceState({ nav: "observability" }, "", "/");
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={client}>
        <StoreProvider>
          <WiredProvider>
            <App />
          </WiredProvider>
        </StoreProvider>
      </QueryClientProvider>,
    );
    expect(await screen.findByText("Welcome to Curie")).toBeInTheDocument();
    const nav = screen.getByRole("navigation");
    await waitFor(() => expect(within(nav).getByText("Overview").closest("button")).toHaveAttribute("aria-current", "page"));
    expect(screen.queryByText(/OpenTelemetry traces/)).toBeNull();
  });
});
