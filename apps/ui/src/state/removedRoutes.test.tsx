import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { App } from "../App";
import { initialState, navForPath, reducer } from "./store";
import { ConsoleSessionGate } from "./session";
import { WiredProvider } from "./wired";
import { getAgents, getConfig, getConsoleSession, listApprovals, listCoworkerTeams, listDeployments } from "../api/client";
import type { Nav } from "./types";

// The Traces, Logs, Metrics and Usage views were removed from the console. The
// old Observability page now opens as Approvals under
// the same nav key, so a saved entry that named it lands there. Any other removed
// route has no page and must land on Overview, never on a blank page or an error.

vi.mock("../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api/client")>();
  return { ...actual, getAgents: vi.fn(), getConfig: vi.fn(), listDeployments: vi.fn(), listApprovals: vi.fn(), listCoworkerTeams: vi.fn(), getConsoleSession: vi.fn() };
});

const GONE = ["traces", "logs", "metrics", "usage"].map((n) => n as unknown as Nav);

beforeEach(() => {
  vi.mocked(getAgents).mockResolvedValue([]);
  vi.mocked(getConfig).mockResolvedValue({ org_name: "Globex Corporation" });
  vi.mocked(listDeployments).mockResolvedValue([]);
  vi.mocked(listApprovals).mockResolvedValue([]);
  vi.mocked(listCoworkerTeams).mockResolvedValue([]);
  vi.mocked(getConsoleSession).mockResolvedValue({
    subject: "U0AUTHENTICATED",
    expires_at: "2026-07-24T12:00:00+00:00",
    kind: "operator",
    principal: null,
  });
});

afterEach(() => {
  window.history.replaceState(null, "", "/");
  vi.clearAllMocks();
});

function renderApp() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <ConsoleSessionGate>
        <WiredProvider>
          <App />
        </WiredProvider>
      </ConsoleSessionGate>
    </QueryClientProvider>,
  );
}

describe("removed routes: Traces, Logs, Metrics, Usage", () => {
  it("a deep link path falls back to Overview", () => {
    for (const path of ["/traces", "/logs", "/metrics", "/usage", "/observability/traces"]) {
      expect(navForPath(path)).toBe("overview");
    }
  });

  it("a saved history entry naming a removed view opens Overview on first paint", () => {
    for (const nav of GONE) {
      window.history.replaceState({ nav }, "", "/");
      expect(initialState().nav).toBe("overview");
    }
  });

  it("a Back or Forward move to a history entry naming a removed view lands on Overview", () => {
    for (const nav of GONE) {
      const s = reducer({ ...initialState(), nav: "agents" }, { type: "locate", pathname: "/", nav });
      expect(s.nav).toBe("overview");
    }
  });

  it("a saved route naming a removed view renders Overview with only Overview marked current", async () => {
    window.history.replaceState({ nav: "traces" }, "", "/");
    renderApp();
    expect(await screen.findByText(/No co-worker team yet/)).toBeInTheDocument();
    const nav = screen.getByRole("navigation");
    await waitFor(() => expect(within(nav).getByText("Overview").closest("button")).toHaveAttribute("aria-current", "page"));
    expect(screen.queryByText(/OpenTelemetry traces/)).toBeNull();
  });
});

describe("the old Observability nav key", () => {
  it("a saved history entry that names it opens the Approvals page", async () => {
    window.history.replaceState({ nav: "observability" }, "", "/");
    expect(initialState().nav).toBe("observability");
    renderApp();
    const nav = await screen.findByRole("navigation");
    await waitFor(() => expect(within(nav).getByText("Approvals").closest("button")).toHaveAttribute("aria-current", "page"));
    expect(await screen.findByText(/Review and resolve durable requests/)).toBeInTheDocument();
    expect(screen.queryByText(/OpenTelemetry traces/)).toBeNull();
  });

  it("the page keeps approvals and does not expose agent cost at team level", async () => {
    window.history.replaceState({ nav: "observability" }, "", "/");
    renderApp();
    await screen.findByText(/Review and resolve durable requests/);
    const main = document.querySelector(".app-main") as HTMLElement;
    const tabs = within(main).getAllByRole("button").map((b) => b.textContent);
    for (const gone of ["Traces", "Metrics", "Logs", "Usage"]) expect(tabs).not.toContain(gone);
    expect(within(main).getByText("Approvals")).toBeInTheDocument();
    expect(tabs).not.toContain("Cost");
  });
});

describe("the Work and Team setup views are navigable", () => {
  it.each(["work", "team"] as const)("a saved history entry naming %s opens it on first paint", (nav) => {
    window.history.replaceState({ nav }, "", "/");
    expect(initialState().nav).toBe(nav);
  });

  it.each(["work", "team"] as const)("a Back or Forward move to an entry naming %s lands on it", (nav) => {
    const s = reducer({ ...initialState(), nav: "agents" }, { type: "locate", pathname: "/", nav });
    expect(s.nav).toBe(nav);
  });

  it("the legacy work-items id still opens the Coworker page on its Work items tab", () => {
    window.history.replaceState({ nav: "work-items" }, "", "/");
    const s = initialState();
    expect(s.nav).toBe("factory");
    expect(s.factoryTab).toBe("work-items");
  });

  it("a saved entry naming team renders the Team setup page with only Team setup current", async () => {
    window.history.replaceState({ nav: "team" }, "", "/");
    renderApp();
    expect(await screen.findByTestId("team-setup")).toBeInTheDocument();
    const nav = screen.getByRole("navigation");
    await waitFor(() => expect(within(nav).getByText("Team setup").closest("button")).toHaveAttribute("aria-current", "page"));
    expect(within(nav).getByText("Work").closest("button")).not.toHaveAttribute("aria-current", "page");
  });
});
