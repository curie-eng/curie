import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { ReactNode } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ConsoleSessionGate, useConsoleSession } from "./session";
import { useStore } from "./store";
import { WiredProvider } from "./wired";
import { getAgents } from "../api/client";
import { Toast } from "../primitives";
import { RealLogs } from "../views/obs/RealLogs";
import { WiredSettings } from "../views/wired/WiredStubs";

// The client store belongs to one signed-in identity. When another tab swaps the
// shared session cookie and this tab adopts the new identity, nothing the old
// identity put in the store (a logs prefill, a toast from a write that settles
// late) may reach the new one. The tree mirrors main.tsx, over a stubbed fetch.

const EXPIRES_AT = "2026-07-24T12:00:00+00:00";
const principal = (id: string, name: string) => ({
  subject: `principal:${id}`,
  expires_at: EXPIRES_AT,
  kind: "principal",
  principal: { id, display_name: name, email: `${id}@example.com` },
});
const ALICE = principal("p1", "Alice Example");
const BOB = principal("p2", "Bob Example");

function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

type Handler = (init: RequestInit) => Response | Promise<Response>;
let routes: Record<string, Handler>;
let fetchMock: ReturnType<typeof vi.fn>;

beforeEach(() => {
  routes = {
    "GET /api/console/session": () => json(200, ALICE),
    "GET /api/agents": () => json(200, []),
    "GET /api/config": () => json(200, { org_name: "Acme" }),
  };
  fetchMock = vi.fn((input: string, init: RequestInit = {}) => {
    const handler = routes[`${(init.method ?? "GET").toUpperCase()} ${input.split("?")[0]}`];
    return Promise.resolve(handler ? handler(init) : json(404, { detail: "Not Found" }));
  });
  vi.stubGlobal("fetch", fetchMock);
});

afterEach(() => {
  vi.unstubAllGlobals();
  window.history.pushState({}, "", "/");
});

function Whoami() {
  return <span data-testid="whoami">{useConsoleSession().subject}</span>;
}

function mount(children: ReactNode) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } } });
  return render(
    <QueryClientProvider client={queryClient}>
      <ConsoleSessionGate>
        <WiredProvider>
          <Whoami />
          {children}
          <Toast />
        </WiredProvider>
      </ConsoleSessionGate>
    </QueryClientProvider>,
  );
}

// Another tab signs in as Bob. This tab's next protected call is refused, its
// re-probe sees Bob, and it adopts him.
async function swapToBob() {
  routes["GET /api/console/session"] = () => json(200, BOB);
  routes["GET /api/agents"] = () => json(401, { detail: "missing or invalid credential" });
  await act(async () => {
    await getAgents().catch(() => undefined);
  });
  routes["GET /api/agents"] = () => json(200, []);
  await waitFor(() => expect(screen.getByTestId("whoami")).toHaveTextContent(BOB.subject));
}

function ViewSandboxLogs() {
  const { dispatch } = useStore();
  return (
    <button type="button" onClick={() => dispatch({ type: "openLogs", sandboxId: "sbx-alice" })}>
      View sandbox logs
    </button>
  );
}

describe("ConsoleSessionGate: the client store across identities", () => {
  it("does not carry the old identity's sandbox logs prefill into the new identity's pod dropdown", async () => {
    routes["GET /api/observability/runners"] = () => json(200, { namespace: "curie", pods: ["pod-alice"] });
    mount(
      <>
        <ViewSandboxLogs />
        <RealLogs />
      </>,
    );
    await waitFor(() => expect(screen.getByTestId("whoami")).toHaveTextContent(ALICE.subject));
    const options = () =>
      Array.from((screen.getByTestId("logs-pod-select") as HTMLSelectElement).options).map((o) => o.value);

    await userEvent.click(screen.getByRole("button", { name: "View sandbox logs" }));
    await waitFor(() => expect(options()).toContain("sbx-alice"));

    routes["GET /api/observability/runners"] = () => json(200, { namespace: "curie", pods: ["pod-bob"] });
    await swapToBob();

    await waitFor(() => expect(options()).toContain("pod-bob"));
    expect(options()).not.toContain("sbx-alice");
  });

  it("does not show the new identity a toast from the old identity's write that settles late", async () => {
    window.history.pushState({}, "", "/settings/claude-plan");
    const absent = {
      state: "absent",
      generation: null,
      version: null,
      teardown: { pending_runtimes: 0, pending_custody_cleanup: 0 },
    };
    routes["GET /api/personal-claude/enrollment"] = () => json(200, absent);
    let settle!: (r: Response) => void;
    routes["PUT /api/personal-claude/enrollment"] = () => new Promise<Response>((r) => (settle = r));
    mount(<WiredSettings />);

    expect(await screen.findByTestId("claude-plan-status")).toHaveTextContent("Not connected");
    await userEvent.type(screen.getByTestId("claude-plan-token"), "sk-ant-oat01-alice-token-0123456789");
    await userEvent.click(screen.getByTestId("claude-plan-write"));
    await waitFor(() => expect(settle).toBeTypeOf("function"));

    await swapToBob();
    expect(await screen.findByTestId("claude-plan-status")).toHaveTextContent("Not connected");

    // Alice's enrollment completes now, after the tab became Bob's.
    await act(async () => {
      settle(json(200, { ...absent, state: "active", generation: 1, version: 1 }));
      await new Promise((r) => setTimeout(r, 50));
    });
    expect(screen.queryByRole("status")).toBeNull();
    expect(document.body).not.toHaveTextContent("Claude plan connected");
  });
});
