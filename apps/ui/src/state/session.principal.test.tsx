import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ConsoleSessionGate, useConsoleSession } from "./session";
import { ApiError, EXPECTED_PRINCIPAL_HEADER, createAgent, setExpectedPrincipal } from "../api/client";

// The gate names the identity every write acts as, and a write the API refuses
// because the shared cookie now names someone else
// (apps/api/src/curie_api/expected_principal.py, 409
// "expected_principal_mismatch") is dropped and makes the gate re-probe. The
// gate runs through the real client over a stubbed `fetch`. The re-probe then
// finds the cookie's new owner, and the gate remounts as that identity.

const EXPIRES_AT = "2026-07-24T12:00:00+00:00";
const SESSION_401 = { detail: "missing, invalid, or expired console session" };

function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

const operator = (subject: string) => () => json(200, { kind: "operator", subject, expires_at: EXPIRES_AT, principal: null });

type Handler = (init: RequestInit) => Response;

let routes: Record<string, Handler>;
let fetchMock: ReturnType<typeof vi.fn>;

function calls(method: string, path: string): RequestInit[] {
  return fetchMock.mock.calls
    .filter(([u, init]) => u === path && ((init as RequestInit | undefined)?.method ?? "GET").toUpperCase() === method)
    .map(([, init]) => (init ?? {}) as RequestInit);
}

beforeEach(() => {
  routes = {};
  fetchMock = vi.fn((input: string, init: RequestInit = {}) => {
    const handler = routes[`${(init.method ?? "GET").toUpperCase()} ${input}`];
    return Promise.resolve(handler ? handler(init) : json(404, { detail: "Not Found" }));
  });
  vi.stubGlobal("fetch", fetchMock);
});

afterEach(() => {
  setExpectedPrincipal(null);
  vi.unstubAllGlobals();
});

// A console form that submits one real write through the client.
function AgentForm() {
  const session = useConsoleSession();
  const [result, setResult] = useState<string | null>(null);
  const submit = () => {
    createAgent({ name: "deal-desk", channel: { kind: "slack", address: "C0EXAMPLE1" } }).then(
      () => setResult("created"),
      (e: unknown) => setResult(`failed ${e instanceof ApiError ? e.status : "?"}`),
    );
  };
  return (
    <div>
      <span data-testid="whoami">{session.subject}</span>
      <button type="button" onClick={submit}>
        create agent
      </button>
      {result ? <span data-testid="form-result">{result}</span> : null}
    </div>
  );
}

function renderGate() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={queryClient}>
      <ConsoleSessionGate>
        <AgentForm />
      </ConsoleSessionGate>
    </QueryClientProvider>,
  );
}

describe("ConsoleSessionGate: expected principal", () => {
  it("sends the write once as the probed identity, drops it on refusal, re-probes and remounts as the new owner", async () => {
    routes["GET /api/console/session"] = operator("U0EXAMPLEA");
    renderGate();
    expect(await screen.findByTestId("whoami")).toHaveTextContent("U0EXAMPLEA");
    expect(calls("GET", "/api/console/session")).toHaveLength(1);

    // Another tab signs in as B: the cookie is B's from now on.
    routes["GET /api/console/session"] = operator("U0EXAMPLEB");
    routes["POST /api/agents"] = (init) =>
      new Headers(init.headers).get(EXPECTED_PRINCIPAL_HEADER) === "operator%3AU0EXAMPLEB"
        ? json(201, { id: "a1", name: "deal-desk" })
        : json(409, { detail: "expected_principal_mismatch" });
    await userEvent.click(screen.getByRole("button", { name: "create agent" }));

    // The refusal re-probes, and the gate remounts the console as B, dropping
    // A's form and its pending result.
    await waitFor(() => expect(calls("GET", "/api/console/session")).toHaveLength(2));
    await waitFor(() => expect(screen.getByTestId("whoami")).toHaveTextContent("U0EXAMPLEB"));
    const writes = calls("POST", "/api/agents");
    expect(writes).toHaveLength(1);
    expect(new Headers(writes[0].headers).get(EXPECTED_PRINCIPAL_HEADER)).toBe("operator%3AU0EXAMPLEA");
    // Nothing retried A's write as B.
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(calls("POST", "/api/agents")).toHaveLength(1);

    // A write made on the remounted console names B and goes through.
    await userEvent.click(screen.getByRole("button", { name: "create agent" }));
    expect(await screen.findByTestId("form-result")).toHaveTextContent("created");
    const second = calls("POST", "/api/agents")[1];
    expect(new Headers(second.headers).get(EXPECTED_PRINCIPAL_HEADER)).toBe("operator%3AU0EXAMPLEB");
  });

  it("names the exchanged identity from the login screen before the first write", async () => {
    routes["GET /api/console/session"] = () => json(401, SESSION_401);
    routes["POST /api/console/session"] = operator("U0EXAMPLEB");
    routes["POST /api/agents"] = () => json(201, { id: "a1", name: "deal-desk" });
    renderGate();

    await userEvent.type(await screen.findByLabelText("login code"), "one-time-example-code");
    await userEvent.click(screen.getByTestId("console-login-submit"));
    expect(await screen.findByTestId("whoami")).toHaveTextContent("U0EXAMPLEB");
    await userEvent.click(screen.getByRole("button", { name: "create agent" }));

    expect(await screen.findByTestId("form-result")).toHaveTextContent("created");
    const [write] = calls("POST", "/api/agents");
    expect(new Headers(write.headers).get(EXPECTED_PRINCIPAL_HEADER)).toBe("operator%3AU0EXAMPLEB");
  });
});
