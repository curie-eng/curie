import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ApiError,
  EXPECTED_PRINCIPAL_HEADER,
  createAgent,
  deleteAgent,
  exchangeConsoleLoginCode,
  getAgents,
  logoutConsoleSession,
  onUnauthorized,
  principalIdentity,
  setExpectedPrincipal,
  type AgentCreate,
} from "./client";

// Every write names the identity this tab was rendered for, so the API can
// refuse it when another tab's sign-in swapped the shared cookie
// (apps/api/src/curie_api/expected_principal.py). Bodies mirror that module's
// 409 refusals verbatim.

const EXPIRES_AT = "2026-07-24T12:00:00+00:00";
const AGENT: AgentCreate = { name: "deal-desk", channel: { kind: "slack", address: "C0EXAMPLE1" } };

function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

function stubFetch(response: () => Response) {
  const fetchMock = vi.fn((_input: string, _init?: RequestInit) => Promise.resolve(response()));
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

function sent(fetchMock: ReturnType<typeof stubFetch>, index = 0): Headers {
  return new Headers(fetchMock.mock.calls[index][1]?.headers);
}

const unsubscribers: Array<() => void> = [];

afterEach(() => {
  setExpectedPrincipal(null);
  vi.unstubAllGlobals();
  while (unsubscribers.length) unsubscribers.pop()?.();
});

describe("principalIdentity", () => {
  it("names an operator and a principal session the way the API compares them", () => {
    expect(principalIdentity({ kind: "operator", subject: "U0EXAMPLEA", expires_at: EXPIRES_AT, principal: null })).toBe(
      "operator:U0EXAMPLEA",
    );
    expect(
      principalIdentity({
        kind: "principal",
        subject: "principal:2f1c",
        expires_at: EXPIRES_AT,
        principal: { id: "2f1c", display_name: "Acme Owner", email: null },
      }),
    ).toBe("principal:principal:2f1c");
  });
});

describe("the expected principal header", () => {
  it("rides every write percent-encoded and keeps the caller's headers", async () => {
    setExpectedPrincipal("operator:Zoë 東京");
    const fetchMock = stubFetch(() => json(201, { id: "a1", name: "deal-desk" }));

    await createAgent(AGENT);
    await deleteAgent("a1");

    const post = sent(fetchMock, 0);
    expect(post.get(EXPECTED_PRINCIPAL_HEADER)).toBe(encodeURIComponent("operator:Zoë 東京"));
    expect(post.get("Content-Type")).toBe("application/json");
    expect(fetchMock.mock.calls[0][1]?.credentials).toBe("same-origin");
    expect(sent(fetchMock, 1).get(EXPECTED_PRINCIPAL_HEADER)).toBe(encodeURIComponent("operator:Zoë 東京"));
  });

  it("is not sent on a read", async () => {
    setExpectedPrincipal("operator:U0EXAMPLEA");
    const fetchMock = stubFetch(() => json(200, []));

    await getAgents();

    expect(sent(fetchMock).has(EXPECTED_PRINCIPAL_HEADER)).toBe(false);
  });

  it("is not sent before the gate names an identity", async () => {
    const fetchMock = stubFetch(() => json(201, { id: "a1", name: "deal-desk" }));

    await createAgent(AGENT);

    expect(sent(fetchMock).has(EXPECTED_PRINCIPAL_HEADER)).toBe(false);
  });

  it("is not sent on the login exchange, which replaces the cookie", async () => {
    setExpectedPrincipal("operator:U0EXAMPLEA");
    const fetchMock = stubFetch(() => json(200, { kind: "operator", subject: "U0EXAMPLEB", expires_at: EXPIRES_AT }));

    await exchangeConsoleLoginCode("code");

    expect(sent(fetchMock).has(EXPECTED_PRINCIPAL_HEADER)).toBe(false);
  });

  it("rides logout, and a refused logout re-probes instead of signing out", async () => {
    setExpectedPrincipal("operator:U0EXAMPLEA");
    const notified = vi.fn();
    unsubscribers.push(onUnauthorized(notified));
    const fetchMock = stubFetch(() => json(409, { detail: "expected_principal_mismatch" }));

    expect(await logoutConsoleSession()).toBe(false);

    expect(sent(fetchMock).get(EXPECTED_PRINCIPAL_HEADER)).toBe("operator%3AU0EXAMPLEA");
    expect(notified).toHaveBeenCalledTimes(1);
  });

  it("turns a refusal into the unauthorized notice while the caller still sees the 409", async () => {
    setExpectedPrincipal("operator:U0EXAMPLEA");
    const notified = vi.fn();
    unsubscribers.push(onUnauthorized(notified));
    stubFetch(() => json(409, { detail: "expected_principal_required" }));

    const error = await createAgent(AGENT).catch((e: unknown) => e);

    expect(error).toBeInstanceOf(ApiError);
    expect((error as ApiError).status).toBe(409);
    expect((error as ApiError).message).toBe("expected_principal_required");
    expect(notified).toHaveBeenCalledTimes(1);
  });

  it("leaves an ordinary conflict to the caller", async () => {
    setExpectedPrincipal("operator:U0EXAMPLEA");
    const notified = vi.fn();
    unsubscribers.push(onUnauthorized(notified));
    stubFetch(() => json(409, { detail: "agent name already exists" }));

    await expect(createAgent(AGENT)).rejects.toBeInstanceOf(ApiError);

    expect(notified).not.toHaveBeenCalled();
  });
});
