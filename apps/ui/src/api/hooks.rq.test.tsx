import { afterEach, describe, expect, it, vi } from "vitest";
import { act, renderHook, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { PropsWithChildren } from "react";
import { createElement } from "react";
import { useAgentVersions, useAllDeployments, useVersionFiles } from "./hooks";

afterEach(() => {
  vi.unstubAllGlobals();
});

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

// A fresh client per test with retry off, mirroring main.tsx, so error/404
// sentinels resolve on the first response instead of being retried.
function wrapper() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return ({ children }: PropsWithChildren) =>
    createElement(QueryClientProvider, { client }, children);
}

describe("useVersionFiles (react-query)", () => {
  it("maps a 404 to noBundle=true with error===null (not an error)", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(jsonResponse(404, { detail: "no bundle stored for this version" })),
    );
    const { result } = renderHook(() => useVersionFiles("a1", "v9"), { wrapper: wrapper() });
    await waitFor(() => expect(result.current.loading).toBe(false));
    expect(result.current.noBundle).toBe(true);
    expect(result.current.error).toBeNull();
    expect(result.current.files).toBeNull();
  });

  it("returns the bundle files on a 200", async () => {
    const files = [{ path: "skills/x/SKILL.md", content: "body" }];
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(jsonResponse(200, { files })));
    const { result } = renderHook(() => useVersionFiles("a1", "v1"), { wrapper: wrapper() });
    await waitFor(() => expect(result.current.loading).toBe(false));
    expect(result.current.noBundle).toBe(false);
    expect(result.current.error).toBeNull();
    expect(result.current.files).toEqual(files);
  });
});

describe("background refresh vs initial loading", () => {
  it("keeps loading=false and sets refreshing=true when refetching cached data", async () => {
    let resolveSecondVersions!: (resp: Response) => void;
    let versionCalls = 0;
    const initialVersion = {
      id: "v1",
      agent_id: "a1",
      version_label: "v0.1.0",
      bundle_ref: null,
      bundle_sha256: null,
      commit_sha: null,
      created_by: "ui",
      created_at: "2026-07-01T00:00:00Z",
    };
    vi.stubGlobal(
      "fetch",
      vi.fn((input: string) => {
        if (input.includes("/versions")) {
          versionCalls += 1;
          if (versionCalls === 1) return Promise.resolve(jsonResponse(200, [initialVersion]));
          return new Promise<Response>((resolve) => {
            resolveSecondVersions = resolve;
          });
        }
        return Promise.resolve(jsonResponse(200, []));
      }),
    );

    const { result } = renderHook(() => useAgentVersions("a1"), { wrapper: wrapper() });
    expect(result.current.loading).toBe(true);
    expect(result.current.refreshing).toBe(false);

    await waitFor(() => expect(result.current.loading).toBe(false));
    expect(result.current.versions).toEqual([initialVersion]);
    expect(result.current.refreshing).toBe(false);

    act(() => {
      result.current.reload();
    });

    await waitFor(() => expect(result.current.refreshing).toBe(true));
    // Cached data remains visible and loading stays false (no teardown flicker).
    expect(result.current.loading).toBe(false);
    expect(result.current.versions).toEqual([initialVersion]);

    resolveSecondVersions(jsonResponse(200, [initialVersion]));
    await waitFor(() => expect(result.current.refreshing).toBe(false));
    expect(result.current.loading).toBe(false);
  });

  it("reads every deployment again after a deploy, so the Co-workers list is current", async () => {
    const reads: string[] = [];
    vi.stubGlobal("fetch", vi.fn((input: string) => {
      reads.push(input);
      return Promise.resolve(jsonResponse(200, []));
    }));
    const { result } = renderHook(
      () => ({ versions: useAgentVersions("a1"), all: useAllDeployments(true) }),
      { wrapper: wrapper() },
    );
    await waitFor(() => expect(result.current.versions.loading || result.current.all.loading).toBe(false));
    const all = reads.filter((url) => /\/deployments/.test(url) && !/a1/.test(url)).length;
    expect(all).toBe(1);
    act(() => result.current.versions.reload());
    await waitFor(() => expect(reads.filter((url) => /\/deployments/.test(url) && !/a1/.test(url)).length).toBe(2));
  });
});
