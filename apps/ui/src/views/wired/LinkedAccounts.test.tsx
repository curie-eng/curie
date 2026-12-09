import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { StoreProvider } from "../../state/store";
import { LinkedAccounts } from "./LinkedAccounts";
import { getOwnedLinks, startGithubLink } from "../../api/client";

vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return { ...actual, getOwnedLinks: vi.fn(), startGithubLink: vi.fn() };
});

describe("LinkedAccounts GitHub link redirect", () => {
  const assign = vi.fn();
  beforeEach(() => {
    vi.clearAllMocks();
    vi.stubGlobal("location", { ...window.location, assign, search: "", href: "http://localhost/" });
    vi.mocked(getOwnedLinks).mockResolvedValue({ links: [], github_link_available: true });
  });
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  function mount() {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    return render(
      <QueryClientProvider client={client}>
        <StoreProvider>
          <LinkedAccounts />
        </StoreProvider>
      </QueryClientProvider>,
    );
  }

  it("redirects to the authorize url when the view is still mounted", async () => {
    vi.mocked(startGithubLink).mockResolvedValue({ authorize_url: "https://github.example/authorize" });
    mount();
    await userEvent.click(await screen.findByRole("button", { name: "Link GitHub" }));
    await waitFor(() => expect(assign).toHaveBeenCalledWith("https://github.example/authorize"));
  });

  it("does not redirect when the response arrives after the view unmounted (identity change)", async () => {
    let resolve!: (v: { authorize_url: string }) => void;
    vi.mocked(startGithubLink).mockReturnValue(new Promise((r) => (resolve = r)) as ReturnType<typeof startGithubLink>);
    const view = mount();
    await userEvent.click(await screen.findByRole("button", { name: "Link GitHub" }));
    expect(startGithubLink).toHaveBeenCalledTimes(1);
    view.unmount();
    resolve({ authorize_url: "https://github.example/authorize-for-A" });
    await new Promise((r) => setTimeout(r, 0));
    expect(assign).not.toHaveBeenCalled();
  });
});
