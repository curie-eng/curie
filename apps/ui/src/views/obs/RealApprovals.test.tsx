import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ConsoleSessionGate } from "../../state/session";
import { RealApprovals } from "./RealApprovals";
import {
  ApiError,
  getApprovalAudit,
  getConsoleSession,
  listApprovals,
  resolveApproval,
  type ApprovalAudit,
  type ApprovalOut,
} from "../../api/client";

const queryClient = new QueryClient();

// Mock only the approvals data-layer calls; keep everything else (ApiError, the
// store, primitives) real.
vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return {
    ...actual,
    listApprovals: vi.fn(),
    getApprovalAudit: vi.fn(),
    // The global gate (#1047) probes the session; the view no longer does.
    getConsoleSession: vi.fn(),
    resolveApproval: vi.fn(),
  };
});

// Mirrors ConsoleSessionOut (apps/api/src/curie_api/schemas.py).
function consoleSession(subject = "U0AUTHENTICATED") {
  return {
    subject,
    expires_at: "2026-07-24T12:00:00+00:00",
    kind: "operator" as const,
    principal: null,
  };
}

const RESOLVE_ERROR_CASES: Array<[number, string, string]> = [
  [403, "not an eligible approver", "Not authorized: not an eligible approver"],
  [409, "already resolved by U-bob (approved)", "Already resolved: already resolved by U-bob"],
  [410, "approval expired", "Expired: approval expired"],
];

function approval(overrides: Partial<ApprovalOut> = {}): ApprovalOut {
  return {
    id: "ap-1",
    agent_id: "ag-1",
    conversation_id: "C-thread-1",
    author: "U-alice",
    summary: "Refund $4,200 to ACME Corp",
    reply_channel: "C0DEALS",
    reply_placeholder: "ts-1",
    reply_endpoint: null,
    dedupe_key: "dk-1",
    route: "managers",
    card_channel: "C0MANAGERS",
    gate_kind: "permission",
    granted_tool: "issue_refund",
    status: "pending",
    expires_at: "2026-07-24T00:00:00+00:00",
    resolved_by: null,
    resolution_note: null,
    created_at: "2026-07-23T00:00:00+00:00",
    resolved_at: null,
    ...overrides,
  };
}

// Mounted the way main.tsx mounts the console: behind the global session gate.
function renderView() {
  return render(
    <QueryClientProvider client={queryClient}>
      <ConsoleSessionGate>
        <RealApprovals />
      </ConsoleSessionGate>
    </QueryClientProvider>,
  );
}

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getApprovalAudit).mockResolvedValue([]);
  vi.mocked(getConsoleSession).mockResolvedValue(consoleSession());
  try {
    window.localStorage.clear();
  } catch {
    // ignore
  }
});

describe("RealApprovals (#867)", () => {
  it("lists pending approvals by default and requests the pending status", async () => {
    vi.mocked(listApprovals).mockResolvedValue([approval()]);
    renderView();

    expect(await screen.findByText("Refund $4,200 to ACME Corp")).toBeInTheDocument();
    expect(screen.getByText("U-alice")).toBeInTheDocument();
    expect(listApprovals).toHaveBeenCalledWith({ status: "pending" });
  });

  it("shows the pending empty state when nothing is waiting", async () => {
    vi.mocked(listApprovals).mockResolvedValue([]);
    renderView();
    expect(await screen.findByText(/No pending approvals/i)).toBeInTheDocument();
  });

  it("refetches with the chosen status filter (all sends no status)", async () => {
    vi.mocked(listApprovals).mockResolvedValue([]);
    renderView();
    await screen.findByText(/No pending approvals/i);

    await userEvent.selectOptions(screen.getByTestId("approvals-status-filter"), "all");
    await waitFor(() => expect(listApprovals).toHaveBeenLastCalledWith({ status: undefined }));
  });

  it("surfaces a load error", async () => {
    vi.mocked(listApprovals).mockRejectedValue(new Error("boom"));
    renderView();
    expect(await screen.findByTestId("approvals-error")).toHaveTextContent("boom");
  });

  it("opens a detail modal with an audit trail that distinguishes authenticated and historical entries", async () => {
    vi.mocked(listApprovals).mockResolvedValue([approval()]);
    const audit: ApprovalAudit[] = [
      {
        id: "au-authenticated",
        approval_id: "ap-1",
        action: "resolved",
        actor: "U0AUTHENTICATED",
        actor_channel: null,
        principal_kind: "console",
        principal_subject: null,
        authenticated: true,
        decision: "approved",
        authorizer: "explicit-users",
        authorized: true,
        reason: null,
        evidence: null,
        created_at: "2026-07-23T01:00:00+00:00",
      },
      {
        id: "au-historical",
        approval_id: "ap-1",
        action: "denied",
        actor: "U-legacy",
        actor_channel: "C0DEALS",
        principal_kind: null,
        principal_subject: null,
        authenticated: false,
        decision: "approved",
        authorizer: "legacy-authorizer",
        authorized: false,
        reason: "recorded before authenticated principals",
        evidence: null,
        created_at: "2026-07-23T01:01:00+00:00",
      },
    ];
    vi.mocked(getApprovalAudit).mockResolvedValue(audit);
    renderView();

    await userEvent.click(await screen.findByText("Refund $4,200 to ACME Corp"));
    const detail = await screen.findByTestId("approval-detail");
    expect(within(detail).getByText("managers")).toBeInTheDocument();
    const entries = await within(detail).findAllByTestId("approval-audit-entry");
    expect(entries[0]).toHaveTextContent("principal: console (authenticated)");
    expect(entries[1]).toHaveTextContent("principal: historical (not authenticated)");
  });

  it("uses the immutable authenticated session subject, not free-text or localStorage identity, when resolving", async () => {
    vi.mocked(listApprovals).mockResolvedValue([approval()]);
    vi.mocked(resolveApproval).mockResolvedValue(approval({ status: "approved", resolved_by: "U0AUTHENTICATED" }));
    window.localStorage.setItem("curie.approvalOperator", "U0FORGED");
    renderView();

    await userEvent.click(await screen.findByText("Refund $4,200 to ACME Corp"));
    const detail = await screen.findByTestId("approval-detail");
    expect(within(detail).getByTestId("approval-principal")).toHaveTextContent("U0AUTHENTICATED");
    expect(within(detail).queryByLabelText("resolved by")).not.toBeInTheDocument();
    expect(within(detail).queryByLabelText("actor channel")).not.toBeInTheDocument();
    expect(within(detail).queryByText("U0FORGED")).not.toBeInTheDocument();
    await userEvent.type(screen.getByLabelText("note"), "Confirmed from the console");
    await userEvent.click(screen.getByTestId("approve-btn"));

    await waitFor(() =>
      expect(resolveApproval).toHaveBeenCalledWith("ap-1", {
        decision: "approved",
        note: "Confirmed from the console",
      }),
    );
    // Refetch fired after resolve (initial load + reload).
    await waitFor(() => expect(listApprovals).toHaveBeenCalledTimes(2));
  });

  it("sends no source revision until the unchecked source box is checked", async () => {
    const flagged = approval({ source_revision: "doc-rev-7" });
    vi.mocked(listApprovals).mockResolvedValue([flagged]);
    vi.mocked(resolveApproval).mockRejectedValue(new ApiError(403, "source_ack_required"));
    renderView();

    await userEvent.click(await screen.findByText("Refund $4,200 to ACME Corp"));
    const detail = await screen.findByTestId("approval-detail");
    expect(within(detail).getByTestId("source-revision")).toHaveTextContent("doc-rev-7");
    const box = within(detail).getByLabelText("Verified against the source document");
    expect(box).not.toBeChecked();
    await userEvent.click(screen.getByTestId("approve-btn"));
    await waitFor(() => expect(resolveApproval).toHaveBeenCalledTimes(1));
    expect(vi.mocked(resolveApproval).mock.calls[0][1]).not.toHaveProperty("source_revision");
    expect(await screen.findByTestId("resolve-error")).toHaveTextContent("Not authorized: source_ack_required");

    vi.mocked(resolveApproval).mockResolvedValue(approval({ status: "approved", source_revision: "doc-rev-7" }));
    await userEvent.click(box);
    await userEvent.click(screen.getByTestId("approve-btn"));
    await waitFor(() =>
      expect(resolveApproval).toHaveBeenLastCalledWith("ap-1", {
        decision: "approved",
        source_revision: "doc-rev-7",
      }),
    );
  });

  it("shows no source control for an unflagged approval", async () => {
    vi.mocked(listApprovals).mockResolvedValue([approval()]);
    renderView();
    await userEvent.click(await screen.findByText("Refund $4,200 to ACME Corp"));
    const detail = await screen.findByTestId("approval-detail");
    expect(within(detail).queryByTestId("source-ack")).not.toBeInTheDocument();
  });

  it("shows the principal from the global console session and never probes the session itself", async () => {
    vi.mocked(getConsoleSession).mockResolvedValue(consoleSession("U0GATESUBJECT"));
    vi.mocked(listApprovals).mockResolvedValue([approval()]);
    renderView();

    await userEvent.click(await screen.findByText("Refund $4,200 to ACME Corp"));
    const detail = await screen.findByTestId("approval-detail");
    expect(within(detail).getByTestId("approval-principal")).toHaveTextContent("U0GATESUBJECT");
    expect(within(detail).getByTestId("approve-btn")).toBeEnabled();
    expect(within(detail).getByTestId("reject-btn")).toBeEnabled();
    // One session request for the whole console: the gate's.
    expect(getConsoleSession).toHaveBeenCalledTimes(1);
    expect(screen.queryByLabelText("login code")).not.toBeInTheDocument();
  });

  // A resolve 401 is routed by the global 401 policy (the client's
  // unauthorized listener re-probes the session; see session.test.tsx). The
  // view itself only reports the failure; it owns no login form any more.
  it("reports a resolve 401 as an error and owns no login-code form", async () => {
    vi.mocked(listApprovals).mockResolvedValue([approval()]);
    // POST /approvals/{id}/resolve 401 detail, from _unauthorized() in
    // apps/api/src/curie_api/approval_auth.py (require_approval_principal).
    vi.mocked(resolveApproval).mockRejectedValue(new ApiError(401, "missing or invalid approval principal"));
    renderView();

    await userEvent.click(await screen.findByText("Refund $4,200 to ACME Corp"));
    await screen.findByTestId("approval-detail");
    await userEvent.click(screen.getByTestId("reject-btn"));

    expect(await screen.findByTestId("resolve-error")).toHaveTextContent(
      "401: missing or invalid approval principal",
    );
    expect(screen.queryByLabelText("login code")).not.toBeInTheDocument();
    expect(screen.queryByText(/login code/i)).not.toBeInTheDocument();
    // Still in the view with the controls available for a retry.
    expect(screen.getByTestId("approve-btn")).toBeInTheDocument();
  });

  it.each(RESOLVE_ERROR_CASES)("preserves the designed resolve message for HTTP %i", async (status, detail, message) => {
    vi.mocked(listApprovals).mockResolvedValue([approval()]);
    vi.mocked(resolveApproval).mockRejectedValue(new ApiError(status, detail));
    renderView();

    await userEvent.click(await screen.findByText("Refund $4,200 to ACME Corp"));
    await screen.findByTestId("approval-detail");
    await userEvent.click(screen.getByTestId("reject-btn"));

    expect(await screen.findByTestId("resolve-error")).toHaveTextContent(message);
  });

  it("hides the resolve controls for an already-resolved approval", async () => {
    vi.mocked(listApprovals).mockResolvedValue([
      approval({ status: "approved", resolved_by: "U-bob", resolution_note: "ok" }),
    ]);
    renderView();

    await userEvent.click(await screen.findByText("Refund $4,200 to ACME Corp"));
    await screen.findByTestId("approval-detail");
    expect(screen.queryByTestId("approve-btn")).not.toBeInTheDocument();
  });
});


describe("plain approval display", () => {
  it("uses the display summary and a plain action label", async () => {
    vi.mocked(listApprovals).mockResolvedValue([approval({
      summary: 'Tool call awaiting approval: mcp__acme__file_attachment {"file_name":"example.pdf"}',
      display_summary: "Approve file attachment. File name: example.pdf",
      granted_tool: "mcp__acme__file_attachment",
    })]);
    renderView();
    await userEvent.click(await screen.findByText("Approve file attachment. File name: example.pdf"));
    expect(screen.getByTestId("approval-detail")).toHaveTextContent("file attachment");
    expect(screen.getByTestId("approval-detail")).not.toHaveTextContent("mcp__acme__file_attachment");
  });
});

describe("RealApprovals times", () => {
  const zone = process.env.TZ;
  beforeEach(() => {
    process.env.TZ = "America/Los_Angeles";
  });
  afterEach(() => {
    if (zone === undefined) delete process.env.TZ;
    else process.env.TZ = zone;
  });

  it("reads the API's offset-less times as UTC", async () => {
    const user = userEvent.setup();
    const created = new Date(Date.now() - 2 * 60_000 - 5_000);
    vi.mocked(listApprovals).mockResolvedValue([
      approval({ created_at: created.toISOString().replace("Z", ""), expires_at: null }),
    ]);
    renderView();
    expect(await screen.findByText("2m ago")).toBeInTheDocument();
    await user.click(screen.getByTestId("approval-summary"));
    expect(await screen.findByText(created.toLocaleString())).toBeInTheDocument();
  });
});
