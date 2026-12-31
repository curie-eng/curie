// Typed client for the B1/B2 API, reached through the same-origin /api proxy.
// Every call authenticates with the same-origin HttpOnly console session cookie
// (ADR-0083). API wire shapes are aliases generated from apps/api/openapi.json
// by `pnpm gen:api-types`; UI helpers and undeclared error shapes stay local.

import { API_PREFIX } from "./config";
import type { components } from "./generated";

type Schemas = components["schemas"];

// Open (unauthenticated) app config: the org name and runner default model.
export type AppConfig = Schemas["AppConfig"];

// A channel-neutral binding: an agent binds one or more channels (ADR-0118),
// so the wire carries a list, ordered `(kind, address)` server-side. `kind`
// selects which address shape applies; `address` is the channel-kind
// identifier the worker resolves against; `adapter` names the bot identity the
// route answers as (ADR-0168 decision 3) -- a Slack binding with no stored
// identity reads back "default", and a non-Slack binding reads its adapter,
// or null. Non-Slack reply routing is supplied only on the write shape below.
export type ChannelBinding = Schemas["ChannelBindingOut"];

// Reply routing is accepted on writes but deliberately never returned by the
// API. Keeping the write shape separate prevents a refetch from being mistaken
// for a source of adapter credentials: the identity (`adapter`) comes back on
// every read; the endpoint never does.
export type ChannelBindingWrite = Schemas["ChannelBindingWrite"];

// The worker resolves an agent's binding against `channel.address`, not a
// bare `slack_channel` column. This is the console's fast local check for the
// Slack kind; it is a soft check (warns, never blocks) because
// the authoritative gate lives in apps/api/src/curie_api/schemas/channels.py.
export const SLACK_ADDRESS_RE = /^[CDG][A-Z0-9]+$/;

export type AgentOut = Schemas["AgentOut"];
export type AgentCreate = Schemas["AgentCreate"];
export type AgentUpdate = Schemas["AgentUpdate"];

export type VersionOut = Schemas["VersionOut"];
export type VersionCreate = Schemas["VersionCreate"];

export type BundleOut = Schemas["BundleOut"];

// One issue from the frozen plugin_format validator, surfaced on a 422.
export interface BundleIssue {
  code: string;
  message: string;
  location: string;
}

// A raw Langfuse trace row (opaque; we read a few well-known fields defensively).
export type RawTrace = Record<string, unknown>;

/** Thrown when the bundle validator rejects the archive (HTTP 422). */
export class BundleValidationError extends Error {
  issues: BundleIssue[];
  constructor(issues: BundleIssue[]) {
    super("bundle failed validation");
    this.name = "BundleValidationError";
    this.issues = issues;
  }
}

/** Thrown for any other non-2xx response. */
export class ApiError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

/** True for a 401 from the API: no credential the route accepts. */
export function isUnauthorized(e: unknown): boolean {
  return e instanceof ApiError && e.status === 401;
}

function url(path: string): string {
  return `${API_PREFIX}${path}`;
}

type UnauthorizedListener = () => void;

const unauthorizedListeners = new Set<UnauthorizedListener>();

// Subscribe to 401s from any protected call. The console session gate uses this
// to re-check the session; returns the unsubscribe.
export function onUnauthorized(listener: UnauthorizedListener): () => void {
  unauthorizedListeners.add(listener);
  return () => {
    unauthorizedListeners.delete(listener);
  };
}

// Every tab shares the one session cookie, so a sign-in in another tab can swap
// the credential under this one. Each write names the identity this tab was
// rendered for, and the API refuses it (409) when the live cookie names
// someone else. The session gate sets the identity on sign-in and clears it on
// sign-out.
export const EXPECTED_PRINCIPAL_HEADER = "X-Curie-Expected-Principal";
const EXPECTED_PRINCIPAL_REFUSALS = new Set(["expected_principal_mismatch", "expected_principal_required"]);

let expectedPrincipal: string | null = null;

// The identity GET /console/session names, as the API compares it: kind and subject.
export function principalIdentity(session: ConsoleSession): string {
  return `${session.kind ?? "operator"}:${session.subject ?? ""}`;
}

export function setExpectedPrincipal(identity: string | null): void {
  expectedPrincipal = identity;
}

export function getExpectedPrincipal(): string | null {
  return expectedPrincipal;
}

// Subjects are free-form and fetch refuses a non-Latin-1 header value, so the
// identity travels percent-encoded; the API decodes it before comparing.
function withExpectedPrincipal(init: RequestInit, identity = expectedPrincipal): RequestInit {
  const method = (init.method ?? "GET").toUpperCase();
  if (identity === null || method === "GET" || method === "HEAD") return init;
  const headers = new Headers(init.headers);
  headers.set(EXPECTED_PRINCIPAL_HEADER, encodeURIComponent(identity));
  return { ...init, headers };
}

async function isExpectedPrincipalRefusal(resp: Response): Promise<boolean> {
  if (resp.status !== 409) return false;
  const body: unknown = await resp
    .clone()
    .json()
    .catch(() => null);
  if (!body || typeof body !== "object" || !("detail" in body)) return false;
  const detail = (body as { detail: unknown }).detail;
  return typeof detail === "string" && EXPECTED_PRINCIPAL_REFUSALS.has(detail);
}

function notifyUnauthorized(): void {
  for (const listener of [...unauthorizedListeners]) listener();
}

// The one wrapper every protected call goes through: the session cookie is the
// only credential, and a 401 or an expected-principal 409 notifies the listeners
// above. It never throws on a status and reads only a clone of a 409 body;
// callers keep their own error mapping.
async function request(path: string, init: RequestInit = {}, identity?: string | null): Promise<Response> {
  const resp = await fetch(url(path), { ...withExpectedPrincipal(init, identity), credentials: "same-origin" });
  if (resp.status === 401) {
    notifyUnauthorized();
  } else if (await isExpectedPrincipalRefusal(resp)) {
    // The cookie now names someone else. The write is dropped on purpose, never
    // retried as the new identity: the gate re-probes, and the caller still gets
    // the 409 to map to its own error.
    notifyUnauthorized();
  }
  return resp;
}

async function jsonOrThrow<T>(resp: Response): Promise<T> {
  if (resp.ok) return (await resp.json()) as T;
  const body = await resp.json().catch(() => null);
  throw new ApiError(resp.status, describeError(body) ?? resp.statusText);
}

function describeError(body: unknown): string | null {
  if (body && typeof body === "object" && "detail" in body) {
    const detail = (body as { detail: unknown }).detail;
    if (typeof detail === "string") return detail;
    if (detail && typeof detail === "object" && "detail" in detail) {
      const inner = (detail as { detail: unknown }).detail;
      if (typeof inner === "string") return inner;
    }
    // FastAPI field-validation errors: detail is an array of {loc, msg, type}.
    if (Array.isArray(detail) && detail.length > 0) {
      const first = detail[0] as { loc?: unknown[]; msg?: unknown };
      const field = Array.isArray(first.loc) ? first.loc[first.loc.length - 1] : undefined;
      const msg = typeof first.msg === "string" ? first.msg : "invalid value";
      return field ? `${field}: ${msg}` : msg;
    }
  }
  return null;
}

// `model` is optional (#254); omit it for the platform default.
export async function createAgent(input: AgentCreate, identity?: string | null): Promise<AgentOut> {
  const resp = await request("/agents", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(input),
  }, identity);
  return jsonOrThrow<AgentOut>(resp);
}

export async function createVersion(
  agentId: string,
  input: VersionCreate,
  identity?: string | null,
): Promise<VersionOut> {
  const resp = await request(`/agents/${agentId}/versions`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(input),
  }, identity);
  return jsonOrThrow<VersionOut>(resp);
}

/**
 * PUT the bundle archive as multipart/form-data. On 422 the plugin validator's
 * issues are extracted and thrown as BundleValidationError so the editor can
 * render them inline; any other failure throws ApiError.
 */
export async function uploadBundle(
  agentId: string,
  versionId: string,
  archive: Blob,
  identity?: string | null,
): Promise<BundleOut> {
  const form = new FormData();
  form.append("file", archive, "bundle.zip");
  const resp = await request(`/agents/${agentId}/versions/${versionId}/bundle`, {
    method: "PUT",
    body: form,
  }, identity);
  if (resp.ok) return (await resp.json()) as BundleOut;
  const body = await resp.json().catch(() => null);
  const issues = extractIssues(body);
  if (resp.status === 422 && issues) throw new BundleValidationError(issues);
  throw new ApiError(resp.status, describeError(body) ?? resp.statusText);
}

// The bundle 422 body is { detail: { detail: "...", errors: [ {code,message,location} ] } }.
function extractIssues(body: unknown): BundleIssue[] | null {
  if (!body || typeof body !== "object" || !("detail" in body)) return null;
  const detail = (body as { detail: unknown }).detail;
  if (!detail || typeof detail !== "object" || !("errors" in detail)) return null;
  const errors = (detail as { errors: unknown }).errors;
  if (!Array.isArray(errors)) return null;
  return errors.map((e) => {
    const o = (e ?? {}) as Record<string, unknown>;
    return {
      code: String(o.code ?? "unknown"),
      message: String(o.message ?? ""),
      location: String(o.location ?? ""),
    };
  });
}

// List recent traces. With agentId, the API filters to that agent's runs (its
// traces carry the `agent-<id>` name token); without it, all recent traces.
export async function listTraces(limit = 20, agentId?: string): Promise<RawTrace[]> {
  const resp = await request(`/langfuse/traces${query({ limit, agent_id: agentId })}`);
  return jsonOrThrow<RawTrace[]>(resp);
}

// ---- K1: the eval matrix — cases × versions grid + per-model rollup ----

// One cell of the eval matrix: a case's outcome on a version column.
// `plumbing_ok` means the case ran to completion but no grader judged it (the
// fake-model tier); it is neither a pass nor a fail and must never read green.
export type EvalStatus = Schemas["EvalCell"]["status"];

export type EvalCell = Schemas["EvalCell"];

export type EvalMatrixRow = Schemas["EvalMatrixRow"];

// A per-model rollup across the suite. `passed`/`total` exclude non-graded
// (plumbing) rows, counted separately in `plumbing`; `completed` (⊆ `total`) is
// the graded rows whose turn actually reached a verdict, so `total > 0` with
// `completed === 0` is a model that never answered — distinct from a real 0%.
export type EvalModelSummary = Schemas["EvalModelSummary"];

export type EvalMatrix = Schemas["EvalMatrix"];

// Read the eval matrix for a suite. The matrix is filtered by suite (the real
// dimension on eval traces); `versions` caps the number of version columns.
export async function getEvalMatrix(suite: string, versions = 5): Promise<EvalMatrix> {
  const resp = await request(`/evals/matrix${query({ suite, versions })}`);
  return jsonOrThrow<EvalMatrix>(resp);
}

// ---- Langfuse-backed metrics summary ----

export type MetricsSummary = Schemas["MetricsSummary"];

// The per-agent filter is a trace-name substring server-side, so it is passed as
// a plain `agent` query param, not a promise of exact matching.
export interface MetricFilter {
  environment?: string;
  agent?: string;
}

function query(params: Record<string, string | number | boolean | undefined>): string {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== "") q.set(k, String(v));
  }
  const s = q.toString();
  return s ? `?${s}` : "";
}

export async function getMetricsSummary(filter: MetricFilter = {}): Promise<MetricsSummary> {
  const resp = await request(`/observability/metrics/summary${query({ ...filter })}`);
  return jsonOrThrow<MetricsSummary>(resp);
}

// ---- L1: per-agent cost, budget, and the kill switch ----

export type CostReport = Schemas["CostReport"];

// Both fields optional and nullable; absent or null means platform defaults.
// Values must be > 0.
export type BudgetConfig = Schemas["BudgetConfig"];

export type KillState = Schemas["KillState"];

// The forced-thread-reset state (#737/#735). `requested` is true from the moment
// the POST enqueues a reset until the worker's maintenance tick has actually
// released the thread's sandbox, then false. Operators poll it to know the
// release landed (mirrors the CLI reset-thread verb's wait loop).
// `route_existed` is what the worker found once it drained the reset (#3699):
// false when the key matched no route, so nothing was released; true when a
// route existed and was released; null/absent while pending, when the outcome
// expired, or against an API that predates the field.
export type ThreadResetState = Schemas["ThreadResetState"];

export async function getAgents(): Promise<AgentOut[]> {
  const resp = await request("/agents");
  return jsonOrThrow<AgentOut[]>(resp);
}

// ---- Work items (#2577): factory outcomes for a GitHub-issue-driven agent ----

export type WorkItemState = Schemas["WorkItemOutcomeOut"]["state"];

export type WorkItemPr = Schemas["WorkItemPrOut"];

export type WorkItemPublication = Schemas["WorkItemPublicationOut"];

// The console never re-derives correctness from the diff; it renders exactly
// what the API asserts (currently always unasserted, owned by the bundle).
export type WorkItemCorrectness = Schemas["WorkItemCorrectnessOut"];

export type WorkItemCi = Schemas["WorkItemCiOut"];

export type WorkItemRequest = Schemas["WorkItemRequestOut"];

// The detail read carries the factory decision the work item waits on, else its
// latest resolved one (ADR 0299); null on the list read.
export type WorkItemOutcome = Omit<Schemas["WorkItemOutcomeOut"], "decision"> & {
  decision?: WorkItemDecision | null;
};

export type WorkItemsList = Schemas["WorkItemOutcomeList"];

// Stage progress (#4102): the same phase_view derivation the GitHub status
// card draws, so the console and the card always agree.
export type WorkItemProgress = Schemas["WorkItemProgressOut"];

export type WorkItemStage = Schemas["WorkItemStageOut"];

// Token usage and estimated cost summed over every request of a work item (#3223).
export type WorkItemUsage = Schemas["WorkItemUsageOut"];

// Estimated cost per merged pull request over the last `days` days (#6515).
export type WorkItemCostSummary = Schemas["WorkItemCostSummaryOut"];

export async function getWorkItemCostSummary(days = 30): Promise<WorkItemCostSummary> {
  const resp = await request(`/work-items/cost-summary${query({ days })}`);
  return jsonOrThrow<WorkItemCostSummary>(resp);
}

export async function listWorkItems(params: { agentId?: string } = {}): Promise<WorkItemsList> {
  const resp = await request(`/work-items${query({ agent_id: params.agentId })}`);
  return jsonOrThrow<WorkItemsList>(resp);
}

export async function getWorkItem(id: string): Promise<WorkItemOutcome> {
  const resp = await request(`/work-items/${encodeURIComponent(id)}`);
  return jsonOrThrow<WorkItemOutcome>(resp);
}

export async function getWorkItemUsage(id: string): Promise<WorkItemUsage> {
  const resp = await request(`/work-items/${encodeURIComponent(id)}/usage`);
  return jsonOrThrow<WorkItemUsage>(resp);
}

// ---- Scheduled routines (hooks) of one agent ----

export type AgentSchedules = Schemas["AgentSchedulesOut"];
export type ScheduleHook = Schemas["ScheduleHookOut"];
export type HookRunReason = NonNullable<ScheduleHook["last_reason"]>;

export async function listSchedules(agent: string): Promise<AgentSchedules[]> {
  const resp = await request(`/schedules${query({ agent })}`);
  return (await jsonOrThrow<Schemas["ScheduleListOut"]>(resp)).schedules;
}

// Pause or resume one hook. A refusal (409) throws an ApiError with its detail.
export async function setSchedulePaused(agent: string, name: string, paused: boolean): Promise<void> {
  const resp = await request(
    `/schedules/${encodeURIComponent(agent)}/${encodeURIComponent(name)}/${paused ? "pause" : "resume"}`,
    { method: "POST" },
  );
  await jsonOrThrow<Schemas["ScheduleControlOut"]>(resp);
}

// ---- Factory work-item decisions (ADR 0299) ----
//
// A governed factory repair above its workflow's autonomy level stops and asks.
// "once" allows this work item's proposed repair only; "always" sets the
// workflow's own level to the level the repair needs, offered only when that
// level is known. The answer names the decision, the version and the level the
// person saw, so an offer refreshed in the meantime is answered `stale` with the
// current one. `request_key` names one submission: resending it returns the
// recorded result. The evidence a decision records never reaches the console.

export type WorkItemDecisionChoice = "once" | "always";

export interface WorkItemDecisionLevel {
  level: number;
  name: string;
  permits: string;
}

export interface WorkItemDecision {
  id: string;
  url: string | null;
  reference: string;
  question_version: number;
  state: "outstanding" | "allowed_once" | "always_allowed" | "binding_removed";
  category: string;
  required_level: number | "unknown";
  offered: WorkItemDecisionChoice[];
  effective: { level: number; name: string; source: "default" | "override"; policy_version: number };
  proposed: WorkItemDecisionLevel | null;
  workflow: {
    repository: { kind: string; host: string; project_id: string; path: string };
    workflow_id: number;
  };
  outcome: {
    choice: WorkItemDecisionChoice;
    actor: { id: string; login: string };
    surface: "github" | "slack" | "console";
    resolved_at: string;
    policy_version: number | null;
  } | null;
}

export interface WorkItemDecisionAnswer {
  decision_id: string;
  question_version: number;
  choice: WorkItemDecisionChoice;
  displayed_level: number | "unknown";
  request_key: string;
}

export interface WorkItemDecisionApplied {
  result: "allowed_once" | "always_allowed";
  decision: WorkItemDecision;
}

/**
 * A coded refusal of the decision route: `link_required`, `link_ambiguous`,
 * `not_eligible`, `authority_unavailable`, `already_decided` and `stale` (both
 * with the decision as it now stands), `closed`, `choice_not_offered`, ...
 */
export class WorkItemDecisionRefusal extends ApiError {
  code: string;
  decision: WorkItemDecision | null;
  constructor(status: number, code: string, message: string, decision: WorkItemDecision | null) {
    super(status, message);
    this.name = "WorkItemDecisionRefusal";
    this.code = code;
    this.decision = decision;
  }
}

export async function decideWorkItem(
  agentId: string,
  workItemId: string,
  answer: WorkItemDecisionAnswer,
): Promise<WorkItemDecisionApplied> {
  const resp = await request(
    `/agents/${encodeURIComponent(agentId)}/work-items/${encodeURIComponent(workItemId)}/decision`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(answer),
    },
  );
  if (resp.ok) return (await resp.json()) as WorkItemDecisionApplied;
  const body = await resp.json().catch(() => null);
  const detail = detailOf(body);
  if (detail && typeof detail.code === "string" && typeof detail.message === "string") {
    const decision = detail.decision && typeof detail.decision === "object" ? (detail.decision as WorkItemDecision) : null;
    throw new WorkItemDecisionRefusal(resp.status, detail.code, detail.message, decision);
  }
  throw new ApiError(resp.status, describeError(body) || resp.statusText || `HTTP ${resp.status}`);
}

// The open /config endpoint (no credential required) carries the configurable
// org/workspace name the shared chrome renders.
export async function getConfig(): Promise<AppConfig> {
  const resp = await request("/config");
  return jsonOrThrow<AppConfig>(resp);
}

// PATCH an agent's mutable fields. Returns the updated agent. Mirrors
// createAgent's JSON-body shape; non-2xx throws ApiError. The live worker keeps
// its config until the next deploy; this only updates the stored config the
// next deployment reads.
//
// `model` is a THREE-way field (#1310, #1355): omitted leaves it unchanged,
// explicit null clears the pin back to the platform default, and a string pins
// it. `null` has to be in the type or the console cannot express the clear at
// all: it used to send `""`, which the API now refuses, because an empty
// override reaches the worker falsy, emits no boot key, and skips the very
// platform default that clearing is supposed to restore.
export async function updateAgent(
  agentId: string,
  patch: AgentUpdate,
): Promise<AgentOut> {
  const resp = await request(`/agents/${agentId}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(patch),
  });
  return jsonOrThrow<AgentOut>(resp);
}

// A Slack channel id the API accepts for `factory_slack_channel`: a public (C) or
// private (G) channel id. Mirrors the server pattern; the console checks it first
// so a typo never costs a round trip.
export const SLACK_PROGRESS_CHANNEL_RE = /^[CG][A-Z0-9]{6,}$/;

export const SLACK_PROGRESS_CHANNEL_FORMAT_MESSAGE =
  "Not a Slack channel id: use a public or private channel id such as C0EXAMPLE1 " +
  "(uppercase letters and digits, at least 7 characters, starting with C or G).";

/**
 * A failed `factory_slack_channel` write, classified so the console can say what
 * to do next: `unbound` (409, the agent does not have exactly one Slack binding for that channel),
 * `invalid` (422 pattern failure), or `other`.
 */
export class FactorySlackChannelError extends ApiError {
  code: "unbound" | "invalid" | "other";
  constructor(status: number, code: "unbound" | "invalid" | "other", message: string) {
    super(status, message);
    this.name = "FactorySlackChannelError";
    this.code = code;
  }
}

// 409 body: { detail: { code: "factory_slack_channel_unbound" } }.
function isUnboundBody(body: unknown): boolean {
  if (!body || typeof body !== "object" || !("detail" in body)) return false;
  const detail = (body as { detail: unknown }).detail;
  return (
    !!detail &&
    typeof detail === "object" &&
    (detail as { code?: unknown }).code === "factory_slack_channel_unbound"
  );
}

// 422 body: FastAPI's array detail, with a string_pattern_mismatch on the
// factory_slack_channel field.
function isPatternFailureBody(body: unknown): boolean {
  if (!body || typeof body !== "object" || !("detail" in body)) return false;
  const detail = (body as { detail: unknown }).detail;
  if (!Array.isArray(detail)) return false;
  return detail.some((item) => {
    if (!item || typeof item !== "object") return false;
    const { loc, type } = item as { loc?: unknown; type?: unknown };
    return (
      type === "string_pattern_mismatch" &&
      Array.isArray(loc) &&
      loc[loc.length - 1] === "factory_slack_channel"
    );
  });
}

// Set (a channel id) or clear (null) the Slack channel an agent's factory runs
// post progress to. Only the one key is sent: an explicit null clears it, which
// is the same three-way rule as `model` above. The API refuses a channel the
// agent has no Slack binding for with a coded 409; that and the 422 pattern
// failure surface as FactorySlackChannelError, everything else as ApiError.
export async function setFactorySlackChannel(
  agentId: string,
  channel: string | null,
): Promise<AgentOut> {
  const resp = await request(`/agents/${agentId}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ factory_slack_channel: channel }),
  });
  if (resp.ok) return (await resp.json()) as AgentOut;
  const body = await resp.json().catch(() => null);
  if (resp.status === 409 && isUnboundBody(body)) {
    throw new FactorySlackChannelError(
      resp.status,
      "unbound",
      `This agent needs exactly one Slack binding for ${channel ?? "that channel"}, and it has none or more than one identity there. Add the channel as a surface if it has none, or remove the extra identity if it has several.`,
    );
  }
  if (resp.status === 422 && isPatternFailureBody(body)) {
    throw new FactorySlackChannelError(resp.status, "invalid", SLACK_PROGRESS_CHANNEL_FORMAT_MESSAGE);
  }
  throw new FactorySlackChannelError(
    resp.status,
    "other",
    describeError(body) || resp.statusText || `HTTP ${resp.status}`,
  );
}

// Move one surface binding to a new kind/address (ADR-0118). The pair being
// moved is named by `selector` (its CURRENT kind/address) and rides in the
// query string, never the body, so it can never be confused with `next`, the
// replacement value. `selector.adapter` selects the IDENTITY the pair is
// bound under (ADR-0168 decision 3) and is sent only when it is not null --
// omitting it is what keeps this working against an API that predates the
// ADR and has no such query parameter, and "default" is a real, sendable
// value equivalent to omitting it. Reply route fields are write only and
// omitted here, which tells the API to preserve them. Returns the updated
// agent.
export async function patchAgentChannel(
  agentId: string,
  selector: ChannelBinding,
  next: ChannelBinding,
): Promise<AgentOut> {
  const resp = await request(
    `/agents/${agentId}/channels${query({
      kind: selector.kind,
      address: selector.address,
      adapter: selector.adapter ?? undefined,
    })}`,
    {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(next),
    },
  );
  return jsonOrThrow<AgentOut>(resp);
}

export async function addAgentSurface(
  agentId: string,
  surface: ChannelBindingWrite,
): Promise<AgentOut> {
  const resp = await request(`/agents/${agentId}/channels`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(surface),
  });
  return jsonOrThrow<AgentOut>(resp);
}

// Unbind one surface. `surface.adapter` selects the IDENTITY the pair is
// bound under (ADR-0168 decision 3), on the same terms as `patchAgentChannel`
// above: sent only when not null, so this still works against an API that
// predates the ADR.
export async function removeAgentSurface(
  agentId: string,
  surface: ChannelBinding,
): Promise<void> {
  const resp = await request(
    `/agents/${agentId}/channels${query({
      kind: surface.kind,
      address: surface.address,
      adapter: surface.adapter ?? undefined,
    })}`,
    { method: "DELETE" },
  );
  if (resp.ok) return;
  const body = await resp.json().catch(() => null);
  throw new ApiError(resp.status, describeError(body) ?? resp.statusText);
}

// Delete an agent (cascades its versions/deployments server-side; 204 No Content
// on success). A 409 (active deployment) surfaces via the thrown ApiError.
export async function deleteAgent(agentId: string): Promise<void> {
  const resp = await request(`/agents/${agentId}`, { method: "DELETE" });
  if (resp.ok) return;
  const body = await resp.json().catch(() => null);
  throw new ApiError(resp.status, describeError(body) ?? resp.statusText);
}

export async function getCost(agentId: string, range: { start?: string; end?: string } = {}): Promise<CostReport> {
  const resp = await request(`/agents/${agentId}/cost${query({ ...range })}`);
  return jsonOrThrow<CostReport>(resp);
}

export async function getBudget(agentId: string): Promise<BudgetConfig> {
  const resp = await request(`/agents/${agentId}/budget`);
  return jsonOrThrow<BudgetConfig>(resp);
}

// PUT the budget. A non-positive value 422s server-side (Field(gt=0)); the
// ApiError message carries the field-level reason for inline display.
export async function putBudget(agentId: string, budget: BudgetConfig): Promise<BudgetConfig> {
  const resp = await request(`/agents/${agentId}/budget`, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(budget),
  });
  return jsonOrThrow<BudgetConfig>(resp);
}

export async function getKillState(agentId: string): Promise<KillState> {
  const resp = await request(`/agents/${agentId}/kill`);
  return jsonOrThrow<KillState>(resp);
}

// ---- FX2: agent detail — versions, bundle files, and version activation ----

export type Environment = Schemas["Environment"];

export type DeploymentOut = Schemas["DeploymentOut"];

// One unwrapped file from a stored bundle. `path` is bundle-root-relative, e.g.
// "skills/deal-desk/SKILL.md" or ".claude-plugin/plugin.json".
export type BundleFile = Schemas["BundleFile"];

export type BundleFiles = Schemas["BundleFiles"];

export async function listVersions(agentId: string): Promise<VersionOut[]> {
  const resp = await request(`/agents/${agentId}/versions`);
  return jsonOrThrow<VersionOut[]>(resp);
}

export async function listDeployments(agentId: string): Promise<DeploymentOut[]> {
  const resp = await request(`/deployments${query({ agent_id: agentId })}`);
  return jsonOrThrow<DeploymentOut[]>(resp);
}

// Every deployment across all agents (GET /deployments with no agent_id). Used
// by the env-scoped Agents/Overview views to decide which agents are live in the
// selected environment.
export async function listAllDeployments(): Promise<DeploymentOut[]> {
  const resp = await request("/deployments");
  return jsonOrThrow<DeploymentOut[]>(resp);
}

/**
 * Read the unwrapped files of a version's stored bundle (FX2 headline: the agent
 * detail surface renders and edits these). A 404 means no bundle is stored for
 * the version yet; callers distinguish it via the thrown ApiError's status.
 */
export async function getVersionFiles(agentId: string, versionId: string): Promise<BundleFiles> {
  const resp = await request(`/agents/${agentId}/versions/${versionId}/files`);
  return jsonOrThrow<BundleFiles>(resp);
}

export type DeploymentCreate = Schemas["DeploymentCreate"];

// Activate a version by creating a deployment for it (status defaults to active
// server-side). This is the third step of the redeploy sequence, after POST
// version + PUT bundle.
export async function createDeployment(input: DeploymentCreate, identity?: string | null): Promise<DeploymentOut> {
  const resp = await request("/deployments", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(input),
  }, identity);
  return jsonOrThrow<DeploymentOut>(resp);
}

// ---- Agent memory: inspect / edit / delete learned memory (#267) ----

// Where a memory entry was learned from (#264 Provenance shape). Provenance is
// the differentiator: an operator can see which session/traces taught a lesson.
export type MemoryProvenance = Schemas["MemoryProvenanceOut"];

// One learned memory entry. `index` is its position in the append only memory
// log. It is valid only with the accompanying parent log version.
export type MemoryEntry = Schemas["MemoryEntryOut"];

// List an agent's learned memory, oldest first (empty for a fresh agent).
export async function listMemory(agentId: string): Promise<MemoryEntry[]> {
  const resp = await request(`/agents/${agentId}/memory`);
  return jsonOrThrow<MemoryEntry[]>(resp);
}

// Edit one entry's content in place; the server preserves its provenance. The
// change is reflected at the agent's next session boot (it rehydrates the log).
export async function editMemory(
  agentId: string,
  index: number,
  content: string,
  expectedVersion: number,
): Promise<MemoryEntry> {
  const resp = await request(`/agents/${agentId}/memory/${index}`, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ content, expected_version: expectedVersion }),
  });
  return jsonOrThrow<MemoryEntry>(resp);
}

// Delete exactly one memory entry (204 on success). Remaining entries keep order.
export async function deleteMemory(
  agentId: string,
  index: number,
  expectedVersion: number,
): Promise<void> {
  const resp = await request(
    `/agents/${agentId}/memory/${index}${query({ expected_version: expectedVersion })}`,
    { method: "DELETE" },
  );
  if (resp.ok) return;
  const body = await resp.json().catch(() => null);
  throw new ApiError(resp.status, describeError(body) ?? resp.statusText);
}

// ---- Learned rules: list, accept, reject and remove (#5800) ----

export type MemoryRule = Schemas["MemoryRuleOut"];
export type MemoryRules = Schemas["MemoryRulesOut"];
export type MemoryRuleChange = Schemas["MemoryRuleDecisionOut"];

/**
 * A coded refusal of a learned rule route: `detail` is `{code, message, fix}`
 * with `code` of the form `memory_rules.<name>`. `message` is the API's own
 * sentence; the page maps the codes it knows to its own wording.
 */
export class MemoryRuleRefusal extends ApiError {
  code: string;
  limit: number | null;
  constructor(status: number, code: string, message: string, limit: number | null) {
    super(status, message);
    this.name = "MemoryRuleRefusal";
    this.code = code;
    this.limit = limit;
  }
}

/** The answer did not have the shape the API documents (a skewed release). */
export class MemoryRuleShapeError extends Error {
  constructor(operation: string, field: string) {
    super(`${operation} answered with a body that is not a learned rule (at \`${field}\`)`);
    this.name = "MemoryRuleShapeError";
  }
}

const RULE_STATES = ["proposed", "accepted", "rejected", "removed"];
const RULE_SCOPE_KINDS = ["agent", "binding", "repository"];
const RULE_STRINGS = [
  "id", "label", "scope_key", "scope_label", "text", "reason", "proposed_by", "proposed_at",
] as const;
const RULE_NULLABLE_STRINGS = [
  "source_url", "accepted_at", "rejected_at", "removed_at",
] as const;
const RULE_DECIDERS = ["accepted_by", "rejected_by", "removed_by"] as const;

// The API always sends every field (null when it has no value). A rule missing
// one, such as `version`, is refused here rather than acted on: an action would
// send `expected_version: undefined` and the person would see a bare 422.
function checkRule(operation: string, at: string, value: unknown): MemoryRule {
  const rule = (value ?? {}) as Record<string, unknown>;
  const bad = (field: string): never => {
    throw new MemoryRuleShapeError(operation, `${at}.${field}`);
  };
  if (typeof value !== "object" || value === null) return bad("");
  for (const field of RULE_STRINGS) if (typeof rule[field] !== "string") bad(field);
  for (const field of RULE_NULLABLE_STRINGS) {
    if (typeof rule[field] !== "string" && rule[field] !== null) bad(field);
  }
  for (const field of RULE_DECIDERS) {
    const d = rule[field];
    if (d === null) continue;
    const decider = (d ?? {}) as Record<string, unknown>;
    if (
      typeof d !== "object" ||
      typeof decider.principal_id !== "string" ||
      (typeof decider.display_name !== "string" && decider.display_name !== null)
    ) {
      bad(field);
    }
  }
  if (!Number.isInteger(rule.number)) bad("number");
  if (!Number.isInteger(rule.version)) bad("version");
  if (!RULE_STATES.includes(rule.state as string)) bad("state");
  if (!RULE_SCOPE_KINDS.includes(rule.scope_kind as string)) bad("scope_kind");
  return rule as unknown as MemoryRule;
}

function checkRules(body: unknown): MemoryRules {
  const op = "GET /agents/{id}/memory/rules";
  const list = (body ?? {}) as Record<string, unknown>;
  if (!Array.isArray(list.rules)) throw new MemoryRuleShapeError(op, "rules");
  list.rules.forEach((r, i) => checkRule(op, `rules[${i}]`, r));
  if (!Number.isInteger(list.in_force_limit)) throw new MemoryRuleShapeError(op, "in_force_limit");
  return list as unknown as MemoryRules;
}

function checkChange(body: unknown): MemoryRuleChange {
  const op = "POST /agents/{id}/memory/rules/{rule_id}/<action>";
  const change = (body ?? {}) as Record<string, unknown>;
  checkRule(op, "rule", change.rule);
  if (change.applies_from !== "next_ticket") throw new MemoryRuleShapeError(op, "applies_from");
  return change as unknown as MemoryRuleChange;
}

async function ruleJsonOrThrow<T>(resp: Response, check: (body: unknown) => T): Promise<T> {
  if (resp.ok) return check(await resp.json());
  const body = await resp.json().catch(() => null);
  const detail = (body as { detail?: unknown } | null)?.detail;
  if (detail && typeof detail === "object" && typeof (detail as { code?: unknown }).code === "string") {
    const d = detail as { code: string; message?: unknown; limit?: unknown };
    throw new MemoryRuleRefusal(
      resp.status,
      d.code,
      typeof d.message === "string" ? d.message : resp.statusText,
      typeof d.limit === "number" ? d.limit : null,
    );
  }
  // An error body that carries a message but no code is still the API's sentence.
  const said = detail && typeof detail === "object" ? (detail as { message?: unknown }).message : null;
  throw new ApiError(
    resp.status,
    describeError(body) ?? (typeof said === "string" ? said : null) ?? (resp.statusText || `HTTP ${resp.status}`),
  );
}

// Every learned rule of an agent in every state; the page picks what to show.
export async function listMemoryRules(agentId: string): Promise<MemoryRules> {
  const resp = await request(`/agents/${agentId}/memory/rules`);
  return ruleJsonOrThrow(resp, checkRules);
}

async function decideMemoryRule(
  agentId: string,
  ruleId: string,
  action: "accept" | "reject" | "remove",
  expectedVersion: number,
): Promise<MemoryRuleChange> {
  const resp = await request(`/agents/${agentId}/memory/rules/${ruleId}/${action}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ expected_version: expectedVersion }),
  });
  return ruleJsonOrThrow(resp, checkChange);
}

export const acceptMemoryRule = (agentId: string, ruleId: string, expectedVersion: number) =>
  decideMemoryRule(agentId, ruleId, "accept", expectedVersion);
export const rejectMemoryRule = (agentId: string, ruleId: string, expectedVersion: number) =>
  decideMemoryRule(agentId, ruleId, "reject", expectedVersion);
export const removeMemoryRule = (agentId: string, ruleId: string, expectedVersion: number) =>
  decideMemoryRule(agentId, ruleId, "remove", expectedVersion);

// ---- Durable state store: operator read/inspect surface (#250) ----

// One namespace in an agent's durable state store, summarized for the inspector:
// how many keys it holds and when it was last written.
export type StateNamespace = Schemas["StateNamespaceOut"];

// A single durable state entry (a namespace+key holding arbitrary JSON), with the
// compare-and-set version and the last write time.
export type StateEntry = Schemas["StateEntryOut"];

// List the namespaces an agent has stored, most-recently-written first (empty
// for an agent that has stored nothing).
export async function listStateNamespaces(agentId: string): Promise<StateNamespace[]> {
  const resp = await request(`/agents/${agentId}/state`);
  return jsonOrThrow<StateNamespace[]>(resp);
}

// List every key stored under one namespace (get-by-key is not needed for the
// read surface: the list carries each entry's value, version, and write time).
export async function listStateEntries(agentId: string, namespace: string): Promise<StateEntry[]> {
  const resp = await request(`/agents/${agentId}/state/${encodeURIComponent(namespace)}`);
  return jsonOrThrow<StateEntry[]>(resp);
}

export async function killAgent(agentId: string): Promise<KillState> {
  const resp = await request(`/agents/${agentId}/kill`, { method: "POST" });
  return jsonOrThrow<KillState>(resp);
}

export async function resumeAgent(agentId: string): Promise<KillState> {
  const resp = await request(`/agents/${agentId}/resume`, { method: "POST" });
  return jsonOrThrow<KillState>(resp);
}

// Force a thread's sandbox to be released (#737): the worker's next maintenance
// tick deletes the thread's claim/route, so the next message cold-creates a
// fresh sandbox. Interrupts a live turn on the thread; does not delete
// conversation history. `agent_id` scopes the action; the release is
// thread-keyed. The POST only *queues* the release — poll getThreadResetState to
// confirm it landed. The thread key is arbitrary (e.g. a Slack thread ts), so it
// is URL-encoded into the path.
export async function resetThread(agentId: string, threadKey: string): Promise<ThreadResetState> {
  const resp = await request(
    `/agents/${agentId}/threads/${encodeURIComponent(threadKey)}/reset`,
    { method: "POST" },
  );
  return jsonOrThrow<ThreadResetState>(resp);
}

// Poll whether a forced reset (the POST above) is still outstanding for this
// thread (#735). Stays true across the whole release and flips to false only
// once the sandbox has actually been released.
export async function getThreadResetState(
  agentId: string,
  threadKey: string,
): Promise<ThreadResetState> {
  const resp = await request(
    `/agents/${agentId}/threads/${encodeURIComponent(threadKey)}/reset`,
  );
  return jsonOrThrow<ThreadResetState>(resp);
}

// ---- Durable approvals: operator visibility + resolve-once (#867, ADR-0010) ----

// A durable approval record (mirrors ApprovalOut). The worker creates one when a
// run pauses on a permission/policy gate and suspends the session; an operator
// resolves it here or from the Slack card. `status` is one of
// pending/approved/rejected/expired.
export type ApprovalOut = Schemas["ApprovalOut"];

// One audit-trail entry for an approval (mirrors ApprovalAuditOut, #247): each
// resolution attempt with the authorizer snapshot that counted or refused it.
export type ApprovalAudit = Schemas["ApprovalAuditOut"];

export interface ApprovalListQuery {
  // Passed as the `status_filter` query param; omit for all statuses.
  status?: string;
  agentId?: string;
  conversationId?: string;
  limit?: number;
}

// List approvals, newest first (server clamps limit to 1..200). Without a status
// filter, every status is returned; the operator surface defaults to pending.
export async function listApprovals(opts: ApprovalListQuery = {}): Promise<ApprovalOut[]> {
  const resp = await request(
    `/approvals${query({
      status_filter: opts.status,
      agent_id: opts.agentId,
      conversation_id: opts.conversationId,
      limit: opts.limit,
    })}`,
  );
  return jsonOrThrow<ApprovalOut[]>(resp);
}

export async function getApproval(approvalId: string): Promise<ApprovalOut> {
  const resp = await request(`/approvals/${encodeURIComponent(approvalId)}`);
  return jsonOrThrow<ApprovalOut>(resp);
}

// The approval's audit trail, oldest first (empty until the first resolution
// attempt). A 404 (approval gone) surfaces via the thrown ApiError.
export async function getApprovalAudit(approvalId: string): Promise<ApprovalAudit[]> {
  const resp = await request(`/approvals/${encodeURIComponent(approvalId)}/audit`);
  return jsonOrThrow<ApprovalAudit[]>(resp);
}

export type ApprovalResolveInput = Schemas["ApprovalResolve"];

export type ConsoleSession = Schemas["ConsoleSessionOut"];
export type ConsoleSignInMethods = Schemas["ConsoleSignInMethodsOut"];

export type OwnedLink = Schemas["OwnedLinkOut"];

export async function getOwnedLinks(): Promise<Schemas["OwnedLinksOut"]> {
  return jsonOrThrow(await request("/identity/me/links", { cache: "no-store" }));
}

export async function startGithubLink(): Promise<Schemas["GithubLinkStartOut"]> {
  return jsonOrThrow(await request("/identity/me/github-link", { method: "POST" }));
}

export async function unlinkOwnedAccount(id: string): Promise<void> {
  await jsonOrThrow(await request(`/identity/me/links/${encodeURIComponent(id)}`, { method: "DELETE" }));
}

// Inspect the HttpOnly same-origin console session. No platform key is sent:
// the ambient cookie is the only credential on this identity boundary.
// Bypasses request() on purpose: a 401 here means signed out, not an expired
// session, so it must not fire the unauthorized listeners.
export async function getConsoleSession(): Promise<ConsoleSession> {
  const resp = await fetch(url("/console/session"), {
    credentials: "same-origin",
  });
  return jsonOrThrow<ConsoleSession>(resp);
}

// Exchange a single-use CLI-minted login code. The response never exposes the
// session token; the API installs it as an HttpOnly cookie.
// Bypasses request() on purpose: a 401 here means a bad code, not an expired
// session, so it must not fire the unauthorized listeners.
export async function exchangeConsoleLoginCode(code: string): Promise<ConsoleSession> {
  const resp = await fetch(url("/console/session"), {
    method: "POST",
    credentials: "same-origin",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ code }),
  });
  return jsonOrThrow<ConsoleSession>(resp);
}

// Which sign-in paths this install offers. Unauthenticated, and a failure means
// the login screen hides the organization link rather than guessing it is on.
// Bypasses request() so a 401 does not look like an expired console session.
export async function getConsoleSignInMethods(): Promise<ConsoleSignInMethods> {
  const resp = await fetch(url("/console/sign-in-methods"), { credentials: "same-origin" });
  return jsonOrThrow<ConsoleSignInMethods>(resp);
}

// End the cookie session. Direct fetch, same as the probe: a 401 here is the
// answer, not a signal to re-probe. True only when the API clears the cookie.
// It still names the expected identity, so a tab cannot end the session another
// person's sign-in put in the cookie; that refusal re-probes like any other.
export async function logoutConsoleSession(): Promise<boolean> {
  const resp = await fetch(url("/console/logout"), {
    ...withExpectedPrincipal({ method: "POST" }),
    credentials: "same-origin",
  });
  if (await isExpectedPrincipalRefusal(resp)) {
    notifyUnauthorized();
    return false;
  }
  return resp.status === 204;
}

export type PersonalEnrollment = Schemas["PersonalEnrollmentOut"];
export type EnrollmentIntent = Schemas["PersonalEnrollmentWrite"]["intent"];

/**
 * A refused enrollment call. Only the HTTP status and the API's machine code
 * survive: the message is a fixed string, so nothing the API or the person sent
 * (the token above all) can reach a log line, a toast or the DOM through it.
 */
export class EnrollmentApiError extends Error {
  status: number;
  code: string | null;
  constructor(status: number, code: string | null) {
    super("personal enrollment request refused");
    this.name = "EnrollmentApiError";
    this.status = status;
    this.code = code;
  }
}

async function enrollmentOrThrow(resp: Response): Promise<PersonalEnrollment> {
  if (resp.ok) return (await resp.json()) as PersonalEnrollment;
  const body: unknown = await resp.json().catch(() => null);
  let code: string | null = null;
  if (body && typeof body === "object" && "detail" in body) {
    const detail = (body as { detail: unknown }).detail;
    if (detail && typeof detail === "object" && "code" in detail) {
      const raw = (detail as { code: unknown }).code;
      if (typeof raw === "string") code = raw;
    }
  }
  throw new EnrollmentApiError(resp.status, code);
}

// The owner's own enrollment, read with the principal console session cookie.
export async function getPersonalEnrollment(): Promise<PersonalEnrollment> {
  return enrollmentOrThrow(await request("/personal-claude/enrollment", { cache: "no-store" }));
}

// Enroll (`expectedVersion` null), replace or reconnect. The token travels only
// in this request body; callers must not keep it in a cache or any storage.
export async function writePersonalEnrollment(
  intent: EnrollmentIntent,
  expectedVersion: number | null,
  token: string,
): Promise<PersonalEnrollment> {
  const resp = await request("/personal-claude/enrollment", {
    method: "PUT",
    cache: "no-store",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ intent, expected_version: expectedVersion, token }),
  });
  return enrollmentOrThrow(resp);
}

export async function disconnectPersonalEnrollment(expectedVersion: number): Promise<PersonalEnrollment> {
  const resp = await request(
    `/personal-claude/enrollment?expected_version=${encodeURIComponent(String(expectedVersion))}`,
    { method: "DELETE", cache: "no-store" },
  );
  return enrollmentOrThrow(resp);
}

// Resolve an approval (resolve-once compare-and-set) as the immutable subject
// in the HttpOnly console session. Like every call, it carries only the console
// cookie and no caller-asserted identity/channel fields. Designed failures are 401
// (session missing/revoked/expired), 403 (not authorized), 409 (already
// resolved), and 410 (expired).
export async function resolveApproval(approvalId: string, input: ApprovalResolveInput): Promise<ApprovalOut> {
  const resp = await request(`/approvals/${encodeURIComponent(approvalId)}/resolve`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(input),
  });
  return jsonOrThrow<ApprovalOut>(resp);
}

// ---- Behavior packs: per-agent opt-in deterministic behaviors (#870) ----
//
// The packs ride on the agent's stored config. A NULL agent row reads back as
// the all-off default, but the schema declares every pack and every pack field
// optional, so consumers fill absent fields from the same all-off defaults.

export type LoadPack = Schemas["LoadPackConfig"];

export type TipsPack = Schemas["TipsPackConfig"];

export type GreetingPack = Schemas["GreetingPackConfig"];

export type HelpPack = Schemas["HelpPackConfig"];

// One declared user-editable runtime knob. The settings pack is schema-only today
// (the override store + per-user edit UI are a deferred runtime), so the console
// surfaces the declared knobs read-only and round-trips them unchanged.
export type SettingConfig = Schemas["SettingConfig"];

export type SettingsPack = Schemas["SettingsPackConfig"];

export type NavPack = Schemas["NavPackConfig"];

export type BehaviorPacksConfig = Schemas["BehaviorPacksConfig"];

export async function getBehaviorPacks(agentId: string): Promise<BehaviorPacksConfig> {
  const resp = await request(`/agents/${agentId}/behavior-packs`);
  return jsonOrThrow<BehaviorPacksConfig>(resp);
}

// PUT the full behavior-packs config (the API validates + persists the whole
// object; there is no partial patch). A validation failure 422s server-side and
// the ApiError message carries the field-level reason for inline display. The
// change is read by the worker at the agent's next bind, not mid-turn.
export async function putBehaviorPacks(
  agentId: string,
  config: BehaviorPacksConfig,
): Promise<BehaviorPacksConfig> {
  const resp = await request(`/agents/${agentId}/behavior-packs`, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(config),
  });
  return jsonOrThrow<BehaviorPacksConfig>(resp);
}

// ---- Factory autonomy: which engineering decisions a factory may make (ADR 0299) ----
//
// The readback is the factory's whole policy: the default level, each enrolled CI
// workflow with its override and effective level, who changed each and when, and
// the level names and descriptions (the one copy lives in the API). Every write is
// a compare-and-set: it sends the readback's `version` as `expected_version`, and a
// stale version is refused with 409 carrying the current readback, so the console
// can show what is there now instead of silently overwriting it.

export type FactoryAutonomy = Schemas["FactoryAutonomyOut"];
export type FactoryAutonomyLevel = Schemas["FactoryAutonomyLevelOut"];
export type FactoryAutonomyWorkflow = Schemas["FactoryAutonomyWorkflowOut"];
export type FactoryAutonomyDefaultIn = Schemas["FactoryAutonomyDefaultIn"];
export type FactoryAutonomyWorkflowIn = Schemas["FactoryAutonomyWorkflowIn"];
export type FactoryAutonomyConflict = Schemas["FactoryAutonomyConflict"];
export type FactoryAutonomyRefusal = Schemas["FactoryAutonomyRefusal"];
export type FactoryAutonomyRefusalCode = FactoryAutonomyRefusal["detail"]["code"];

/** A write refused because the policy moved since it was read (409). */
export class FactoryAutonomyConflictError extends ApiError {
  currentVersion: number;
  current: FactoryAutonomy;
  constructor(conflict: FactoryAutonomyConflict) {
    super(409, `The policy is now at version ${conflict.detail.current_version}.`);
    this.name = "FactoryAutonomyConflictError";
    this.currentVersion = conflict.detail.current_version;
    this.current = conflict.detail.current;
  }
}

/** A coded refusal from the factory autonomy routes (unknown factory, workflow not enrolled, ...). */
export class FactoryAutonomyRefusalError extends ApiError {
  code: FactoryAutonomyRefusalCode;
  constructor(status: number, refusal: FactoryAutonomyRefusal) {
    super(status, refusal.detail.message);
    this.name = "FactoryAutonomyRefusalError";
    this.code = refusal.detail.code;
  }
}

function detailOf(body: unknown): Record<string, unknown> | null {
  if (!body || typeof body !== "object" || !("detail" in body)) return null;
  const detail = (body as { detail: unknown }).detail;
  return detail && typeof detail === "object" && !Array.isArray(detail)
    ? (detail as Record<string, unknown>)
    : null;
}

function isConflictBody(body: unknown): body is FactoryAutonomyConflict {
  const detail = detailOf(body);
  return (
    !!detail &&
    detail.code === "policy_version_conflict" &&
    typeof detail.current_version === "number" &&
    !!detail.current &&
    typeof detail.current === "object" &&
    typeof (detail.current as { version?: unknown }).version === "number"
  );
}

function isRefusalBody(body: unknown): body is FactoryAutonomyRefusal {
  const detail = detailOf(body);
  return !!detail && typeof detail.code === "string" && typeof detail.message === "string";
}

async function factoryAutonomyOrThrow(resp: Response): Promise<FactoryAutonomy> {
  if (resp.ok) return (await resp.json()) as FactoryAutonomy;
  const body = await resp.json().catch(() => null);
  if (resp.status === 409 && isConflictBody(body)) throw new FactoryAutonomyConflictError(body);
  if (isRefusalBody(body)) throw new FactoryAutonomyRefusalError(resp.status, body);
  throw new ApiError(resp.status, describeError(body) || resp.statusText || `HTTP ${resp.status}`);
}

function factoryAutonomyPath(agentId: string, suffix = ""): string {
  return `/agents/${encodeURIComponent(agentId)}/factory-autonomy${suffix}`;
}

export async function getFactoryAutonomy(agentId: string): Promise<FactoryAutonomy> {
  return factoryAutonomyOrThrow(await request(factoryAutonomyPath(agentId)));
}

// Set the factory default level (0 to 4). Returns the new readback; a stale
// `expected_version` throws FactoryAutonomyConflictError carrying the current one.
export async function setFactoryAutonomyDefault(
  agentId: string,
  input: FactoryAutonomyDefaultIn,
): Promise<FactoryAutonomy> {
  const resp = await request(factoryAutonomyPath(agentId, "/default"), {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(input),
  });
  return factoryAutonomyOrThrow(resp);
}

// Set one enrolled workflow's override, or "inherit" to follow the factory default.
// The repository is named by its immutable identity; the display path is not sent.
export async function setFactoryAutonomyWorkflow(
  agentId: string,
  input: FactoryAutonomyWorkflowIn,
): Promise<FactoryAutonomy> {
  const resp = await request(factoryAutonomyPath(agentId, "/workflow"), {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(input),
  });
  return factoryAutonomyOrThrow(resp);
}

// ---- Co-worker teams: scopes, members and work types (ADR 0307) ----
//
// Every write on an existing team is a compare-and-set on the readback's `version`:
// a stale version is refused with 409 carrying the current readback, so the console
// can swap it in instead of silently overwriting it. Other 409 and 404 answers are
// coded refusals. Slugs are immutable after create.

export type CoworkerTeam = Schemas["CoworkerTeamOut"];
export type CoworkerWorkType = Schemas["CoworkerWorkTypeOut"];
export type CoworkerWorkTypeTrigger = Schemas["CoworkerWorkTypeTriggerOut"];
export type CoworkerTeamCreateIn = Schemas["CoworkerTeamCreateIn"];
export type CoworkerTeamPatchIn = Schemas["CoworkerTeamPatchIn"];
export type CoworkerWorkTypeIn = Schemas["CoworkerWorkTypeIn"];
export type CoworkerIntakeRule = Schemas["CoworkerIntakeRuleOut"];
export type CoworkerIntakeRuleIn = Schemas["CoworkerIntakeRuleIn"];
export type CoworkerIntakeRuleDraftIn = Schemas["CoworkerIntakeRuleDraftIn"];
export type CoworkerIntakeRulePreviewIn = Schemas["CoworkerIntakeRulePreviewIn"];
export type CoworkerIntakeRulePreview = Schemas["CoworkerIntakeRulePreviewOut"];
export type SignalCatalog = Schemas["SignalCatalog"];
export type ProviderOptions = Schemas["ProviderOptionsOut"];
export type ProviderLabels = Schemas["ProviderLabelsOut"];
export type ProviderWorkflows = Schemas["ProviderWorkflowsOut"];
export type CoworkerTeamConflict = Schemas["CoworkerTeamConflict"];
export type CoworkerTeamRefusal = Schemas["CoworkerTeamRefusal"];
export type CoworkerTeamRefusalCode = CoworkerTeamRefusal["detail"]["code"];
export type WorkItemWorkType = Schemas["WorkItemWorkTypeOut"];

/** A write refused because the team moved since it was read (409). */
export class CoworkerTeamConflictError extends ApiError {
  currentVersion: number;
  current: CoworkerTeam;
  constructor(conflict: CoworkerTeamConflict) {
    super(409, `The team is now at version ${conflict.detail.current_version}.`);
    this.name = "CoworkerTeamConflictError";
    this.currentVersion = conflict.detail.current_version;
    this.current = conflict.detail.current;
  }
}

/** A coded refusal from the team routes (unknown team, slug taken, agent already assigned, ...). */
export class CoworkerTeamRefusalError extends ApiError {
  code: CoworkerTeamRefusalCode;
  constructor(status: number, refusal: CoworkerTeamRefusal) {
    super(status, refusal.detail.message);
    this.name = "CoworkerTeamRefusalError";
    this.code = refusal.detail.code;
  }
}

function isTeamConflictBody(body: unknown): body is CoworkerTeamConflict {
  const detail = detailOf(body);
  return (
    !!detail &&
    detail.code === "team_version_conflict" &&
    typeof detail.current_version === "number" &&
    !!detail.current &&
    typeof detail.current === "object" &&
    typeof (detail.current as { version?: unknown }).version === "number"
  );
}

async function coworkerTeamFailure(resp: Response): Promise<never> {
  const body = await resp.json().catch(() => null);
  if (resp.status === 409 && isTeamConflictBody(body)) throw new CoworkerTeamConflictError(body);
  if (isRefusalBody(body)) throw new CoworkerTeamRefusalError(resp.status, body as CoworkerTeamRefusal);
  throw new ApiError(resp.status, describeError(body) || resp.statusText || `HTTP ${resp.status}`);
}

async function coworkerTeamOrThrow(resp: Response): Promise<CoworkerTeam> {
  if (resp.ok) return (await resp.json()) as CoworkerTeam;
  return coworkerTeamFailure(resp);
}

function coworkerTeamPath(teamId: string, suffix = ""): string {
  return `/coworker-teams/${encodeURIComponent(teamId)}${suffix}`;
}

function jsonBody(method: string, input: unknown): RequestInit {
  return { method, headers: { "Content-Type": "application/json" }, body: JSON.stringify(input) };
}

// The teams in the caller's tenant; `agentId` narrows to the team holding that agent.
export async function listCoworkerTeams(params: { agentId?: string } = {}): Promise<CoworkerTeam[]> {
  const query = params.agentId ? `?agent_id=${encodeURIComponent(params.agentId)}` : "";
  const resp = await request(`/coworker-teams${query}`);
  if (!resp.ok) return coworkerTeamFailure(resp);
  return ((await resp.json()) as Schemas["CoworkerTeamListOut"]).items;
}

export async function getCoworkerTeam(teamId: string): Promise<CoworkerTeam> {
  return coworkerTeamOrThrow(await request(coworkerTeamPath(teamId)));
}

// Create a team at version 1. Not a compare-and-set: there is nothing to compare.
export async function createCoworkerTeam(input: CoworkerTeamCreateIn): Promise<CoworkerTeam> {
  return coworkerTeamOrThrow(await request("/coworker-teams", jsonBody("POST", input)));
}

export async function patchCoworkerTeam(
  teamId: string,
  input: CoworkerTeamPatchIn,
): Promise<CoworkerTeam> {
  return coworkerTeamOrThrow(await request(coworkerTeamPath(teamId), jsonBody("PATCH", input)));
}

export async function deleteCoworkerTeam(teamId: string, expectedVersion: number): Promise<void> {
  const resp = await request(
    coworkerTeamPath(teamId, `?expected_version=${encodeURIComponent(String(expectedVersion))}`),
    { method: "DELETE" },
  );
  if (!resp.ok) await coworkerTeamFailure(resp);
}

// Create a work type (`workTypeId` null, POST) or replace one (an id, PUT). Both
// answer with the whole team readback.
export async function upsertCoworkerWorkType(
  teamId: string,
  workTypeId: string | null,
  input: CoworkerWorkTypeIn,
): Promise<CoworkerTeam> {
  const resp =
    workTypeId === null
      ? await request(coworkerTeamPath(teamId, "/work-types"), jsonBody("POST", input))
      : await request(
          coworkerTeamPath(teamId, `/work-types/${encodeURIComponent(workTypeId)}`),
          jsonBody("PUT", input),
        );
  return coworkerTeamOrThrow(resp);
}

export async function deleteCoworkerWorkType(
  teamId: string,
  workTypeId: string,
  expectedVersion: number,
): Promise<CoworkerTeam> {
  const resp = await request(
    coworkerTeamPath(
      teamId,
      `/work-types/${encodeURIComponent(workTypeId)}?expected_version=${encodeURIComponent(String(expectedVersion))}`,
    ),
    { method: "DELETE" },
  );
  return coworkerTeamOrThrow(resp);
}

// ---- Signals and persisted intake rules (ADR 0312, #6381) ----

export async function getSignalCatalog(): Promise<SignalCatalog> {
  const resp = await request("/signals/catalog");
  if (!resp.ok) throw new ApiError(resp.status, `Could not load signals (HTTP ${resp.status}).`);
  return (await resp.json()) as SignalCatalog;
}

export async function listProviderOptions(
  teamId: string,
  signalKey: string,
): Promise<ProviderOptions> {
  const query = `?signal_key=${encodeURIComponent(signalKey)}`;
  const resp = await request(coworkerTeamPath(teamId, `/provider-options${query}`));
  if (!resp.ok) return coworkerTeamFailure(resp);
  return (await resp.json()) as ProviderOptions;
}

export async function listProviderLabels(
  teamId: string,
  connectionName: string,
  resourceNativeId: string,
): Promise<ProviderLabels> {
  const query = `?connection_name=${encodeURIComponent(connectionName)}&resource_native_id=${encodeURIComponent(resourceNativeId)}`;
  const resp = await request(coworkerTeamPath(teamId, `/provider-options/labels${query}`));
  if (!resp.ok) return coworkerTeamFailure(resp);
  return (await resp.json()) as ProviderLabels;
}

export async function listProviderWorkflows(
  teamId: string,
  connectionName: string,
  resourceNativeId: string,
): Promise<ProviderWorkflows> {
  const query = `?connection_name=${encodeURIComponent(connectionName)}&resource_native_id=${encodeURIComponent(resourceNativeId)}`;
  const resp = await request(coworkerTeamPath(teamId, `/provider-options/workflows${query}`));
  if (!resp.ok) return coworkerTeamFailure(resp);
  return (await resp.json()) as ProviderWorkflows;
}

export async function previewIntakeRule(
  teamId: string,
  input: CoworkerIntakeRulePreviewIn,
): Promise<CoworkerIntakeRulePreview> {
  const resp = await request(
    coworkerTeamPath(teamId, "/intake-rules/preview"),
    jsonBody("POST", input),
  );
  if (!resp.ok) return coworkerTeamFailure(resp);
  return (await resp.json()) as CoworkerIntakeRulePreview;
}

export async function upsertCoworkerIntakeRule(
  teamId: string,
  ruleId: string | null,
  input: CoworkerIntakeRuleIn,
): Promise<CoworkerTeam> {
  const resp =
    ruleId === null
      ? await request(coworkerTeamPath(teamId, "/intake-rules"), jsonBody("POST", input))
      : await request(
          coworkerTeamPath(teamId, `/intake-rules/${encodeURIComponent(ruleId)}`),
          jsonBody("PUT", input),
        );
  return coworkerTeamOrThrow(resp);
}

export async function deleteCoworkerIntakeRule(
  teamId: string,
  ruleId: string,
  expectedVersion: number,
): Promise<CoworkerTeam> {
  const resp = await request(
    coworkerTeamPath(
      teamId,
      `/intake-rules/${encodeURIComponent(ruleId)}?expected_version=${encodeURIComponent(String(expectedVersion))}`,
    ),
    { method: "DELETE" },
  );
  return coworkerTeamOrThrow(resp);
}
