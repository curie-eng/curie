import { openDetailedWork } from "./support/consoleNavigation";
import { test, expect, type Page } from "@playwright/test";
import { stubConsoleSession } from "./support/consoleSession";

// Wired Work items (#2577) in the stackless suite: GET /work-items and
// GET /work-items/{id} are stubbed with real-shaped responses via route
// interception, so these run headless with no backend.

// The console sits behind the login gate (#1047): sign this spec in.
test.beforeEach(async ({ page }) => {
  await stubConsoleSession(page);
});

const AGENT = { id: "ag-1", name: "factory", channels: [{ kind: "github", address: "acme-corp/acme-bot" }], created_at: "2026-09-01T00:00:00Z" };

function json(status: number, body: unknown) {
  return { status, contentType: "application/json", body: JSON.stringify(body) };
}

function item(overrides: Record<string, unknown> = {}) {
  return {
    id: "wi-1",
    agent_id: AGENT.id,
    tracker: {
      kind: "github",
      host: "github.com",
      scope_id: "4401",
      issue_id: "2577",
      display_key: null,
      url: "https://github.com/acme-corp/acme-bot/issues/2577",
    },
    repository: { code_host_kind: "github", host: "github.com", project_id: "4401", path: "acme-corp/acme-bot" },
    cancelled_at: null,
    created_at: "2026-09-22T10:00:00Z",
    updated_at: "2026-09-22T10:05:00Z",
    objective: "Implement the admitted work item",
    objective_truncated: false,
    requester: "U0REQUEST1",
    state: "published",
    actionable_cause: "PR opened; CI and review are the next signals",
    pr: { number: 123, url: "https://github.com/acme-corp/acme-bot/pull/123", status: "open" },
    publication: { status: "succeeded", revision_number: 1, approval_status: "approved" },
    correctness: { asserted: false, owner: "bundle" },
    ci: null,
    requests: [
      {
        sequence: 1,
        status: "completed",
        created_at: "2026-09-22T10:00:00Z",
        wait_deadline: "2026-09-23T10:00:00Z",
        started_at: "2026-09-22T10:01:00Z",
        execution_deadline: "2026-09-22T10:31:00Z",
        terminal_at: "2026-09-22T10:04:00Z",
        terminal_cause: "completed",
        termination_observation: null,
        capacity_deferrals: 0,
        last_deferral_reason: null,
      },
    ],
    memory_rules: { state: "absent", count: 0, rule_numbers: [], sha256: null, format_version: null },
    ...overrides,
  };
}

async function stubWorkItems(page: Page, items: object[]) {
  await page.route(/\/api\/agents(\?.*)?$/, (route) => route.fulfill(json(200, [AGENT])));
  await page.route(/\/api\/work-items\/[^/?]+(\?.*)?$/, (route) =>
    route.fulfill(
      json(
        200,
        item({
          ci: {
            state: "unavailable",
            reason: "app_not_configured",
            observed_at: "2026-09-22T10:06:00Z",
            head_sha: "1123456789abcdef0123456789abcdef01234567",
          },
        }),
      ),
    ),
  );
  await page.route(/\/api\/work-items(\?.*)?$/, (route) =>
    route.fulfill(json(200, { items, limit: 50, truncated: false })),
  );
}

async function openWorkItems(page: Page) {
  await page.goto("/?api=1");
  await openDetailedWork(page);
  await page.getByRole("button", { name: "Work items", exact: true }).click();
}

test("lists work items and opens a detail with the CI unavailable reason", async ({ page }) => {
  await stubWorkItems(page, [item()]);
  await openWorkItems(page);

  const row = page.getByTestId("work-item-row");
  await expect(row).toHaveCount(1);
  await expect(row).toContainText("published");
  await expect(row.getByRole("link", { name: /acme-corp\/acme-bot#2577/ })).toHaveAttribute(
    "href",
    "https://github.com/acme-corp/acme-bot/issues/2577",
  );

  await row.click();
  const detail = page.getByTestId("work-item-detail");
  await expect(detail).toBeVisible();
  await expect(detail).toContainText("unavailable");
  await expect(detail).toContainText("app_not_configured");
  await expect(detail).toContainText(/not asserted by the platform/i);
});

test("an empty install shows the truthful empty state", async ({ page }) => {
  await stubWorkItems(page, []);
  await openWorkItems(page);

  await expect(page.getByText(/no coworker work items/i)).toBeVisible();
  await expect(page.getByTestId("work-item-row")).toHaveCount(0);
});

test("a detail 404 says the item no longer exists", async ({ page }) => {
  await stubWorkItems(page, [item()]);
  await page.route(/\/api\/work-items\/[^/?]+(\?.*)?$/, (route) =>
    route.fulfill(json(404, { code: "not_found" })),
  );
  await openWorkItems(page);

  await page.getByTestId("work-item-row").click();
  await expect(page.getByText(/no longer exists/i)).toBeVisible();
});

const PINNED_RULES = {
  state: "selected",
  count: 2,
  rule_numbers: [1, 4],
  sha256: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
  format_version: 1,
};

function rule(number: number, text: string, state = "accepted") {
  return {
    id: `00000000-0000-4000-8000-00000000000${number}`,
    number,
    label: `R${number}`,
    scope_kind: "repository",
    scope_key: "github:github.com:4401",
    scope_label: "acme-corp/acme-bot",
    state,
    text,
    reason: "Reviewers asked for it twice.",
    source_url: null,
    proposed_by: "github:6601:octocat",
    proposed_at: "2026-11-18T09:00:00Z",
    accepted_by: null,
    accepted_at: null,
    rejected_by: null,
    rejected_at: null,
    removed_by: null,
    removed_at: null,
    version: 1,
  };
}

test("a detail names the learned rules pinned at admission, and an item with none shows no heading", async ({ page }) => {
  await stubWorkItems(page, [item({ memory_rules: PINNED_RULES })]);
  await page.route(/\/api\/work-items\/[^/?]+(\?.*)?$/, (route) =>
    route.fulfill(json(200, item({ memory_rules: PINNED_RULES }))),
  );
  await page.route(
    (url) => /\/api\/agents\/[^/]+\/memory\/rules$/.test(url.pathname),
    (route) =>
      route.fulfill(
        json(200, {
          rules: [
            rule(1, "Run the formatter before pushing."),
            rule(2, "Not pinned on this item."),
            rule(4, "Keep migrations reversible.", "removed"),
          ],
          scopes: [],
          in_force_limit: 20,
        }),
      ),
  );
  await openWorkItems(page);
  await page.getByTestId("work-item-row").click();

  const rules = page.getByTestId("work-item-learned-rules");
  await expect(rules).toContainText("2 pinned when this work item was admitted");
  await expect(rules.getByTestId("work-item-learned-rule")).toHaveCount(2);
  await expect(rules).toContainText("Run the formatter before pushing.");
  await expect(rules).toContainText("Keep migrations reversible.");
  await expect(rules).not.toContainText("Not pinned on this item.");
});

test("a detail with no pinned rules shows no learned rules section", async ({ page }) => {
  await stubWorkItems(page, [item()]);
  await openWorkItems(page);
  await page.getByTestId("work-item-row").click();

  await expect(page.getByTestId("work-item-detail")).toBeVisible();
  await expect(page.getByTestId("work-item-learned-rules")).toHaveCount(0);
});
