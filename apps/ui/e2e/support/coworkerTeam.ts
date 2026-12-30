import type { Page } from "@playwright/test";

export async function stubCoworkerTeam(page: Page, agent: { id: string; name: string }) {
  await page.route(/\/api\/coworker-teams(?:\?.*)?$/, (route) =>
    route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify({
        items: [{
          id: "team-1",
          name: "Software Development",
          slug: "software-development",
          description: "",
          version: 1,
          policy_version: 1,
          default_autonomy_level: 1,
          scopes: [],
          owners: [],
          members: [{ agent_id: agent.id, agent_name: agent.name }],
          work_types: [],
          answer_surfaces: ["console"],
          memory_scope_key: "team:team-1",
        }],
      }),
    }),
  );
}
