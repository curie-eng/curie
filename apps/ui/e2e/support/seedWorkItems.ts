import { execFileSync } from "node:child_process";
import { resolve } from "node:path";

// Seeds the work items the Work view specs read, through the repo's integration
// seeder against a migrated database, and returns the ids it printed. Work items
// are admitted by code host intake and have no public create route, so a spec
// cannot post them. Read the seeded states back through GET /work-items.
//
// Not a *.spec.ts file, so Playwright does not collect it as a test.

export type SeededWorkItems = {
  agent_id: string;
  version_id: string;
  selected_work_item_id: string;
  scheduled_work_item_id: string;
  published_work_item_id: string;
  failed_work_item_id: string;
  cancelled_work_item_id: string;
  questions_work_item_id: string;
  running_work_item_id: string;
  waiting_work_item_id: string;
  expired_work_item_id: string;
};

// The state each seeded item reads back as. `cancellation_requested` and
// `publishing` are not seeded: they need a runtime termination or a publication
// in flight, which the seeder does not run.
export const SEEDED_STATE_BY_KEY = {
  selected: "awaiting_approval",
  scheduled: "queued",
  published: "published",
  failed: "failed",
  cancelled: "cancelled",
  questions: "completed_unpublished",
  running: "running",
  waiting: "waiting",
  expired: "expired",
} as const;

export function seedWorkItems(repoRoot: string = resolve(process.cwd(), "../..")): SeededWorkItems {
  const out = execFileSync("uv", ["run", "python", "apps/ui/e2e/integration/seed_factory.py"], {
    cwd: repoRoot,
    encoding: "utf8",
  });
  return JSON.parse(out.trim().split("\n").pop()!) as SeededWorkItems;
}
