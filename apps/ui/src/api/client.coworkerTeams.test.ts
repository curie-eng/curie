import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  ApiError,
  CoworkerTeamConflictError,
  CoworkerTeamRefusalError,
  createCoworkerTeam,
  deleteCoworkerTeam,
  deleteCoworkerWorkType,
  getCoworkerTeam,
  listCoworkerTeams,
  patchCoworkerTeam,
  upsertCoworkerWorkType,
  type CoworkerTeam,
  type CoworkerWorkTypeIn,
} from "./client";

const TEAM_ID = "11111111-1111-1111-1111-111111111111";
const AGENT_ID = "22222222-2222-2222-2222-222222222222";
const WORK_TYPE_ID = "33333333-3333-3333-3333-333333333333";

function team(version: number): CoworkerTeam {
  return {
    id: TEAM_ID,
    tenant_id: "44444444-4444-4444-4444-444444444444",
    slug: "release",
    name: "Release",
    description: "",
    owners: [],
    scopes: [],
    members: [],
    memory_scope_key: "team:" + TEAM_ID,
    default_autonomy_level: 2,
    default_question_policy: "",
    work_types: [],
    intake_rules: [],
    levels: [],
    always_ask: "",
    answer_surfaces: ["console"],
    version,
    policy_version: 1,
    created_at: "2026-01-01T00:00:00Z",
    updated_by: null,
    updated_at: null,
  };
}

function reply(status: number, body?: unknown) {
  return vi.fn().mockImplementation(async () =>
    status === 204
      ? new Response(null, { status })
      : new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } }),
  );
}

function lastCall(): { url: string; init: RequestInit } {
  const calls = vi.mocked(fetch).mock.calls;
  const [url, init] = calls[calls.length - 1];
  return { url: String(url), init: (init ?? {}) as RequestInit };
}

const WORK_TYPE_INPUT: CoworkerWorkTypeIn = {
  slug: "triage",
  name: "Triage",
  objective: "Sort incoming issues",
  acceptable_result: "Each issue labelled",
  admission_rule: "",
  expected_version: 3,
};

beforeEach(() => {
  vi.stubGlobal("fetch", reply(200, { items: [] }));
});
afterEach(() => {
  vi.unstubAllGlobals();
});

describe("reads", () => {
  it("lists teams and unwraps items", async () => {
    vi.stubGlobal("fetch", reply(200, { items: [team(1)] }));
    const got = await listCoworkerTeams();
    expect(got.map((t) => t.id)).toEqual([TEAM_ID]);
    expect(lastCall().url).toBe("/api/coworker-teams");
  });

  it("narrows the list to one agent with agent_id", async () => {
    await listCoworkerTeams({ agentId: AGENT_ID });
    expect(lastCall().url).toBe(`/api/coworker-teams?agent_id=${AGENT_ID}`);
  });

  it("reads one team", async () => {
    vi.stubGlobal("fetch", reply(200, team(4)));
    expect((await getCoworkerTeam(TEAM_ID)).version).toBe(4);
    expect(lastCall().url).toBe(`/api/coworker-teams/${TEAM_ID}`);
  });
});

describe("writes", () => {
  it("creates with POST and the body unchanged", async () => {
    vi.stubGlobal("fetch", reply(201, team(1)));
    const input = { slug: "release", name: "Release", member_agent_ids: [AGENT_ID] };
    await createCoworkerTeam(input);
    const { url, init } = lastCall();
    expect(url).toBe("/api/coworker-teams");
    expect(init.method).toBe("POST");
    expect(JSON.parse(String(init.body))).toEqual(input);
  });

  it("patches with PATCH carrying expected_version", async () => {
    vi.stubGlobal("fetch", reply(200, team(3)));
    const got = await patchCoworkerTeam(TEAM_ID, { expected_version: 2, name: "Renamed" });
    const { url, init } = lastCall();
    expect(url).toBe(`/api/coworker-teams/${TEAM_ID}`);
    expect(init.method).toBe("PATCH");
    expect(JSON.parse(String(init.body))).toEqual({ expected_version: 2, name: "Renamed" });
    expect(got.version).toBe(3);
  });

  it("deletes a team with expected_version in the query and resolves on 204", async () => {
    vi.stubGlobal("fetch", reply(204));
    await expect(deleteCoworkerTeam(TEAM_ID, 5)).resolves.toBeUndefined();
    const { url, init } = lastCall();
    expect(url).toBe(`/api/coworker-teams/${TEAM_ID}?expected_version=5`);
    expect(init.method).toBe("DELETE");
  });

  it("posts a new work type when the id is null", async () => {
    vi.stubGlobal("fetch", reply(201, team(4)));
    await upsertCoworkerWorkType(TEAM_ID, null, WORK_TYPE_INPUT);
    const { url, init } = lastCall();
    expect(url).toBe(`/api/coworker-teams/${TEAM_ID}/work-types`);
    expect(init.method).toBe("POST");
    expect(JSON.parse(String(init.body))).toEqual(WORK_TYPE_INPUT);
  });

  it("puts an existing work type when an id is given", async () => {
    vi.stubGlobal("fetch", reply(200, team(4)));
    await upsertCoworkerWorkType(TEAM_ID, WORK_TYPE_ID, WORK_TYPE_INPUT);
    const { url, init } = lastCall();
    expect(url).toBe(`/api/coworker-teams/${TEAM_ID}/work-types/${WORK_TYPE_ID}`);
    expect(init.method).toBe("PUT");
  });

  it("deletes a work type and returns the team readback", async () => {
    vi.stubGlobal("fetch", reply(200, team(6)));
    const got = await deleteCoworkerWorkType(TEAM_ID, WORK_TYPE_ID, 5);
    const { url, init } = lastCall();
    expect(url).toBe(`/api/coworker-teams/${TEAM_ID}/work-types/${WORK_TYPE_ID}?expected_version=5`);
    expect(init.method).toBe("DELETE");
    expect(got.version).toBe(6);
  });
});

describe("refusals", () => {
  const conflict = { detail: { code: "team_version_conflict", current_version: 7, current: team(7) } };

  it("a stale write throws CoworkerTeamConflictError carrying the current readback", async () => {
    vi.stubGlobal("fetch", reply(409, conflict));
    const err = await patchCoworkerTeam(TEAM_ID, { expected_version: 2 }).catch((e) => e);
    expect(err).toBeInstanceOf(CoworkerTeamConflictError);
    expect(err).toBeInstanceOf(ApiError);
    expect(err.status).toBe(409);
    expect(err.currentVersion).toBe(7);
    expect(err.current.version).toBe(7);
  });

  it.each([
    ["delete team", () => deleteCoworkerTeam(TEAM_ID, 1)],
    ["work type upsert", () => upsertCoworkerWorkType(TEAM_ID, WORK_TYPE_ID, WORK_TYPE_INPUT)],
    ["work type delete", () => deleteCoworkerWorkType(TEAM_ID, WORK_TYPE_ID, 1)],
  ])("a stale %s throws the conflict error", async (_name, call) => {
    vi.stubGlobal("fetch", reply(409, conflict));
    await expect(call()).rejects.toBeInstanceOf(CoworkerTeamConflictError);
  });

  it("a coded refusal throws CoworkerTeamRefusalError with its code and status", async () => {
    vi.stubGlobal(
      "fetch",
      reply(409, { detail: { code: "agent_already_assigned", message: "That agent is on another team." } }),
    );
    const err = await patchCoworkerTeam(TEAM_ID, { expected_version: 2, member_agent_ids: [AGENT_ID] }).catch((e) => e);
    expect(err).toBeInstanceOf(CoworkerTeamRefusalError);
    expect(err.code).toBe("agent_already_assigned");
    expect(err.status).toBe(409);
    expect(err.message).toBe("That agent is on another team.");
  });

  it("a 409 refusal on team delete is a refusal, not a conflict", async () => {
    vi.stubGlobal("fetch", reply(409, { detail: { code: "team_has_members", message: "Team still has members." } }));
    const err = await deleteCoworkerTeam(TEAM_ID, 1).catch((e) => e);
    expect(err).toBeInstanceOf(CoworkerTeamRefusalError);
    expect(err.code).toBe("team_has_members");
  });

  it("an unknown team is a refusal with status 404", async () => {
    vi.stubGlobal("fetch", reply(404, { detail: { code: "coworker_team_not_found", message: "No such team." } }));
    const err = await getCoworkerTeam(TEAM_ID).catch((e) => e);
    expect(err).toBeInstanceOf(CoworkerTeamRefusalError);
    expect(err.status).toBe(404);
  });

  it("a validation error is a plain ApiError, neither conflict nor refusal", async () => {
    vi.stubGlobal("fetch", reply(422, { detail: [{ loc: ["body", "slug"], msg: "field required" }] }));
    const err = await createCoworkerTeam({ slug: "", name: "" }).catch((e) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).not.toBeInstanceOf(CoworkerTeamConflictError);
    expect(err).not.toBeInstanceOf(CoworkerTeamRefusalError);
    expect(err.status).toBe(422);
  });

  it("a conflict-coded body without a readback falls back to a plain ApiError", async () => {
    vi.stubGlobal("fetch", reply(409, { detail: { code: "team_version_conflict", current_version: 7 } }));
    const err = await patchCoworkerTeam(TEAM_ID, { expected_version: 2 }).catch((e) => e);
    expect(err).not.toBeInstanceOf(CoworkerTeamConflictError);
    expect(err).toBeInstanceOf(ApiError);
  });
});
