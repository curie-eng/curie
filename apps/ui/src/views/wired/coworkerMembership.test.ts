import { describe, expect, it } from "vitest";
import type { AgentOut, CoworkerTeam } from "../../api/client";
import { unassignedCoworkers } from "./coworkerMembership";

const agent = (id: string) => ({ id } as AgentOut);
const team = (ids: string[]) => ({ members: ids.map((agent_id) => ({ agent_id })) } as CoworkerTeam);

describe("unassigned co-workers", () => {
  it("excludes agents assigned to any team, including teams other than the selected one", () => {
    expect(unassignedCoworkers([agent("selected"), agent("elsewhere"), agent("legacy")], [team(["selected"]), team(["elsewhere"])])
      .map((row) => row.id)).toEqual(["legacy"]);
  });

  it("keeps pre-team agents reachable when no team exists", () => {
    expect(unassignedCoworkers([agent("legacy")], []).map((row) => row.id)).toEqual(["legacy"]);
  });
});
