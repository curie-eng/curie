import type { AgentOut, CoworkerTeam } from "../../api/client";

// An agent is unassigned only when no co-worker team contains it. A member of
// another team must never appear in the installation-wide Unassigned view.
export function unassignedCoworkers(agents: AgentOut[], teams: CoworkerTeam[]): AgentOut[] {
  const assignedIds = new Set(teams.flatMap((team) => team.members.map((member) => member.agent_id)));
  return agents.filter((agent) => !assignedIds.has(agent.id));
}
