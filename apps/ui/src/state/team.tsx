import { createContext, useContext, useState, type ReactNode } from "react";
import { useQuery } from "@tanstack/react-query";
import { listCoworkerTeams, type CoworkerTeam } from "../api/client";

interface TeamSelection {
  teams: CoworkerTeam[];
  team: CoworkerTeam | null;
  selectedId: string | null;
  select: (id: string) => void;
  loading: boolean;
  error: string | null;
}

const TeamContext = createContext<TeamSelection | null>(null);

export function TeamProvider({ children }: { children: ReactNode }) {
  const query = useQuery({ queryKey: ["coworkerTeams"], queryFn: () => listCoworkerTeams() });
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const teams = query.data ?? [];
  const team = teams.find((candidate) => candidate.id === selectedId) ?? teams[0] ?? null;
  return (
    <TeamContext.Provider value={{
      teams,
      team,
      selectedId: team?.id ?? null,
      select: setSelectedId,
      loading: query.isPending,
      error: query.error ? String(query.error) : null,
    }}>
      {children}
    </TeamContext.Provider>
  );
}

export function useOptionalTeam(): TeamSelection | null {
  return useContext(TeamContext);
}
