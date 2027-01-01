import { createContext, useContext, useEffect, useState, type ReactNode } from "react";
import { useQuery } from "@tanstack/react-query";
import { listCoworkerTeams, type CoworkerTeam } from "../api/client";
import { errorText } from "../lib/errors";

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
  const [selectedId, setSelectedId] = useState<string | null>(() => new URLSearchParams(window.location.search).get("team"));
  useEffect(() => {
    const onHistory = () => setSelectedId(new URLSearchParams(window.location.search).get("team"));
    window.addEventListener("popstate", onHistory);
    return () => window.removeEventListener("popstate", onHistory);
  }, []);
  const teams = query.data ?? [];
  const team = teams.find((candidate) => candidate.id === selectedId) ?? teams[0] ?? null;
  const select = (id: string) => {
    const url = new URL(window.location.href);
    url.searchParams.set("team", id);
    url.searchParams.delete("coworker");
    window.history.pushState({ ...window.history.state }, "", url);
    setSelectedId(id);
  };
  return (
    <TeamContext.Provider value={{
      teams,
      team,
      selectedId: team?.id ?? null,
      select,
      loading: query.isPending,
      error: query.error ? errorText(query.error) : null,
    }}>
      {children}
    </TeamContext.Provider>
  );
}

export function useOptionalTeam(): TeamSelection | null {
  return useContext(TeamContext);
}
