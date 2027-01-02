import { createContext, useCallback, useContext, useMemo, useState, type ReactNode } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { getAgents, getConfig, type AgentOut } from "../api/client";
import { errorText } from "../lib/errors";

// Fallback workspace name shown while config is loading.
const DEFAULT_ORG_NAME = "Curie";
const EMPTY_AGENTS: AgentOut[] = [];

// The real-data layer for the console. It reads GET /agents through the shared
// React Query ["agents"] cache (avoiding duplicate /agents fetches alongside
// useAgents(true) in other views) and derives whether the account is fresh
// (onboarding) or has agents (live shell), plus the org name and runner model
// from GET /config.

export interface JustDeployed {
  name: string;
  channel: string;
}

export interface WiredData {
  /** Always true now that the console is backed by the live API; retained as the
   * enabled flag threaded into the react-query hooks. */
  wired: boolean;
  agents: AgentOut[];
  /** Configurable org/workspace name from GET /config; falls back to a default. */
  orgName: string;
  /** Model baked into the runner template for agents without an override. */
  defaultModel: string | null;
  // The budget of a run whose agent has none. Null where the API does not know it.
  defaultMaxUsdPerRun: number | null;
  defaultMaxOutputTokensPerRun: number | null;
  loading: boolean;
  error: string | null;
  refetch: () => void;
  /** Set after a successful wired deploy so the shell can show the honest next step. */
  justDeployed: JustDeployed | null;
  markDeployed: (d: JustDeployed) => void;
  clearDeployed: () => void;
}

const Ctx = createContext<WiredData | null>(null);

export function WiredProvider({ children }: { children: ReactNode }) {
  const queryClient = useQueryClient();
  const [justDeployed, setJustDeployed] = useState<JustDeployed | null>(null);

  const agentsQuery = useQuery({
    queryKey: ["agents"],
    queryFn: () => getAgents(),
  });

  // Org name is chrome-only; a failure here must not block the agent list, so
  // it swallows errors and keeps the default rather than surfacing on `error`.
  const configQuery = useQuery({
    queryKey: ["config"],
    queryFn: async () => {
      try {
        return await getConfig();
      } catch {
        return { org_name: DEFAULT_ORG_NAME, default_model: null };
      }
    },
  });

  const refetch = useCallback(() => {
    void queryClient.refetchQueries({ queryKey: ["agents"] }, { cancelRefetch: false });
    void queryClient.refetchQueries({ queryKey: ["config"] }, { cancelRefetch: false });
  }, [queryClient]);

  const markDeployed = useCallback((d: JustDeployed) => setJustDeployed(d), []);
  const clearDeployed = useCallback(() => setJustDeployed(null), []);

  const agents = agentsQuery.data ?? EMPTY_AGENTS;
  const orgName = configQuery.data?.org_name || DEFAULT_ORG_NAME;
  const defaultModel = configQuery.data?.default_model || null;
  const defaultMaxUsdPerRun = configQuery.data?.default_max_usd_per_run ?? null;
  const defaultMaxOutputTokensPerRun = configQuery.data?.default_max_output_tokens_per_run ?? null;
  const loading = agentsQuery.isPending || (agentsQuery.isFetching && agentsQuery.data === undefined);
  const error = agentsQuery.error ? errorText(agentsQuery.error) : null;

  const value = useMemo<WiredData>(
    () => ({
      wired: true,
      agents,
      orgName,
      defaultModel,
      defaultMaxUsdPerRun,
      defaultMaxOutputTokensPerRun,
      loading,
      error,
      refetch,
      justDeployed,
      markDeployed,
      clearDeployed,
    }),
    [agents, orgName, defaultModel, defaultMaxUsdPerRun, defaultMaxOutputTokensPerRun, loading, error, refetch, justDeployed, markDeployed, clearDeployed],
  );

  return <Ctx.Provider value={value}>{children}</Ctx.Provider>;
}

export function useWired(): WiredData {
  const v = useContext(Ctx);
  if (!v) throw new Error("useWired must be used within WiredProvider");
  return v;
}
