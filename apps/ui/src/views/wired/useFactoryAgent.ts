import { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useWired } from "../../state/wired";
import { listWorkItems, type AgentOut, type WorkItemOutcome } from "../../api/client";
import { REFETCH_MS } from "./factoryParts";
import { instantMs } from "../../lib/time";

const byNewest = (a: WorkItemOutcome, b: WorkItemOutcome) => instantMs(b.updated_at) - instantMs(a.updated_at);

// Which agent a factory page shows: the agent of the newest work item, else the
// first by name, fixed once the unfiltered list first settles so a later refresh
// never moves the page under an open panel. A picker is warranted only when
// `agents` has more than one entry. The same rule as the Coworker page.
export function useFactoryAgent(): {
  agents: AgentOut[];
  agentId: string | null;
  pick: (id: string) => void;
} {
  const { agents } = useWired();
  const [picked, setPicked] = useState<string | null>(null);
  const [defaulted, setDefaulted] = useState<string | null>(null);

  const defaultQuery = useQuery({
    queryKey: ["work", "defaultAgent"],
    queryFn: () => listWorkItems(),
    refetchInterval: REFETCH_MS,
  });

  const sorted = useMemo(() => [...agents].sort((a, b) => a.name.localeCompare(b.name)), [agents]);
  if (defaulted === null && defaultQuery.isSuccess && sorted.length > 0) {
    const newest = [...defaultQuery.data.items].sort(byNewest).find((i) => sorted.some((a) => a.id === i.agent_id));
    setDefaulted(newest?.agent_id ?? sorted[0].id);
  }
  const known = (id: string | null) => (id && sorted.some((a) => a.id === id) ? id : null);
  const agentId = known(picked) ?? known(defaulted) ?? (defaultQuery.isPending ? null : (sorted[0]?.id ?? null));

  return { agents: sorted, agentId, pick: setPicked };
}
