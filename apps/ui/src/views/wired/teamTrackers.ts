import type { CoworkerTeam } from "../../api/client";

type Scope = CoworkerTeam["scopes"][number];

/** GitHub Issues uses the same repository identity as GitHub source control. */
export function trackerNames(scopes: Scope[]): string[] {
  const explicit = scopes.filter((scope) => scope.resource_kind === "tracker");
  if (explicit.length) return explicit.map((scope) => scope.display_name || scope.external_id);
  return scopes
    .filter((scope) => scope.resource_kind === "repository" && scope.provider_kind.toLowerCase() === "github")
    .map((scope) => `GitHub Issues · ${scope.display_name || scope.external_id}`);
}
