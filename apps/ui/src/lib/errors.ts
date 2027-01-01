import { ApiError } from "../api/client";

/** An error's own words, without its class name ("ApiError: ..."). */
export function errorText(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

/**
 * The full sentence for a failed observability read. `what` is a noun phrase such
 * as "run history", "cost history" or "eval results". Two refusals are normal setups, not faults, and get a next
 * step: the optional stack is off, and an organization sign-in may not read it.
 * The API gives neither a machine code, so both are told apart by its sentence
 * (curie_api/langfuse.py, curie_api/auth.py); anything else keeps its own words.
 */
export function observabilityErrorText(e: unknown, what: string): string {
  if (e instanceof ApiError && e.status === 503 && /observability.*disabled/i.test(e.message)) {
    return `This Curie installation runs without its optional observability stack, so there is no ${what} to show. Ask the person who runs Curie to turn it on.`;
  }
  if (e instanceof ApiError && e.status === 403 && /principal sessions are not permitted/i.test(e.message)) {
    return `Signing in with your organization does not give access to ${what} yet. For access, sign out and sign in with a one-time code from the Curie CLI.`;
  }
  return `Could not load ${what}: ${errorText(e)}`;
}
