import { useQueryClient } from "@tanstack/react-query";
import { createContext, useContext, useEffect, useRef, useState, type ReactNode } from "react";
import { C } from "../tokens";
import { Button, Card, Notice } from "../primitives";
import {
  ApiError,
  getConsoleSession,
  isUnauthorized,
  logoutConsoleSession,
  onUnauthorized,
  principalIdentity,
  setExpectedPrincipal,
  type ConsoleSession,
} from "../api/client";
import { ConsoleGateFrame, LoginScreen } from "../components/LoginScreen";
import { StoreProvider } from "./store";

// The global console sign-in gate (#1047, ADR-0083). The console authenticates
// only with the HttpOnly session cookie, so nothing behind this gate mounts
// (and no protected request is sent) until GET /console/session confirms a
// live, subject-bound session. Mounted in main.tsx outside WiredProvider. The
// gate owns the client store: the login screen and each signed-in identity get
// their own StoreProvider, so nothing one identity put in the store (a logs
// prefill, a toast from a late write) reaches the next.
//
// 401 policy: a 401 from a protected call does NOT sign the operator out by
// itself, because some routes refuse a live session by design (the state
// router accepts only the platform key or a sandbox token). It triggers one
// deduplicated re-probe of the session; only a 401 from that probe returns to
// the login screen. A live probe, or one the rate limiter refused, keeps the
// operator where they are and leaves the view to show its own error. A 409
// expected-principal refusal (the shared cookie now names someone else)
// triggers the same re-probe.

// The least time between focus-triggered session re-probes.
const FOCUS_RECHECK_MS = 15_000;
// One return to the tab fires visibilitychange and focus together; a focus this
// soon after a visibilitychange to visible counts as that same return.
const RETURN_PAIR_MS = 1_000;

const EXPIRED_NOTICE = "Your console session expired or was revoked. Mint a new login code and sign in again.";
const PRINCIPAL_EXPIRED_NOTICE = "Your session expired. Sign in again.";

// A login-code stub from before `kind` existed still counts as an operator
// session. A principal session is live even when its subject is only the
// principal id the API now returns.
function acceptsSession(session: ConsoleSession): boolean {
  if (session.kind === "principal") return true;
  return Boolean(session.subject?.trim());
}

type GateState =
  | { kind: "checking" }
  | { kind: "signedOut"; notice: string | null }
  | { kind: "unavailable"; message: string }
  | { kind: "signedIn"; session: ConsoleSession };

// Who a session belongs to. Tabs share the cookie, so another tab can replace
// the session this tab was rendered for. Cache keys written after an await
// include it, so a late response lands under the identity that sent it. It is
// the same identity every write names to the API (X-Curie-Expected-Principal).
export function identityOf(session: ConsoleSession): string {
  return principalIdentity(session);
}

// Entering signedIn names the identity every write acts as before anything
// behind the gate renders; entering signedOut clears it.
function enterSignedIn(session: ConsoleSession): GateState {
  setExpectedPrincipal(principalIdentity(session));
  return { kind: "signedIn", session };
}

function enterSignedOut(notice: string | null): GateState {
  setExpectedPrincipal(null);
  return { kind: "signedOut", notice };
}

function unavailableMessage(e: unknown): string {
  if (e instanceof ApiError && e.status === 429) return "Too many requests; wait a minute and retry.";
  if (e instanceof ApiError && e.status === 503) return "Console sign-in is temporarily unavailable.";
  return e instanceof Error ? e.message : String(e);
}

const Ctx = createContext<ConsoleSession | null>(null);
const SignOutCtx = createContext<(() => Promise<void>) | null>(null);

export function ConsoleSessionGate({ children }: { children: ReactNode }) {
  const [state, setState] = useState<GateState>({ kind: "checking" });
  const queryClient = useQueryClient();
  // Bumped by Retry to re-run the initial probe.
  const [attempt, setAttempt] = useState(0);
  // The in-flight mid-session re-probe, so concurrent 401s share one request.
  const reprobe = useRef<Promise<void> | null>(null);
  const lastProbeAt = useRef(0);
  // The session the re-probe is judging, kept after sign-out so a late 401
  // still knows whether the person or the operator was signed in.
  const sessionRef = useRef<ConsoleSession | null>(null);
  useEffect(() => {
    if (state.kind === "signedIn") sessionRef.current = state.session;
  }, [state]);

  const signOut = async () => {
    try {
      if (await logoutConsoleSession()) {
        // Cached responses belong to the session that fetched them (the global
        // staleTime would otherwise serve them to the next sign-in unrefetched).
        queryClient.clear();
        setState(enterSignedOut(null));
      }
    } catch {
      // A failed logout leaves the console up. The cookie is still live.
    }
  };

  useEffect(() => {
    let live = true;
    getConsoleSession()
      .then((session) => {
        if (!live) return;
        setState(acceptsSession(session) ? enterSignedIn(session) : enterSignedOut(null));
      })
      .catch((e: unknown) => {
        if (!live) return;
        setState(
          isUnauthorized(e) ? enterSignedOut(null) : { kind: "unavailable", message: unavailableMessage(e) },
        );
      });
    return () => {
      live = false;
    };
  }, [attempt]);

  const signedIn = state.kind === "signedIn";

  useEffect(() => {
    if (!signedIn) return;
    let live = true;
    // A focus or visibility return the throttle deferred, run when the window ends.
    let trailing: ReturnType<typeof setTimeout> | null = null;
    // When a visibilitychange to visible was seen and no focus has paired with it
    // yet, or null.
    let visibleAt: number | null = null;
    const recheck = () => {
      if (reprobe.current) return;
      // This probe starts after any deferred return, so it answers that return too.
      if (trailing !== null) {
        clearTimeout(trailing);
        trailing = null;
      }
      lastProbeAt.current = Date.now();
      reprobe.current = getConsoleSession()
        .then(
          (probed) => {
            // A live probe for a different identity means another tab signed out
            // and in underneath this one: drop what the old identity cached and
            // adopt the new one rather than keep showing the old data.
            const held = sessionRef.current;
            if (live && held && acceptsSession(probed) && identityOf(probed) !== identityOf(held)) {
              queryClient.clear();
              sessionRef.current = probed;
              setState(enterSignedIn(probed));
            }
          },
          (e: unknown) => {
            if (live && isUnauthorized(e)) {
              const notice =
                sessionRef.current?.kind === "principal" ? PRINCIPAL_EXPIRED_NOTICE : EXPIRED_NOTICE;
              queryClient.clear();
              setState(enterSignedOut(notice));
            }
          },
        )
        .finally(() => {
          reprobe.current = null;
        });
    };
    const unsubscribe = onUnauthorized(recheck);
    // The cookie is shared by every tab, and GET /agents accepts a principal as
    // well as an operator, so a swapped session need not produce a 401 here.
    // Coming back to the tab re-probes it, at most once per FOCUS_RECHECK_MS. A
    // return inside the window is deferred to the window's end, never dropped,
    // so a swap made just before it still surfaces without another event.
    const onReturn = (event: Event) => {
      if (document.visibilityState === "hidden") {
        // Leaving the tab ends the return, so the next event is a new one.
        visibleAt = null;
        return;
      }
      const now = Date.now();
      if (event.type === "focus") {
        // Only a focus right after a visibilitychange is the same return; any
        // other second event is a separate return and is handled on its own.
        const paired = visibleAt !== null && now - visibleAt < RETURN_PAIR_MS;
        visibleAt = null;
        if (paired) return;
      } else {
        visibleAt = now;
      }
      const wait = lastProbeAt.current + FOCUS_RECHECK_MS - now;
      if (wait <= 0 && !reprobe.current) {
        recheck();
        return;
      }
      if (trailing !== null) return;
      trailing = setTimeout(() => {
        trailing = null;
        if (!live) return;
        // A probe still in flight began before this return; probe again after it.
        const inFlight = reprobe.current;
        if (inFlight) {
          void inFlight.then(() => {
            if (live) recheck();
          });
        } else {
          recheck();
        }
      }, Math.max(wait, 0));
    };
    lastProbeAt.current = Date.now();
    window.addEventListener("focus", onReturn);
    document.addEventListener("visibilitychange", onReturn);
    return () => {
      live = false;
      if (trailing !== null) clearTimeout(trailing);
      unsubscribe();
      window.removeEventListener("focus", onReturn);
      document.removeEventListener("visibilitychange", onReturn);
    };
  }, [signedIn, queryClient]);

  switch (state.kind) {
    case "checking":
      return (
        <ConsoleGateFrame>
          <Notice>Checking console session…</Notice>
        </ConsoleGateFrame>
      );
    case "signedOut":
      return (
        <StoreProvider>
          <LoginScreen
            notice={state.notice}
            onSignedIn={(session) => {
              queryClient.clear();
              setState(enterSignedIn(session));
            }}
          />
        </StoreProvider>
      );
    case "unavailable":
      return (
        <ConsoleGateFrame testId="console-session-unavailable">
          <Card>
            <div style={{ fontSize: 15, fontWeight: 500, color: C.text, marginBottom: 6 }}>
              Console session unavailable
            </div>
            <div style={{ color: C.text2, fontSize: 13, marginBottom: 14 }}>{state.message}</div>
            <Button
              label="Retry"
              variant="primary"
              onClick={() => {
                setState({ kind: "checking" });
                setAttempt((n) => n + 1);
              }}
            />
          </Card>
        </ConsoleGateFrame>
      );
    case "signedIn":
      return (
        <SignOutCtx.Provider value={signOut}>
          <Ctx.Provider value={state.session}>
            {/* Keyed by identity: a new identity remounts the console on a fresh
                store, and a late dispatch from the old one lands in the
                discarded store. */}
            <StoreProvider key={identityOf(state.session)}>{children}</StoreProvider>
          </Ctx.Provider>
        </SignOutCtx.Provider>
      );
  }
}

// The signed-in console session. Only components rendered behind
// ConsoleSessionGate may call it.
export function useConsoleSession(): ConsoleSession {
  const session = useContext(Ctx);
  if (!session) throw new Error("useConsoleSession must be used within ConsoleSessionGate");
  return session;
}

// Null outside the gate, so chrome rendered by unit tests without a provider
// stays the operator shell.
export function useOptionalConsoleSession(): ConsoleSession | null {
  return useContext(Ctx);
}

export function useConsoleSignOut(): (() => Promise<void>) | null {
  return useContext(SignOutCtx);
}
