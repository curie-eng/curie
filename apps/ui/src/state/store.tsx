import {
  createContext,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
  type Dispatch,
  type ReactNode,
} from "react";
import type { Action, AppState, Nav } from "./types";
import { pathForRoute, routeForPath } from "./route";

// Views other than Settings share "/". Their history entry records which one,
// because the path alone cannot. Settings is named by its path.
const SHARED_NAV = new Set<string>([
  "overview",
  "agents",
  "work-items",
  "factory",
  "memory",
  "evals",
  "observability",
  "versions",
  "connections",
]);

function restoredNav(value: unknown): Nav | null {
  if (!value || typeof value !== "object" || !("nav" in value)) return null;
  const nav = (value as { nav: unknown }).nav;
  return typeof nav === "string" && SHARED_NAV.has(nav) ? (nav as Nav) : null;
}

// The first paint opens Settings for the two Settings paths; every other URL,
// including /agents, stays on Overview.
export function navForPath(pathname: string): Nav {
  return routeForPath(pathname).nav;
}

export function initialState(): AppState {
  const pathname = typeof window === "undefined" ? "/" : window.location.pathname;
  const route = routeForPath(pathname);
  // "/" does not name the view. A reload keeps the history entry, so the first
  // paint shows the view that entry recorded. A fresh load has none and stays
  // on Overview. A Settings path names its own view and ignores the entry.
  const recorded = typeof window === "undefined" ? null : restoredNav(window.history.state);
  const rawNav = pathname === "/" && recorded ? recorded : route.nav;
  // Work items now lives on the Factory page; the id still opens it there.
  const nav = rawNav === "work-items" ? "factory" : rawNav;
  return {
    nav,
    settingsSection: route.settingsSection,
    env: "prod",
    obsTab: "traces",
    factoryTab: rawNav === "work-items" ? "work-items" : "overview",
    modal: null,
    toast: null,
    confetti: false,
    confettiDone: false,
    deploying: false,
    agentDetail: null,
    traceOpen: null,
    tracesAgentId: null,
    logsPod: null,
    deployIssues: null,
    deployError: null,
    promotedEvalCases: [],
  };
}

export function reducer(s: AppState, a: Action): AppState {
  switch (a.type) {
    case "go":
      if (a.nav === "work-items") {
        return { ...s, nav: "factory", factoryTab: "work-items", agentDetail: null, traceOpen: null, tracesAgentId: null, logsPod: null };
      }
      return { ...s, nav: a.nav, agentDetail: null, traceOpen: null, tracesAgentId: null, logsPod: null };
    case "settingsSection":
      return {
        ...s,
        nav: "settings",
        settingsSection: a.section,
        agentDetail: null,
        traceOpen: null,
        tracesAgentId: null,
        logsPod: null,
      };
    case "locate": {
      const route = routeForPath(a.pathname);
      const located = a.pathname === "/" && a.nav && SHARED_NAV.has(a.nav) ? a.nav : route.nav;
      const nav = located === "work-items" ? "factory" : located;
      return {
        ...s,
        nav,
        factoryTab: located === "work-items" ? "work-items" : s.factoryTab,
        settingsSection: route.settingsSection,
        agentDetail: null,
        traceOpen: null,
        tracesAgentId: null,
        logsPod: null,
      };
    }
    case "openModal":
      return { ...s, modal: a.modal };
    case "closeModal":
      return { ...s, modal: null, deployIssues: null, deployError: null };
    case "toast":
      return { ...s, toast: a.message };
    case "addPromotedEvalCase":
      // Newest first; dedupe by id so re-promoting the same trace replaces it.
      return {
        ...s,
        promotedEvalCases: [
          a.evalCase,
          ...s.promotedEvalCases.filter((c) => c.id !== a.evalCase.id),
        ],
      };
    case "setEnv":
      return { ...s, env: a.env };
    case "setObsTab":
      // A manual tab switch clears any sandbox-logs prefill (openLogs sets the
      // tab directly, so its prefill survives; a subsequent user click drops it).
      return { ...s, obsTab: a.tab, traceOpen: null, tracesAgentId: null, logsPod: null };
    case "setFactoryTab":
      return { ...s, factoryTab: a.tab };
    case "viewTraces":
      // Jump to the Traces tab pre-filtered to one agent.
      return {
        ...s,
        nav: "observability",
        obsTab: "traces",
        agentDetail: null,
        traceOpen: null,
        tracesAgentId: a.agentId,
      };
    case "openTrace":
      return { ...s, traceOpen: a.id };
    case "closeTrace":
      return { ...s, traceOpen: null };
    case "openLogs":
      // Jump from a trace's detail into the Logs tab preselected to the serving
      // sandbox. The sandbox id doubles as the pod-name prefill (RealLogs notes
      // the sandbox_id<->pod-name assumption).
      return {
        ...s,
        nav: "observability",
        obsTab: "logs",
        traceOpen: null,
        agentDetail: null,
        tracesAgentId: null,
        logsPod: a.sandboxId,
      };
    case "openAgentDetail":
      return { ...s, agentDetail: a.id };
    case "closeAgentDetail":
      return { ...s, agentDetail: null, nav: "overview" };
    case "deployStart":
      return { ...s, deploying: true, deployIssues: null, deployError: null };
    case "confettiFire":
      // Backend-driven deploy success: close the modal, land on Overview, and
      // fire confetti once. The wired shell renders its own honest post-deploy
      // panel from real state.
      return {
        ...s,
        modal: null,
        deploying: false,
        deployIssues: null,
        deployError: null,
        nav: "overview",
        agentDetail: null,
        confetti: !s.confettiDone,
        confettiDone: true,
      };
    case "deployFailedValidation":
      return { ...s, deploying: false, deployIssues: a.issues, deployError: null };
    case "deployFailed":
      return { ...s, deploying: false, deployError: a.message, deployIssues: null };
    case "clearDeployErrors":
      return s.deployIssues || s.deployError ? { ...s, deployIssues: null, deployError: null } : s;
    case "confettiDone":
      return { ...s, confetti: false };
    default:
      return s;
  }
}

type EphemeralKey = "toast" | "modal" | "confetti";
type EphemeralState = Pick<AppState, EphemeralKey>;
type CoreState = Omit<AppState, EphemeralKey>;

function extractEphemeral(s: AppState): EphemeralState {
  return {
    toast: s.toast,
    modal: s.modal,
    confetti: s.confetti,
  };
}

function extractCore(s: AppState): CoreState {
  const { toast: _toast, modal: _modal, confetti: _confetti, ...core } = s;
  return core;
}

function hasCoreChanged(prev: AppState, next: AppState): boolean {
  return (
    next.nav !== prev.nav ||
    next.settingsSection !== prev.settingsSection ||
    next.env !== prev.env ||
    next.obsTab !== prev.obsTab ||
    next.factoryTab !== prev.factoryTab ||
    next.confettiDone !== prev.confettiDone ||
    next.deploying !== prev.deploying ||
    next.agentDetail !== prev.agentDetail ||
    next.traceOpen !== prev.traceOpen ||
    next.tracesAgentId !== prev.tracesAgentId ||
    next.logsPod !== prev.logsPod ||
    next.deployIssues !== prev.deployIssues ||
    next.deployError !== prev.deployError ||
    next.promotedEvalCases !== prev.promotedEvalCases
  );
}

interface EphemeralChannel {
  getSnapshot: () => EphemeralState;
  subscribe: (listener: (changed: ReadonlySet<EphemeralKey>) => void) => () => void;
}

interface StoreController {
  getCoreSnapshot: () => CoreState;
  subscribeCore: (listener: () => void) => () => void;
  ephemeralChannel: EphemeralChannel;
  dispatch: Dispatch<Action>;
  dispose: () => void;
}

function createStoreController(initial: AppState): StoreController {
  let state = initial;
  let coreState = extractCore(initial);
  let ephemeralState = extractEphemeral(initial);
  let toastTimer: ReturnType<typeof setTimeout> | null = null;
  const coreListeners = new Set<() => void>();
  const ephemeralListeners = new Set<(changed: ReadonlySet<EphemeralKey>) => void>();

  const clearToastTimer = () => {
    if (toastTimer !== null) {
      clearTimeout(toastTimer);
      toastTimer = null;
    }
  };

  const dispatch: Dispatch<Action> = (action) => {
    const prev = state;
    const next = reducer(prev, action);
    if (next === prev) return;
    state = next;

    // Auto-clear toasts after 2.5s, matching the canon's toast lifetime,
    // without re-rendering StoreProvider or core context consumers.
    if (next.toast !== prev.toast) {
      clearToastTimer();
      if (next.toast) {
        toastTimer = setTimeout(() => {
          toastTimer = null;
          dispatch({ type: "toast", message: null });
        }, 2500);
      }
    }

    const changedEphemeral = new Set<EphemeralKey>();
    if (next.toast !== prev.toast) changedEphemeral.add("toast");
    if (next.modal !== prev.modal) changedEphemeral.add("modal");
    if (next.confetti !== prev.confetti) changedEphemeral.add("confetti");
    if (changedEphemeral.size > 0) {
      ephemeralState = extractEphemeral(next);
      for (const listener of ephemeralListeners) {
        listener(changedEphemeral);
      }
    }

    if (hasCoreChanged(prev, next)) {
      coreState = extractCore(next);
      for (const listener of coreListeners) {
        listener();
      }
    }
  };

  const ephemeralChannel: EphemeralChannel = {
    getSnapshot: () => ephemeralState,
    subscribe: (listener) => {
      ephemeralListeners.add(listener);
      return () => {
        ephemeralListeners.delete(listener);
      };
    },
  };

  return {
    getCoreSnapshot: () => coreState,
    subscribeCore: (listener) => {
      coreListeners.add(listener);
      return () => {
        coreListeners.delete(listener);
      };
    },
    ephemeralChannel,
    dispatch,
    dispose: clearToastTimer,
  };
}

interface EphemeralTracker {
  channel: EphemeralChannel;
  subscribe: (onStoreChange: () => void) => () => void;
  getSnapshot: () => EphemeralState;
  read: <K extends EphemeralKey>(key: K) => EphemeralState[K];
}

function createEphemeralTracker(channel: EphemeralChannel): EphemeralTracker {
  const trackedKeys = new Set<EphemeralKey>();
  let snapshot = channel.getSnapshot();

  return {
    channel,
    subscribe: (onStoreChange) =>
      channel.subscribe((changed) => {
        for (const key of changed) {
          if (trackedKeys.has(key)) {
            snapshot = channel.getSnapshot();
            onStoreChange();
            return;
          }
        }
      }),
    getSnapshot: () => {
      if (trackedKeys.size > 0) {
        const latest = channel.getSnapshot();
        for (const key of trackedKeys) {
          if (latest[key] !== snapshot[key]) {
            snapshot = latest;
            break;
          }
        }
      }
      return snapshot;
    },
    read: <K extends EphemeralKey>(key: K): EphemeralState[K] => {
      trackedKeys.add(key);
      const latest = channel.getSnapshot();
      if (latest[key] !== snapshot[key]) {
        snapshot = latest;
      }
      return latest[key];
    },
  };
}

interface CoreStore {
  state: CoreState;
  dispatch: Dispatch<Action>;
  envDev: boolean;
}

interface Store {
  state: AppState;
  dispatch: Dispatch<Action>;
  envDev: boolean;
}

const StoreContext = createContext<CoreStore | null>(null);
const EphemeralStoreContext = createContext<EphemeralChannel | null>(null);

export function StoreProvider({ children }: { children: ReactNode }) {
  const [controller] = useState<StoreController>(() => createStoreController(initialState()));
  const coreState = useSyncExternalStore(
    controller.subscribeCore,
    controller.getCoreSnapshot,
    controller.getCoreSnapshot,
  );

  useEffect(() => () => controller.dispose(), [controller]);

  // Keep the address bar on the section the console shows, and show the section
  // the bar names after Back or Forward. The first render adopts the URL it was
  // opened at, so an unknown path is left alone until the person navigates.
  // Entries for "/" carry the view, because Agents and Overview share that path.
  const synced = useRef({ path: pathForRoute(coreState.nav, coreState.settingsSection), nav: coreState.nav });
  useEffect(() => {
    const onPop = (event: PopStateEvent) =>
      controller.dispatch({ type: "locate", pathname: window.location.pathname, nav: restoredNav(event.state) });
    window.addEventListener("popstate", onPop);
    return () => window.removeEventListener("popstate", onPop);
  }, [controller]);
  useEffect(() => {
    const path = pathForRoute(coreState.nav, coreState.settingsSection);
    if (path === synced.current.path && coreState.nav === synced.current.nav) return;
    synced.current = { path, nav: coreState.nav };
    // Already showing what the address names (after Back or Forward): no new entry.
    const shown = routeForPath(window.location.pathname);
    const shownPath = pathForRoute(shown.nav, shown.settingsSection);
    const recorded = restoredNav(window.history.state);
    const already =
      shownPath === path &&
      (path !== "/" || recorded === coreState.nav || (recorded === null && shown.nav === coreState.nav));
    if (!already) window.history.pushState({ nav: coreState.nav }, "", path);
  }, [coreState.nav, coreState.settingsSection]);

  const coreValue = useMemo<CoreStore>(
    () => ({
      state: coreState,
      dispatch: controller.dispatch,
      envDev: coreState.env === "dev",
    }),
    [coreState, controller.dispatch],
  );

  return (
    <EphemeralStoreContext.Provider value={controller.ephemeralChannel}>
      <StoreContext.Provider value={coreValue}>{children}</StoreContext.Provider>
    </EphemeralStoreContext.Provider>
  );
}

export function useStore(): Store {
  const core = useContext(StoreContext);
  const ephemeralChannel = useContext(EphemeralStoreContext);
  if (!core || !ephemeralChannel) {
    throw new Error("useStore must be used within StoreProvider");
  }

  // Subscribe lazily to ephemeral keys (`toast`, `modal`, `confetti`) only when
  // this component actually accesses them on `state`. Components like Sidebar,
  // Topbar, and active views never read those keys, so toast/modal/confetti
  // transitions do not trigger re-renders across the shell.
  const [tracker] = useState<EphemeralTracker>(() => createEphemeralTracker(ephemeralChannel));
  const ephemeral = useSyncExternalStore(tracker.subscribe, tracker.getSnapshot, tracker.getSnapshot);

  return useMemo<Store>(() => {
    const state = { ...core.state } as AppState;
    Object.defineProperties(state, {
      toast: {
        enumerable: true,
        configurable: true,
        get: () => tracker.read("toast"),
      },
      modal: {
        enumerable: true,
        configurable: true,
        get: () => tracker.read("modal"),
      },
      confetti: {
        enumerable: true,
        configurable: true,
        get: () => tracker.read("confetti"),
      },
    });

    // Reference `ephemeral` so useMemo creates a new Store when a tracked
    // ephemeral key updates.
    void ephemeral;

    return {
      state,
      dispatch: core.dispatch,
      envDev: core.envDev,
    };
  }, [core, ephemeral, tracker]);
}
