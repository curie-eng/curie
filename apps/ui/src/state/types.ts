import type { SettingsSection } from "./route";

export type Nav =
  | "overview"
  | "agents"
  | "work-items"
  | "factory"
  | "work"
  | "signals"
  | "autonomy"
  | "co-workers"
  | "cost"
  | "team"
  | "communication"
  | "memory"
  | "evals"
  | "observability"
  | "versions"
  | "connections"
  | "settings";

export type Env = "prod" | "dev";

export type ObsTab = "approvals" | "cost";
export type FactoryTab = "overview" | "on-its-own" | "autonomy" | "work-items" | "agent";
export type ModalKind = "new-agent";

// A plugin-format validator issue, surfaced inline when a wired deploy is
// rejected (mirrors api/client BundleIssue without importing across layers).
export interface DeployIssue {
  code: string;
  message: string;
  location: string;
}

export interface AppState {
  nav: Nav;
  // Which Settings section shows; its path is /settings or /settings/claude-plan.
  settingsSection: SettingsSection;
  env: Env;
  obsTab: ObsTab;
  factoryTab: FactoryTab;
  workIntakeFocus: { teamId?: string; workTypeId: string } | null;
  modal: ModalKind | null;
  toast: string | null;
  confetti: boolean;
  confettiDone: boolean;
  deploying: boolean;
  agentDetail: string | null;
  // Wired-deploy feedback surfaced in the create-agent modal.
  deployIssues: DeployIssue[] | null;
  deployError: string | null;
}

export type Action =
  | { type: "go"; nav: Nav }
  | { type: "settingsSection"; section: SettingsSection }
  // The browser moved (Back, Forward): show what the path names.
  // On `/`, `nav` is the view stored with that history entry. Missing nav
  // stays on the path, which is Overview.
  | { type: "locate"; pathname: string; nav?: Nav | null }
  | { type: "openModal"; modal: ModalKind }
  | { type: "closeModal" }
  | { type: "toast"; message: string | null }
  | { type: "setEnv"; env: Env }
  | { type: "setObsTab"; tab: ObsTab }
  | { type: "setFactoryTab"; tab: FactoryTab }
  | { type: "openWorkIntake"; workTypeId: string; teamId?: string }
  | { type: "clearWorkIntakeFocus" }
  | { type: "openAgentDetail"; id: string }
  | { type: "closeAgentDetail" }
  | { type: "deployStart" }
  | { type: "deploySucceeded" }
  | { type: "confettiFire" }
  | { type: "deployFailedValidation"; issues: DeployIssue[] }
  | { type: "deployFailed"; message: string }
  | { type: "clearDeployErrors" }
  | { type: "confettiDone" };
