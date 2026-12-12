import { describe, expect, it } from "vitest";
import { initialState, navForPath, reducer } from "./store";
import type { AppState } from "./types";

const fresh = (): AppState => initialState();

describe("navForPath", () => {
  it("opens settings only for the settings paths", () => {
    expect(navForPath("/settings/claude-plan")).toBe("settings");
    expect(navForPath("/settings")).toBe("settings");
    expect(navForPath("/")).toBe("overview");
    expect(navForPath("/agents")).toBe("overview");
    expect(navForPath("/settings/claude-plan/extra")).toBe("overview");
  });

  it("reads that path into the first store state", () => {
    window.history.pushState({}, "", "/settings/claude-plan");
    expect(initialState().nav).toBe("settings");
    window.history.pushState({}, "", "/agents");
    expect(initialState().nav).toBe("overview");
    window.history.pushState({}, "", "/");
  });
});

describe("reducer state machine", () => {
  it("go navigates and closes an open agent detail", () => {
    let s = reducer(fresh(), { type: "openAgentDetail", id: "agent-1" });
    s = reducer(s, { type: "go", nav: "agents" });
    expect(s.nav).toBe("agents");
    expect(s.agentDetail).toBeNull();
  });

  it("confettiFire lands on overview and fires confetti exactly once", () => {
    let s = reducer(fresh(), { type: "deployStart" });
    expect(s.deploying).toBe(true);
    s = reducer(s, { type: "confettiFire" });
    expect(s.deploying).toBe(false);
    expect(s.nav).toBe("overview");
    expect(s.modal).toBeNull();
    expect(s.confetti).toBe(true);
    expect(s.confettiDone).toBe(true);

    // A second deploy does not re-fire confetti.
    s = reducer(s, { type: "confettiDone" });
    s = reducer(s, { type: "deployStart" });
    s = reducer(s, { type: "confettiFire" });
    expect(s.confetti).toBe(false);
  });

  it("deploy validation failure surfaces issues and stops the spinner", () => {
    let s = reducer(fresh(), { type: "deployStart" });
    s = reducer(s, { type: "deployFailedValidation", issues: [{ code: "x", message: "bad", location: "skill.md" }] });
    expect(s.deploying).toBe(false);
    expect(s.deployIssues?.length).toBe(1);
    expect(s.deployError).toBeNull();
    s = reducer(s, { type: "clearDeployErrors" });
    expect(s.deployIssues).toBeNull();
  });

  it("deploy failure surfaces a message", () => {
    const s = reducer(reducer(fresh(), { type: "deployStart" }), { type: "deployFailed", message: "boom" });
    expect(s.deploying).toBe(false);
    expect(s.deployError).toBe("boom");
    expect(s.deployIssues).toBeNull();
  });

  it("setEnv toggles the environment", () => {
    const s = reducer(fresh(), { type: "setEnv", env: "dev" });
    expect(s.env).toBe("dev");
  });

  it("setObsTab switches between the Approvals and Cost tabs", () => {
    expect(fresh().obsTab).toBe("approvals");
    const s = reducer(fresh(), { type: "setObsTab", tab: "cost" });
    expect(s.obsTab).toBe("cost");
  });

  it("go work-items opens Factory on its Work items tab", () => {
    const s = reducer(fresh(), { type: "go", nav: "work-items" });
    expect(s.nav).toBe("factory");
    expect(s.factoryTab).toBe("work-items");
  });

  it("setFactoryTab keeps the selected Factory tab", () => {
    const s = reducer(reducer(fresh(), { type: "go", nav: "factory" }), { type: "setFactoryTab", tab: "autonomy" });
    expect(s.factoryTab).toBe("autonomy");
    expect(reducer(s, { type: "go", nav: "agents" }).factoryTab).toBe("autonomy");
  });
});
