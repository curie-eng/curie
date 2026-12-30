import { describe, expect, it } from "vitest";
import { isSkillPath, isSubagentPath, readFrontMatter } from "./bundleFrontMatter";

describe("readFrontMatter", () => {
  it("reads name, description and model", () => {
    expect(readFrontMatter("---\nname: planner\ndescription: Plans\nmodel: sonnet\n---\nbody")).toEqual({
      name: "planner",
      description: "Plans",
      model: "sonnet",
    });
  });

  it("strips surrounding quotes", () => {
    const fm = readFrontMatter("---\nname: \"planner\"\ndescription: 'Plans it'\nmodel: \"opus\"\n---\n");
    expect(fm).toEqual({ name: "planner", description: "Plans it", model: "opus" });
  });

  it("keeps a colon inside the description", () => {
    const fm = readFrontMatter("---\nname: planner\ndescription: Use when: the plan is ready\n---\n");
    expect(fm?.description).toBe("Use when: the plan is ready");
  });

  it("reads null without a block or without a name", () => {
    expect(readFrontMatter("just text")).toBeNull();
    expect(readFrontMatter("---\nname: open\nno close")).toBeNull();
    expect(readFrontMatter("---\ndescription: nameless\n---\n")).toBeNull();
  });

  it("leaves model and description null when absent", () => {
    expect(readFrontMatter("---\nname: a\n---\n")).toEqual({ name: "a", description: null, model: null });
  });
});

describe("path matchers", () => {
  it("matches subagent and skill files only", () => {
    expect(isSubagentPath("agents/a.md")).toBe(true);
    expect(isSubagentPath("agents/x/a.md")).toBe(false);
    expect(isSkillPath("skills/a/SKILL.md")).toBe(true);
    expect(isSkillPath("skills/a/b/SKILL.md")).toBe(true);
    expect(isSkillPath("skills/a/README.md")).toBe(false);
  });
});
