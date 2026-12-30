import { Profiler } from "react";
import { describe, expect, it, vi } from "vitest";
import { render, screen } from "@testing-library/react";
import { countLines, SkillEditor } from "./SkillEditor";

describe("SkillEditor", () => {
  it("counts lines accurately without splitting", () => {
    expect(countLines("")).toBe(1);
    expect(countLines("hello")).toBe(1);
    expect(countLines("a\nb")).toBe(2);
    expect(countLines("a\nb\n")).toBe(3);
    expect(countLines("a\nb\nc\nd")).toBe(4);
  });

  it("keeps gutter nodes stable when editing within a line and updates when lines change", () => {
    const onChange = vi.fn();
    const { rerender } = render(
      <Profiler id="editor" onRender={() => {}}>
        <SkillEditor path="skills/demo/SKILL.md" value={"line 1\nline 2\nline 3"} onChange={onChange} />
      </Profiler>,
    );

    const gutter = screen.getByTestId("skill-editor-gutter");
    expect(gutter.children).toHaveLength(3);
    const initialNodes = Array.from(gutter.children);

    // Typing within an existing line preserves the exact same gutter DOM nodes.
    rerender(
      <Profiler id="editor" onRender={() => {}}>
        <SkillEditor path="skills/demo/SKILL.md" value={"line 1 edited\nline 2\nline 3"} onChange={onChange} />
      </Profiler>,
    );
    expect(gutter.children).toHaveLength(3);
    expect(Array.from(gutter.children)).toEqual(initialNodes);

    // Adding a newline updates the gutter to 4 lines.
    rerender(
      <Profiler id="editor" onRender={() => {}}>
        <SkillEditor path="skills/demo/SKILL.md" value={"line 1 edited\nline 2\nline 3\nline 4"} onChange={onChange} />
      </Profiler>,
    );
    expect(gutter.children).toHaveLength(4);
    expect(gutter.children[3]).toHaveTextContent("4");
  });
});
