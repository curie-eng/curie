import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";
import { cliCommand } from "./cliCommand";
import { CliHint } from "./CliHint";
import { StoreProvider } from "../state/store";
import { commandManifest } from "../generated/commandManifest";

// cliCommand is typed against the CLI manifest; these assert the *runtime*
// rendering (the type teeth are exercised by `pnpm typecheck`, not vitest).
describe("cliCommand", () => {
  it("renders a bare leaf command with no context", () => {
    expect(cliCommand("skill.up")).toBe("curie skill up");
  });

  it("renders a nested-group leaf path", () => {
    expect(cliCommand("dev.contracts")).toBe("curie dev contracts");
  });

  it("places a positional arg before flags, in clap order", () => {
    // `text` is positional; `channel`/`user` are flags -> positional leads.
    const cmd = cliCommand("local.message", {
      channel: "C123",
      text: "ship it",
      user: "U9",
    });
    expect(cmd).toBe("curie local message 'ship it' --channel C123 --user U9");
  });

  it("renders boolean flags as a bare --flag and omits false ones", () => {
    expect(cliCommand("local.up", { "dry-run": true, slack: false })).toBe(
      "curie local up --dry-run",
    );
  });

  it("leaves a value made only of safe characters unquoted", () => {
    expect(
      cliCommand("skill.message", { text: "a_b.c/d:e=f@g%h+i,j-k9", user: "U1" }),
    ).toBe("curie skill message a_b.c/d:e=f@g%h+i,j-k9 --user U1");
  });

  it("single-quotes whitespace, globs, $, backticks and quotes as one literal", () => {
    const text = (value: string) => cliCommand("skill.message", { text: value });
    expect(text("two words")).toBe("curie skill message 'two words'");
    expect(text("repo[1]")).toBe("curie skill message 'repo[1]'");
    expect(text("*.md")).toBe("curie skill message '*.md'");
    expect(text("$HOME")).toBe("curie skill message '$HOME'");
    expect(text("`id`")).toBe("curie skill message '`id`'");
    expect(text("it's")).toBe("curie skill message 'it'\\''s'");
    expect(text("")).toBe("curie skill message ''");
  });

  it("throws on a context key that is not an arg of the command", () => {
    // Cast through unknown to reach the runtime guard (the typed path forbids it).
    const bad = cliCommand as unknown as (a: string, c: Record<string, unknown>) => string;
    expect(() => bad("local.message", { nope: "x" })).toThrow(/not an argument/);
  });

  it("throws on an unknown command id", () => {
    const bad = cliCommand as unknown as (a: string) => string;
    expect(() => bad("local.nope")).toThrow(/unknown command/);
  });

  it("only resolves ids that exist in the imported manifest", () => {
    // Sanity: the manifest is the source of truth the resolver walks.
    const names = commandManifest.subcommands.map((s) => s.name);
    expect(names).toContain("local");
    expect(names).toContain("skill");
  });

  it("strips unused CLI prose and default metadata from the browser manifest", () => {
    const strippedKeys = new Set([
      "about",
      "help",
      "default_values",
      "possible_values",
      "short",
      "global",
      "required",
    ]);
    const walk = (node: Record<string, unknown>) => {
      for (const key of Object.keys(node)) {
        expect(strippedKeys.has(key), `unexpected command key ${key}`).toBe(false);
      }
      if (Array.isArray(node.args)) {
        for (const arg of node.args as Record<string, unknown>[]) {
          for (const key of Object.keys(arg)) {
            expect(strippedKeys.has(key), `unexpected arg key ${key}`).toBe(false);
          }
          expect(typeof arg.id).toBe("string");
          expect(typeof arg.positional).toBe("boolean");
        }
      }
      if (Array.isArray(node.subcommands)) {
        for (const sub of node.subcommands as Record<string, unknown>[]) walk(sub);
      }
    };
    walk(commandManifest as unknown as Record<string, unknown>);
  });

  it("feeds CliHint a resolved command that is copied verbatim", () => {
    const command = cliCommand("local.message", { text: "hi", channel: "C1" });
    render(
      <StoreProvider>
        <CliHint command={command} label="run it" />
      </StoreProvider>,
    );
    const btn = screen.getByRole("button", { name: `Copy command: ${command}` });
    expect(btn).toHaveAttribute("title", `$ ${command}`);
  });
});
