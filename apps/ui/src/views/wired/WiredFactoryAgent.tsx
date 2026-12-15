import { useMemo, useState } from "react";
import { C, R } from "../../tokens";
import { Card, Notice } from "../../primitives";
import { useStore } from "../../state/store";
import { useWired } from "../../state/wired";
import { useAgentVersions, useVersionFiles } from "../../api/hooks";
import { isSkillPath, isSubagentPath, readFrontMatter } from "./bundleFrontMatter";
import { formatBundleFileText } from "./bundleFileText";

// Factory > Agent (#6203): what the factory agent is made of. Read-only: the
// model and reviewer model of the agent, and the files of its deployed bundle.

export function WiredFactoryAgent({ agentId }: { agentId: string }) {
  const { dispatch } = useStore();
  const { agents } = useWired();
  const agent = agents.find((a) => a.id === agentId);
  const { versions, deployments, activeVersionId, loading, error } = useAgentVersions(agentId);
  const files = useVersionFiles(agentId, activeVersionId);
  const [picked, setPicked] = useState<string | null>(null);

  const list = useMemo(() => [...(files.files ?? [])].sort((a, b) => a.path.localeCompare(b.path)), [files.files]);
  const groups = useMemo(() => {
    const out = new Map<string, typeof list>();
    for (const f of list) {
      const top = f.path.includes("/") ? f.path.split("/")[0] : "";
      out.set(top, [...(out.get(top) ?? []), f]);
    }
    return [...out.entries()];
  }, [list]);

  const deployed = deployments.some((d) => d.status === "active" && d.version_id === activeVersionId);
  const version = versions.find((v) => v.id === activeVersionId);
  const selected = list.find((f) => f.path === picked) ?? list[0] ?? null;
  const subagents = list.filter((f) => isSubagentPath(f.path)).length;
  const skills = list.filter((f) => isSkillPath(f.path)).length;

  return (
    <div data-testid="factory-agent">
      <div style={{ display: "flex", gap: 12, flexWrap: "wrap", alignItems: "baseline", marginBottom: 12, fontSize: 13 }}>
        <span style={{ color: C.muted }}>
          <span style={{ fontFamily: C.mono, color: C.text }}>{agent?.name ?? ""}</span>
          {version ? ` ${deployed ? "deployed" : "not deployed"} ${version.version_label}` : ""}
        </span>
        <button
          type="button"
          onClick={() => {
            dispatch({ type: "go", nav: "agents" });
            dispatch({ type: "openAgentDetail", id: agentId });
          }}
          style={{ marginLeft: "auto", background: "none", border: "none", padding: 0, color: C.link, fontSize: 13, cursor: "pointer" }}
        >
          open in Agents
        </button>
      </div>

      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(130px, 1fr))", gap: 12, marginBottom: 16 }}>
        <Fact testId="factory-agent-model" label="model" value={agent?.model ?? "platform default"} mono />
        <Fact testId="factory-agent-reviewer" label="reviewer model" value={agent?.reviewer_model ?? "not set"} mono />
        <Fact testId="factory-agent-subagents" label="subagents" value={subagents} />
        <Fact testId="factory-agent-skills" label="skills" value={skills} />
      </div>

      {loading || files.loading ? <Notice>Loading the bundle…</Notice> : null}
      {error || files.error ? <Notice>{`Could not load the bundle: ${error ?? files.error}`}</Notice> : null}
      {!loading && !files.loading && !error && !files.error && list.length === 0 ? (
        <div data-testid="factory-agent-empty" style={{ color: C.muted, fontSize: 13 }}>
          No files in this version.
        </div>
      ) : null}

      {list.length > 0 ? (
        <div style={{ display: "flex", flexWrap: "wrap", gap: 16, alignItems: "flex-start" }}>
          <Card style={{ flex: "1 1 220px", maxWidth: 300, minWidth: 0, padding: "8px 8px" }}>
            {groups.map(([top, fs]) => (
              <div key={top} data-testid="factory-agent-group">
                <div style={{ color: C.muted, fontSize: 12, padding: "6px 8px" }}>{top ? `${top}/` : "root"}</div>
                {fs.map((f) => {
                  const meta = fileMeta(f.path, f.content);
                  return (
                    <button
                      key={f.path}
                      type="button"
                      data-testid="factory-agent-file"
                      aria-pressed={f.path === selected?.path}
                      onClick={() => setPicked(f.path)}
                      style={{
                        display: "block",
                        width: "100%",
                        textAlign: "left",
                        background: f.path === selected?.path ? C.input : "none",
                        border: "none",
                        borderRadius: 6,
                        padding: "5px 8px",
                        color: C.text,
                        cursor: "pointer",
                        fontFamily: C.mono,
                        fontSize: 12,
                        overflowWrap: "anywhere",
                      }}
                    >
                      {f.path.slice(top ? top.length + 1 : 0)}
                      {meta ? (
                        <span style={{ display: "block", fontFamily: "inherit", color: C.muted, fontSize: 11 }}>
                          {meta.line}
                        </span>
                      ) : null}
                    </button>
                  );
                })}
              </div>
            ))}
          </Card>
          {selected ? <FileText path={selected.path} text={selected.content} /> : null}
        </div>
      ) : null}
    </div>
  );
}

function fileMeta(path: string, text: string): { line: string; model: string | null; unreadable: boolean } | null {
  if (!isSubagentPath(path) && !isSkillPath(path)) return null;
  const fm = readFrontMatter(text);
  if (!fm) return { line: "front matter not readable", model: null, unreadable: true };
  const line = [fm.name, fm.description].filter(Boolean).join(" · ");
  return { line, model: fm.model, unreadable: false };
}

function FileText({ path, text }: { path: string; text: string }) {
  const meta = fileMeta(path, text);
  return (
    <div style={{ flex: "2 1 320px", minWidth: 0 }}>
      <div style={{ display: "flex", gap: 8, flexWrap: "wrap", alignItems: "baseline", marginBottom: 6 }}>
        <span data-testid="factory-agent-path" style={{ fontFamily: C.mono, fontSize: 12, color: C.text, overflowWrap: "anywhere" }}>
          {path}
        </span>
        {meta?.model ? (
          <span style={{ marginLeft: "auto", color: C.muted, fontSize: 11.5 }}>{`declares model: ${meta.model}`}</span>
        ) : null}
      </div>
      <pre
        data-testid="factory-agent-text"
        style={{
          margin: 0,
          padding: "10px 12px",
          background: C.darkest,
          border: "1px solid " + C.border,
          borderRadius: R.card,
          color: C.text,
          fontFamily: C.mono,
          fontSize: 12,
          lineHeight: 1.5,
          maxHeight: 420,
          overflow: "auto",
          whiteSpace: "pre",
        }}
      >
        {formatBundleFileText(text)}
      </pre>
    </div>
  );
}

function Fact({ testId, label, value, mono }: { testId: string; label: string; value: string | number; mono?: boolean }) {
  return (
    <Card style={{ padding: "12px 14px" }}>
      <div data-testid={testId}>
        <div style={{ fontSize: 18, fontWeight: 600, color: C.text, fontFamily: mono ? C.mono : undefined, overflowWrap: "anywhere" }}>
          {value}
        </div>
        <div style={{ color: C.muted, fontSize: 11, marginTop: 2 }}>{label}</div>
      </div>
    </Card>
  );
}
