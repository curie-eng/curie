import { useEffect, useMemo, useRef, useState } from "react";
import { C, R } from "../../tokens";
import { Card, Notice } from "../../primitives";
import { useStore } from "../../state/store";
import { useWired } from "../../state/wired";
import { useAgentVersions, useVersionFiles } from "../../api/hooks";
import { isSkillPath, isSubagentPath } from "./bundleFrontMatter";
import { formatBundleFileText } from "./bundleFileText";

// Factory > Agent (#6203): what the factory agent is made of. Read-only: the
// model and reviewer model of the agent, and the files of its deployed bundle.

export function WiredFactoryAgent({ agentId, initialPath = null, initialCaseId = null, showSummary = true }: { agentId: string; initialPath?: string | null; initialCaseId?: string | null; showSummary?: boolean }) {
  const { dispatch } = useStore();
  const { agents } = useWired();
  const agent = agents.find((a) => a.id === agentId);
  const { versions, deployments, activeVersionId, loading, error } = useAgentVersions(agentId);
  const files = useVersionFiles(agentId, activeVersionId);
  const [picked, setPicked] = useState<string | null>(initialPath);
  const [closed, setClosed] = useState<Set<string>>(() => new Set());
  const toggleDirectory = (path: string) => setClosed((previous) => { const next = new Set(previous); if (next.has(path)) next.delete(path); else next.add(path); return next; });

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
      {showSummary ? <div style={{ display: "flex", gap: 12, flexWrap: "wrap", alignItems: "baseline", marginBottom: 12, fontSize: 13 }}>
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
      </div> : null}

      {showSummary ? <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(130px, 1fr))", gap: 12, marginBottom: 16 }}>
        <Fact testId="factory-agent-model" label="model" value={agent?.model ?? "platform default"} mono />
        <Fact testId="factory-agent-reviewer" label="reviewer model" value={agent?.reviewer_model ?? "not set"} mono />
        <Fact testId="factory-agent-subagents" label="subagents" value={subagents} />
        <Fact testId="factory-agent-skills" label="skills" value={skills} />
      </div> : null}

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
            <div style={{ color: C.muted, fontSize: 11, padding: "6px 8px", textTransform: "uppercase", letterSpacing: ".08em" }}>Files · {list.length}</div>
            {groups.map(([top, fs]) => top ? <Directory key={top} name={top} path={top} files={fs} selected={selected?.path ?? null} picked={setPicked} closed={closed} toggle={toggleDirectory} depth={0} /> : fs.map((file) => <FileRow key={file.path} path={file.path} name={file.path} selected={selected?.path ?? null} picked={setPicked} depth={0} />))}
          </Card>
          {selected ? <FileText path={selected.path} text={selected.content} caseId={selected.path === initialPath ? initialCaseId : null} /> : null}
        </div>
      ) : null}
    </div>
  );
}

type TreeProps = { selected: string | null; picked: (path: string) => void; depth: number };

function FileRow({ path, name, selected, picked, depth }: TreeProps & { path: string; name: string }) {
  return <button type="button" data-testid="factory-agent-file" aria-pressed={path === selected} onClick={() => picked(path)} style={{ display: "block", width: "100%", textAlign: "left", background: path === selected ? C.input : "none", border: 0, borderRadius: 6, padding: `5px 8px 5px ${12 + depth * 16}px`, color: path === selected ? C.text : C.text2, cursor: "pointer", fontFamily: C.mono, fontSize: 12, overflowWrap: "anywhere" }}><span aria-hidden="true" style={{ color: C.muted, marginRight: 7 }}>·</span>{name}</button>;
}

function Directory({ name, path, files, selected, picked, closed, toggle, depth }: TreeProps & { name: string; path: string; files: { path: string; content: string }[]; closed: Set<string>; toggle: (path: string) => void }) {
  const children = new Map<string, typeof files>();
  const direct: typeof files = [];
  for (const file of files) {
    const rest = file.path.slice(path.length + 1);
    const slash = rest.indexOf("/");
    if (slash < 0) direct.push(file);
    else { const child = rest.slice(0, slash); children.set(child, [...(children.get(child) ?? []), file]); }
  }
  const collapsed = closed.has(path);
  return <div data-testid={depth === 0 ? "factory-agent-group" : "factory-agent-directory"}>
    <button type="button" aria-expanded={!collapsed} onClick={() => toggle(path)} style={{ width: "100%", textAlign: "left", border: 0, background: "none", color: C.text2, padding: `6px 8px 6px ${8 + depth * 16}px`, cursor: "pointer", fontFamily: C.mono, fontSize: 12 }}><span aria-hidden="true" style={{ color: C.muted, marginRight: 7 }}>{collapsed ? "▸" : "▾"}</span>{name}/</button>
    {!collapsed ? <>
      {[...children.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([child, childFiles]) => <Directory key={child} name={child} path={`${path}/${child}`} files={childFiles} selected={selected} picked={picked} closed={closed} toggle={toggle} depth={depth + 1} />)}
      {direct.map((file) => <FileRow key={file.path} path={file.path} name={file.path.slice(path.length + 1)} selected={selected} picked={picked} depth={depth + 1} />)}
    </> : null}
  </div>;
}

function FileText({ path, text, caseId }: { path: string; text: string; caseId: string | null }) {
  const lines = formatBundleFileText(text).split("\n");
  const matchedLine = caseId === null ? -1 : lines.findIndex((line) => line.includes(`"id": ${JSON.stringify(caseId)}`));
  const reader = useRef<HTMLPreElement>(null);
  useEffect(() => {
    if (matchedLine >= 0 && reader.current) reader.current.scrollTop = Math.max(0, matchedLine - 4) * 18;
  }, [matchedLine, path]);
  return (
    <div style={{ flex: "2 1 320px", minWidth: 0 }}>
      <div style={{ display: "flex", gap: 8, flexWrap: "wrap", alignItems: "baseline", marginBottom: 6 }}>
        <span data-testid="factory-agent-path" style={{ fontFamily: C.mono, fontSize: 12, color: C.text, overflowWrap: "anywhere" }}>
          {path}
        </span>
        <span style={{ marginLeft: "auto", color: C.muted, fontSize: 11 }}>read-only · {lines.length} lines</span>
      </div>
      <pre
        ref={reader}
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
        {lines.map((line, index) => <span key={index} data-testid={index === matchedLine ? "factory-agent-case-line" : undefined} style={{ display: "block", background: index === matchedLine ? C.sel : undefined }}><span aria-hidden="true" style={{ display: "inline-block", width: 35, marginRight: 14, textAlign: "right", color: C.muted, userSelect: "none", borderRight: `1px solid ${C.border}`, paddingRight: 10 }}>{index + 1}</span>{line || " "}</span>)}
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
