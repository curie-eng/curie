// Front matter of a subagent or skill file: the block between the first two
// `---` lines, read as simple `key: value` lines. No YAML library; anything
// richer than a single-line scalar is not read.

export interface FrontMatter {
  name: string;
  description: string | null;
  model: string | null;
}

const unquote = (v: string) => v.replace(/^(["'])(.*)\1$/, "$2");

/** Returns null when there is no block or the block has no `name`. */
export function readFrontMatter(text: string): FrontMatter | null {
  const lines = text.split(/\r?\n/);
  if (lines[0]?.trim() !== "---") return null;
  const end = lines.findIndex((l, i) => i > 0 && l.trim() === "---");
  if (end < 0) return null;
  const fields: Record<string, string> = {};
  for (const line of lines.slice(1, end)) {
    const m = /^([A-Za-z0-9_-]+):\s*(.*)$/.exec(line);
    if (m) fields[m[1]] = unquote(m[2].trim());
  }
  if (!fields.name) return null;
  return { name: fields.name, description: fields.description || null, model: fields.model || null };
}

export const isSubagentPath = (path: string) => /^agents\/[^/]+\.md$/.test(path);
export const isSkillPath = (path: string) => /^skills\/(.+\/)?SKILL\.md$/.test(path);
