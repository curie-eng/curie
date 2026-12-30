// Text shown by the read-only bundle file viewers. Valid JSON is pretty-printed
// with a 2-space indent so a one-line manifest reads as a document; anything that
// does not parse as JSON is returned exactly as stored. Presentation only: the
// stored bytes, the bundle API and bundle creation are unchanged.
export function formatBundleFileText(content: string): string {
  try {
    return JSON.stringify(JSON.parse(content), null, 2);
  } catch {
    return content;
  }
}
