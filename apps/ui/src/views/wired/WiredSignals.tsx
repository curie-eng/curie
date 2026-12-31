import { useQuery } from "@tanstack/react-query";
import { C } from "../../tokens";
import { Card, Chip, Notice, SectionTitle } from "../../primitives";
import { getSignalCatalog } from "../../api/client";

// Read-only catalog of the code-defined signals and implemented provider pairs
// (ADR 0312). The API owns the definitions; this view never invents a detector.
export function WiredSignals() {
  const catalog = useQuery({ queryKey: ["signalCatalog"], queryFn: () => getSignalCatalog() });
  if (catalog.isLoading) return <div><SectionTitle title="Signals" sub="Signals Curie can observe and the fields intake rules can match." /><Notice>Loading signals…</Notice></div>;
  if (catalog.error) return <div><SectionTitle title="Signals" sub="Signals Curie can observe and the fields intake rules can match." /><Notice>Could not load signals: {catalog.error instanceof Error ? catalog.error.message : String(catalog.error)}</Notice></div>;
  const data = catalog.data;
  if (!data) return <div><SectionTitle title="Signals" /><Notice>No signals are available.</Notice></div>;
  return <div data-testid="signals-catalog">
    <SectionTitle title="Signals" sub="Signals Curie can observe and the fields intake rules can match. Detection is platform code; Team setup chooses which observed signals start which work." />
    <Card>
      <h2 style={{ margin: "0 0 8px", fontSize: 15, color: C.text }}>Implemented provider pairs</h2>
      <p style={{ margin: "0 0 14px", fontSize: 12.5, color: C.text2, lineHeight: 1.5 }}>Only provider and signal pairs with implemented detection appear here. A source adapter that is not implemented for a signal is not listed as available.</p>
      <div style={{ display: "grid", gap: 8 }}>
        {data.provider_pairs.map((pair) => <div key={`${pair.provider_kind}-${pair.signal_key}`} data-testid={`signal-provider-${pair.provider_kind}-${pair.signal_key}`} style={{ display: "grid", gridTemplateColumns: "minmax(100px, .7fr) minmax(160px, 1fr) minmax(0, 1.5fr) auto", gap: 12, alignItems: "start", borderTop: `1px solid ${C.border}`, padding: "10px 0", fontSize: 12.5 }}>
          <strong style={{ color: C.text }}>{pair.provider_name}</strong>
          <span style={{ color: C.text, fontFamily: C.mono }}>{pair.signal_key}</span>
          <span style={{ color: C.text2, lineHeight: 1.45 }}>{pair.notes}</span>
          <Chip color={C.brand}>Implemented</Chip>
        </div>)}
      </div>
    </Card>
    <div style={{ height: 14 }} />
    {data.definitions.map((definition) => <Card key={definition.key}>
      <div style={{ display: "flex", alignItems: "center", gap: 10, flexWrap: "wrap", marginBottom: 8 }}>
        <h2 style={{ margin: 0, fontSize: 15, color: C.text }}>{definition.name}</h2>
        <span style={{ color: C.text2, fontFamily: C.mono, fontSize: 12 }}>{definition.key}</span>
        <Chip color={C.brand}>{definition.status === "implemented" ? "Implemented" : definition.status}</Chip>
      </div>
      <p style={{ margin: "0 0 8px", fontSize: 12.5, color: C.text2, lineHeight: 1.5 }}>{definition.description}</p>
      <p style={{ margin: "0 0 12px", fontSize: 12, color: C.muted, lineHeight: 1.5 }}>{`Logical work key: ${definition.logical_work_key}`}</p>
      <div style={{ overflowX: "auto" }}>
        <table style={{ width: "100%", borderCollapse: "collapse" }}>
          <thead><tr>{["Field", "Type", "Meaning", "Sample"].map((title) => <th key={title} style={{ textAlign: "left", padding: "7px 8px", borderBottom: `1px solid ${C.border}`, color: C.muted, fontSize: 11.5, fontWeight: 500 }}>{title}</th>)}</tr></thead>
          <tbody>{definition.fields.map((field) => <tr key={field.name}>
            <td style={{ padding: "8px", borderBottom: `1px solid ${C.border}`, color: C.text, fontFamily: C.mono, fontSize: 12 }}>{field.name}</td>
            <td style={{ padding: "8px", borderBottom: `1px solid ${C.border}`, color: C.text2, fontFamily: C.mono, fontSize: 12 }}>{field.type}</td>
            <td style={{ padding: "8px", borderBottom: `1px solid ${C.border}`, color: C.text2, fontSize: 12.5, lineHeight: 1.45 }}>{field.meaning}</td>
            <td style={{ padding: "8px", borderBottom: `1px solid ${C.border}`, color: C.text2, fontFamily: C.mono, fontSize: 11.5, wordBreak: "break-word", maxWidth: 260 }}>{JSON.stringify(definition.sample[field.name])}</td>
          </tr>)}</tbody>
        </table>
      </div>
      <div style={{ marginTop: 10, color: C.muted, fontSize: 11.5 }}>{`Schema version ${definition.schema_version} · state ${definition.state}`}</div>
    </Card>)}
  </div>;
}