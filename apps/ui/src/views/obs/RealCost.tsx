import { useEffect, useState } from "react";
import { C } from "../../tokens";
import { errorText } from "../../lib/errors";
import { Card, Button, AreaChart, Chip, Notice } from "../../primitives";
import { useAgents, useCost } from "../../api/hooks";
import { useWired } from "../../state/wired";
import {
  getBudget,
  changeBudget,
  usdPerRun,
  getKillState,
  killAgent,
  resumeAgent,
  ApiError,
  type BudgetConfig,
} from "../../api/client";

const numInput = {
  width: 230,
  background: C.input,
  border: "1px solid " + C.borderStrong,
  borderRadius: 7,
  padding: "8px 10px",
  color: C.text,
  fontFamily: C.mono,
  fontSize: 13,
} as const;

const USD_LABEL = "Max $ per run (estimate)";
const TOKENS_LABEL = "Max output tokens per run";
const RUN_HINT = "A run is one start: a new ticket, a CI fix or a follow-up message. Each one counts from zero.";
// The API stores the token limit in a four byte integer.
const MAX_TOKENS = 2_147_483_647;

// ---- Cost panel: total + daily spend chart, honest empty state ----
function CostPanel({ agentId }: { agentId: string }) {
  const [days, setDays] = useState(7);
  const [start, setStart] = useState(() => new Date(Date.now() - 7 * 86_400_000).toISOString());
  const { data, loading, error, refreshing, refetch } = useCost(agentId, { start });
  const chooseDays = (next: number) => {
    setDays(next);
    setStart(new Date(Date.now() - next * 86_400_000).toISOString());
  };
  // Models whose usage has no price. An API from before the field sends none.
  const unpriced = data?.unpriced_models ?? [];
  return (
    <Card style={{ marginBottom: 16 }}>
      <div style={{ display: "flex", alignItems: "center", gap: 10, flexWrap: "wrap", marginBottom: 10 }}>
        <div style={{ fontSize: 14, fontWeight: 500, marginRight: "auto" }}>Cost</div>
        <label style={{ color: C.muted, fontSize: 12 }}>Period{" "}
          <select aria-label="Cost period" value={days} onChange={(event) => chooseDays(Number(event.target.value))} style={{ background: C.input, border: "1px solid " + C.border, borderRadius: 6, color: C.text, padding: "5px 7px" }}>
            <option value={7}>Last 7 days</option>
            <option value={30}>Last 30 days</option>
            <option value={90}>Last 90 days</option>
          </select>
        </label>
        <Button label={refreshing ? "Refreshing…" : "Refresh cost"} size="sm" variant="ghost" disabled={loading || refreshing} onClick={refetch} />
      </div>
      {loading ? (
        <Notice>Loading cost…</Notice>
      ) : error ? (
        <Notice>{error}</Notice>
      ) : !data ? null : data.cost_known === false ? (
        <div>
          <div style={{ fontSize: 20, color: C.warn, marginBottom: 8 }} data-testid="cost-unknown">Cost unavailable</div>
          <Notice>Usage was recorded, but the model price was unavailable for this period.</Notice>
          <div style={{ fontSize: 11.5, color: C.muted, marginTop: 8 }} data-testid="cost-window">{data.start} → {data.end}</div>
        </div>
      ) : data.total_usd === 0 ? (
        <div>
          <div style={{ fontFamily: C.mono, fontSize: 28, color: C.text, marginBottom: 4 }} data-testid="cost-total">
            $0.00
          </div>
          <Notice>No spend recorded in this window yet.</Notice>
          <div style={{ fontSize: 11.5, color: C.muted, marginTop: 8 }} data-testid="cost-window">{data.start} → {data.end}</div>
        </div>
      ) : (
        <div>
          <div style={{ display: "flex", alignItems: "baseline", flexWrap: "wrap", gap: 10, marginBottom: 10 }}>
            <span style={{ fontFamily: C.mono, fontSize: 28, color: C.text }} data-testid="cost-total">
              {unpriced.length > 0 ? "At least " : ""}${data.total_usd.toFixed(2)}
            </span>
            <span style={{ fontSize: 12.5, color: C.muted }}>total · {data.points.length} days</span>
          </div>
          {unpriced.length > 0 ? (
            <div style={{ fontSize: 12.5, color: C.warn, marginBottom: 10, overflowWrap: "anywhere" }} data-testid="cost-unpriced">
              The total leaves out {unpriced.join(", ")}, because there is no price for {unpriced.length === 1 ? "it" : "them"}.
            </div>
          ) : null}
          <div data-testid="cost-chart">
            <AreaChart data={data.points.map((p) => p.value)} color={C.brand} height={110} />
          </div>
          <div style={{ fontSize: 11.5, color: C.muted, marginTop: 8 }} data-testid="cost-window">{data.start} → {data.end}</div>
        </div>
      )}
    </Card>
  );
}

// ---- Budget panel: display + edit, client-side positive validation, 422 surfaced ----
function BudgetPanel({ agentId }: { agentId: string }) {
  const { defaultMaxUsdPerRun, defaultMaxOutputTokensPerRun } = useWired();
  const [config, setConfig] = useState<BudgetConfig | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [editing, setEditing] = useState(false);
  const [usd, setUsd] = useState("");
  const [tokens, setTokens] = useState("");
  const [formError, setFormError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    let live = true;
    setLoading(true);
    setError(null);
    setEditing(false);
    getBudget(agentId)
      .then((c) => {
        if (!live) return;
        setConfig(c);
        setLoading(false);
      })
      .catch((e: unknown) => {
        if (!live) return;
        setError(errorText(e));
        setLoading(false);
      });
    return () => {
      live = false;
    };
  }, [agentId]);

  const beginEdit = () => {
    const limit = usdPerRun(config);
    setUsd(limit != null ? String(limit) : "");
    setTokens(config?.max_output_tokens_per_run != null ? String(config.max_output_tokens_per_run) : "");
    setFormError(null);
    setEditing(true);
  };

  const parseField = (raw: string, integer: boolean): number | null | "invalid" => {
    const t = raw.trim();
    if (t === "") return null; // empty -> platform default
    // Number() (not parseFloat) rejects the whole string: parseFloat("1,000") is
    // 1 and parseFloat("25usd") is 25, which would silently truncate the cap.
    const n = Number(t);
    if (!Number.isFinite(n) || n <= 0 || (integer && !Number.isInteger(n))) return "invalid";
    return n;
  };

  const save = async () => {
    const u = parseField(usd, false);
    const tk = parseField(tokens, true);
    if (u === "invalid") return setFormError(`${USD_LABEL} must be a positive number.`);
    if (tk === "invalid" || (tk !== null && tk > MAX_TOKENS)) {
      return setFormError(`${TOKENS_LABEL} must be a positive whole number, at most ${MAX_TOKENS.toLocaleString("en-US")}.`);
    }
    setFormError(null);
    setSaving(true);
    try {
      const saved = await changeBudget(agentId, config ?? {}, { max_usd_per_day: u, max_output_tokens_per_run: tk });
      setConfig(saved);
      setEditing(false);
    } catch (e) {
      setFormError(e instanceof ApiError ? e.message : e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  // The platform default with its amount, where the API knows it.
  const standard = (value: number | null, prefix: string) =>
    value == null ? "platform default" : `${prefix}${value} (platform default)`;
  const usdDefault = standard(defaultMaxUsdPerRun, "$");
  const tokensDefault = standard(defaultMaxOutputTokensPerRun, "");

  return (
    <Card style={{ marginBottom: 16 }}>
      <div style={{ display: "flex", alignItems: "center", marginBottom: 10 }}>
        <div style={{ fontSize: 14, fontWeight: 500 }}>Budget</div>
        {!loading && !error && !editing ? (
          <div style={{ marginLeft: "auto" }}>
            <Button label="Edit" size="sm" onClick={beginEdit} />
          </div>
        ) : null}
      </div>
      {loading ? (
        <Notice>Loading budget…</Notice>
      ) : error ? (
        <Notice>Could not load budget: {error}</Notice>
      ) : editing ? (
        <div data-testid="budget-form">
          <div style={{ display: "flex", gap: 20, flexWrap: "wrap", marginBottom: 12 }}>
            <label style={{ fontSize: 12.5, color: C.muted }}>
              <div style={{ marginBottom: 5 }}>{USD_LABEL}</div>
              <input data-testid="budget-usd" value={usd} onChange={(e) => setUsd(e.target.value)} placeholder={usdDefault} style={numInput} />
            </label>
            <label style={{ fontSize: 12.5, color: C.muted }}>
              <div style={{ marginBottom: 5 }}>{TOKENS_LABEL}</div>
              <input data-testid="budget-tokens" value={tokens} onChange={(e) => setTokens(e.target.value)} placeholder={tokensDefault} style={numInput} />
            </label>
          </div>
          {formError ? (
            <div data-testid="budget-error" style={{ fontSize: 12.5, color: C.destructive, marginBottom: 12, fontFamily: C.mono }}>
              {formError}
            </div>
          ) : null}
          <div style={{ fontSize: 11.5, color: C.muted, marginBottom: 12 }}>{RUN_HINT} Leave a field blank for the platform default.</div>
          <div style={{ display: "flex", gap: 10 }}>
            <Button label="Cancel" variant="ghost" size="sm" onClick={() => setEditing(false)} />
            {saving ? <Button label="Saving…" size="sm" disabled /> : <Button label="Save budget" variant="primary" size="sm" onClick={() => void save()} />}
          </div>
        </div>
      ) : (
        <>
          <div style={{ display: "flex", gap: 34, flexWrap: "wrap" }} data-testid="budget-display">
            <div>
              <div style={{ fontSize: 11.5, color: C.muted, marginBottom: 3 }}>{USD_LABEL}</div>
              <div style={{ fontFamily: C.mono, fontSize: 15 }}>{usdPerRun(config) != null ? `$${usdPerRun(config)}` : usdDefault}</div>
            </div>
            <div>
              <div style={{ fontSize: 11.5, color: C.muted, marginBottom: 3 }}>{TOKENS_LABEL}</div>
              <div style={{ fontFamily: C.mono, fontSize: 15 }}>{config?.max_output_tokens_per_run ?? tokensDefault}</div>
            </div>
          </div>
          <div style={{ fontSize: 11.5, color: C.muted, marginTop: 10 }} data-testid="budget-hint">{RUN_HINT}</div>
        </>
      )}
    </Card>
  );
}

// ---- Kill switch: the emergency stop, with confirm-before-kill ----
function KillPanel({ agentId }: { agentId: string }) {
  const [killed, setKilled] = useState<boolean | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [confirming, setConfirming] = useState(false);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    let live = true;
    setLoading(true);
    setError(null);
    setConfirming(false);
    getKillState(agentId)
      .then((s) => {
        if (!live) return;
        setKilled(s.killed);
        setLoading(false);
      })
      .catch((e: unknown) => {
        if (!live) return;
        setError(errorText(e));
        setLoading(false);
      });
    return () => {
      live = false;
    };
  }, [agentId]);

  const doKill = async () => {
    setBusy(true);
    try {
      const s = await killAgent(agentId);
      setKilled(s.killed);
      setConfirming(false);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };
  const doResume = async () => {
    setBusy(true);
    try {
      const s = await resumeAgent(agentId);
      setKilled(s.killed);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  if (loading) {
    return (
      <Card>
        <Notice>Loading kill state…</Notice>
      </Card>
    );
  }
  if (error) {
    return (
      <Card>
        <Notice>Could not load kill state: {error}</Notice>
      </Card>
    );
  }

  if (killed) {
    // Unmistakable killed treatment: a red, filled emergency banner.
    return (
      <div
        data-testid="kill-panel"
        data-killed="true"
        style={{
          background: "rgba(207,34,41,.12)",
          border: "1px solid " + C.failure,
          borderRadius: 14,
          padding: "18px 20px",
          display: "flex",
          alignItems: "center",
          gap: 16,
        }}
      >
        <div
          style={{
            width: 40,
            height: 40,
            borderRadius: 10,
            background: "rgba(207,34,41,.2)",
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            color: C.failure,
            fontSize: 20,
            flexShrink: 0,
          }}
        >
          ■
        </div>
        <div style={{ flex: 1 }}>
          <div style={{ fontSize: 15, fontWeight: 600, color: C.failure, letterSpacing: 0.3 }} data-testid="kill-status">
            AGENT KILLED
          </div>
          <div style={{ fontSize: 13, color: C.text2 }}>This agent is stopped and not serving requests. Resume to bring it back online.</div>
        </div>
        {busy ? <Button label="Resuming…" disabled /> : <Button label="Resume agent" variant="primary" onClick={() => void doResume()} />}
      </div>
    );
  }

  return (
    <Card>
      <div style={{ display: "flex", alignItems: "center", gap: 16 }} data-testid="kill-panel" data-killed="false">
        <div style={{ flex: 1 }}>
          <div style={{ fontSize: 14, fontWeight: 500, marginBottom: 2, display: "flex", alignItems: "center", gap: 8 }}>
            Kill switch
            <Chip color={C.success} border="rgba(46,160,67,.4)">
              live
            </Chip>
          </div>
          <div style={{ fontSize: 13, color: C.text2 }} data-testid="kill-status">
            Emergency stop. Halts the agent immediately across all channels. Use if it is misbehaving or overspending.
          </div>
        </div>
        {confirming ? (
          <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
            <span style={{ fontSize: 12.5, color: C.destructive, fontWeight: 500 }}>Stop the agent now?</span>
            <Button label="Cancel" variant="ghost" size="sm" onClick={() => setConfirming(false)} />
            {busy ? (
              <Button label="Killing…" variant="danger" size="sm" disabled />
            ) : (
              <Button label="Confirm kill" variant="danger" size="sm" onClick={() => void doKill()} />
            )}
          </div>
        ) : (
          <Button label="Kill agent" variant="danger" onClick={() => setConfirming(true)} />
        )}
      </div>
    </Card>
  );
}

// Wired Cost view (L1): per-agent cost + budget + kill switch. Agent-scoped
// because the L1 endpoints are per agent; a selector picks which agent. Keeps
// the canon Cost aesthetic (dark cards, mono figures) rather than the fixture
// fleet table.
function CostPanels({ agentId }: { agentId: string }) {
  return <>
    <CostPanel key={`cost-${agentId}`} agentId={agentId} />
    <BudgetPanel key={`budget-${agentId}`} agentId={agentId} />
    <KillPanel key={`kill-${agentId}`} agentId={agentId} />
  </>;
}

function SelectableCost() {
  const agents = useAgents(true);
  const [selected, setSelected] = useState<string>("");

  const list = agents.data ?? [];
  const activeId = selected || list[0]?.id || "";

  if (agents.loading) return <Notice>Loading agents…</Notice>;
  if (agents.error) return <Notice>Could not load agents: {agents.error}</Notice>;
  if (list.length === 0) return <Notice>No agents yet. Deploy an agent to see its cost and budget.</Notice>;

  return (
    <div>
      <div style={{ display: "flex", alignItems: "center", gap: 10, marginBottom: 16 }}>
        <span style={{ fontSize: 12.5, color: C.muted }}>Agent</span>
        <select
          data-testid="cost-agent-select"
          value={activeId}
          onChange={(e) => setSelected(e.target.value)}
          style={{
            background: C.input,
            border: "1px solid " + C.borderStrong,
            borderRadius: 7,
            padding: "7px 10px",
            color: C.text,
            fontFamily: C.mono,
            fontSize: 13,
          }}
        >
          {list.map((a) => (
            <option key={a.id} value={a.id}>
              {a.name}
            </option>
          ))}
        </select>
      </div>
      <CostPanels agentId={activeId} />
    </div>
  );
}

export function RealCost({ agentId }: { agentId?: string } = {}) {
  return agentId ? <CostPanels agentId={agentId} /> : <SelectableCost />;
}
