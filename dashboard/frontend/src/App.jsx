import { useEffect, useMemo, useState } from "react";

const api = async (path, options = {}) => {
  const response = await fetch(`/api${path}`, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.detail || response.statusText);
  return body;
};

const scenarioButtons = [
  ["Provider Slowdown", "/failure-scenarios/external-provider-slowdown"],
  ["Provider Outage", "/failure-scenarios/external-provider-outage"],
  ["Consumer Crash", "/failure-scenarios/queue-consumer-crash"],
  ["Deployment Regression", "/failure-scenarios/deployment-regression"],
  ["Infra Failure", "/failure-scenarios/infrastructure-failure"],
  ["Reset", "/failure-scenarios/reset"],
];

function App() {
  const [amount, setAmount] = useState("42.50");
  const [transaction, setTransaction] = useState(null);
  const [flow, setFlow] = useState(null);
  const [evaluation, setEvaluation] = useState(null);
  const [anomalies, setAnomalies] = useState([]);
  const [incidents, setIncidents] = useState([]);
  const [outbox, setOutbox] = useState(null);
  const [queues, setQueues] = useState(null);
  const [selectedAnomalyId, setSelectedAnomalyId] = useState(null);
  const [summary, setSummary] = useState(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  const latestAnomaly = useMemo(() => anomalies[0], [anomalies]);
  const selectedAnomaly = useMemo(
    () => anomalies.find((item) => item.id === selectedAnomalyId) || latestAnomaly || null,
    [anomalies, latestAnomaly, selectedAnomalyId],
  );

  const refreshAnomalies = async () => {
    const result = await api("/anomalies/recent");
    const nextAnomalies = result.anomalies || [];
    setAnomalies(nextAnomalies);
    if (!selectedAnomalyId && nextAnomalies.length) {
      setSelectedAnomalyId(nextAnomalies[0].id);
    }
  };

  const refreshOperations = async () => {
    const [incidentResult, outboxResult, queueResult] = await Promise.all([
      api("/incidents/recent"),
      api("/outbox/status"),
      api("/queues/status"),
    ]);
    setIncidents(incidentResult.incidents || []);
    setOutbox(outboxResult);
    setQueues(queueResult);
  };

  useEffect(() => {
    Promise.all([refreshAnomalies(), refreshOperations()]).catch((err) => setError(err.message));
  }, []);

  const run = async (fn) => {
    setBusy(true);
    setError("");
    try {
      await fn();
    } catch (err) {
      setError(err.message);
    } finally {
      setBusy(false);
    }
  };

  const createTransaction = () =>
    run(async () => {
      const created = await api("/transactions", {
        method: "POST",
        body: JSON.stringify({ user_id: "demo-user", amount: Number(amount), currency: "USD" }),
      });
      setTransaction(created);
      setFlow(null);
      setEvaluation(null);
    });

  const loadFlow = () =>
    run(async () => {
      if (!transaction) return;
      const result = await api(`/transactions/${transaction.transaction_id}/flow`);
      setFlow(result);
    });

  const evaluate = () =>
    run(async () => {
      const result = await api("/anomalies/evaluate", {
        method: "POST",
        body: JSON.stringify({ transaction_id: transaction?.transaction_id, window_minutes: 15 }),
      });
      setEvaluation(result);
      if (result.persisted_anomalies?.[0]?.id) {
        setSelectedAnomalyId(result.persisted_anomalies[0].id);
      }
      await Promise.all([refreshAnomalies(), refreshOperations()]);
    });

  const summarize = () =>
    run(async () => {
      const result = await api("/incidents/summarize", {
        method: "POST",
        body: JSON.stringify({ anomalies: anomalies.slice(0, 5), explanations: [] }),
      });
      setSummary(result);
    });

  const triggerScenario = (path) =>
    run(async () => {
      await api(path, { method: "POST", body: "{}" });
      await refreshOperations();
    });

  const updateIncident = (incidentId, status) =>
    run(async () => {
      await api(`/incidents/${incidentId}/status`, {
        method: "PATCH",
        body: JSON.stringify({ status }),
      });
      await refreshOperations();
    });

  return (
    <main className="shell">
      <header className="topbar">
        <div>
          <p className="eyebrow">AI-Powered</p>
          <h1>Production Intelligence</h1>
        </div>
        <div className="status-strip">
          <span>{busy ? "Running" : "Ready"}</span>
          <span>{anomalies.length} anomalies</span>
          <span>{incidents.filter((item) => item.status !== "resolved").length} active incidents</span>
        </div>
      </header>

      {error && <div className="alert">{error}</div>}

      <section className="control-grid">
        <div className="panel">
          <h2>Transaction Flow</h2>
          <div className="transaction-row">
            <label>
              Amount
              <input value={amount} onChange={(event) => setAmount(event.target.value)} inputMode="decimal" />
            </label>
            <button onClick={createTransaction} disabled={busy}>Create</button>
            <button onClick={loadFlow} disabled={!transaction || busy}>Flow</button>
            <button onClick={evaluate} disabled={busy}>Evaluate</button>
          </div>
          <pre>{JSON.stringify(transaction || flow || { state: "idle" }, null, 2)}</pre>
        </div>

        <div className="panel">
          <h2>Failure Injection</h2>
          <div className="scenario-grid">
            {scenarioButtons.map(([label, path]) => (
              <button key={path} onClick={() => triggerScenario(path)} disabled={busy}>
                {label}
              </button>
            ))}
          </div>
        </div>
      </section>

      <section className="data-grid">
        <div className="panel">
          <div className="panel-head">
            <h2>Anomaly Signals</h2>
            <button onClick={summarize} disabled={!anomalies.length || busy}>Summarize</button>
          </div>
          <div className="table">
            <div className="row header">
              <span>Severity</span>
              <span>Type</span>
              <span>Root Cause</span>
              <span>Score</span>
            </div>
            {anomalies.map((item) => (
              <button
                className={`row anomaly-row ${selectedAnomaly?.id === item.id ? "selected" : ""}`}
                key={item.id}
                onClick={() => setSelectedAnomalyId(item.id)}
                type="button"
              >
                <span className={`pill ${item.severity}`}>{item.severity}</span>
                <span>{item.anomaly_type}</span>
                <span>{item.root_cause_category}</span>
                <span>{Number(item.score).toFixed(2)}</span>
              </button>
            ))}
            {!anomalies.length && <div className="empty">No anomaly records yet.</div>}
          </div>
        </div>

        <div className="panel">
          <h2>Incident Summary</h2>
          <div className="summary">
            <h3>{summary?.title || latestAnomaly?.anomaly_type || "Awaiting signal"}</h3>
            <p>{summary?.summary || "Run detection after normal and injected transactions to populate the incident narrative."}</p>
          </div>
          {selectedAnomaly && (
            <div className="detail-stack">
              <div className="detail-grid">
                <div>
                  <span className="label">Score</span>
                  <strong>{Number(selectedAnomaly.score).toFixed(2)}</strong>
                </div>
                <div>
                  <span className="label">Severity</span>
                  <strong>{selectedAnomaly.severity}</strong>
                </div>
                <div>
                  <span className="label">Root Cause</span>
                  <strong>{selectedAnomaly.root_cause_category}</strong>
                </div>
                <div>
                  <span className="label">Confidence</span>
                  <strong>{Number(selectedAnomaly.evidence?.root_cause_confidence || selectedAnomaly.root_cause_confidence || 0).toFixed(2)}</strong>
                </div>
              </div>
              <SignalBreakdown scores={selectedAnomaly.signal_scores} weights={selectedAnomaly.score_weights} />
              <pre>{JSON.stringify({ evidence: selectedAnomaly.evidence, weights: selectedAnomaly.score_weights }, null, 2)}</pre>
            </div>
          )}
          <pre>{JSON.stringify({ features: evaluation?.features || {}, baseline_status: evaluation?.baseline_status || {} }, null, 2)}</pre>
        </div>
      </section>

      <section className="ops-grid">
        <div className="panel">
          <div className="panel-head">
            <h2>Queue Health</h2>
            <button onClick={() => run(refreshOperations)} disabled={busy}>Refresh</button>
          </div>
          <div className="metric-grid">
            <Metric label="Work Queue" value={queues?.transaction_queue?.messages ?? 0} />
            <Metric label="Consumers" value={queues?.transaction_queue?.consumers ?? 0} />
            <Metric label="DLQ Messages" value={queues?.dead_letter_queue?.messages ?? 0} tone={(queues?.dead_letter_queue?.messages || 0) > 0 ? "bad" : "ok"} />
            <Metric label="Unacked" value={queues?.transaction_queue?.messages_unacknowledged ?? 0} />
          </div>
          <pre>{JSON.stringify(queues?.dead_letter_queue?.sample_messages || [], null, 2)}</pre>
        </div>

        <div className="panel">
          <h2>Outbox Publisher</h2>
          <div className="metric-grid">
            <Metric label="Pending" value={outbox?.counts?.pending ?? 0} />
            <Metric label="Published" value={outbox?.counts?.published ?? 0} tone="ok" />
            <Metric label="Failed" value={outbox?.counts?.failed ?? 0} tone={(outbox?.counts?.failed || 0) > 0 ? "bad" : "ok"} />
          </div>
          <div className="mini-list">
            {(outbox?.recent || []).slice(0, 6).map((item) => (
              <div className="mini-row" key={item.id}>
                <span>{item.status}</span>
                <strong>{item.event_type}</strong>
                <small>{item.attempts} attempts</small>
              </div>
            ))}
            {!outbox?.recent?.length && <div className="empty">No outbox rows yet.</div>}
          </div>
        </div>

        <div className="panel incidents-panel">
          <h2>Incidents</h2>
          <div className="incident-list">
            {incidents.map((incident) => (
              <div className="incident-row" key={incident.id}>
                <div>
                  <strong>{incident.title}</strong>
                  <p>{incident.summary}</p>
                  <small>{incident.anomaly_ids?.length || 0} anomalies · {incident.status}</small>
                </div>
                <div className="incident-actions">
                  <button onClick={() => updateIncident(incident.id, "acknowledged")} disabled={busy || incident.status === "acknowledged"}>Ack</button>
                  <button onClick={() => updateIncident(incident.id, "resolved")} disabled={busy || incident.status === "resolved"}>Resolve</button>
                </div>
              </div>
            ))}
            {!incidents.length && <div className="empty">No incidents yet.</div>}
          </div>
        </div>
      </section>
    </main>
  );
}

function Metric({ label, value, tone = "neutral" }) {
  return (
    <div className={`metric ${tone}`}>
      <span>{label}</span>
      <strong>{value}</strong>
    </div>
  );
}

function SignalBreakdown({ scores = {}, weights = {} }) {
  const names = ["latency", "queue", "error", "retry"];
  return (
    <div className="signals">
      {names.map((name) => {
        const score = Number(scores?.[name] || 0);
        const weight = Number(weights?.[name] || 0);
        return (
          <div className="signal" key={name}>
            <div className="signal-head">
              <span>{name}</span>
              <span>{score.toFixed(2)} x {weight.toFixed(1)}</span>
            </div>
            <div className="signal-bar">
              <span style={{ width: `${Math.round(score * 100)}%` }} />
            </div>
          </div>
        );
      })}
    </div>
  );
}

export default App;
