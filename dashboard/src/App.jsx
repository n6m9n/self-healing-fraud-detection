import React, { useCallback, useEffect, useState } from "react";

const POLL_MS = 5000;

function fmtMoney(amount, currency) {
  // Postgres NUMERIC arrives as a string
  return new Intl.NumberFormat("en-US", { style: "currency", currency }).format(Number(amount));
}

function fmtTime(iso) {
  return new Date(iso).toLocaleTimeString("en-US", { hour12: false });
}

function StatTile({ label, value, detail }) {
  return (
    <div className="tile">
      <div className="tile-label">{label}</div>
      <div className="tile-value">{value}</div>
      {detail && <div className="tile-detail">{detail}</div>}
    </div>
  );
}

function DecisionBadge({ decision }) {
  // Icon + label so status never rides on color alone
  const icon = decision === "block" ? "⛔" : "⚠";
  return (
    <span className={`badge badge-${decision}`}>
      {icon} {decision}
    </span>
  );
}

function FeatureHints({ features }) {
  const hints = [];
  if (features.amount_zscore >= 2) {
    // Extreme z-scores are legitimate (tiny per-user variance) but read
    // like a glitch; past 99σ the exact figure carries no extra meaning.
    const z = features.amount_zscore;
    hints.push(`${z >= 99 ? "99+" : z.toFixed(1)}σ above user's usual spend`);
  }
  if (features.is_new_merchant === 1) hints.push("new merchant for this user");
  if (features.txn_count_60s >= 3)
    hints.push(`${features.txn_count_60s} txns in the last minute`);
  if (features.user_txn_count < 5) hints.push("thin user history");
  return <span className="hints">{hints.join(" · ") || "—"}</span>;
}

export default function App() {
  const [queue, setQueue] = useState([]);
  const [stats, setStats] = useState(null);
  const [error, setError] = useState(null);

  const refresh = useCallback(async () => {
    try {
      const [q, s] = await Promise.all([
        fetch("/api/review/queue?limit=50").then((r) => r.json()),
        fetch("/api/stats").then((r) => r.json()),
      ]);
      setQueue(q);
      setStats(s);
      setError(null);
    } catch (e) {
      setError(String(e));
    }
  }, []);

  useEffect(() => {
    refresh();
    const id = setInterval(refresh, POLL_MS);
    return () => clearInterval(id);
  }, [refresh]);

  async function label(txnId, isFraud) {
    setQueue((q) => q.filter((t) => t.transaction_id !== txnId));
    await fetch(`/api/review/${txnId}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ is_fraud: isFraud }),
    });
  }

  const d = stats?.decisions;
  return (
    <div className="page">
      <header>
        <h1>FraudFlow review</h1>
        <span className="sub">flagged transactions awaiting a human decision</span>
      </header>

      {stats && (
        <div className="tiles">
          <StatTile
            label="Scored"
            value={(d.total ?? 0).toLocaleString()}
            detail={`${d.review} review · ${d.block} block`}
          />
          <StatTile
            label="Flag rate"
            value={`${(stats.flag_rate * 100).toFixed(2)}%`}
          />
          <StatTile label="Pending review" value={stats.review_pending} />
          <StatTile
            label="Labeled"
            value={stats.labels.labeled}
            detail={
              stats.reviewer_precision != null
                ? `${(stats.reviewer_precision * 100).toFixed(0)}% confirmed fraud`
                : "no labels yet"
            }
          />
          <StatTile
            label="Model"
            value={stats.model ? stats.model.version : "none"}
            detail={stats.model ? `AUC ${stats.model.auc}` : "cold start"}
          />
          <StatTile
            label="Scoring p99"
            value={d.p99_latency_ms != null ? `${d.p99_latency_ms.toFixed(1)} ms` : "—"}
            detail={`avg ${d.avg_latency_ms?.toFixed(1)} ms`}
          />
        </div>
      )}

      {error && <div className="error">API unreachable: {error}</div>}

      <table>
        <thead>
          <tr>
            <th>Time</th>
            <th>User</th>
            <th>Merchant</th>
            <th className="num">Amount</th>
            <th className="num">Score</th>
            <th>Decision</th>
            <th>Why flagged</th>
            <th>Verdict</th>
          </tr>
        </thead>
        <tbody>
          {queue.map((t) => (
            <tr key={t.transaction_id}>
              <td className="mono">{fmtTime(t.txn_time)}</td>
              <td className="mono">{t.user_id}</td>
              <td>
                {t.merchant_id}
                <span className="cat"> {t.merchant_category}</span>
              </td>
              <td className="num mono">{fmtMoney(t.amount, t.currency)}</td>
              <td className="num mono">{t.score?.toFixed(3)}</td>
              <td>
                <DecisionBadge decision={t.decision} />
              </td>
              <td>
                <FeatureHints features={t.features} />
              </td>
              <td className="actions">
                <button className="btn-fraud" onClick={() => label(t.transaction_id, true)}>
                  Fraud
                </button>
                <button className="btn-legit" onClick={() => label(t.transaction_id, false)}>
                  Legit
                </button>
              </td>
            </tr>
          ))}
          {queue.length === 0 && (
            <tr>
              <td colSpan={8} className="empty">
                Queue is empty — nothing awaiting review.
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}
