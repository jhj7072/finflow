// src/NewsPanel.jsx
import React, { useEffect, useState } from "react";

const API_BASE = `http://${window.location.hostname}:8000`;

export default function NewsPanel({ title = "NEWS", symbol }) {
  const [loading, setLoading] = useState(true);
  const [state, setState] = useState(null); // current_score 등
  const [news, setNews] = useState([]);
  const [error, setError] = useState(null);

  // symbol 바뀔 때마다 뉴스 재조회
  useEffect(() => {
    if (!symbol) return;
    setLoading(true);
    setError(null);

    const params = new URLSearchParams({
      symbol,
      limit: "10",
    });

    fetch(`${API_BASE}/api/news-state?${params.toString()}`)
      .then((res) => {
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        return res.json();
      })
      .then((data) => {
        setState(data.state || null);
        setNews(data.news || []);
      })
      .catch((err) => {
        console.error("❌ Failed to load news state", err);
        setError(err.message || "failed");
      })
      .finally(() => setLoading(false));
  }, [symbol]);

  const scoreColor = (s) => {
    if (s == null) return "#9ca3af";
    if (s > 0.2) return "#16a34a";
    if (s < -0.2) return "#dc2626";
    return "#e5e7eb";
  };

  const formatScore = (s) => {
    if (s == null) return "N/A";
    return s.toFixed(3);
  };

  const formatTime = (iso) => {
    if (!iso) return "";
    const d = new Date(iso);
    return d.toLocaleString();
  };

  return (
    <div
      style={{
        width: "100%",
        height: "100%",
        background: "#020617",
        color: "#e5e7eb",
        borderRadius: "8px",
        border: "1px solid #1f2937",
        boxSizing: "border-box",
        display: "flex",
        flexDirection: "column",
        overflow: "hidden",
        fontSize: 12,
      }}
    >
      {/* 헤더 */}
      <div
        style={{
          height: 32,
          background: "#111827",
          borderBottom: "1px solid #1f2937",
          padding: "4px 8px",
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          gap: 8,
        }}
      >
        <span style={{ fontWeight: 600 }}>
          {title} · {symbol || "-"}
        </span>
        {loading && (
          <span style={{ fontSize: 10, color: "#9ca3af" }}>Loading...</span>
        )}
      </div>

      {/* 상단: 종목 뉴스 점수 요약 */}
      <div
        style={{
          padding: "8px 10px",
          borderBottom: "1px solid #1f2937",
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          gap: 12,
        }}
      >
        <div style={{ display: "flex", flexDirection: "column", gap: 2 }}>
          <span style={{ fontSize: 11, color: "#9ca3af" }}>News Score</span>
          <span
            style={{
              fontSize: 20,
              fontWeight: 700,
              color: scoreColor(state?.current_score),
            }}
          >
            {formatScore(state?.current_score)}
          </span>
        </div>

        <div style={{ fontSize: 10, color: "#9ca3af", textAlign: "right" }}>
          <div>n_acc: {state?.n_acc?.toFixed?.(3) ?? "-"}</div>
          <div>d_acc: {state?.d_acc?.toFixed?.(3) ?? "-"}</div>
          <div>
            last:{" "}
            {state?.last_update ? formatTime(state.last_update) : "-"}
          </div>
        </div>
      </div>

      {/* 에러 표시 */}
      {error && (
        <div
          style={{
            padding: "4px 10px",
            color: "#fecaca",
            background: "#450a0a",
            fontSize: 11,
          }}
        >
          Error: {error}
        </div>
      )}

      {/* 뉴스 리스트 */}
      <div
        style={{
          flex: 1,
          minHeight: 0,
          overflowY: "auto",
          padding: "6px 8px",
        }}
      >
        {news.length === 0 && !loading && (
          <div style={{ fontSize: 11, color: "#9ca3af" }}>
            관련 뉴스가 없습니다.
          </div>
        )}

        {news.map((n) => (
          <div
            key={n.news_id}
            style={{
              padding: "6px 6px",
              marginBottom: 6,
              borderRadius: 6,
              border: "1px solid #111827",
              background: "#020617",
            }}
          >
            <div
              style={{
                fontSize: 12,
                marginBottom: 4,
                fontWeight: 500,
              }}
            >
              <a
                href={n.link || "#"}
                target="_blank"
                rel="noreferrer"
                style={{ color: "#93c5fd", textDecoration: "none" }}
              >
                {n.title || "(no title)"}
              </a>
            </div>

            <div
              style={{
                display: "flex",
                justifyContent: "space-between",
                fontSize: 10,
                color: "#9ca3af",
                gap: 4,
              }}
            >
              <div style={{ display: "flex", flexDirection: "column", gap: 2 }}>
                <span>
                  sentiment: {n.s_sent?.toFixed?.(3) ?? "N/A"}
                </span>
                <span>
                  Δscore: {n.delta_score?.toFixed?.(4) ?? "N/A"}
                </span>
              </div>
              <div
                style={{
                  textAlign: "right",
                  display: "flex",
                  flexDirection: "column",
                  gap: 2,
                }}
              >
                <span>
                  {n.event_type || "generic"} · {n.scope_type || "unknown"}
                </span>
                <span>{formatTime(n.published_ts)}</span>
              </div>
            </div>
          </div>
        ))}
      </div>

      {/* 하단 바 */}
      <div
        style={{
          height: 22,
          borderTop: "1px solid #1f2937",
          background: "#020617",
          padding: "3px 8px",
          fontSize: 10,
          color: "#6b7280",
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
        }}
      >
        <span>Source: equity_news_state / news_* tables</span>
        <span>Auto-updated on symbol change</span>
      </div>
    </div>
  );
}
