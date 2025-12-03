// src/AccountPanel.jsx
import React, { useEffect, useState } from "react";

const API_BASE = `http://${window.location.hostname}:8000`;
const TOKEN_KEY = "finflow_auth_token";

export default function AccountPanel({ title = "ACCOUNT" }) {
  const [mode, setMode] = useState("login");
  const [form, setForm] = useState({
    username: "",
    password: "",
    fullName: "",
    apiKey: "",
    apiSecret: "",
  });

  const [user, setUser] = useState(null);
  const [message, setMessage] = useState("");

  // 🔥 NEW: 가상 예수금
  const [availableUsd, setAvailableUsd] = useState(0);

  // 🔥 NEW: 해외 보유 종목 (positions)
  const [holdings, setHoldings] = useState([]);

  // ----------------------------------------------------------
  // /api/account/sync 호출
  // ----------------------------------------------------------
  const loadAccountSnapshot = async (token) => {
    try {
      const res = await fetch(`${API_BASE}/api/account/sync`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${token}`,
        },
      });

      if (!res.ok) {
        console.warn("⚠️ /api/account/sync 실패:", await res.text());
        return;
      }

      const data = await res.json();

      // 🔥 virtual_cash_usd
      setAvailableUsd(data.available_usd  || 0);

      // 🔥 positions → holdings
      const raw = data.holdings || [];
      const normalized = (data.holdings || []).map((p, idx) => ({
        id: `${p.symbol}-${idx}`,
        symbol: p.symbol,
        name: p.name,
        qty: p.qty,
        avg: p.avg,
        current: p.current,
        pnl: p.pnl,
        pnlPct: p.pnl_pct,
        evalAmount: p.eval_amount,
      }));
      setHoldings(normalized);


    } catch (err) {
      console.error("account sync error", err);
    }
  };

  // ----------------------------------------------------------
  // 로그인 세션 복구
  // ----------------------------------------------------------

  useEffect(() => {
    const token = localStorage.getItem(TOKEN_KEY);
    if (!token) return;   // 로그인 안되어 있으면 sync 금지

    fetchMe(token);
    loadAccountSnapshot(token);
  }, []);


  const fetchMe = async (token) => {
    try {
      const res = await fetch(`${API_BASE}/api/auth/me`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      if (!res.ok) throw new Error("세션 만료");

      const data = await res.json();
      setUser(data);
      setMessage("");
    } catch (err) {
      localStorage.removeItem(TOKEN_KEY);
      setUser(null);

  -    setHoldings([]);        // ❌ 이거 제거
  -    setAvailableUsd(0);     // ❌ 이거 제거

      setMessage("세션이 만료되었습니다. 다시 로그인해주세요.");
    }
  };


  // ----------------------------------------------------------
  // 로그인 / 회원가입
  // ----------------------------------------------------------
  const handleChange = (e) => {
    const { name, value } = e.target;
    setForm((prev) => ({ ...prev, [name]: value }));
  };

  const handleSignup = async (e) => {
    e.preventDefault();
    try {
      const res = await fetch(`${API_BASE}/api/auth/signup`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          username: form.username,
          password: form.password,
          full_name: form.fullName,
          api_key: form.apiKey,
          api_secret: form.apiSecret,
        }),
      });
      if (!res.ok) {
        const err = await res.json().catch(() => ({}));
        throw new Error(err.detail || "회원가입 실패");
      }
      setMessage("회원가입 완료. 로그인해주세요.");
      setMode("login");
    } catch (err) {
      setMessage(err.message);
    }
  };

  const handleLogin = async (e) => {
    e.preventDefault();
    try {
      const res = await fetch(`${API_BASE}/api/auth/login`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          username: form.username,
          password: form.password,
        }),
      });
      if (!res.ok) {
        const err = await res.json().catch(() => ({}));
        throw new Error(err.detail || "로그인 실패");
      }

      const data = await res.json();
      localStorage.setItem(TOKEN_KEY, data.token);

      setUser(data.user);
      setMessage("");

      await loadAccountSnapshot(data.token);

    } catch (err) {
      setMessage(err.message);
    }
  };

  // ----------------------------------------------------------
  // 렌더
  // ----------------------------------------------------------
  return (
    <div style={panelContainer}>
      <div style={panelHeader}>
  <span>{title}</span>

  {user && (
    <div style={{ display: "flex", gap: 6 }}>
      {/* 🔄 새로고침 버튼 */}
      <button
        onClick={() => {
          const token = localStorage.getItem(TOKEN_KEY);
          if (token) loadAccountSnapshot(token);
        }}
        style={{
          fontSize: 11,
          background: "transparent",
          border: "1px solid #38bdf8",
          borderRadius: 4,
          padding: "2px 6px",
          color: "#e5e7eb",
          cursor: "pointer",
        }}
      >
        새로고침
      </button>

      {/* 기존 로그아웃 버튼 */}
      <button
        onClick={() => {
          localStorage.removeItem(TOKEN_KEY);
          setUser(null);
          setHoldings([]);
          setAvailableUsd(0);
        }}
        style={logoutBtn}
      >
        로그아웃
      </button>
    </div>
  )}
</div>


      <div style={panelBody}>

        {/* 로그인 상태 */}
        {user ? (
          <>
            {/* 사용자 정보 */}
            <div style={{ marginBottom: 10 }}>
              <div style={{ fontSize: 16, fontWeight: 700 }}>
                {user.full_name || user.username} 님
              </div>
              <div style={{ fontSize: 11, color: "#9ca3af" }}>
                해외 모의투자 계좌 (가상 예수금 + 잔고)
              </div>
            </div>

            {/* 🔹 1. 가상 예수금 */}
            <div style={sectionBox}>
              <div style={sectionTitle}>거래가능외화금액</div>
              <div style={{ fontSize: 14, fontWeight: 700 }}>
                ${formatNumber(availableUsd)}
              </div>
            </div>

            {/* 🔹 2. 보유 종목 리스트 */}
            <div style={sectionBox}>
  <div style={sectionTitle}>보유 종목 및 손익</div>

  {holdings.length === 0 ? (
    <div style={{ fontSize: 11, color: "#9ca3af" }}>
      보유 종목 없음
    </div>
  ) : (
    <table style={tableStyle}>
      <thead>
        <tr style={{ color: "#9ca3af" }}>
          <th style={thLeft}>심볼</th>
          <th style={thLeft}>종목명</th>
          <th style={thRight}>수량</th>
          <th style={thRight}>평균단가</th>
          <th style={thRight}>현재가</th>
          <th style={thRight}>평가손익</th>
          <th style={thRight}>수익률</th>
          <th style={thRight}>평가금액</th>
        </tr>
      </thead>
      <tbody>
        {holdings.map((h) => {
          const pnlColor =
            h.pnl > 0 ? "#4ade80" :
            h.pnl < 0 ? "#f87171" :
            "#e5e7eb";

          return (
            <tr key={h.id}>
              <td style={tdLeft}>{h.symbol}</td>
              <td style={tdLeft}>{h.name}</td>
              <td style={tdRight}>{formatNumber(h.qty)}</td>
              <td style={tdRight}>{formatNumber(h.avg)}</td>
              <td style={tdRight}>{formatNumber(h.current)}</td>

              <td style={{ ...tdRight, color: pnlColor }}>
                {formatNumber(h.pnl)}
              </td>

              <td style={{ ...tdRight, color: pnlColor }}>
                {h.pnlPct.toFixed(2)}%
              </td>

              <td style={tdRight}>{formatNumber(h.evalAmount)}</td>
            </tr>
          );
        })}
      </tbody>
    </table>
  )}
</div>

          </>
        ) : (
          // 로그인 폼
          <>
            <div
              style={{
                display: "flex",
                justifyContent: "space-between",
                alignItems: "center",
                marginBottom: 8,
              }}
            >
              {/* 왼쪽 텍스트 */}
              <div style={{ fontSize: 14, fontWeight: 600 }}>
                {mode === "login" ? "LOGIN" : "회원가입"}
              </div>

              {/* 오른쪽 버튼 */}
              {mode === "login" ? (
                <button
                  onClick={() => setMode("signup")}
                  style={{
                    padding: "3px 8px",
                    fontSize: 12,
                    borderRadius: 4,
                    border: "1px solid #38bdf8",
                    background: "transparent",
                    color: "#e5e7eb",
                    cursor: "pointer",
                  }}
                >
                  회원가입
                </button>
              ) : (
                <button
                  onClick={() => setMode("login")}
                  style={{
                    padding: "3px 8px",
                    fontSize: 12,
                    borderRadius: 4,
                    border: "1px solid #4b5563",
                    background: "transparent",
                    color: "#e5e7eb",
                    cursor: "pointer",
                  }}
                >
                  돌아가기
                </button>
              )}
            </div>

            <form onSubmit={mode === "login" ? handleLogin : handleSignup} style={{ display: "flex", flexDirection: "column", gap: 6 }}>
              <input name="username" placeholder="ID" value={form.username} onChange={handleChange} style={inputStyle} />
              <input name="password" type="password" placeholder="Password" value={form.password} onChange={handleChange} style={inputStyle} />

              {mode === "signup" && (
                <>
                  <input name="fullName" placeholder="이름" value={form.fullName} onChange={handleChange} style={inputStyle} />
                  <input name="apiKey" placeholder="KIS API Key" value={form.apiKey} onChange={handleChange} style={inputStyle} />
                  <input name="apiSecret" placeholder="KIS Secret" value={form.apiSecret} onChange={handleChange} style={inputStyle} />
                </>
              )}

              <button type="submit" style={submitBtn}>
                {mode === "login" ? "로그인" : "회원가입"}
              </button>
            </form>
          </>
        )}

        {message && <div style={{ marginTop: 6, color: "#facc15", fontSize: 11 }}>{message}</div>}

      </div>
    </div>
  );
}

// UI styles…
const panelContainer = {
  width: "100%",
  height: "100%",
  background: "#020617",
  color: "#e5e7eb",
  borderRadius: 8,
  border: "1px solid #1f2937",
  display: "flex",
  flexDirection: "column",
};

const panelHeader = {
  height: 30,
  background: "#111827",
  borderBottom: "1px solid #1f2937",
  padding: "6px 10px",
  display: "flex",
  alignItems: "center",
  justifyContent: "space-between",
  fontSize: 12,
};

const logoutBtn = {
  fontSize: 11,
  background: "transparent",
  border: "1px solid #4b5563",
  borderRadius: 4,
  padding: "2px 6px",
  color: "#e5e7eb",
  cursor: "pointer",
};

const panelBody = {
  flex: 1,
  padding: 10,
  overflowY: "auto",
  fontSize: 12,
};

const sectionBox = {
  marginTop: 10,
  padding: 8,
  borderRadius: 6,
  border: "1px solid #1f2937",
};

const sectionTitle = {
  fontWeight: 600,
  marginBottom: 6,
  fontSize: 12,
};

const tableStyle = {
  width: "100%",
  borderCollapse: "collapse",
  fontSize: 11,
};

const thLeft = { textAlign: "left", paddingBottom: 4 };
const thRight = { textAlign: "right", paddingBottom: 4 };
const tdLeft = { padding: "2px 0" };
const tdRight = { padding: "2px 0", textAlign: "right" };

const tabBtn = (active) => ({
  flex: 1,
  padding: "4px 0",
  fontSize: 12,
  borderRadius: 4,
  border: active ? "1px solid #38bdf8" : "1px solid #4b5563",
  background: active ? "#0f172a" : "transparent",
  color: "#e5e7eb",
  cursor: "pointer",
});

const inputStyle = {
  padding: "4px 6px",
  borderRadius: 4,
  border: "1px solid #4b5563",
  background: "#020617",
  color: "#e5e7eb",
  fontSize: 12,
};

const submitBtn = {
  marginTop: 4,
  padding: "4px 0",
  fontSize: 12,
  borderRadius: 4,
  background: "#0ea5e9",
  color: "#e5e7eb",
  border: "1px solid #38bdf8",
  cursor: "pointer",
};

// formatting utils
function formatNumber(v) {
  return Number(v || 0).toLocaleString("en-US", { maximumFractionDigits: 2 });
}

function formatPct(v) {
  return `${Number(v || 0).toFixed(2)}%`;
}
