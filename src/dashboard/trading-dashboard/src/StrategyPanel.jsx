// ===== StrategyPanel.jsx (전체 수정본) =====

import React, { useEffect, useMemo, useState } from "react";

const API_BASE = `http://${window.location.hostname}:8000`;
const TOKEN_KEY = "finflow_auth_token";

// ===== 전략 메타 =====
const STRATEGIES = [
  {
    id: "s1",
    name: "전략 1 · 뉴스 모멘텀",
    label: "전략 1",
    summary:
      "뉴스/센티먼트 급변 종목을 단기 매수·매도하는 전략 (모의 실행 + 실제 계좌 연동 가능)",
    description: [
      "뉴스 스코어가 설정한 TH(threshold) 이상인 종목을 후보로 선정",
      "뉴스 스코어 방향과 5분봉 Signal(BUY/SELL)이 일치할 때 진입",
      "현금은 후보 종목 수로 균등 분배, 시장가 주문 로직으로 확장 가능",
    ],
    status: "활성 (모의 · KIS 연동 준비)",
  },
  {
    id: "s2",
    name: "전략 2 · 평균회귀",
    label: "전략 2",
    summary: "단기 과매수/과매도 후 평균회귀를 노리는 전략",
    description: [
      "단기 수익률이 일정 구간을 벗어난 종목 탐색",
      "뉴스 스코어가 중립에 가까운 종목 위주로 진입",
      "변동성 기준으로 손절/익절 레벨 자동 조정",
    ],
    status: "대기",
  },
  {
    id: "s3",
    name: "전략 3 · 변동성 돌파",
    label: "전략 3",
    summary: "일중 변동성 돌파 구간에서 추세를 따라가는 전략",
    description: [
      "전일 고저 기반 변동성 밴드 돌파 시 진입",
      "뉴스/실적 이벤트가 있는 종목은 제외",
      "장 마감 전에는 모든 포지션 청산",
    ],
    status: "대기",
  },
];
function getSignalColor(signal) {
  if (!signal) return "#6b7280"; // Null or undefined
  const s = signal.toLowerCase();
  if (s === "buy") return "#4ade80";      // green
  if (s === "sell") return "#f87171";     // red
  if (s === "neutral") return "#e5e7eb";  
  return "#6b7280";                       // Null
}
async function refreshCandidates() {
  const res = await fetch(`${API_BASE}/api/strategy/s1/candidates`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ threshold: s1Threshold }),
  });
  const data = await res.json();
  const news = data.candidates || [];

  const mapped = news.map((c) => {
    const hold = kisHoldings.find(h => h.symbol === c.symbol) || null;
    return {
      symbol: c.symbol,
      priceSignal: c.price_signal,
      newsScore: c.score,
      qty: hold?.qty ?? 0,
      pnl_pct: hold?.pnl_pct ?? null,
    };
  });

  setFilteredCandidates(mapped);
}

// ===== 포맷팅 유틸 =====
function formatPct(v) {
  if (v == null) return "-";
  const sign = v > 0 ? "+" : "";
  return `${sign}${v.toFixed(2)}%`;
}
function computeFinalSignal(c, th) {
  const newsSignal =
    c.score >= th ? "BUY" :
    c.score <= -th ? "SELL" :
    "NEUTRAL";

  const priceSignal = c.price_signal || "NEUTRAL";

  if (newsSignal === "BUY" && priceSignal === "BUY") return "매수";
  if (newsSignal === "SELL" && priceSignal === "SELL") return "매도";

  return "대기";
}

const orderInputStyle = {
  padding: "4px 6px",
  borderRadius: 4,
  border: "1px solid #4b5563",
  background: "#020617",
  color: "#e5e7eb",
  fontSize: 11,
};


export default function StrategyPanel({ title = "CHART 3 · STRATEGY", sharedSymbol, holdings }) {

  const [selectedId, setSelectedId] = useState("s1");
  // 전략별 결과
  const [autoRun, setAutoRun] = useState(false);
  const [autoRunTimer, setAutoRunTimer] = useState(null);
  const [liveData, setLiveData] = useState({ s1: [], s2: [], s3: [] });
  
  // 로그인 유저 + KIS 잔고
  const [user, setUser] = useState(null);
  const [kisHoldings, setKisHoldings] = useState([]);

  // 전체 심볼
  const [allSymbols, setAllSymbols] = useState([]);

  // S1 전략 실행 관련
  const [s1Threshold, setS1Threshold] = useState(0.3);
  const [s1Result, setS1Result] = useState(null);
  const [s1Running, setS1Running] = useState(false);
  const [s1Error, setS1Error] = useState("");
  const [lastRunAt, setLastRunAt] = useState(null);
  const [filteredCandidates, setFilteredCandidates] = useState([]);
  // 주문 패널
  const [orderForm, setOrderForm] = useState({
    symbol: "",
    side: "BUY",
    price: "",
    qty: "",
  });
  const [orderMessage, setOrderMessage] = useState("");

  const holdingsMap = useMemo(() => {
    const map = {};
    (holdings || []).forEach(h => {
      map[h.symbol] = {
        qty: h.qty,
        pnl_pct: h.pnlPct ?? h.pnl_pct
      };
    });
    return map;
  }, [holdings]);
  // === 심볼 목록 로드 ===
  useEffect(() => {
    (async () => {
      const res = await fetch(`${API_BASE}/api/symbols`);
      setAllSymbols(await res.json());
    })();
  }, []);

  // === 로그인 상태 변화 감지 ===
  useEffect(() => {
    const handler = () => {
      const token = localStorage.getItem(TOKEN_KEY);
      if (!token) {
        setUser(null);
        setKisHoldings([]);
        return;
      }
      fetchMeAndKIS(token);
    };
    window.addEventListener("storage", handler);
    return () => window.removeEventListener("storage", handler);
  }, []);

  // === 유저 + 계좌 불러오기 ===
  const fetchMeAndKIS = async (token) => {
    try {
      const res = await fetch(`${API_BASE}/api/auth/me`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      if (!res.ok) throw new Error("세션 만료");

      const data = await res.json();
      setUser(data);

      await loadAccountFromKIS(token);
    } catch (err) {
      localStorage.removeItem(TOKEN_KEY);
      setUser(null);
      setKisHoldings([]);
    }
  };

  const loadAccountFromKIS = async (token) => {
    try {
      const res = await fetch(`${API_BASE}/api/account/sync`, {
        method: "POST",
        headers: { Authorization: `Bearer ${token}` },
      });
      const data = await res.json();

      const normalized = (data.holdings || []).map((p, idx) => ({
        symbol: p.symbol,
        qty: p.qty,
        pnl_pct: p.pnl_pct,
      }));

      setKisHoldings(normalized);
    } catch (err) {
      console.error(err);
    }
  };


  // === S1 전략 실행 ===
  async function fetchS1(threshold, { silent = false } = {}) {
    if (!silent) setS1Running(true);

    try {
      const res = await fetch(`${API_BASE}/api/strategy/s1/run`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ threshold }),
      });
      const data = await res.json();

      setS1Result(data);
      setLastRunAt(data.run_at);
    } catch (err) {
      setS1Error(err.message);
    } finally {
      if (!silent) setS1Running(false);
    }
  }


  // === 주문 입력 처리 ===
  const handleOrderChange = (e) => {
    const { name, value } = e.target;
    setOrderForm((prev) => ({ ...prev, [name]: value }));
  };

  const handleOrderSubmit = async (e) => {
    e.preventDefault();

    const token = localStorage.getItem(TOKEN_KEY);
    if (!token) {
      setOrderMessage("로그인 후 주문 가능");
      return;
    }

    const { symbol, qty, price, side } = orderForm;
    const qtyNum = Number(qty);

    try {
      setOrderMessage("주문 전송 중...");

      // 🔥🔥 여기서 URL 교체함: /api/orders/place 🔥🔥
      const res = await fetch(`${API_BASE}/api/orders/place`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${token}`,
        },
        body: JSON.stringify({
          symbol,
          side,
          qty: qtyNum,
          price: Number(price) || 0,
        }),
      });

      const data = await res.json();

      // 주문 성공 직후 잔고 갱신
      await loadAccountFromKIS(token);

      const { order } = data;   // 🔥 핵심

      setOrderMessage(
        `✓ 주문 완료\nKIS 응답: ${order?.msg1 || "응답 수신"}`
      );
    } catch (err) {
      setOrderMessage("주문 실패: " + err.message);
    }
  };

  // 선택 전략
  const selectedStrategy = STRATEGIES.find((s) => s.id === selectedId);

  // let candidates = [];
  // if (selectedId === "s1" && s1Result) {
  //   const news = s1Result.news_candidates || [];

  //   // 🔥 threshold 이상 필터링 + 내림차순 정렬
  //   const filtered = news
  //     .filter((c) => c.score >= s1Threshold)
  //     .sort((a, b) => b.score - a.score);

  //   candidates = filtered.map((c) => ({
  //     symbol: c.symbol,
  //     priceSignal: c.price_signal || "Null", // ← 안전하게 3중 체크
  //     signalStrength: Math.abs(c.score ?? 0),                // ← undefined 대비
  //     newsScore: c.score ?? 0,
  // }));
  // }


  const positionsForTable = selectedId === "s1" ? kisHoldings : [];

  return (
    <div style={{ width: "100%", height: "100%", background: "#020617", color: "#e5e7eb", display: "flex", flexDirection: "column", borderRadius: 8, border: "1px solid #1f2937" }}>
      {/* 헤더 */}
      <div style={{ height: 32, background: "#111827", borderBottom: "1px solid #1f2937", padding: "6px 10px", display: "flex", justifyContent: "space-between", alignItems: "center" }}>
        <span style={{ fontWeight: 600 }}>{title}</span>
        <span style={{ fontSize: 11, color: "#9ca3af" }}>전략: {selectedStrategy?.label}</span>
      </div>

      {/* 본문 */}
      <div style={{ flex: 1, display: "flex", minHeight: 0 }}>
        

        {/* 좌측: 전략 플레이북 */}
        <div style={{ flex: "0 0 40%", padding: 10, borderRight: "1px solid #1f2937", display: "flex", flexDirection: "column", gap: 8 }}>
          <div style={{ fontWeight: 600 }}>전략 설명서</div>

          {/* 전략 선택 */}
          <div style={{ display: "flex", gap: 6 }}>
  {STRATEGIES.map((s) => (
    <button
      key={s.id}
      onClick={() => {
        setSelectedId(s.id);
      }}
      style={{
        flex: 1,
        padding: "4px 0",
        borderRadius: 4,
        border: selectedId === s.id ? "1px solid #38bdf8" : "1px solid #4b5563",
        background: selectedId === s.id ? "#0f172a" : "transparent",
        color: "#e5e7eb",
        cursor: "pointer",
        fontSize: 11,
      }}
    >
      {s.label}
    </button>
  ))}
</div>


          {/* 전략 내용 */}
          <div style={{ flex: 1, border: "1px solid #1f2937", borderRadius: 6, padding: 8, overflowY: "auto", background: "#020617" }}>
            <div style={{ fontWeight: 600 }}>{selectedStrategy?.name}</div>
            <div style={{ color: "#9ca3af", fontSize: 11 }}>{selectedStrategy?.summary}</div>

            <div style={{ marginTop: 8, fontSize: 11 }}>
              <div style={{ fontWeight: 600 }}>운용 룰</div>
              <ul style={{ paddingLeft: 16 }}>
                {selectedStrategy?.description.map((line, idx) => (
                  <li key={idx} style={{ marginBottom: 4 }}>
                    {line}
                  </li>
                ))}
              </ul>
            </div>
          </div>
        </div>

        {/* 우측: 후보 종목 + 잔고 + 주문 */}
        <div style={{ flex: 1, padding: 10, display: "flex", flexDirection: "column", gap: 8 }}>
          {/* 후보 종목 */}
<div
  style={{
    border: "1px solid #1f2937",
    borderRadius: 6,
    padding: 6,
    background: "#020617",
    flex: 1,
    overflowY: "auto",
  }}
>
  <div style={{ fontWeight: 600, fontSize: 11 }}>후보 종목</div>

  {/* 🔥 뉴스 threshold 입력 UI */}
  <div
  style={{
    margin: "6px 0 10px 0",
    display: "flex",
    gap: 6,
    alignItems: "center",
  }}
>
  <span style={{ fontSize: 11, color: "#9ca3af" }}>뉴스 TH</span>

  <input
    type="number"
    step="0.01"
    value={s1Threshold}
    onChange={(e) => setS1Threshold(Number(e.target.value))}
    style={{
      padding: "2px 4px",
      width: 70,
      background: "#111827",
      border: "1px solid #4b5563",
      borderRadius: 4,
      color: "#e5e7eb",
      fontSize: 11,
    }}
  />

  {/* 🔥 수동 업데이트 버튼 */}
 <button
  onClick={async () => {
    try {
      // 후보 API 호출
      const res = await fetch(`${API_BASE}/api/strategy/s1/candidates`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ threshold: s1Threshold }),
      });

      const data = await res.json();
      const news = data.candidates || [];

      // 🔥 price_signal 계산 함수 (백엔드 로직과 동일)
      const getPriceSignal = (item) => {
        if (!item || !item.price_change) return "Null";

        const v = item.price_change;
        if (v >= 0.5) return "BUY";
        if (v <= -0.5) return "SELL";
        return "NEUTRAL";
      };

      // 🔥 후보 매핑
      const mapped = news.map((c) => {
        const hold = kisHoldings.find(h => h.symbol === c.symbol) || null;

        return {
          symbol: c.symbol,
          priceSignal: c.price_signal || getPriceSignal(c),
          newsScore: c.score ?? 0,
          qty: hold?.qty ?? 0,
          pnl_pct: hold?.pnl_pct ?? null,
        };
      });

      setFilteredCandidates(mapped);
    } catch (err) {
      console.error(err);
    }
  }}

  style={{
    padding: "2px 6px",
    background: "#0ea5e9",
    border: "1px solid #38bdf8",
    fontSize: 11,
    borderRadius: 4,
    cursor: "pointer",
    color: "#e5e7eb",
  }}
>
  확인
</button>


  <button
  onClick={() => {
    if (autoRun) return; // 이미 실행 중이면 다시 시작 안함

    setAutoRun(true);

    // 즉시 1회 실행
    fetchS1(s1Threshold, { silent: false });

    // 10초마다 자동실행
    const timer = setInterval(async () => {
      await fetchS1(s1Threshold, { silent: true });

      const token = localStorage.getItem(TOKEN_KEY);
      if (token) {
        await loadAccountFromKIS(token);
      }
      await refreshCandidates();
    }, 300000); 

    setAutoRunTimer(timer);
  }}
  style={{
    padding: "2px 6px",
    background: autoRun ? "#6b7280" : "#f97316",
    border: "1px solid #fb923c",
    fontSize: 11,
    borderRadius: 4,
    cursor: "pointer",
    color: "#e5e7eb",
    marginLeft: 4,
  }}
>
  {autoRun ? "전략 실행 중" : "전략 시작"}
</button>
<button
  onClick={() => {
    if (autoRunTimer) clearInterval(autoRunTimer);
    setAutoRun(false);
  }}
  style={{
    padding: "2px 6px",
    background: "#ef4444",
    border: "1px solid #f87171",
    fontSize: 11,
    borderRadius: 4,
    cursor: "pointer",
    color: "#e5e7eb",
  }}
>
  정지
</button>

</div>


  <table style={{ width: "100%", fontSize: 11 }}>
  <thead>
    <tr style={{ color: "#9ca3af" }}>
      <th>심볼</th>
      <th>가격 시그널</th>
      <th style={{ textAlign: "right" }}>뉴스 점수</th>
      <th style={{ textAlign: "right" }}>보유</th>
      <th style={{ textAlign: "right" }}>수익률</th>
    </tr>
  </thead>

  <tbody>
    {filteredCandidates.map((c, idx) => (
      <tr key={`${c.symbol}-${idx}`}>
        <td>{c.symbol}</td>

        {/* 🔥 가격 시그널 + 색상 */}
        <td style={{ color: getSignalColor(c.priceSignal), fontWeight: 600 }}>
          {c.priceSignal || "-"}
        </td>

        {/* 뉴스 점수 */}
        <td style={{ textAlign: "middle" }}>
          {c.newsScore.toFixed(2)}
        </td>
        {/* 보유 수량 */}
        <td style={{ textAlign: "right" }}>
          {c.qty > 0 ? c.qty : "-"}
        </td>

        {/* 수익률 */}
        <td
          style={{
            textAlign: "right",
            color:
              c.pnl_pct > 0 ? "#4ade80" :
              c.pnl_pct < 0 ? "#f87171" :
              "#e5e7eb",
          }}
        >
          {c.pnl_pct != null ? formatPct(c.pnl_pct) : "-"}
        </td>

      </tr>
    ))}
  </tbody>
</table>

          </div>

          

          {/* 주문 패널 */}
          <div style={{ borderTop: "1px solid #1f2937", paddingTop: 6 }}>
            <div style={{ fontWeight: 600, fontSize: 11 }}>주문 패널</div>

            <form onSubmit={handleOrderSubmit} style={{ display: "flex", gap: 6 }}>
              <select name="symbol" value={orderForm.symbol} onChange={handleOrderChange} style={orderInputStyle}>
                <option value="">심볼 선택</option>
                {allSymbols.map((s) => (
                  <option key={s} value={s}>
                    {s}
                  </option>
                ))}
              </select>

              <select name="side" value={orderForm.side} onChange={handleOrderChange} style={orderInputStyle}>
                <option value="BUY">매수</option>
                <option value="SELL">매도</option>
              </select>

              <input name="price" placeholder="가격" value={orderForm.price} onChange={handleOrderChange} style={orderInputStyle} />
              <input name="qty" placeholder="수량" value={orderForm.qty} onChange={handleOrderChange} style={orderInputStyle} />

              <button type="submit" style={{ ...orderInputStyle, border: "1px solid #38bdf8", background: "#0ea5e9" }}>
                주문
              </button>
            </form>

            {orderMessage && (
              <div style={{ marginTop: 4, fontSize: 11, color: "#facc15" }}>{orderMessage}</div>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
