import React, { useEffect, useState, useRef } from "react";
import Plot from "react-plotly.js";

const API_BASE = `http://${window.location.hostname}:8000`;

// 인터벌 옵션
const INTERVAL_OPTIONS = ["1m", "5m", "15m", "30m", "1h", "1d", "1w", "1mo"];
const MAX_DAYS_FOR_SCROLL = 365 * 5; // 스크롤로 최대 5년까지만

// ===== x축 라벨 포맷 유틸 =====
function pad2(n) {
  return n.toString().padStart(2, "0");
}

/**
 * ES ISO 타임스탬프(예: 2025-11-25T19:55:00+00:00)에서
 * 보기 좋은 라벨 텍스트로 변환
 * - 기본: "HH:MM\nMM-DD" 형식
 */
function formatIsoToLabel(iso) {
  if (typeof iso !== "string") return String(iso ?? "");

  // 최소 길이 체크
  if (iso.length < 16) return iso;

  const datePart = iso.slice(0, 10); // "2025-11-25"
  const timePart = iso.slice(11, 16); // "19:55"

  // MM-DD
  const mmdd = datePart.slice(5); // "11-25"

  // "19:55\n11-25"
  return `${timePart}<br>${mmdd}`;
}

/**
 * (startIdx ~ endIdx) 구간만 보고 x축 tick 생성
 * - tickvals = 인덱스
 * - ticktext = ES time 기반 포맷된 문자열
 */
function buildXAxisTicksForRange(candles, startIdx, endIdx, maxLabels = 6) {
  const len = candles.length;
  if (!len) return { tickvals: [], ticktext: [] };

  const s = Math.max(0, startIdx);
  const e = Math.min(len - 1, endIdx);
  const visibleLen = e - s + 1;
  if (visibleLen <= 0) return { tickvals: [], ticktext: [] };

  // 최대 maxLabels 개수만 찍기 (라벨 안 겹치게)
  const step = Math.max(1, Math.ceil(visibleLen / maxLabels));

  const tickvals = [];
  const ticktext = [];

  for (let idx = s; idx <= e; idx += step) {
    const c = candles[idx];
    const iso = c && c.time;
    tickvals.push(idx); // 실제 x 값은 인덱스
    ticktext.push(formatIsoToLabel(iso));
  }

  return { tickvals, ticktext };
}

// interval별 기본 조회 일수 (ES에서 가져오는 기간)
function getDefaultDays(interval, fallbackDays = 5) {
  switch (interval) {
    case "1m":
      return 3;   // 3일 정도
    case "5m":
      return 5;   // 5일
    case "15m":
      return 10;
    case "30m":
      return 20;
    case "1h":
      return 60;
    case "1d":
      return 365;
    case "1w":
      return 365 * 3;
    case "1mo":
      return 365 * 5;
    default:
      return fallbackDays ?? 5;
  }
}

// 각 인터벌에서 "처음에 화면에 보여줄" 캔들 개수
function getInitialViewportCount(interval) {
  // 처음에는 50개만 보이게
  return 50;
}


// 레이아웃 기본 생성
function createBaseLayout(width, height) {
  return {
    paper_bgcolor: "#020617",
    plot_bgcolor: "#020617",
    font: { color: "#e5e7eb", size: 10 },
    margin: { l: 50, r: 10, t: 10, b: 40 }, // 🔥 아래 여백 넉넉히
    showlegend: false,
    dragmode: "pan",

    // 인덱스 기반 선형 축 (빈 장 구간 없음)
    xaxis: {
      type: "linear",
      showgrid: false,
      zeroline: false,
      rangeslider: { visible: false },
      tickangle: 0,
      tickmode: "array",
      tickfont: { size: 10, color: "#cbd5f5" },
    },

    yaxis: {
      domain: [0.35, 1],
      showgrid: true,
      gridcolor: "#111827",
      zeroline: false,
    },

    yaxis2: {
      domain: [0, 0.25],
      showgrid: false,
      zeroline: false,
      anchor: "x",
    },

    autosize: false,
    width,
    height,
  };
}

export default function CandleChartPanel({
  title = "CHART 1",
  symbol = "AAPL",
  interval = "5m",
  days = 5,
  onSymbolChange,
}) {
  const [candles, setCandles] = useState([]);
  const [loading, setLoading] = useState(true);

  const [symbolOptions, setSymbolOptions] = useState([]);
  const [symbolsLoading, setSymbolsLoading] = useState(true);

  const [currentSymbol, setCurrentSymbol] = useState(symbol);
  const [currentInterval, setCurrentInterval] = useState(interval);
  const [currentDays, setCurrentDays] = useState(
    getDefaultDays(interval, days)
  );

  const [onlyRegular] = useState(true);

  const chartContainerRef = useRef(null);
  const [size, setSize] = useState({ width: 0, height: 0 });

  const [layout, setLayout] = useState(null);

  // "처음 1회만 100개로 세팅" 했는지 여부
  const initialRangeAppliedRef = useRef(false);

  // 1) 심볼 목록 로딩
  useEffect(() => {
    setSymbolsLoading(true);

    fetch(`${API_BASE}/api/symbols`)
      .then((res) => res.json())
      .then((data) => {
        const syms = Array.isArray(data)
          ? data
          : Array.isArray(data.symbols)
          ? data.symbols
          : [];

        setSymbolOptions(syms);

        if (syms.length > 0 && !syms.includes(currentSymbol)) {
          const first = syms[0];
          setCurrentSymbol(first);
          if (onSymbolChange) onSymbolChange(first);
        }
      })
      .catch((err) => {
        console.error("❌ Failed to load symbols", err);
      })
      .finally(() => setSymbolsLoading(false));
  }, []);

  // 2) 컨테이너 크기 감지
  useEffect(() => {
    if (!chartContainerRef.current) return;

    const el = chartContainerRef.current;
    const observer = new ResizeObserver((entries) => {
      const rect = entries[0].contentRect;
      setSize({ width: rect.width, height: rect.height });
    });

    observer.observe(el);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    if (size.width <= 0 || size.height <= 0) return;

    setLayout((prev) =>
      prev
        ? { ...prev, width: size.width, height: size.height }
        : createBaseLayout(size.width, size.height)
    );
  }, [size.width, size.height]);

  // 3) interval → days 재설정
  useEffect(() => {
    setCurrentDays(getDefaultDays(currentInterval, days));
  }, [currentInterval, days]);

  // interval / 심볼 바뀔 때만 "처음 범위 다시 세팅"
  useEffect(() => {
    initialRangeAppliedRef.current = false;
  }, [currentInterval, currentSymbol]);

  // 4) OHLCV 데이터 로드
  useEffect(() => {
    if (!currentSymbol) return;

    setLoading(true);

    const params = new URLSearchParams({
      symbol: currentSymbol,
      interval: currentInterval,
      days: String(currentDays),
      only_regular: String(onlyRegular),
      size: "10000",
    });

    fetch(`${API_BASE}/api/candles?${params.toString()}`)
      .then((res) => res.json())
      .then((data) => setCandles(data.candles || []))
      .catch((err) => console.error("❌ Failed to load candles", err))
      .finally(() => setLoading(false));
  }, [currentSymbol, currentInterval, currentDays, onlyRegular]);

  // ===== 데이터 분해 =====
  const xIndex = candles.map((_, i) => i); // 0,1,2,...
  const times = candles.map((c) => c.time);
  const open = candles.map((c) => c.open);
  const high = candles.map((c) => c.high);
  const low = candles.map((c) => c.low);
  const close = candles.map((c) => c.close);
  const volume = candles.map((c) => c.volume ?? 0);

  const volumeColors = candles.map((c) =>
    c.close >= c.open ? "#16a34a" : "#dc2626"
  );

  // Signal → Buy/Sell 좌표
  const signals = candles.map((c) => c.signal ?? c.Signal ?? null);

  const buyX = [];
  const buyY = [];
  const buyTime = [];

  const sellX = [];
  const sellY = [];
  const sellTime = [];

  for (let i = 0; i < candles.length; i++) {
    const sig = signals[i];
    if (!sig || sig === "Null") continue;

    const range = high[i] - low[i] || 1;
    const innerOffset = range * 0.15;

    if (sig === "Buy") {
      buyX.push(i);
      buyY.push(low[i] + innerOffset);
      buyTime.push(times[i]);
    } else if (sig === "Sell") {
      sellX.push(i);
      sellY.push(high[i] - innerOffset);
      sellTime.push(times[i]);
    }
  }

  // hover용 데이터
  const hoverData = candles.map((c) => ({
    time: c.time,
    o: c.open,
    h: c.high,
    l: c.low,
    c: c.close,
    v: c.volume ?? 0,
    sig: c.signal ?? c.Signal ?? "Null",
  }));

  // ===== X/Y 도우미 =====
  const clampIndex = (val, len) => {
    if (val == null) return null;
    if (typeof val === "number") {
      return Math.min(len - 1, Math.max(0, Math.round(val)));
    }
    const n = Number(val);
    if (!Number.isNaN(n)) {
      return Math.min(len - 1, Math.max(0, Math.round(n)));
    }
    return null;
  };

  const updateXAxisTicksForRange = (startIdx, endIdx) => {
    if (!layout || !candles.length) return;

    const { tickvals, ticktext } = buildXAxisTicksForRange(
      candles,
      startIdx,
      endIdx,
      6
    );

    setLayout((prev) =>
      prev
        ? {
            ...prev,
            xaxis: {
              ...prev.xaxis,
              tickmode: "array",
              tickvals,
              ticktext,
              tickangle: 0,
            },
          }
        : prev
    );
  };

  const adjustYRangeByIndex = (x0Raw, x1Raw) => {
    if (!candles.length) return;

    const len = candles.length;

    const i0 = clampIndex(x0Raw, len);
    const i1 = clampIndex(x1Raw, len);
    if (i0 == null || i1 == null) return;

    const start = Math.max(0, Math.min(i0, i1));
    const end = Math.min(len - 1, Math.max(i0, i1));

    let ymin = Infinity;
    let ymax = -Infinity;
    let vmax = 0;

    for (let i = start; i <= end; i++) {
      const lo = Number(low[i]);
      const hi = Number(high[i]);
      const vol = Number(volume[i]);

      // OHLC가 숫자가 아니면 스킵
      if (!Number.isFinite(lo) || !Number.isFinite(hi)) continue;

      ymin = Math.min(ymin, lo);
      ymax = Math.max(ymax, hi);

      if (Number.isFinite(vol)) {
        vmax = Math.max(vmax, vol);
      }
    }

    // 유효한 캔들이 없으면 레이아웃 건드리지 말고 종료
    if (!Number.isFinite(ymin) || !Number.isFinite(ymax)) {
      console.warn("No finite OHLC in range", { start, end });
      return;
    }

    if (!Number.isFinite(vmax)) {
      vmax = 0;
    }

    const rawSpan = ymax - ymin;
    const pad =
      Number.isFinite(rawSpan) && rawSpan > 0 ? rawSpan * 0.05 : 1.0;

    setLayout((prev) =>
      prev
        ? {
            ...prev,
            yaxis: { ...prev.yaxis, range: [ymin - pad, ymax + pad] },
            yaxis2: { ...prev.yaxis2, range: [0, vmax * 1.1 || 1] },
          }
        : prev
    );

    // 현재 보이는 인덱스 구간에 맞춰 x축 라벨도 업데이트 (ES time 기준)
    updateXAxisTicksForRange(start, end);
  };


  const handleRelayout = (ev) => {
    const x0 =
      ev["xaxis.range[0]"] ??
      (Array.isArray(ev["xaxis.range"])
        ? ev["xaxis.range"][0]
        : null);

    const x1 =
      ev["xaxis.range[1]"] ??
      (Array.isArray(ev["xaxis.range"])
        ? ev["xaxis.range"][1]
        : null);

    if (x0 == null || x1 == null) return;

    // 1) 현재 보이는 구간에 맞춰 Y축 / x축 라벨 재조정
    adjustYRangeByIndex(x0, x1);

    // 2) 거의 전체 캔들을 다 보고 있는 상태에서 더 줌아웃하면 → 더 오래된 데이터 요청
    const len = candles.length;
    if (!len || loading) return;

    const i0 = clampIndex(x0, len);
    const i1 = clampIndex(x1, len);
    if (i0 == null || i1 == null) return;

    const start = Math.max(0, Math.min(i0, i1));
    const end = Math.min(len - 1, Math.max(i0, i1));
    const visibleLen = end - start + 1;
    const fracVisible = visibleLen / len;

    // 화면에 전체 캔들의 95% 이상이 보일 때 -> days를 늘려서 재조회
    if (fracVisible > 0.95 && currentDays < MAX_DAYS_FOR_SCROLL) {
      setCurrentDays((prev) => {
        const next = Math.min(prev * 2, MAX_DAYS_FOR_SCROLL);
        return next === prev ? prev : next;
      });
    }
  };


  // 🔰 첫 로딩 / interval 변경 시: 마지막 N개 캔들만 보이도록 (한 번만)
  useEffect(() => {
    if (!candles.length || !layout) return;
    if (initialRangeAppliedRef.current) return;

    const len = candles.length;
    const visibleCount = getInitialViewportCount(currentInterval);
    const startIdx = Math.max(0, len - visibleCount);
    const endIdx = len - 1;

    setLayout((prev) =>
      prev
        ? {
            ...prev,
            xaxis: {
              ...prev.xaxis,
              range: [startIdx, endIdx],
              tickangle: 0,
            },
          }
        : prev
    );

    // y축 + x축 라벨 둘 다 세팅
    adjustYRangeByIndex(startIdx, endIdx);
    initialRangeAppliedRef.current = true;
  }, [candles, currentInterval, layout]);

  // ===== Render =====
  return (
    <div
      style={{
        width: "100%",
        height: "100%",
        background: "#020617",
        color: "#e5e7eb",
        borderRadius: "8px",
        border: "1px solid #1f2937",
        display: "flex",
        flexDirection: "column",
        overflow: "hidden",
      }}
    >
      {/* 상단 헤더 */}
      <div
        style={{
          height: 32,
          background: "#111827",
          borderBottom: "1px solid #1f2937",
          padding: "4px 8px",
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          fontSize: 12,
        }}
      >
        <span style={{ fontWeight: 600 }}>{title}</span>

        <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
          {/* 종목 선택 */}
          <select
            value={currentSymbol}
            onChange={(e) => {
              const sym = e.target.value;
              setCurrentSymbol(sym);
              if (onSymbolChange) onSymbolChange(sym);
            }}
            style={{
              width: 90,
              background: "#020617",
              border: "1px solid #374151",
              borderRadius: 4,
              padding: "2px 4px",
              color: "#e5e7eb",
              fontSize: 11,
            }}
          >
            {symbolOptions.map((s) => (
              <option key={s} value={s}>
                {s}
              </option>
            ))}
          </select>

          {/* 인터벌 선택 */}
          <select
            value={currentInterval}
            onChange={(e) => setCurrentInterval(e.target.value)}
            style={{
              background: "#020617",
              border: "1px solid #374151",
              borderRadius: 4,
              padding: "2px 4px",
              color: "#e5e7eb",
              fontSize: 11,
            }}
          >
            {INTERVAL_OPTIONS.map((iv) => (
              <option key={iv} value={iv}>
                {iv}
              </option>
            ))}
          </select>

          <span style={{ color: "#9ca3af" }}>
            {currentDays}d · Regular only
          </span>

          {symbolsLoading && (
            <span style={{ fontSize: 10, color: "#9ca3af" }}>
              Loading symbols...
            </span>
          )}

          {loading && (
            <span style={{ fontSize: 10, color: "#9ca3af" }}>
              Loading...
            </span>
          )}
        </div>
      </div>

      {/* 차트 영역 */}
      <div ref={chartContainerRef} style={{ flex: 1, minHeight: 0 }}>
        {layout && size.width > 0 && size.height > 0 && (
          <Plot
            data={[
              // 캔들
              {
                type: "candlestick",
                x: xIndex,
                open,
                high,
                low,
                close,
                increasing: { line: { color: "#16a34a" } },
                decreasing: { line: { color: "#dc2626" } },
                xaxis: "x",
                yaxis: "y",
                customdata: hoverData,
                hovertemplate:
                  "<b>%{customdata.time}</b><br>" +
                  "Open: %{customdata.o}<br>" +
                  "High: %{customdata.h}<br>" +
                  "Low: %{customdata.l}<br>" +
                  "Close: %{customdata.c}<br>" +
                  "Volume: %{customdata.v}<br>" +
                  "Signal: %{customdata.sig}<extra></extra>",
              },
              // 거래량
              {
                type: "bar",
                x: xIndex,
                y: volume,
                marker: { color: volumeColors },
                xaxis: "x",
                yaxis: "y2",
                customdata: hoverData,
                hovertemplate:
                  "<b>%{customdata.time}</b><br>" +
                  "Open: %{customdata.o}<br>" +
                  "High: %{customdata.h}<br>" +
                  "Low: %{customdata.l}<br>" +
                  "Close: %{customdata.c}<br>" +
                  "Volume: %{customdata.v}<br>" +
                  "Signal: %{customdata.sig}<extra></extra>",
              },
              // Buy 시그널
              ...(buyX.length > 0
                ? [
                    {
                      type: "scatter",
                      mode: "markers",
                      x: buyX,
                      y: buyY,
                      xaxis: "x",
                      yaxis: "y",
                      marker: {
                        symbol: "triangle-up",
                        size: 10,
                        color: "#22c55e",
                      },
                      customdata: buyTime,
                      hovertemplate:
                        "Buy Signal<br>%{customdata}<extra></extra>",
                      name: "Buy",
                      showlegend: false,
                    },
                  ]
                : []),
              // Sell 시그널
              ...(sellX.length > 0
                ? [
                    {
                      type: "scatter",
                      mode: "markers",
                      x: sellX,
                      y: sellY,
                      xaxis: "x",
                      yaxis: "y",
                      marker: {
                        symbol: "triangle-down",
                        size: 10,
                        color: "#ef4444",
                      },
                      customdata: sellTime,
                      hovertemplate:
                        "Sell Signal<br>%{customdata}<extra></extra>",
                      name: "Sell",
                      showlegend: false,
                    },
                  ]
                : []),
            ]}
            layout={layout}
            style={{ width: "100%", height: "100%" }}
            config={{
              displaylogo: false,
              scrollZoom: true,
              responsive: false,
              modeBarButtonsToRemove: [
                "toImage",
                "lasso2d",
                "select2d",
                "autoScale2d",
                "zoom2d",
                "zoomIn2d",
                "zoomOut2d",
              ],
            }}
            onRelayout={handleRelayout}
          />
        )}
      </div>

      {/* 하단 바 */}
      <div
        style={{
          height: 24,
          borderTop: "1px solid #1f2937",
          background: "#020617",
          padding: "4px 10px",
          fontSize: 10,
          color: "#6b7280",
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
        }}
      >
        <span>ES → OHLCV + Volume + Signal</span>
        <span>Scroll to Zoom · Drag to Pan</span>
      </div>
    </div>
  );
}
