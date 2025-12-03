// src/TradingDashboard.jsx
import React, { useState } from "react";
import {
  Panel,
  PanelGroup,
  PanelResizeHandle,
} from "react-resizable-panels";
import CandleChartPanel from "./CandleChartPanel";
import NewsPanel from "./NewsPanel";
import AccountPanel from "./AccountPanel";
import StrategyPanel from "./StrategyPanel";
import ChatBotPanel from "./ChatBotPanel";

function PlaceholderPanel({ title, symbol }) {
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
      }}
    >
      <div
        style={{
          height: 30,
          background: "#111827",
          borderBottom: "1px solid #1f2937",
          padding: "6px 10px",
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          fontSize: 12,
        }}
      >
        <span>
          {title}
          {symbol ? ` · ${symbol}` : ""}
        </span>
      </div>
      <div
        style={{
          flex: 1,
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          fontSize: 12,
          color: "#9ca3af",
        }}
      >
        Placeholder ({title})
      </div>
    </div>
  );
}

export default function TradingDashboard() {
  // 모든 패널이 공유하는 심볼 상태
  const [sharedSymbol, setSharedSymbol] = useState("AAPL");

  return (
    <div
      style={{
        width: "100vw",
        height: "100vh",
        background: "#020617",
        padding: 8,
        boxSizing: "border-box",
        display: "flex",
        flexDirection: "column",
        gap: 8,
      }}
    >
      {/* 상단 헤더 */}
      <div
        style={{
          height: 32,
          background: "#020617",
          borderRadius: 8,
          border: "1px solid #1f2937",
          padding: "0 10px",
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          fontSize: 12,
          color: "#e5e7eb",
        }}
      >
        <div>
          <strong>Finflow Dashboard</strong>
        </div>
        <div style={{ color: "#9ca3af" }}>Shared Symbol: {sharedSymbol}</div>
      </div>

      <PanelGroup direction="horizontal" style={{ flex: 1, minHeight: 0 }}>
        {/* 왼쪽 컬럼 */}
        <Panel defaultSize={50} minSize={15}>
          <PanelGroup direction="vertical">
            <Panel defaultSize={50} minSize={15}>
              {/* 메인 캔들 차트 */}
              <CandleChartPanel
                title="CHART 1"
                symbol={sharedSymbol}
                interval="5m"
                days={5}
                onSymbolChange={setSharedSymbol}
              />
            </Panel>

            <PanelResizeHandle
              style={{
                height: 4,
                background: "#0f172a",
                cursor: "row-resize",
                margin: "2px 0",
              }}
            />

            {/* CHART 3: 전략 패널 */}
            <Panel defaultSize={50} minSize={15}>
              <StrategyPanel
                title="CHART 3"
                sharedSymbol={sharedSymbol}
              />
            </Panel>
          </PanelGroup>
        </Panel>

        <PanelResizeHandle
          style={{
            width: 4,
            background: "#0f172a",
            cursor: "col-resize",
            margin: "0 2px",
          }}
        />

        {/* 오른쪽 컬럼 */}
        <Panel defaultSize={50} minSize={15}>
          <PanelGroup direction="vertical">
            <Panel defaultSize={50} minSize={15}>
              <PanelGroup direction="horizontal">
                {/* 왼쪽: 뉴스 패널 */}
                <Panel defaultSize={50} minSize={20}>
                  <NewsPanel title="NEWS & SCORES" symbol={sharedSymbol} />
                </Panel>

                <PanelResizeHandle
                  style={{
                    width: 4,
                    background: "#0f172a",
                    cursor: "col-resize",
                    margin: "0 2px",
                  }}
                />

                {/* 오른쪽: 챗봇 패널 */}
                <Panel defaultSize={50} minSize={20}>
                  <ChatBotPanel title="AI Q&A Chatbot" />
                </Panel>
              </PanelGroup>
            </Panel>


            <PanelResizeHandle
              style={{
                height: 4,
                background: "#0f172a",
                cursor: "row-resize",
                margin: "2px 0",
              }}
            />

            {/* CHART 4: 로그인 / 계좌 패널 */}
            <Panel defaultSize={50} minSize={15}>
              <AccountPanel title="ACCOUNT / TRADING" />
            </Panel>
          </PanelGroup>
        </Panel>
      </PanelGroup>
    </div>
  );
}
