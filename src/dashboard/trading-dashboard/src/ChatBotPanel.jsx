import React, { useState, useEffect, useRef } from "react";

export default function ChatBotPanel({ title }) {
  const [messages, setMessages] = useState([]);
  const [input, setInput] = useState("");
  const bottomRef = useRef(null);

  // 자동 스크롤
  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [messages]);

  async function sendMessage() {
    if (!input.trim()) return;

    const userMsg = { role: "user", content: input };
    setMessages((prev) => [...prev, userMsg]);

    setInput("");

    try {
      const res = await fetch("http://141.223.44.126:8000/api/qa", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ query: input }),
      });

      const data = await res.json();
      const botMsg = { role: "assistant", content: data.answer };

      setMessages((prev) => [...prev, botMsg]);
    } catch (err) {
      const errMsg = {
        role: "assistant",
        content: "⚠️ 서버와 통신 중 오류가 발생했습니다.",
      };
      setMessages((prev) => [...prev, errMsg]);
    }
  }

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
      }}
    >
      {/* Header */}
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
        <span>{title}</span>
      </div>

      {/* Messages */}
      <div
        style={{
          flex: 1,
          padding: "12px",
          overflowY: "auto",
          display: "flex",
          flexDirection: "column",
          gap: "12px",
        }}
      >
        {messages.map((m, idx) => (
          <MessageBubble key={idx} role={m.role} content={m.content} />
        ))}
        <div ref={bottomRef} />
      </div>

      {/* Input bar */}
      <div
        style={{
          padding: 10,
          borderTop: "1px solid #1f2937",
          display: "flex",
          gap: 8,
        }}
      >
        <input
          value={input}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={(e) => e.key === "Enter" && sendMessage()}
          style={{
            flex: 1,
            background: "#1e293b",
            color: "#e5e7eb",
            borderRadius: 4,
            border: "1px solid #334155",
            padding: "6px",
            fontSize: 12,
          }}
          placeholder="질문 입력..."
        />
        <button
          onClick={sendMessage}
          style={{
            background: "#3b82f6",
            color: "white",
            border: "none",
            borderRadius: 4,
            padding: "6px 12px",
            cursor: "pointer",
            fontSize: 12,
          }}
        >
          Send
        </button>
      </div>
    </div>
  );
}

/* -----------------------------
   말풍선 컴포넌트 (핵심 디자인)
-------------------------------- */
function MessageBubble({ role, content }) {
  const isUser = role === "user";

  return (
    <div
      style={{
        display: "flex",
        justifyContent: isUser ? "flex-end" : "flex-start",
        width: "100%",
      }}
    >
      <div
        style={{
          maxWidth: "75%",
          padding: "10px 14px",
          borderRadius: isUser ? "12px 12px 4px 12px" : "12px 12px 12px 4px",
          fontSize: 13,
          lineHeight: "1.6em",
          whiteSpace: "pre-wrap",
          background: isUser ? "#3b82f6" : "#1e293b",
          color: isUser ? "#fff" : "#e2e8f0",
          border: isUser ? "none" : "1px solid #334155",
          boxShadow: "0px 1px 3px rgba(0,0,0,0.25)",
        }}
      >
        {content}
      </div>
    </div>
  );
}
