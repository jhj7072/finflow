# backend/strategy_s1.py
from __future__ import annotations
import threading

strategy_lock = threading.Lock()
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

from .kis_client import kis_client
from .portfolio_service import get_qty_and_cash, get_positions_with_pnl
from .news_service import get_top_symbols_by_news, get_news_scores_for_symbols
from .signal_service import get_latest_signal

def compute_s1_candidates(threshold=0.3, top_k=50):
    # 1) 뉴스 후보 리스트
    news_raw = get_top_symbols_by_news(threshold=threshold, top_k=top_k)

    out = []
    for sym, score in news_raw:
        if abs(score) < threshold:
            continue

        price_signal = get_latest_signal(sym)

        out.append({
            "symbol": sym,
            "score": score,
            "price_signal": price_signal,
        })

    # 점수 높은 순으로 정렬
    out.sort(key=lambda x: abs(x["score"]), reverse=True)
    return out

def run_strategy_s1(threshold: float, top_k: int = 200) -> dict:
    if not strategy_lock.acquire(blocking=False):
        return {"status": "busy", "error": "strategy is already running"}
    try:
        # ================================================
        # 1) 현재 보유 수량 + 가용 현금
        # ================================================
        qty_map, cash_before = get_qty_and_cash()
        print("[DEBUG qty_map] ", qty_map,cash_before)
        # ================================================
        # 2) 뉴스 기반 후보 (TH 이상)
        # ================================================
        news_raw: List[Tuple[str, float]] = get_top_symbols_by_news(
            threshold=threshold, top_k=top_k
        )
        print("[DEBUG: news_raw] ", news_raw)
        # ================================================
        # 3) 후보에 대해 가격 시그널 삽입 (하지만 get_price는 호출 안함)
        # ================================================
        enriched_candidates = []
        for sym, score in news_raw:
            price_signal = get_latest_signal(sym)  # ES signal “BUY/SELL/NEUTRAL”
            enriched_candidates.append({
                "symbol": sym,
                "score": score,
                "price_signal": price_signal,
            })
            print("[DEBUG: price_signal] ",sym, score, price_signal)

        # ================================================
        # 4) 보유 종목들의 뉴스 점수 불러오기 (get_price 호출 없음)
        # ================================================
        held_symbols = list(qty_map.keys())
        news_scores_hold = get_news_scores_for_symbols(held_symbols)

        # ================================================
        # 5) 매도 조건
        #
        # 🔥 매도 조건 2가지:
        #   (1) 뉴스 점수 < TH → 전량 매도
        #   (2) 가격 시그널 SELL → 전량 매도
        #
        # ★ 여기서는 get_price 호출 금지 ★
        # ================================================
        sell_orders = []

        for sym, qty in qty_map.items():
            if qty <= 0:
                continue

            news_score = news_scores_hold.get(sym.upper(), 0.0)
            below_news = news_score < threshold

            price_signal = get_latest_signal(sym)
            is_sell_signal = price_signal.upper() == "SELL"

            if below_news or is_sell_signal:
                sell_orders.append({
                    "symbol": sym,
                    "qty": qty,
                    "reason": {
                        "news_score": news_score,
                        "below_threshold": below_news,
                        "price_signal": price_signal,
                    }
                })
        print("[SELL_CANDIDATES]", sell_orders)


        # ================================================
        # 6) 매수 조건
        #
        # 🔥 매수 조건:
        #   (1) 뉴스 score >= TH
        #   (2) 가격 신호 BUY
        #
        # ★ 여기에서도 get_price() 호출 금지 ★
        # ================================================
        buy_targets = [
            c["symbol"]
            for c in enriched_candidates
            if c["score"] >= threshold
            and c["price_signal"].upper() == "BUY"
        ]

        buy_orders = []

        # 6-1) BUY 확정된 대상들에 대해 현금 배분만 미리 계산
        if buy_targets and cash_before > 0:
            per_cash = cash_before / len(buy_targets)

            for sym in buy_targets:
                buy_orders.append({
                    "symbol": sym,
                    "budget": per_cash,
                })
        print("[BUY_CANDIDATES]", buy_orders)
        # ================================================
    # 7) 실제 매수·매도 실행 (모든 주문 순차 처리)
    #    - 초당 1건 제한 → 각 주문 사이에 1.2초 sleep
    # ================================================
        import time

        executed = []

        # ---- SELL (모든 sell_orders 순차 처리) ----
        for o in sell_orders:
            sym = o["symbol"]
            qty = o["qty"]

            px_json = kis_client.get_price(sym)
            try:
                last = float(px_json["output"]["last"])
            except:
                last = None

            if last:
                sell_price = last * 0.10

                resp = kis_client.sell(sym, qty, sell_price)
                executed.append({
                    "direction": "SELL",
                    "symbol": sym,
                    "qty": qty,
                    "price": sell_price,
                    "response": resp,
                    "reason": o["reason"],
                })

                # 🔥 초당 1회 제한 보호
                time.sleep(2)

        # ---- BUY (모든 buy_orders 순차 처리) ----
        for o in buy_orders:
            sym = o["symbol"]

            px_json = kis_client.get_price(sym)
            try:
                last = float(px_json["output"]["last"])
            except:
                last = None

            if last:
                order_price = last * 1.20
                qty = int(o["budget"] // order_price)

                if qty > 0:
                    resp = kis_client.buy(sym, qty, order_price)

                    executed.append({
                        "direction": "BUY",
                        "symbol": sym,
                        "qty": qty,
                        "price": order_price,
                        "response": resp,
                    })

                    # 🔥 초당 1회 제한 보호
                    time.sleep(2)

        # ================================================
        # 8) 실행 후 잔고 & 현금
        # ================================================
        positions_after = get_positions_with_pnl()
        _, cash_after = get_qty_and_cash()

        # ================================================
        # 9) 결과 반환
        # ================================================
        return {
            "strategy": "S1_news_plus_price_signal",
            "run_at": datetime.now(timezone.utc).isoformat(),
            "params": {"threshold": threshold, "top_k": top_k},
            "news_candidates": enriched_candidates,
            "sell_orders": sell_orders,
            "buy_targets": buy_targets,
            "executed": executed,
            "summary": {
                "cash_before": cash_before,
                "cash_after": cash_after,
                "num_news_candidates": len(enriched_candidates),
                "num_buy_targets": len(buy_targets),
                "num_sell_orders": len(sell_orders),
                "num_executed": len(executed),
            },
            "positions_after": positions_after,
        }
    finally:
        # 🔓 실행 끝나면 lock 해제
        strategy_lock.release()