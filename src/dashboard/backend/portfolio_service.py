# backend/portfolio_service.py
from typing import Dict, List, Tuple
from .kis_client import kis_client

import time   # ← 필요함

# ===== 해외 주문가능 외화금액 캐시 =====
_ps_cache = {"value": 0.0, "time": 0}

def get_ps_amount_cached():
    global _ps_cache
    now = time.time()

    # 최근 5초 이내면 캐시 값 사용
    if now - _ps_cache["time"] < 5:
        return _ps_cache["value"]

    try:
        ps = kis_client.get_ps_amount(exchange="NASD", symbol="AAPL")
        value = _to_float(ps["output"]["ord_psbl_frcr_amt"])
        _ps_cache["value"] = value
        _ps_cache["time"] = now
        return value
    except:
        # 실패해도 최근 정상 값 유지
        return _ps_cache["value"]
def _to_float(v) -> float:
    if v is None:
        return 0.0
    if isinstance(v, (int, float)):
        return float(v)
    v = str(v).strip()
    if v == "":
        return 0.0
    try:
        return float(v)
    except ValueError:
        return 0.0


def _to_int(v) -> int:
    if v is None:
        return 0
    if isinstance(v, int):
        return v
    if isinstance(v, float) and v.is_integer():
        return int(v)
    v = str(v).strip()
    if v == "":
        return 0
    try:
        return int(float(v))
    except ValueError:
        return 0


def _normalize_output2(data) -> Dict[str, str]:
    """
    KIS 잔고 API의 output2 형태를 dict로 정규화.
    - 문서 예시: "output2": { ... }         (dict)
    - 실제 응답: "output2": [ { ... } ]     (list[dict])
    둘 다 안전하게 처리하도록 통일.
    """
    raw = data.get("output2") or {}

    # 이미 dict면 그대로 사용
    if isinstance(raw, dict):
        return raw

    # list 인 경우: 첫 번째 원소를 dict로 사용
    if isinstance(raw, list):
        if not raw:
            return {}
        first = raw[0]
        if isinstance(first, dict):
            return first
        return {}

    # 그 외 타입은 버림
    return {}


def get_qty_and_cash() -> Tuple[Dict[str, int], float]:
    qty_map: Dict[str, int] = {}

    rows_nasd = kis_client.get_balance(ovrs_excg_cd="NASD").get("output1") or []
    rows_nyse = kis_client.get_balance(ovrs_excg_cd="NYSE").get("output1") or []
    all_rows = rows_nasd + rows_nyse

    for row in all_rows:
        sym = row.get("ovrs_pdno")
        qty = _to_int(row.get("ovrs_cblc_qty"))
        if sym:
            qty_map[sym] = qty

    # 🔥 캐싱된 주문가능외화금액 사용
    cash = get_ps_amount_cached()

    return qty_map, cash



def get_positions_with_pnl() -> List[dict]:
    """
    보유 종목 + 평가수익률(%)
    return: [{ "symbol": "005930", "quantity": 10, "pnlPct": 0.83 }, ...]
    """
    data = kis_client.get_balance()
    output1 = data.get("output1") or []

    positions: List[dict] = []
    for row in output1:
        if not isinstance(row, dict):
            continue

        code = row.get("pdno")
        if not code:
            continue

        qty = _to_int(row.get("hldg_qty"))
        pnl_pct = _to_float(row.get("evlu_pfls_rt"))

        positions.append(
        
            {
                "symbol": code,
                "quantity": qty,
                "pnlPct": pnl_pct,
            }
        )

    return positions
