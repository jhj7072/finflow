from elasticsearch import Elasticsearch
from elasticsearch.helpers import bulk, scan
import pandas as pd
import time
import os
import argparse
from datetime import datetime, timezone


# -----------------------------
# 1. 심볼 목록 조회
# -----------------------------
def get_all_symbols_from_index(
    es: Elasticsearch,
    index: str,
    field: str = "symbol.keyword",
    size: int = 10000,
) -> list[str]:
    """
    주어진 인덱스에서 존재하는 모든 symbol 목록을 terms aggregation으로 가져온다.
    """
    body = {
        "size": 0,
        "aggs": {
            "symbols": {
                "terms": {
                    "field": field,
                    "size": size,
                }
            }
        }
    }

    res = es.search(index=index, body=body)
    buckets = res.get("aggregations", {}).get("symbols", {}).get("buckets", [])
    symbols = [b["key"] for b in buckets]
    print(f"[get_all_symbols_from_index] found {len(symbols)} symbols")
    return symbols


# -----------------------------
# 2. 캔들 로드
# -----------------------------
def load_5m_candles(
    es: Elasticsearch,
    index: str,
    symbol: str,
    time_from: str = "now-30d",
    time_to: str = "now",
    include_id: bool = False,
) -> pd.DataFrame:
    """
    주어진 symbol, 기간에 대해 5분봉 캔들을 ES에서 로드.
    include_id=True일 경우, ES _id를 doc_id 컬럼으로 포함한다.
    """
    query = {
        "query": {
            "bool": {
                "filter": [
                    {"term": {"symbol.keyword": symbol}},
                    {"range": {"ts": {"gte": time_from, "lte": time_to}}}
                ]
            }
        },
        "sort": [{"ts": {"order": "asc"}}]
    }

    rows = []
    for hit in scan(es, index=index, query=query):
        src = hit["_source"].copy()
        if include_id:
            src["doc_id"] = hit["_id"]
        rows.append(src)

    if not rows:
        raise ValueError(
            f"[load_5m_candles] 조회 결과 없음: index={index}, "
            f"symbol={symbol}, 기간={time_from}~{time_to}"
        )

    df = pd.DataFrame(rows)

    df["ts"] = pd.to_datetime(df["ts"])
    df = df.sort_values("ts").reset_index(drop=True)

    rename_map = {"o": "open", "h": "high", "l": "low", "c": "close", "v": "volume"}
    df = df.rename(columns=rename_map)

    df = df.drop(columns=["writer"], errors="ignore")

    base_cols = ["ts", "symbol", "open", "high", "low", "close", "volume"]
    if include_id:
        base_cols.append("doc_id")

    return df[base_cols]


# -----------------------------
# 3. RSI + Bollinger + 시그널 계산
# -----------------------------
def apply_rsi_bollinger_strategy(
    df: pd.DataFrame,
    rsi_window: int = 14,
    bb_window: int = 20,
    std_mult: float = 2.0,
    lower_rsi: float = 30.0,
    upper_rsi: float = 55.0,
) -> pd.DataFrame:
    """
    입력된 캔들 DataFrame에 대해:
      - RSI(rsi_window)
      - Bollinger Band(bb_window, std_mult)
      - BUY/SELL 시그널(signal), 포지션(position)
    을 계산해서 컬럼으로 추가한 DataFrame 반환.

    전략 (롱만):
      - BUY  : (포지션 없을 때) close < BB_lower AND RSI < lower_rsi
      - SELL : (포지션 있을 때) close >= BB_mid  OR  RSI > upper_rsi
    """

    df = df.copy()

    # ----- RSI 계산 -----
    close = df["close"].astype(float)
    delta = close.diff()

    gain = delta.where(delta > 0, 0.0)
    loss = -delta.where(delta < 0, 0.0)

    avg_gain = gain.rolling(rsi_window, min_periods=rsi_window).mean()
    avg_loss = loss.rolling(rsi_window, min_periods=rsi_window).mean()

    rs = avg_gain / avg_loss
    df["RSI"] = 100.0 - (100.0 / (1.0 + rs))

    # ----- Bollinger Band 계산 -----
    ma = close.rolling(bb_window, min_periods=bb_window).mean()
    std = close.rolling(bb_window, min_periods=bb_window).std()

    df["BB_upper"] = ma + std_mult * std
    df["BB_mid"]   = ma
    df["BB_lower"] = ma - std_mult * std

    # ----- 진입 / 청산 “조건” (raw condition) -----
    entry_raw = (df["close"] < df["BB_lower"]) & (df["RSI"] < lower_rsi)
    exit_raw  = (df["close"] >= df["BB_mid"])  | (df["RSI"] > upper_rsi)

    # ----- position & 실제 signal (position 기반) -----
    position = []
    signals = []
    pos = 0  # 0: no position, 1: long

    for e, x in zip(entry_raw, exit_raw):
        sig = ""
        if pos == 0 and e:
            pos = 1
            sig = "BUY"
        elif pos == 1 and x:
            pos = 0
            sig = "SELL"
        position.append(pos)
        signals.append(sig)

    df["position"] = position
    df["signal"] = signals

    # 디버깅용 raw 조건
    df["entry_raw"] = entry_raw
    df["exit_raw"]  = exit_raw

    return df


# -----------------------------
# 4. ES에 Signal upsert
# -----------------------------
def upsert_signal_to_es_for_symbol(
    es: Elasticsearch,
    index: str,
    symbol: str,
    time_from: str = "now-30d",
    time_to: str = "now",
    rsi_window: int = 14,
    bb_window: int = 20,
    std_mult: float = 2.0,
    lower_rsi: float = 30.0,
    upper_rsi: float = 55.0,
    refresh: bool = False,
):
    """
    한 심볼에 대해:
      - 캔들 로드 (doc_id 포함)
      - 전략 계산
      - 각 도큐먼트에 "Signal": "Buy"/"Sell"/"Null" 업데이트
    """
    df_raw = load_5m_candles(
        es=es,
        index=index,
        symbol=symbol,
        time_from=time_from,
        time_to=time_to,
        include_id=True,
    )

    df_sig = apply_rsi_bollinger_strategy(
        df_raw,
        rsi_window=rsi_window,
        bb_window=bb_window,
        std_mult=std_mult,
        lower_rsi=lower_rsi,
        upper_rsi=upper_rsi,
    )

    actions = []
    for row in df_sig.itertuples(index=False):
        raw_sig = getattr(row, "signal", "")

        if raw_sig == "BUY":
            sig_to_store = "Buy"
        elif raw_sig == "SELL":
            sig_to_store = "Sell"
        else:
            sig_to_store = "Null"

        actions.append({
            "_op_type": "update",
            "_index": index,
            "_id": row.doc_id,   # load_5m_candles에서 추가된 doc_id
            "doc": {
                "Signal": sig_to_store
            },
        })

    if not actions:
        print(f"[upsert_signal_to_es_for_symbol] No actions for symbol={symbol}")
        return

    ok, res = bulk(es, actions, refresh=refresh, raise_on_error=False)
    print(f"[upsert_signal_to_es_for_symbol] symbol={symbol}, ok={ok}")

    if isinstance(res, list):
        errors = [
            it for it in res
            if isinstance(it, dict)
            and "update" in it
            and "error" in it["update"]
        ]
        print(f"  total_items={len(res)}, error_items={len(errors)}")
        if errors:
            from pprint import pprint
            print("  sample_error:")
            pprint(errors[0])
    else:
        print("  unexpected bulk result type:", type(res))


# -----------------------------
# 5. 전체 심볼 한 번 실행 + 실시간 루프
# -----------------------------
def run_for_all_symbols_once(
    es: Elasticsearch,
    index: str,
    time_from: str,
    time_to: str,
    rsi_window: int = 14,
    bb_window: int = 20,
    std_mult: float = 2.0,
    lower_rsi: float = 30.0,
    upper_rsi: float = 55.0,
    refresh: bool = False,
):
    """
    인덱스 내 모든 심볼에 대해 지정된 기간(time_from~time_to)의 Signal을 1회 업데이트.
    (loop 모드에서 내부적으로만 사용)
    """
    symbols = get_all_symbols_from_index(es, index)

    for sym in symbols:
        print(f"=== {sym} Signal 업데이트 시작 ===")
        try:
            upsert_signal_to_es_for_symbol(
                es=es,
                index=index,
                symbol=sym,
                time_from=time_from,
                time_to=time_to,
                rsi_window=rsi_window,
                bb_window=bb_window,
                std_mult=std_mult,
                lower_rsi=lower_rsi,
                upper_rsi=upper_rsi,
                refresh=refresh,
            )
        except ValueError as e:
            print(f"[WARN] {sym}: {e}")
            continue


def run_realtime_loop(
    es: Elasticsearch,
    index: str,
    lookback: str = "now-2d",
    interval_sec: int = 60,
    rsi_window: int = 14,
    bb_window: int = 20,
    std_mult: float = 2.0,
    lower_rsi: float = 30.0,
    upper_rsi: float = 55.0,
):
    """
    실시간 루프:
      - 매 interval_sec 초마다
      - lookback ~ now 구간에 대해
      - 모든 symbol의 Signal 업데이트 수행
    """
    while True:
        start_ts = datetime.now(timezone.utc).isoformat()
        print(f"\n=== [realtime loop] start at {start_ts} ===")
        try:
            run_for_all_symbols_once(
                es=es,
                index=index,
                time_from=lookback,
                time_to="now",
                rsi_window=rsi_window,
                bb_window=bb_window,
                std_mult=std_mult,
                lower_rsi=lower_rsi,
                upper_rsi=upper_rsi,
                refresh=False,
            )
            print(f"=== [realtime loop] done. sleep {interval_sec} sec ===")
            time.sleep(interval_sec)
        except Exception as e:
            print(f"[ERROR] realtime loop exception: {e}")
            time.sleep(10)


# -----------------------------
# 6. main: 실시간 루프만
# -----------------------------
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--index",
        default="candles-5m-0001",
        help="캔들 인덱스 이름",
    )
    parser.add_argument(
        "--lookback",
        default="now-1d",
        help="loop 모드에서 사용할 lookback 기간 (예: now-2d, now-7d)",
    )
    parser.add_argument(
        "--interval-sec",
        type=int,
        default=60,
        help="loop 모드에서 반복 주기(초)",
    )
    parser.add_argument(
        "--es-host",
        default=os.getenv("ES_HOST", "http://localhost:9200"),
        help="Elasticsearch 호스트 URL (기본: 환경변수 ES_HOST 또는 http://localhost:9200)",
    )
    args = parser.parse_args()

    es = Elasticsearch(args.es_host)
    print(f"[main] connect ES: {args.es_host}")
    print(f"[main] realtime loop, index={args.index}, lookback={args.lookback}, interval={args.interval_sec}s")

    run_realtime_loop(
        es=es,
        index=args.index,
        lookback=args.lookback,
        interval_sec=args.interval_sec,
    )


if __name__ == "__main__":
    main()