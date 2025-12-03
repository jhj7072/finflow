# -*- coding: utf-8 -*-
"""
candles_reconciler.py (Yahoo Finance source)
- ES에서 각 TF(1m,5m,15m,30m,1h,1d,1w,1mo)의 '제로버킷'(빈 구간)을 찾음
- 해당 범위를 yfinance로 한 번에 내려받아, 빈 버킷만 idempotent 업서트
- 주/월 버킷은 수동 정렬(W-MON, MS)로 비고정 주기 문제 회피
"""

import os, time
from typing import List, Dict, Optional, Tuple, Set
import pandas as pd
import traceback
import yfinance as yf
from elasticsearch import Elasticsearch

# =======================
# ENV
# =======================
ES_URL = os.getenv("ES_URL", "http://elasticsearch:9200")
ES_REQUEST_TIMEOUT = int(os.getenv("ES_REQUEST_TIMEOUT", "30"))

INDEX_PREFIX_1M = os.getenv("INDEX_PREFIX_1M", "candles-1m")
INDEX_PREFIX_TMPL = os.getenv("INDEX_PREFIX_TMPL", "candles-{tf}")

# 기본: 모든 TF 스캔
TF_LIST = [x.strip() for x in os.getenv(
    "TF_LIST", "1m,5m,15m,30m,1h,1d,1w,1mo"
).split(",") if x.strip()]

# 재조정 주기 & 스캔 범위
RECONCILE_EVERY_SEC = int(os.getenv("RECONCILE_EVERY_SEC", "60"))  # 60초마다 한 번
LOOKBACK_MIN = int(os.getenv("LOOKBACK_MIN", "10080"))               # 최근 180분 기준

# 심볼: 환경변수 고정 or ES에서 자동 수집
SYMBOL_LIST = [s.strip().upper() for s in os.getenv("SYMBOL_LIST", "").split(",") if s.strip()]
SYMBOL_DISCOVERY_DAYS = int(os.getenv("SYMBOL_DISCOVERY_DAYS", "7"))

# 기존 전역 설정 아래에 추가/교체
raw_symbols = os.getenv("SYMBOL_LIST", "")
def _normalize_symbol_list(raw: str) -> List[str]:
    """
    환경변수 입력이 'AAPL,AMD'든, '["AAPL","AMD"]'든, '(AAPL, AMD)'든
    어떤 형태라도 ['AAPL','AMD'] 로 강제 변환
    """
    s = raw.strip()
    if not s:
        return []
    # 괄호/대괄호/따옴표 제거
    s = s.strip("[]()")
    parts = [p.strip().strip("'").strip('"') for p in s.split(",") if p.strip()]
    return [p.upper() for p in parts]

SYMBOL_LIST = _normalize_symbol_list(raw_symbols)

# =======================
# 시간/버킷 유틸
# =======================
TF_META = {
    "1m":  {"floor": "min",   "delta_sec": 60,    "yf": "1m",   "es_kind": "fixed",    "es_int": "1m"},
    "5m":  {"floor": "5min",  "delta_sec": 300,   "yf": "5m",   "es_kind": "fixed",    "es_int": "5m"},
    "15m": {"floor": "15min", "delta_sec": 900,   "yf": "15m",  "es_kind": "fixed",    "es_int": "15m"},
    "30m": {"floor": "30min", "delta_sec": 1800,  "yf": "30m",  "es_kind": "fixed",    "es_int": "30m"},
    "1h":  {"floor": "h",     "delta_sec": 3600,  "yf": "60m",  "es_kind": "fixed",    "es_int": "1h"},
    "1d":  {"floor": "D",     "delta_sec": 86400, "yf": "1d",   "es_kind": "calendar", "es_int": "1d"},
    "1w":  {"floor": None,    "delta_sec": None,  "yf": "1wk",  "es_kind": "calendar", "es_int": "1w"},
    "1mo": {"floor": None,    "delta_sec": None,  "yf": "1mo",  "es_kind": "calendar", "es_int": "1M"},
}

def to_utc(ts) -> pd.Timestamp:
    t = pd.Timestamp(ts)
    return t.tz_convert("UTC") if t.tz is not None else t.tz_localize("UTC")

def utc_now_floor_min() -> pd.Timestamp:
    return pd.Timestamp.now(tz="UTC").floor("min")

def week_floor(ts: pd.Timestamp) -> pd.Timestamp:
    base = to_utc(ts).floor("D")
    dow = int(base.dayofweek)  # Mon=0..Sun=6
    return base - pd.to_timedelta(dow, "D")

def month_floor(ts: pd.Timestamp) -> pd.Timestamp:
    t = to_utc(ts)
    return pd.Timestamp(year=t.year, month=t.month, day=1, tz="UTC")

def month_next_start(start: pd.Timestamp) -> pd.Timestamp:
    y, m = start.year, start.month
    if m == 12:
        return pd.Timestamp(year=y+1, month=1, day=1, tz="UTC")
    return pd.Timestamp(year=y, month=m+1, day=1, tz="UTC")

def align_start(ts: pd.Timestamp, tf: str) -> pd.Timestamp:
    meta = TF_META[tf]
    if tf == "1w":
        return week_floor(ts)
    if tf == "1mo":
        return month_floor(ts)
    return to_utc(ts).floor(meta["floor"])

def next_bucket_start(start: pd.Timestamp, tf: str) -> pd.Timestamp:
    meta = TF_META[tf]
    if tf == "1w":
        return start + pd.Timedelta(days=7)
    if tf == "1mo":
        return month_next_start(start)
    return start + pd.to_timedelta(meta["delta_sec"], "s")

def index_name_for_tf(tf: str) -> str:
    return f"{INDEX_PREFIX_1M}-0001" if tf == "1m" else f"{INDEX_PREFIX_TMPL.format(tf=tf)}-0001"

def doc_id(symbol: str, start_ts: pd.Timestamp) -> str:
    return f"{symbol}_{int(start_ts.value // 10**9)}"

# =======================
# ES client
# =======================
es = Elasticsearch(ES_URL).options(request_timeout=ES_REQUEST_TIMEOUT)

# =======================
# 심볼 수집
# =======================
def get_symbols_from_es(limit: int = 1000) -> List[str]:
    if SYMBOL_LIST:
        return SYMBOL_LIST
    idx = "candles-1m-*"
    since = (pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=SYMBOL_DISCOVERY_DAYS)).isoformat()
    q = {
        "size": 0,
        "query": {"range": {"start_ts": {"gte": since}}},
        "aggs": {"syms": {"terms": {"field": "symbol.keyword", "size": limit}}}
    }
    try:
        r = es.search(index=idx, body=q)
        buckets = r.get("aggregations", {}).get("syms", {}).get("buckets", [])
        return [b["key"] for b in buckets]
    except Exception:
        return []

# =======================
# 제로버킷 탐지 (TF별)
# =======================
def find_missing_buckets(symbol: str, tf: str, start_ts: pd.Timestamp, end_ts: pd.Timestamp) -> List[pd.Timestamp]:
    idx = f"{index_name_for_tf(tf)}"
    meta = TF_META[tf]
    agg = {
        "field": "start_ts",
        "min_doc_count": 0,
        "extended_bounds": {"min": start_ts.isoformat(), "max": end_ts.isoformat()}
    }
    if meta["es_kind"] == "fixed":
        agg["fixed_interval"] = meta["es_int"]
    else:
        agg["calendar_interval"] = meta["es_int"]

    q = {
        "size": 0,
        "query": {"bool": {
            "must": [
                {"term": {"symbol.keyword": symbol}},
                {"range": {"start_ts": {"gte": start_ts.isoformat(), "lt": end_ts.isoformat()}}}
            ]
        }},
        "aggs": {"tf": {"date_histogram": agg}}
    }
    r = es.search(index=idx, body=q)
    buckets = r["aggregations"]["tf"]["buckets"]
    miss = [to_utc(b["key_as_string"]) for b in buckets if b["doc_count"] == 0]
    return miss

# =======================
# yfinance 다운로드 (TF별 interval)
# =======================
def yf_download(symbol: str, tf: str, start_ts: pd.Timestamp, end_ts: pd.Timestamp) -> pd.DataFrame:
    # >>> 문자열 보장 <<<
    ticker = str(symbol).strip().upper()

    itv = TF_META[tf]["yf"]
    start_dt = start_ts.to_pydatetime()
    end_dt = (end_ts + pd.Timedelta(seconds=1)).to_pydatetime()

    # download() 대신 명시적 Ticker().history() 사용 (인자 검증 경로 단순)
    tkr = yf.Ticker(ticker)
    df = tkr.history(
        start=start_dt,
        end=end_dt,
        interval=itv,
        auto_adjust=False,
        prepost=True,   # 프리/애프터도 포함
        actions=False
    )
    if df is None or len(df) == 0:
        return pd.DataFrame()

    # 인덱스 UTC 보정
    if df.index.tz is None:
        df.index = df.index.tz_localize("UTC")
    else:
        df.index = df.index.tz_convert("UTC")

    # 컬럼은 Open/High/Low/Close/Volume로 가정 (멀티인덱스 방지)
    req = ["Open","High","Low","Close","Volume"]
    missing_cols = [c for c in req if c not in df.columns]
    if missing_cols:
        # 멀티인덱스 혹은 컬럼 명 변형 방지용 방어 코드
        df = df.copy()
        # yfinance가 멀티심볼일 때 ('AAPL','Open') 같은 튜플이 들어올 수 있음
        if isinstance(df.columns, pd.MultiIndex):
            df.columns = ["|".join(map(str, c)) for c in df.columns]
        # 가장 오른쪽 끝 컬럼명이 포함된 것을 우선 매핑 시도
        rename_map = {}
        for name in ["Open","High","Low","Close","Volume"]:
            for col in df.columns:
                if col.split("|")[-1] == name:
                    rename_map[col] = name
                    break
        df = df.rename(columns=rename_map)
        # 여전히 부족하면 빈 프레임 반환
        for name in req:
            if name not in df.columns:
                return pd.DataFrame()

    return df[req]


def df_to_bucket_map(df: pd.DataFrame, tf: str) -> Dict[pd.Timestamp, Dict]:
    """
    df → {bucket_start_ts: {o,h,l,c,v}}
    버킷 시작은 align_start로 정렬.
    """
    out: Dict[pd.Timestamp, Dict] = {}
    for ts, row in df.iterrows():
        start = align_start(ts, tf)
        out[start] = {
            "o": float(row["Open"]) if pd.notna(row["Open"]) else None,
            "h": float(row["High"]) if pd.notna(row["High"]) else None,
            "l": float(row["Low"])  if pd.notna(row["Low"])  else None,
            "c": float(row["Close"])if pd.notna(row["Close"])else None,
            "v": float(row["Volume"]) if pd.notna(row["Volume"]) else 0.0
        }
    return out

# =======================
# 업서트 (TF 공통)
# =======================
def upsert_tf(symbol: str, tf: str, bucket_start: pd.Timestamp, o,h,l,c,v):
    idx = index_name_for_tf(tf)
    _id = doc_id(symbol, bucket_start)
    end_ts = next_bucket_start(bucket_start, tf)
    body = {
        "writer": "reconciler_yf",
        "symbol": symbol,
        "ts": bucket_start.isoformat(),
        "start_ts": bucket_start.isoformat(),
        "end_ts": end_ts.isoformat(),
        "o": o if o is not None else None,
        "h": h if h is not None else None,
        "l": l if l is not None else None,
        "c": c if c is not None else None,
        "v": v if v is not None else 0.0,
    }
    es.index(index=idx, id=_id, document=body, refresh=False)

# =======================
# 한 번의 리컨실 사이클
# =======================
def reconcile_once():
    now = utc_now_floor_min()
    start_scan = now - pd.Timedelta(minutes=LOOKBACK_MIN)
    symbols = get_symbols_from_es()
    if not symbols:
        print("ℹ️ no symbols to reconcile"); return

    for sym in symbols:
        try:
            for tf in TF_LIST:
                try:
                    s0 = align_start(start_scan, tf)
                    e0 = align_start(now, tf)
                    if e0 <= s0:
                        e0 = next_bucket_start(s0, tf)

                    missing = find_missing_buckets(sym, tf, s0, e0)
                    if not missing:
                        continue

                    df = yf_download(sym, tf, s0, e0)
                    if df.empty:
                        print(f"⚠️ yf empty: {sym} {tf} {s0}~{e0}")
                        continue

                    bucket_map = df_to_bucket_map(df, tf)
                    filled = 0
                    for b in missing:
                        x = bucket_map.get(b)
                        if not x:
                            continue
                        upsert_tf(sym, tf, b, x["o"], x["h"], x["l"], x["c"], x["v"])
                        filled += 1

                    print(f"✅ reconciled {sym} {tf}: filled {filled}/{len(missing)}")
                except Exception as e:
                    print(f"⚠️ reconcile error {sym} {tf}: {e}")
                    traceback.print_exc(limit=1)
        except Exception as e:
            print(f"⚠️ reconcile loop error sym={sym}: {e}")
            traceback.print_exc(limit=1)

# =======================
# 메인 루프
# =======================
def main():
    print(f"🚀 candles_reconciler(yf) started. lookback={LOOKBACK_MIN}min, every={RECONCILE_EVERY_SEC}s, tfs={TF_LIST}")
    while True:
        try:
            reconcile_once()
        except Exception as e:
            print(f"⚠️ loop error: {e}")
        time.sleep(RECONCILE_EVERY_SEC)

if __name__ == "__main__":
    main()
