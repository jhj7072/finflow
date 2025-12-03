# -*- coding: utf-8 -*-
"""
candles_aggregator.py
- Kafka에서 1m OHLCV 수신 → ES에 idempotent 업서트
- 상위 TF(5m~1mo)는 1m 원본을 ES의 aggregation으로 재집계해서 덮어쓰기
- 주간은 ISO 월요일 시작(W-MON), 월간은 달의 1일 00:00(UTC) 기준
"""

import os, json
from typing import Dict, List, Tuple, Optional
import pandas as pd
from kafka import KafkaConsumer
from elasticsearch import Elasticsearch
import time
import warnings
warnings.filterwarnings("ignore", category=FutureWarning)
warnings.filterwarnings("ignore", message=".*non-fixed frequency.*")
import pandas_market_calendars as mcal
from functools import lru_cache

EX_CAL = os.getenv("EXCHANGE_CALENDAR", "XNYS")
EX_TZ  = os.getenv("EXCHANGE_TZ", "America/New_York")

# 캘린더 객체 (프로세스 단일)
NYSE = mcal.get_calendar(EX_CAL)

@lru_cache(maxsize=512)
def _session_open_close_utc(day_str: str):
    """YYYY-MM-DD 기준 해당 거래일의 정규장 [open, close) UTC 반환.
       휴장/비거래일이면 (None, None) 반환."""
    # mcal은 로컬 날짜 문자열로 받아도 됨
    sched = NYSE.schedule(start_date=day_str, end_date=day_str)
    if sched.empty:
        return (None, None)
    open_utc  = pd.Timestamp(sched.iloc[0]["market_open"]).tz_convert("UTC").floor("min")
    close_utc = pd.Timestamp(sched.iloc[0]["market_close"]).tz_convert("UTC").floor("min")
    return (open_utc, close_utc)

def is_session_open(utc_ts: pd.Timestamp) -> bool:
    """정규장 시간(휴일/조기폐장 반영) 내면 True."""
    day_str = utc_ts.tz_convert("UTC").strftime("%Y-%m-%d")
    opn, cls = _session_open_close_utc(day_str)
    if opn is None:  # 휴장
        return False
    # 정규장 [open, close) 범위만 개장으로 간주 (프리/애프터 제외)
    return (utc_ts >= opn) and (utc_ts < cls)

KAFKA_POLL_MS = int(os.getenv("KAFKA_POLL_MS", "1000"))  # 1초 폴링
# -----------------------------
# 환경 변수
# -----------------------------
ES_URL = os.getenv("ES_URL", "http://elasticsearch:9200")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "topic_market")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "finflow-candles-aggregator")
AUTO_OFFSET_RESET = os.getenv("AUTO_OFFSET_RESET", "latest")

# 상위 TF 목록 (1m 제외). 필요 없으면 제거/변경 가능
HIGHER_TFS = [tf.strip() for tf in os.getenv(
    "HIGHER_TFS", "5m,15m,30m,1h,1d,1w,1mo"
).split(",") if tf.strip()]

INDEX_PREFIX_1M = os.getenv("INDEX_PREFIX_1M", "candles-1m")
INDEX_PREFIX_TMPL = os.getenv("INDEX_PREFIX_TMPL", "candles-{tf}")
ES_REQUEST_TIMEOUT = int(os.getenv("ES_REQUEST_TIMEOUT", "30"))

# -----------------------------
# TF 메타 정의
# -----------------------------
# ---- TF 메타 (월/주는 수동 처리) ----
TF_META = {
    "1m":  {"floor": "min",   "delta_sec": 60},
    "5m":  {"floor": "5min",  "delta_sec": 300},
    "15m": {"floor": "15min", "delta_sec": 900},
    "30m": {"floor": "30min", "delta_sec": 1800},
    "1h":  {"floor": "h",     "delta_sec": 3600},
    "1d":  {"floor": "D",     "delta_sec": 86400},
    "1w":  {"floor": None,    "delta_sec": None},   # 수동
    "1mo": {"floor": None,    "delta_sec": None},   # 수동
}

def to_utc(ts) -> pd.Timestamp:
    return pd.to_datetime(ts, utc=True)

def week_floor(ts: pd.Timestamp) -> pd.Timestamp:
    base = to_utc(ts).floor("D")
    dow  = int(base.dayofweek)               # 월=0..일=6
    return base - pd.to_timedelta(dow, "D")  # 월요일 00:00 UTC

def month_floor(ts: pd.Timestamp) -> pd.Timestamp:
    t = to_utc(ts)
    return pd.Timestamp(year=t.year, month=t.month, day=1, tz="UTC")

def month_next_start(start: pd.Timestamp) -> pd.Timestamp:
    y, m = start.year, start.month
    if m == 12:
        return pd.Timestamp(year=y+1, month=1, day=1, tz="UTC")
    return pd.Timestamp(year=y, month=m+1, day=1, tz="UTC")

def align_start(ts: pd.Timestamp, tf: str) -> pd.Timestamp:
    if tf == "1w":
        return week_floor(ts)
    if tf == "1mo":
        return month_floor(ts)
    return to_utc(ts).floor(TF_META[tf]["floor"])

def next_bucket_start(start: pd.Timestamp, tf: str) -> pd.Timestamp:
    if tf == "1w":
        return start + pd.Timedelta(days=7)          # 고정 7일
    if tf == "1mo":
        return month_next_start(start)                # 다음 달 1일 00:00
    return start + pd.to_timedelta(TF_META[tf]["delta_sec"], "s")

def index_name(prefix: str) -> str:
    return f"{prefix}-0001"

def doc_id(symbol: str, start_ts: pd.Timestamp) -> str:
    return f"{symbol}_{int(start_ts.value // 10**9)}"

# -----------------------------
# ES 클라이언트
# -----------------------------
es = Elasticsearch(ES_URL).options(request_timeout=ES_REQUEST_TIMEOUT)

# -----------------------------
# 1) 1m 업서트 (결정론적 ID)
# -----------------------------
def get_last_1m(symbol: str):
    idx = f"{INDEX_PREFIX_1M}-*"
    q = {
        "size": 1,
        "query": {"term": {"symbol.keyword": symbol}},
        "sort": [{"start_ts": "desc"}],
        "_source": ["start_ts","o","h","l","c","v"]
    }
    try:
        r = es.search(index=idx, body=q)
        hits = r.get("hits", {}).get("hits", [])
        return hits[0]["_source"] if hits else None
    except Exception:
        return None

def same_ohlcv(a: dict, b: dict, eps_price=0.0, eps_vol=0.0) -> bool:
    # 필요하면 eps를 1e-6 등으로 완화
    return (
        a.get("o") is not None and b.get("o") is not None and abs(float(a["o"])-float(b["o"])) <= eps_price and
        a.get("h") is not None and b.get("h") is not None and abs(float(a["h"])-float(b["h"])) <= eps_price and
        a.get("l") is not None and b.get("l") is not None and abs(float(a["l"])-float(b["l"])) <= eps_price and
        a.get("c") is not None and b.get("c") is not None and abs(float(a["c"])-float(b["c"])) <= eps_price and
        a.get("v") is not None and b.get("v") is not None and abs(float(a["v"])-float(b["v"])) <= eps_vol
    )

def decide_bucket_start_for_upsert(symbol: str, minute_ts: pd.Timestamp, rec_ohlcv: dict) -> pd.Timestamp:
    """
    세션 '밖'이면: 무조건 '마지막 확정 1분'의 start_ts로 고정 업서트 (새 분 생성 방지).
    세션 '안'이면: 현재 분(minute_ts) 기준으로 정상 업서트.
    """
    last = get_last_1m(symbol)
    if not is_session_open(minute_ts):
        # 마지막 확정 1분이 있으면 그 분으로 고정, 없으면(초기부팅) 현재 분 사용
        if last and last.get("start_ts"):
            return pd.to_datetime(last["start_ts"], utc=True)
    return minute_ts



def upsert_1m(symbol: str, minute_ts: pd.Timestamp,
              o: float, h: float, l: float, c: float, v: float):
    start_ts = align_start(minute_ts, "1m")
    end_ts   = next_bucket_start(start_ts, "1m")
    idx = index_name(INDEX_PREFIX_1M)
    _id = doc_id(symbol, start_ts)

    body = {
        "symbol": symbol,
        "ts": start_ts.isoformat(),
        "start_ts": start_ts.isoformat(),
        "end_ts": end_ts.isoformat(),
        "o": float(o) if o is not None else None,
        "h": float(h) if h is not None else None,
        "l": float(l) if l is not None else None,
        "c": float(c) if c is not None else None,
        "v": float(v) if v is not None else 0.0,
    }
    es.index(index=idx, id=_id, document=body, refresh=False)

# -----------------------------
# 2) 상위 TF 재집계 (ES aggregation 사용 → 대용량 안전)
# -----------------------------
def aggregate_ohlcv_from_1m(symbol: str,
                            start_ts: pd.Timestamp,
                            end_ts: pd.Timestamp) -> Optional[Tuple[float,float,float,float,float]]:
    """
    ES의 agg으로 open/close/high/low/volume 계산
    - open/close: top_hits로 첫/끝 1m 구하기
    - high/low: max/min
    - volume: sum
    """
    idx = f"{INDEX_PREFIX_1M}-*"
    q = {
        "size": 0,
        "query": {
            "bool": {
                "must": [
                    {"term": {"symbol.keyword": symbol}},
                    {"range": {"start_ts": {"gte": start_ts.isoformat(), "lt": end_ts.isoformat()}}}
                ]
            }
        },
        "aggs": {
            "first": { "top_hits": {
                "size": 1, "sort": [{"start_ts": "asc"}],
                "_source": {"includes": ["o"]}
            }},
            "last": { "top_hits": {
                "size": 1, "sort": [{"start_ts": "desc"}],
                "_source": {"includes": ["c"]}
            }},
            "high": { "max": {"field": "h"} },
            "low":  { "min": {"field": "l"} },
            "vol":  { "sum": {"field": "v"} }
        }
    }
    resp = es.search(index=idx, body=q)
    hits_total = resp.get("hits", {}).get("total", {}).get("value", 0)
    if hits_total == 0:
        return None

    aggs = resp["aggregations"]
    # open/close 추출
    open_docs  = aggs["first"]["hits"]["hits"]
    close_docs = aggs["last"]["hits"]["hits"]
    if not open_docs or not close_docs:
        return None

    o = open_docs[0]["_source"].get("o")
    c = close_docs[0]["_source"].get("c")
    h = aggs["high"]["value"]
    l = aggs["low"]["value"]
    v = aggs["vol"]["value"]

    if o is None or c is None or h is None or l is None:
        return None

    return float(o), float(h), float(l), float(c), float(v)

def upsert_higher_tf(symbol: str, minute_ts: pd.Timestamp, tf: str):
    start_ts = align_start(minute_ts, tf)
    end_ts   = next_bucket_start(start_ts, tf)

    agg = aggregate_ohlcv_from_1m(symbol, start_ts, end_ts)
    if not agg:
        return  # 아직 버킷 미충족/지연 → 다음 틱에서 재시도

    o, h, l, c, v = agg
    idx = index_name(INDEX_PREFIX_TMPL.format(tf=tf))
    _id = doc_id(symbol, start_ts)
    body = {
        "symbol": symbol,
        "ts": start_ts.isoformat(),
        "start_ts": start_ts.isoformat(),
        "end_ts": end_ts.isoformat(),
        "o": o, "h": h, "l": l, "c": c, "v": v
    }
    es.index(index=idx, id=_id, document=body, refresh=False)

# -----------------------------
# 3) Kafka consume 루프
# -----------------------------
def parse_msg(msg_val: dict) -> Dict:
    return {
        "symbol": str(msg_val.get("symbol")).upper(),
        "ts": pd.to_datetime(msg_val.get("timestamp"), utc=True, errors="coerce"),
        "o": msg_val.get("open"),
        "h": msg_val.get("high"),
        "l": msg_val.get("low"),
        "c": msg_val.get("close"),
        "v": msg_val.get("volume") or 0,
    }

def main():
    consumer = KafkaConsumer(
        bootstrap_servers=[KAFKA_BROKER],
        group_id=KAFKA_GROUP_ID,
        enable_auto_commit=True,
        auto_offset_reset=AUTO_OFFSET_RESET,
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        # consumer_timeout_ms 넣지 않음 → poll로 제어
    )
    consumer.subscribe([KAFKA_TOPIC])
    print(f"🚀 candles_aggregator started. tfs={['1m']+HIGHER_TFS}")

    idle_log_ts = 0
    try:
        while True:
            records = consumer.poll(timeout_ms=KAFKA_POLL_MS, max_records=500)
            if not records:
                # 장 마감/무메시지: 조용히 대기 (가끔 상태 로그)
                now = time.time()
                if now - idle_log_ts > 60:
                    print("🕒 idle (no messages)…")
                    idle_log_ts = now
                continue

            for tp, msgs in records.items():
                for msg in msgs:
                    try:
                        rec = parse_msg(msg.value)
                        if not rec["symbol"] or pd.isna(rec["ts"]):
                            continue

                        minute_ts = to_utc(rec["ts"]).floor("min")
                        bucket_start = decide_bucket_start_for_upsert(
                            rec["symbol"], minute_ts,
                            {"o": rec["o"], "h": rec["h"], "l": rec["l"], "c": rec["c"], "v": rec["v"]}
                        )
                        # 1) 1m
                        upsert_1m(rec["symbol"], bucket_start, rec["o"], rec["h"], rec["l"], rec["c"], rec["v"])
                        # 2) 상위 TF
                        for tf in HIGHER_TFS:
                            upsert_higher_tf(rec["symbol"], bucket_start, tf)

                    except Exception as e:
                        # 메시지 단위 에러는 삼키고 진행(프로세스 종료 X)
                        print(f"⚠️ message error: {e}")

    except KeyboardInterrupt:
        print("🛑 interrupted, closing…")
    finally:
        try:
            consumer.close()
        except Exception:
            pass

if __name__ == "__main__":
    main()
