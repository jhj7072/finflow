# -*- coding: utf-8 -*-
"""
historical_loader.py
- S&P500 심볼을 읽어 TF별로 Yahoo Finance에서 OHLCV를 수집
- 표준 스키마로 정규화 후 Elasticsearch에 [start,end) 규칙으로 업서트
- TF별 기간 제한(YF 제약) 준수
- tqdm 진행바 및 rate limiting 지원
"""

import os
import io
import time
from typing import List, Optional, Dict

import pandas as pd

# --- 3rd party ---
# requirements: pandas, yfinance, elasticsearch, boto3, tqdm
import yfinance as yf
from elasticsearch import Elasticsearch, helpers
from tqdm import tqdm

# =========================
# 환경 변수
# =========================
ES_URL = os.getenv("ES_URL", "http://localhost:9200")

TF_LIST = [tf.strip() for tf in os.getenv(
    "TF_LIST", "1m,5m,15m,30m,1h,1d,1w,1mo,1y"
).split(",") if tf.strip()]

LOOKBACK_YEARS = int(str(os.getenv("LOOKBACK_YEARS", "10")).strip('"\''))   # ex) 10
RECENT_WINDOW_DAYS = int(str(os.getenv("RECENT_WINDOW_DAYS", "10")).strip('"\''))  # ex) 10
RATE_LIMIT_PER_SEC = float(str(os.getenv("RATE_LIMIT_PER_SEC", "1.2")).strip('"\''))  # 호출 간격 제어

RUN_MODE = os.getenv("RUN_MODE", "daily")  # daily|full
FILL_MODE = os.getenv("FILL_MODE", "missing_only")  # smart|full|missing_only
PROCESS_ORDER = os.getenv("PROCESS_ORDER", "by_symbol")  # by_symbol 고정

# MinIO (root 사용자/비번 또는 access/secret 둘 중 하나 사용)
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "finflow-refdata")
MINIO_KEY = os.getenv("MINIO_KEY", "refdata/sp500/latest.csv")

MINIO_ROOT_USER = os.getenv("MINIO_ROOT_USER")
MINIO_ROOT_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")

SYMBOLS_CSV = os.getenv("SYMBOLS_CSV")  # 있으면 이 CSV 우선 사용
DEBUG_YF = os.getenv("DEBUG_YF", "0") == "1"

# =========================
# TF 매핑/주기 테이블
# =========================
# 고정 간격 TF(초 단위 길이 포함)
FIXED_TF = {
    "1m": ("min", 60),
    "5m": ("5min", 300),
    "15m": ("15min", 900),
    "30m": ("30min", 1800),
    "1h": ("h", 3600),
}
# 달력 기반 TF(리샘플 offset 포함)
CAL_TF = {
    "1d": ("D", "1D"),
    "1w": ("W-MON", "1W"),
    "1mo": ("MS", "1MS"),
    "1y": ("YS", "1YS"),  # 1y는 별도 처리(1d→연 리샘플)
}

def tf_to_yf(tf: str) -> str:
    return {
        "1m": "1m",
        "5m": "5m",
        "15m": "15m",
        "30m": "30m",
        "1h": "60m",
        "1d": "1d",
        "1w": "1wk",
        "1mo": "1mo",
        # "1y": 없음 (1d 기반으로 리샘플)
    }[tf]

# Yahoo 기간 상한(제약에 맞춤)
PER_TF_LIMIT = {
    "1m":  {"days": 8},    # 7~8일
    "5m":  {"days": 60},
    "15m": {"days": 60},
    "30m": {"days": 60},
    "1h":  {"days": 730},  # 약 2년
    # 1d/1w/1mo/1y는 LOOKBACK_YEARS/RECENT_WINDOW_DAYS 정책 사용
}

def period_for(tf: str, need_full: bool) -> Optional[str]:
    """
    TF별 요청 기간 결정.
    - missing_only && 이미 존재(need_full=False)면: None 반환 → 완전 스킵
    - 그 외엔 intraday 상한/일반 정책 적용
    """
    # 1) 이미 존재하면 완전 스킵 (모든 TF 공통)
    if FILL_MODE == "missing_only" and not need_full:
        return None

    # 2) intraday는 상한 적용
    if tf in PER_TF_LIMIT:
        lim = PER_TF_LIMIT[tf]
        return f"{lim['days']}d"

    # 3) 달력 TF는 정책 적용
    if FILL_MODE == "full" or RUN_MODE == "full" or need_full:
        return f"{LOOKBACK_YEARS}y"
    else:  # smart (daily 등)
        return f"{RECENT_WINDOW_DAYS}d"


# =========================
# 시간/버킷 유틸
# =========================
def to_utc_minute(ts) -> pd.Timestamp:
    """UTC로 변환 후 '분 단위'로 내림."""
    return pd.to_datetime(ts, utc=True).floor("min")

def align_start(ts: pd.Timestamp, tf: str) -> pd.Timestamp:
    """tf에 맞춰 버킷 시작(분 단위)으로 정렬."""
    ts = to_utc_minute(ts)

    # 고정 간격은 floor로 OK
    if tf in FIXED_TF:
        freq, _ = FIXED_TF[tf]
        return ts.floor(freq)

    # 달력 기반은 수동 정렬 (floor 비고정 → 에러 회피)
    t0 = ts.normalize()  # 자정 정렬
    if tf == "1d":
        return t0
    if tf == "1w":
        # 월요일 00:00로 내림
        return (t0 - pd.Timedelta(days=t0.weekday()))
    if tf == "1mo":
        return t0.replace(day=1)
    if tf == "1y":
        return t0.replace(month=1, day=1)
    return t0


def next_bucket_start(start: pd.Timestamp, tf: str) -> pd.Timestamp:
    """end_ts(배타) = 다음 버킷의 시작(분 단위)."""
    if tf in FIXED_TF:
        _, seconds = FIXED_TF[tf]
        return (start + pd.to_timedelta(seconds, unit="s")).floor("min")

    # 달력 기반: 수동 증가
    if tf == "1d":
        return start + pd.Timedelta(days=1)
    if tf == "1w":
        return start + pd.Timedelta(weeks=1)
    if tf == "1mo":
        return start + pd.DateOffset(months=1)
    if tf == "1y":
        return start + pd.DateOffset(years=1)

    return start


def add_start_end(df: pd.DataFrame, tf: str) -> pd.DataFrame:
    """df['ts'](버킷 기준시각=시작) → start_ts/end_ts 부여, 모두 분 단위."""
    if df is None or df.empty:
        return df
    out = df.copy()
    out["ts"] = out["ts"].map(lambda x: align_start(x, tf))
    out["start_ts"] = out["ts"]
    out["end_ts"] = out["start_ts"].map(lambda s: next_bucket_start(s, tf))
    for c in ["ts", "start_ts", "end_ts"]:
        out[c] = out[c].map(to_utc_minute)
    return out

# =========================
# ES 클라이언트 유틸
# =========================
es = Elasticsearch(ES_URL, request_timeout=60)

def index_name(prefix: str) -> str:
    """인덱스 접두(prefix)를 받아 단일 인덱스명(롤링 필요 시 여기서 로직 확장)."""
    # 예: candles-1m-0001 형태로 사용할 수 있지만 우선은 prefix 그대로 사용
    return f"{prefix}-0001"

def es_count(symbol: str, index_prefix: str) -> int:
    """해당 symbol의 문서 수(대략)를 확인."""
    idx = f"{index_prefix}-*"
    try:
        body = {"query": {"term": {"symbol": symbol}}}
        resp = es.count(index=idx, body=body, request_timeout=30)
        return int(resp.get("count", 0))
    except Exception:
        return 0

def es_has_any_symbol(symbol: str) -> bool:
    """
    candles-* (모든 TF)에서 해당 심볼이 1건 이상 있으면 True
    """
    try:
        resp = es.options(request_timeout=30).count(
            index="candles-*",
            body={"query": {"term": {"symbol.keyword": symbol}}}
        )
        return int(resp.get("count", 0)) > 0
    except Exception as e:
        print(f"[warn] es_has_any_symbol error for {symbol}: {e}")
        return False

# =========================
# YF 원본 fetch & 표준화
# =========================
def fetch_prices_raw(symbol: str, tf: str, period: str):
    """yfinance 원본 그대로 가져오기 (group_by='column' → MultiIndex(필드,티커))."""
    yf_interval = tf_to_yf(tf)
    try:
        df = yf.download(
            tickers=symbol,
            interval=yf_interval,
            period=period,
            auto_adjust=False,
            actions=False,
            group_by="column",
            threads=False,
            progress=False,
        )
        return df
    except Exception as e:
        print(f"⚠️ yfinance download error {symbol}/{tf}: {e}")
        return None

def debug_dump_yf(symbol: str, tf: str, df):
    """원본 프레임 구조 확인용(디버그)."""
    if not DEBUG_YF:
        return
    if df is None:
        print(f"🔎 {symbol}/{tf}: df=None")
        return
    print(f"🔎 {symbol}/{tf}: shape={getattr(df,'shape',None)} type={type(df)}")
    try:
        print(f"   columns={list(df.columns)}")
    except Exception:
        print("   columns=<unreadable>")
    try:
        idx = df.index
        tz = getattr(idx, "tz", None)
        head_ts = [str(idx[i]) for i in range(min(3, len(idx)))]
        print(f"   index={type(idx)}, tz={tz}, head_ts={head_ts}")
    except Exception:
        print("   index=<unreadable>")

def _flatten_possible_multiindex(df: pd.DataFrame) -> pd.DataFrame:
    """
    YF가 MultiIndex 컬럼을 줄 때 보통 (필드, 티커) 순서.
    예: ('Adj Close','MMM') → 'Adj Close'로 평탄화해야 표준화 가능.
    """
    if not hasattr(df, "columns"):
        return df
    cols = df.columns
    if isinstance(cols, pd.MultiIndex):
        df = df.copy()
        df.columns = [str(c[0]) for c in cols.values]  # 필드명(first level)
    return df

def _standardize_yf_columns(yf_df: pd.DataFrame) -> pd.DataFrame:
    """
    - 인덱스: UTC DatetimeIndex 보정
    - 컬럼: 대소문자/공백 제거 → o/h/l/c/adjc/v 매핑
    - 필요한 컬럼 없으면 생성
    """
    df = yf_df.copy()

    # 인덱스 UTC 보정
    if not isinstance(df.index, pd.DatetimeIndex):
        df.index = pd.to_datetime(df.index, utc=True, errors="coerce")
    else:
        df.index = (df.index.tz_localize("UTC") if df.index.tz is None
                    else df.index.tz_convert("UTC"))

    # MultiIndex → 평탄화(필드명 유지)
    df = _flatten_possible_multiindex(df)

    # 컬럼명 정리
    df.columns = [str(c).lower().replace(" ", "") for c in df.columns]

    # 별칭 매핑
    cand_map = {
        "open": "o", "high": "h", "low": "l", "close": "c",
        "adjclose": "adjc", "adj_close": "adjc", "adjustedclose": "adjc",
        "volume": "v",
    }
    rename_map = {c: cand_map[c] for c in cand_map if c in df.columns}
    df = df.rename(columns=rename_map)

    # 필요한 컬럼 보장
    for need in ["o", "h", "l", "c", "v"]:
        if need not in df.columns:
            df[need] = pd.NA

    return df.sort_index()[["o", "h", "l", "c", "v"]]

def normalize(symbol: str, yf_df: pd.DataFrame) -> pd.DataFrame:
    """yfinance → 표준 스키마 [symbol, ts, o, h, l, c, v]."""
    cols = ["symbol", "ts", "o", "h", "l", "c", "v"]
    if yf_df is None or len(yf_df) == 0:
        return pd.DataFrame(columns=cols)

    try:
        ohlcv = _standardize_yf_columns(yf_df)
    except Exception as e:
        print(f"⚠️ normalize failed (schema): {e}")
        return pd.DataFrame(columns=cols)

    out = ohlcv.copy()
    out["symbol"] = symbol
    out["ts"] = out.index.map(to_utc_minute)
    # 4가격 전부 NaN인 행은 제거
    out = out.dropna(subset=["o", "h", "l", "c"], how="all")
    return out.reset_index(drop=True)[cols]

def resample_yearly_from_daily(symbol: str, daily_df: pd.DataFrame) -> pd.DataFrame:
    """1d → 1y 리샘플 (연 시작). 빈 DF/컬럼 누락 방어 포함."""
    cols = ["symbol", "ts", "o", "h", "l", "c", "v"]
    if daily_df is None or daily_df.empty:
        print("ℹ️ yearly resample skipped (daily empty)")
        return pd.DataFrame(columns=cols)

    req = set(cols)
    if not req.issubset(daily_df.columns):
        print(f"⚠️ yearly resample skipped: missing {req - set(daily_df.columns)}")
        return pd.DataFrame(columns=cols)

    df = daily_df.copy()
    df["ts"] = pd.to_datetime(df["ts"], utc=True)
    df = df.set_index("ts").sort_index()

    agg = {
        "o": "first",
        "h": "max",
        "l": "min",
        "c": "last",
        "v": "sum",
    }
    y = df.resample("YS").agg(agg).dropna(subset=["o", "h", "l", "c"], how="all")
    if y.empty:
        return pd.DataFrame(columns=cols)

    y = y.reset_index(names="ts")
    y["symbol"] = symbol
    return y[cols]

# =========================
# ES 업서트
# =========================
def bulk_to_es(df: pd.DataFrame, index_prefix: str, tf: str):
    """표준 스키마 DF를 [start,end) 부여 후 ES에 벌크 업서트."""
    if df is None or df.empty:
        print("ℹ️ no docs to upsert (empty df)")
        return

    needed = {"symbol", "ts", "o", "h", "l", "c", "v"}
    if not needed.issubset(df.columns):
        print(f"⚠️ skip bulk: missing columns {needed - set(df.columns)}")
        return

    df = df[["symbol", "ts", "o", "h", "l", "c", "v"]].dropna(subset=["symbol", "ts"]).copy()
    df = add_start_end(df, tf)

    index = index_name(index_prefix)
    actions = []
    for row in df.itertuples(index=False):
        sym, ts, o, h, l, c, v, start_ts, end_ts = (
            row.symbol, row.ts, row.o, row.h, row.l, row.c, row.v, row.start_ts, row.end_ts
        )
        ts_epoch = int(pd.Timestamp(ts).value // 10**9)
        _id = f"{sym}_{ts_epoch}"
        actions.append({
            "_index": index,
            "_id": _id,
            "_op_type": "index",  # upsert 성격(동일 id면 overwrite)
            "_source": {
                "symbol": str(sym),
                "ts": pd.Timestamp(ts).isoformat(),
                "start_ts": pd.Timestamp(start_ts).isoformat(),
                "end_ts": pd.Timestamp(end_ts).isoformat(),
                "o": float(o) if pd.notna(o) else None,
                "h": float(h) if pd.notna(h) else None,
                "l": float(l) if pd.notna(l) else None,
                "c": float(c) if pd.notna(c) else None,
                "v": int(v) if pd.notna(v) else 0,
            }
        })

    if not actions:
        print("ℹ️ no docs to upsert")
        return

    helpers.bulk(es, actions, request_timeout=120)
    print(f"🟢 ES upsert {len(actions)} docs → {index}")

# =========================
# 심볼 로딩
# =========================
def load_symbols_from_minio() -> List[str]:
    """MinIO에서 latest.csv를 읽어 symbol 컬럼 로딩."""
    try:
        import boto3
        # 자격 선택 (root 우선 → access/secret)
        access_key = MINIO_ROOT_USER or MINIO_ACCESS_KEY
        secret_key = MINIO_ROOT_PASSWORD or MINIO_SECRET_KEY
        if not (access_key and secret_key):
            raise RuntimeError("No MINIO credentials provided.")

        s3 = boto3.client(
            "s3",
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name="us-east-1",
        )
        obj = s3.get_object(Bucket=MINIO_BUCKET, Key=MINIO_KEY)
        data = obj["Body"].read()
        df = pd.read_csv(io.BytesIO(data))
        if "symbol" not in df.columns:
            raise RuntimeError("CSV has no 'symbol' column")
        syms = [str(s).strip().upper() for s in df["symbol"].dropna().unique().tolist()]
        return syms
    except Exception as e:
        print(f"⚠️ MinIO load failed: {e}")
        return []

def load_symbols() -> List[str]:
    # 1) 로컬 CSV 경로가 지정되면 최우선
    if SYMBOLS_CSV and os.path.exists(SYMBOLS_CSV):
        try:
            df = pd.read_csv(SYMBOLS_CSV)
            if "symbol" in df.columns:
                return [str(s).strip().upper() for s in df["symbol"].dropna().unique().tolist()]
            # 단일 컬럼일 수도 있음
            if df.shape[1] == 1:
                return [str(s).strip().upper() for s in df.iloc[:, 0].dropna().unique().tolist()]
        except Exception as e:
            print(f"⚠️ SYMBOLS_CSV read failed: {e}")

    # 2) MinIO latest.csv
    syms = load_symbols_from_minio()
    if syms:
        return syms

    print("⚠️ No symbols loaded. Check MinIO or SYMBOLS_CSV.")
    return []

# =========================
# 메인 루틴
# =========================
def fetch_and_upsert(symbol: str, tf: str):
    idx_prefix = f"candles-{tf}"
    existing = es_count(symbol, idx_prefix)
    need_full = (existing == 0)
    period = period_for(tf, need_full)
    if period is None:
        print(f"[skip] exists: {symbol}/{tf}")
        return

    raw = fetch_prices_raw(symbol, tf, period)
    debug_dump_yf(symbol, tf, raw)

    df = normalize(symbol, raw)
    print(f"[{symbol}][{tf}] normalized rows={len(df)} from raw={0 if raw is None else len(raw)} period={period}")

    # 1y는 1d 데이터를 기반으로 연 리샘플
    if tf == "1y":
        daily_period = period_for("1d", need_full)
        daily_raw = fetch_prices_raw(symbol, "1d", daily_period)
        df_daily = normalize(symbol, daily_raw)
        df = resample_yearly_from_daily(symbol, df_daily)

    bulk_to_es(df, idx_prefix, tf)

    # rate limit
    if RATE_LIMIT_PER_SEC > 0:
        time.sleep(1.0 / RATE_LIMIT_PER_SEC)

def main():
    symbols = load_symbols()
    if not symbols:
        return

    print(f"📚 symbols={len(symbols)}, TFs={TF_LIST}")
    print(f"⚙️ RUN_MODE={RUN_MODE}, FILL_MODE={FILL_MODE}, PROCESS_ORDER={PROCESS_ORDER}")

    if PROCESS_ORDER == "by_symbol":
        for sym in tqdm(symbols, desc="symbols"):
            only_new = os.getenv("ONLY_NEW_SYMBOLS", "1") == "1"
            print(es_has_any_symbol(sym))
            if only_new and es_has_any_symbol(sym):
                print(f"[skip][exists-any] {sym}")
                continue
            for tf in tqdm(TF_LIST, leave=False):
                try:
                    fetch_and_upsert(sym, tf)
                except Exception as e:
                    print(f"⚠️ fetch error {sym}/{tf}: {e}")
    else:
        # 기본은 by_symbol; 필요하면 by_tf 로직 추가
        for tf in tqdm(TF_LIST, desc="tfs"):
            for sym in tqdm(symbols, leave=False):
                only_new = os.getenv("ONLY_NEW_SYMBOLS", "1") == "1"
                try:
                    fetch_and_upsert(sym, tf)
                except Exception as e:
                    print(f"⚠️ fetch error {sym}/{tf}: {e}")

if __name__ == "__main__":
    main()
