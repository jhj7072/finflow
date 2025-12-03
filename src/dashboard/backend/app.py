# backend/app.py
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi import Security
bearer_scheme = HTTPBearer()
from .strategy_s1 import strategy_lock
import os
from datetime import datetime, timedelta, timezone
from typing import Optional
import pandas as pd
from elasticsearch import Elasticsearch
import pandas_market_calendars as mcal
from fastapi import FastAPI, Query, HTTPException, Depends, Header
from fastapi.middleware.cors import CORSMiddleware
from dotenv import load_dotenv
import psycopg2
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel
from passlib.context import CryptContext
import secrets
from fastapi import Body
from pydantic import BaseModel
from openai import OpenAI
import psycopg2
from psycopg2.extras import RealDictCursor

from .strategy_s1 import run_strategy_s1, compute_s1_candidates
from .portfolio_service import get_positions_with_pnl
from .kis_client import kis_client  # KIS 연동

# ------------------------------------------------------------
# 환경 변수
# ------------------------------------------------------------
BASE_DIR = os.path.dirname(__file__)
load_dotenv(os.path.join(BASE_DIR, ".env"), override=False)

# ------------------------------------------------------------
# Postgres
# ------------------------------------------------------------
PG_DSN = os.getenv(
    "PG_DSN",
    "dbname=finflow user=finflow password=finflow_pw host=localhost port=5432",
)

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")


def hash_password(raw: str) -> str:
    if len(raw.encode()) > 72:
        raw = raw[:72]
    return pwd_context.hash(raw)


def verify_password(raw: str, hashed: str) -> bool:
    return pwd_context.verify(raw, hashed)


def get_pg_conn():
    return psycopg2.connect(PG_DSN)


# ------------------------------------------------------------
# Elasticsearch
# ------------------------------------------------------------
ES_INDEX_MAP = {
    "1m": "candles-1m*",
    "5m": "candles-5m*",
    "15m": "candles-15m*",
    "30m": "candles-30m*",
    "1h": "candles-1h*",
    "1d": "candles-1d*",
    "1w": "candles-1w*",
    "1mo": "candles-1mo*",
}

DEFAULT_LOOKBACK_DAYS = int(os.getenv("DEFAULT_LOOKBACK_DAYS", "30"))


def get_es():
    host = os.getenv("ES_HOST") or os.getenv("ES_URL") or "http://localhost:9200"
    user = os.getenv("ES_USER") or None
    pwd = os.getenv("ES_PASS") or None

    headers = {
        "Accept": "application/vnd.elasticsearch+json; compatible-with=8",
        "Content-Type": "application/vnd.elasticsearch+json; compatible-with=8",
    }

    opts = {"hosts": [host], "headers": headers}

    if user and pwd:
        opts["basic_auth"] = (user, pwd)
        opts["verify_certs"] = False

    return Elasticsearch(**opts)

# ------------------------------------------------------------
# US Regular Session Filter (NYSE 09:30~16:00 ET)
# ------------------------------------------------------------
def filter_us_regular_session(df: pd.DataFrame) -> pd.DataFrame:
    """
    df["ts"] (UTC) 기준으로
    미국 동부시간 09:30~16:00 사이 + 개장일만 남김.
    """
    if df.empty:
        return df

    # 뉴욕 시간으로 변환
    df = df.copy()
    df["ts_ny"] = df["ts"].dt.tz_convert("America/New_York")

    # 장 시간
    market_open = datetime(2000, 1, 1, 9, 30).time()
    market_close = datetime(2000, 1, 1, 16, 0).time()

    # 평일 + 시간 필터
    is_weekday = df["ts_ny"].dt.dayofweek <= 4
    t = df["ts_ny"].dt.time
    in_session = (t >= market_open) & (t <= market_close)

    # 휴일 제거 (XNYS 캘린더 기준)
    cal = mcal.get_calendar("XNYS")
    start_date = df["ts_ny"].dt.date.min()
    end_date = df["ts_ny"].dt.date.max()
    schedule = cal.schedule(start_date=start_date, end_date=end_date)
    open_dates = set(schedule.index.date)

    is_trading_day = df["ts_ny"].dt.date.isin(open_dates)

    mask = is_weekday & in_session & is_trading_day
    df = df.loc[mask].drop(columns=["ts_ny"]).reset_index(drop=True)
    return df



# ------------------------------------------------------------
# Candle fetch
# ------------------------------------------------------------
def fetch_candles(
    symbol: str,
    start_utc: datetime = None,
    end_utc: datetime = None,
    index: Optional[str] = None,
    size: int = 5000,
    only_regular: bool = False,  # 이제 실제로 사용
) -> pd.DataFrame:
    es = get_es()
    index = index or os.getenv("ES_INDEX", "candles-1m*")

    end_utc = end_utc or datetime.now(timezone.utc)
    start_utc = start_utc or end_utc - timedelta(days=DEFAULT_LOOKBACK_DAYS)

    query = {
        "size": size,
        "query": {
            "bool": {
                "filter": [
                    {"term": {"symbol.keyword": symbol}},
                    {"range": {"ts": {"gte": start_utc.isoformat(), "lte": end_utc.isoformat()}}},
                ]
            }
        },
        "sort": [{"ts": {"order": "asc"}}],
        "_source": ["symbol", "ts", "o", "h", "l", "c", "v", "Signal"],
    }

    resp = es.search(index=index, body=query)
    hits = [h["_source"] for h in resp["hits"]["hits"]]
    if not hits:
        return pd.DataFrame(columns=["ts", "open", "high", "low", "close", "volume", "symbol", "Signal"])

    df = pd.DataFrame(hits)
    df["ts"] = pd.to_datetime(df["ts"], utc=True)

    df = df.rename(columns={"o": "open", "h": "high", "l": "low", "c": "close", "v": "volume"})
    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # 🔹 여기서 정규장만 남기기
    if only_regular:
        df = filter_us_regular_session(df)

    return df.sort_values("ts").reset_index(drop=True)



# ------------------------------------------------------------
# 심볼 목록
# ------------------------------------------------------------
def list_symbols(limit: int = 2000) -> list[str]:
    es = get_es()
    index = os.getenv("ES_INDEX", "candles-*")

    after = None
    out = []

    while True:
        aggs = {
            "syms": {
                "composite": {
                    "size": 1000,
                    "sources": [{"sym": {"terms": {"field": "symbol.keyword"}}}],
                }
            }
        }
        if after:
            aggs["syms"]["composite"]["after"] = after

        resp = es.search(index=index, size=0, aggs=aggs)
        buckets = resp["aggregations"]["syms"]["buckets"]

        out.extend([b["key"]["sym"] for b in buckets])
        after = resp["aggregations"]["syms"].get("after_key")

        if not after or len(out) >= limit:
            break

    return out[:limit]


# ------------------------------------------------------------
# FastAPI / CORS
# ------------------------------------------------------------
app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://141.223.44.126:8501",  # Streamlit frontend
        "http://141.223.44.126:5173",  # Vite dev server
        "http://localhost:5173",
        "http://127.0.0.1:5173",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ------------------------------------------------------------
# 세션 / User Models
# ------------------------------------------------------------
sessions: dict[str, int] = {}


class SignupPayload(BaseModel):
    username: str
    password: str
    full_name: Optional[str] = None
    api_key: str
    api_secret: str


class LoginPayload(BaseModel):
    username: str
    password: str


class StrategyS1RunRequest(BaseModel):
    threshold: float
    top_k: int = 50


class ManualOrderRequest(BaseModel):
    symbol: str
    side: str
    qty: int
    price: Optional[float] = None


class OrderRequest(BaseModel):
    symbol: str
    side: str
    qty: int
    price: float = 0.0


# ------------------------------------------------------------
# User DB init
# ------------------------------------------------------------
def init_users_table():
    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS trading_users (
                    id SERIAL PRIMARY KEY,
                    username TEXT UNIQUE NOT NULL,
                    password_hash TEXT NOT NULL,
                    full_name TEXT,
                    api_key TEXT,
                    api_secret TEXT,
                    initial_capital NUMERIC(20,4) DEFAULT 0,
                    realized_pnl NUMERIC(20,4) DEFAULT 0,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                );
                """
            )
            conn.commit()
def init_overseas_account_state():
    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS overseas_account_state (
                    user_id INTEGER PRIMARY KEY REFERENCES trading_users(id),
                    virtual_cash_usd DOUBLE PRECISION NOT NULL,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    updated_at TIMESTAMPTZ DEFAULT NOW()
                );
            """)
            conn.commit()
def strategy_guard():
    """전략 실행 중이면 어떤 KIS 관련 API도 실행되면 안 됨"""
    from .strategy_s1 import strategy_lock
    if strategy_lock.locked():
        print("⛔ 전략 실행 중 → API 실행 차단")
        return True
    return False

@app.on_event("startup")
def on_startup():
    if strategy_guard():
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }
    init_users_table()
    init_overseas_account_state()


# ------------------------------------------------------------
# Auth Helpers
# ------------------------------------------------------------
async def get_current_user(
    credentials: HTTPAuthorizationCredentials = Security(bearer_scheme)
):
    token = credentials.credentials  # 순수 토큰 값만 얻기

    user_id = sessions.get(token)
    if not user_id:
        raise HTTPException(status_code=401, detail="Invalid or expired token")

    user = get_user_by_id(user_id)
    if not user:
        raise HTTPException(status_code=401, detail="User not found")

    return user



def get_user_by_id(user_id: int):
    with get_pg_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT id, username, full_name, initial_capital, realized_pnl
                FROM trading_users
                WHERE id = %s
                """,
                (user_id,),
            )
            row = cur.fetchone()
            if not row:
                return None

            row["initial_capital"] = float(row["initial_capital"] or 0)
            row["realized_pnl"] = float(row["realized_pnl"] or 0)
            return row


# ------------------------------------------------------------
# Auth APIs
# ------------------------------------------------------------
@app.post("/api/auth/signup")
def api_signup(payload: SignupPayload):
    if strategy_guard():
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }
    with get_pg_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT id FROM trading_users WHERE username = %s", (payload.username,))
            if cur.fetchone():
                raise HTTPException(status_code=400, detail="Username already exists")

            cur.execute(
                """
                INSERT INTO trading_users (
                    username, password_hash, full_name, api_key, api_secret
                )
                VALUES (%s, %s, %s, %s, %s)
                RETURNING id, username, full_name, initial_capital, realized_pnl
                """,
                (
                    payload.username,
                    hash_password(payload.password),
                    payload.full_name,
                    payload.api_key,
                    payload.api_secret,
                ),
            )
            user = cur.fetchone()
            conn.commit()

    user["initial_capital"] = float(user["initial_capital"] or 0)
    user["realized_pnl"] = float(user["realized_pnl"] or 0)
    return user


@app.post("/api/auth/login")
def api_login(payload: LoginPayload):
    if strategy_guard():
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }
    with get_pg_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT id, username, full_name, password_hash, initial_capital, realized_pnl
                FROM trading_users
                WHERE username = %s
                """,
                (payload.username,),
            )
            user = cur.fetchone()

    if not user or not verify_password(payload.password, user["password_hash"]):
        raise HTTPException(status_code=401, detail="Invalid username or password")

    token = secrets.token_hex(32)
    sessions[token] = user["id"]

    return {
        "token": token,
        "user": {
            "id": user["id"],
            "username": user["username"],
            "full_name": user["full_name"],
            "initial_capital": float(user["initial_capital"] or 0),
            "realized_pnl": float(user["realized_pnl"] or 0),
        },
    }


@app.get("/api/auth/me")
def api_me(current_user=Depends(get_current_user)):
    if strategy_guard():
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }
    return current_user


# ------------------------------------------------------------
# KIS 계좌 sync (해외 한정: 예탁금/주문가능금액/가용 예수금 + 보유 종목/손익)
# ------------------------------------------------------------
@app.post("/api/account/sync")
def api_account_sync(current_user=Depends(get_current_user)):
    """
    해외 모의투자 계좌 스냅샷 조회:
    - 해외 보유 종목 리스트 (KIS: VTTS3012R)
    - 주문가능외화금액(ord_psbl_frcr_amt)
    """
    # 🔥🔥 전략 실행 중이면 KIS API 호출 금지 🔥🔥
    from .strategy_s1 import strategy_lock
    if strategy_lock.locked():
        print("⛔ 전략 실행 중 → account/sync 건너뜀")
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }

    print("\n==============================")
    print("📌 KIS ACCOUNT SYNC START")
    print("==============================")

    def _to_float(x, default=0.0):
        try:
            return float(str(x).replace(",", "").strip())
        except:
            return default
    # --------------------------------------------------------
# 1) 해외 잔고 (나스닥 + 뉴욕 모두)
# --------------------------------------------------------
    holdings = []

    def fetch_exchange_balance(ex):
        try:
            res = kis_client.get_balance(ovrs_excg_cd=ex)
            return res.get("output1") or []
        except Exception as e:
            print(f"[KIS BALANCE ERROR {ex}]", e)
            return []

    rows_nasd = fetch_exchange_balance("NASD")
    rows_nyse = fetch_exchange_balance("NYSE")

    all_rows = rows_nasd + rows_nyse  # 🔥 합치기

    # 🔥 중복 제거용 딕셔너리
    unique = {}

    for row in all_rows:
        sym = row.get("ovrs_pdno", "")
        if not sym:
            continue
        
        # 항상 마지막 값을 사용하도록 덮어쓰기
        unique[sym] = {
            "symbol": sym,
            "name": row.get("ovrs_item_name", ""),
            "qty": _to_float(row.get("ovrs_cblc_qty")),
            "avg": _to_float(row.get("pchs_avg_pric")),
            "current": _to_float(row.get("now_pric2")),
            "pnl": _to_float(row.get("frcr_evlu_pfls_amt")),
            "pnl_pct": _to_float(row.get("evlu_pfls_rt")),
            "eval_amount": _to_float(row.get("ovrs_stck_evlu_amt")),
        }

    # dict → 리스트로 변환
    holdings = list(unique.values())


    # --------------------------------------------------------
    # 2) 해외 주문가능외화금액
    # --------------------------------------------------------
    try:
        ps = kis_client.get_ps_amount(exchange="NASD", symbol="AAPL")
        print("ps raw:", ps)
        available_usd = _to_float(ps["output"]["ord_psbl_frcr_amt"])
    except:
        available_usd = 0.0

    print("📌 KIS ACCOUNT SYNC END")
    print("==============================\n")

    return {
        "available_usd": available_usd,
        "holdings": holdings,  # holdings는 list of dict 형태
    }


# ------------------------------------------------------------
# 시세 / 뉴스 API
# ------------------------------------------------------------
@app.get("/api/symbols")
def api_symbols(limit: int = 2000):
    if strategy_guard():
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }
    return list_symbols(limit)


@app.get("/api/candles")
def api_candles(
    symbol: str = Query(...),
    interval: str = Query("1m"),
    days: int = Query(30),
    only_regular: bool = Query(True),
    size: int = Query(0),  # 0이면 자동 계산
):
    if strategy_guard():
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }
    end_utc = datetime.now(timezone.utc)
    start_utc = end_utc - timedelta(days=days)
    index = ES_INDEX_MAP.get(interval, "candles-1m*")

    # 🔹 size 자동 계산 (프론트에서 days 늘려도 캔들 충분히 가져오도록)
    if size <= 0:
        bars_per_day = {
            "1m": 390,   # 6.5시간 * 60
            "5m": 78,    # 390 / 5
            "15m": 26,
            "30m": 13,
            "1h": 7,
            "1d": 1,
            "1w": 5,
            "1mo": 22,
        }
        per_day = bars_per_day.get(interval, 390)
        size = int(days * per_day * 1.3) + 100  # 여유 버퍼
        size = min(size, 10000)                # ES 기본 max_result_window 보호

    df = fetch_candles(
        symbol=symbol,
        start_utc=start_utc,
        end_utc=end_utc,
        index=index,
        size=size,
        only_regular=only_regular,  # 🔹 프론트에서 온 값 그대로 전달
    )

    candles = []
    for _, row in df.iterrows():
        sig = row.get("Signal", None)
        if pd.isna(sig):
            sig = None

        candles.append(
            {
                "time": row["ts"].isoformat(),
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"]),
                "volume": float(row["volume"]),
                "signal": sig,
            }
        )

    return {"symbol": symbol, "candles": candles}


@app.get("/api/news-state")
def api_news_state(symbol: str = Query(...), limit: int = Query(10, ge=1, le=50)):
    if strategy_guard():
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }
    symbol = symbol.upper().strip()

    with get_pg_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT ticker, current_score, n_acc, d_acc, last_update
                FROM equity_news_state
                WHERE ticker = %s
                """,
                (symbol,),
            )
            row_state = cur.fetchone()

            if row_state:
                state = {
                    "ticker": row_state["ticker"],
                    "current_score": float(row_state["current_score"]),
                    "n_acc": float(row_state["n_acc"]),
                    "d_acc": float(row_state["d_acc"]),
                    "last_update": row_state["last_update"].isoformat()
                    if row_state["last_update"]
                    else None,
                }
            else:
                state = None

            cur.execute(
                """
                SELECT
                    nes.news_id,
                    nes.delta_score,
                    nes.weight,
                    nes.s_sent,
                    ne.title,
                    ne.link,
                    ne.published_ts,
                    ne.importance,
                    ne.event_type,
                    ne.scope_type
                FROM news_equity_scores AS nes
                JOIN news_enriched AS ne ON nes.news_id = ne.news_id
                WHERE nes.ticker = %s
                ORDER BY ne.published_ts DESC
                LIMIT %s
                """,
                (symbol, limit),
            )
            news_rows = cur.fetchall()

    news_list = []
    for r in news_rows:
        news_list.append(
            {
                "news_id": r["news_id"],
                "title": r["title"],
                "link": r["link"],
                "published_ts": r["published_ts"].isoformat()
                if r["published_ts"]
                else None,
                "delta_score": float(r["delta_score"]),
                "weight": float(r["weight"]),
                "s_sent": float(r["s_sent"]),
                "importance": float(r["importance"])
                if r["importance"] is not None
                else None,
                "event_type": r["event_type"],
                "scope_type": r["scope_type"],
            }
        )

    return {"symbol": symbol, "state": state, "news": news_list}


# ------------------------------------------------------------
# 전략 S1 API
# ------------------------------------------------------------
@app.post("/api/strategy/s1/run")
def api_strategy_s1_run(body: StrategyS1RunRequest):
    result = run_strategy_s1(threshold=body.threshold, top_k=body.top_k)
    return result
@app.post("/api/strategy/s1/candidates")
def api_strategy_s1_candidates(body: StrategyS1RunRequest):
    if strategy_guard():
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }
    # 1) s1 전략 내부에서 "후보 계산"만 따로 분리한 함수 필요
    candidates = compute_s1_candidates(
        threshold=body.threshold,
        top_k=body.top_k,
    )
    return {"candidates": candidates}
@app.get("/api/strategy/s1/positions")
def api_strategy_s1_positions(current_user=Depends(get_current_user)):
    if strategy_guard():
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }
    return {"positions": get_positions_with_pnl()}


# ------------------------------------------------------------
# 해외 주문 API
# ------------------------------------------------------------
@app.post("/api/orders/place")
def api_place_order(body: OrderRequest, current_user=Depends(get_current_user)):
    print("=== 📌 [DEBUG] /api/orders/place called ===")
    print("request body:", body)
    print("symbol:", body.symbol, "side:", body.side, "qty:", body.qty, "price:", body.price)
    side = body.side.upper()
    if side not in ("BUY", "SELL"):
        raise HTTPException(status_code=400, detail="side는 BUY/SELL만 허용")

    if body.qty <= 0:
        raise HTTPException(status_code=400, detail="qty는 1 이상")

    try:
        if side == "BUY":
            res = kis_client.buy(body.symbol, body.qty, body.price)
        else:
            res = kis_client.sell(body.symbol, body.qty, body.price)

        return {"status": "ok", "order": res}
    except Exception as e:
        print("[ORDER ERROR]", e)
        raise HTTPException(status_code=500, detail=f"주문 실패: {e}")



@app.post("/api/strategy/s1/order")
def api_strategy_s1_order(body: ManualOrderRequest, current_user=Depends(get_current_user)):
    if strategy_guard():
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }
    side = body.side.upper()
    if side not in ("BUY", "SELL"):
        raise HTTPException(status_code=400, detail="side는 BUY 또는 SELL")

    if body.qty <= 0:
        raise HTTPException(status_code=400, detail="qty는 1 이상")

    try:
        kis_resp = kis_client.order_overseas_stock(
            symbol=body.symbol,
            side=side,
            qty=body.qty,
            price=body.price,
        )

    except Exception as e:
        print("[MANUAL ORDER ERROR]", e)
        raise HTTPException(status_code=500, detail=f"KIS 주문 중 오류: {e}")

    print(
        "[MANUAL ORDER]",
        "user=", current_user.get("username"),
        "symbol=", body.symbol,
        "side=", side,
        "qty=", body.qty,
        "price=", body.price,
        "kis_resp=", kis_resp,
    )

    return {
        "status": "ok",
        "symbol": body.symbol,
        "side": side,
        "qty": body.qty,
        "price": body.price,
        "kis_raw": kis_resp,
    }
# @app.post("/api/account/init")
# def api_account_init(current_user=Depends(get_current_user)):
#     """해외 모의투사용 초기 예수금 1000만원(= 7692 USD) 설정"""
#     INITIAL_USD = 7692.307

#     with get_pg_conn() as conn:
#         with conn.cursor() as cur:
#             cur.execute("""
#                 INSERT INTO overseas_account_state (user_id, virtual_cash_usd)
#                 VALUES (%s, %s)
#                 ON CONFLICT (user_id)
#                 DO UPDATE SET virtual_cash_usd = EXCLUDED.virtual_cash_usd,
#                               updated_at = NOW()
#             """, (current_user["id"], INITIAL_USD))
#         conn.commit()

#     return {"status": "ok", "virtual_cash_usd": INITIAL_USD}

@app.post("/api/kis/test-call")
def api_kis_test_call(body: dict, current_user=Depends(get_current_user)):
    if strategy_guard():
        return {
            "available_usd": None,
            "holdings": [],
            "status": "skip_during_strategy"
        }
    """
    KIS API를 자유롭게 호출해보고,
    응답(raw JSON)을 그대로 돌려주는 테스트 엔드포인트.
    """
    from .kis_client import kis_client

    endpoint = body.get("endpoint")  # "/uapi/.../inquire-balance" 같은 URL
    tr_id = body.get("tr_id")        # "VTTS3012R"
    method = body.get("method", "GET").upper()
    params = body.get("params", {})
    payload = body.get("payload", {})

    if not endpoint or not tr_id:
        raise HTTPException(status_code=400, detail="endpoint, tr_id는 필수입니다.")

    token = kis_client._get_token()

    headers = {
        "authorization": f"Bearer {token}",
        "appkey": kis_client.app_key,
        "appsecret": kis_client.app_secret,
        "tr_id": tr_id,
        "custtype": "P",
        "content-type": "application/json; charset=utf-8",
    }

    url = kis_client.base_url.rstrip("/") + endpoint

    import requests
    if method == "GET":
        r = requests.get(url, headers=headers, params=params)
    else:
        r = requests.post(url, headers=headers, params=params, json=payload)

    return {
        "status_code": r.status_code,
        "request": {
            "url": url,
            "params": params,
            "payload": payload,
        },
        "response": r.json() if r.content else None,
        "raw_text": r.text,
    }
@app.post("/api/trade/buy")
def api_trade_buy(payload: dict, current_user=Depends(get_current_user)):
    # if strategy_guard():
    #     return {
    #         "available_usd": None,
    #         "holdings": [],
    #         "status": "skip_during_strategy"
    #     }
    symbol = payload["symbol"]
    usd_amount = float(payload["usd_amount"])

    # 1) 가상 예수금 확인
    with get_pg_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT virtual_cash_usd FROM overseas_account_state WHERE user_id = %s", (current_user["id"],))
            row = cur.fetchone()
            if not row:
                raise HTTPException(400, "계좌가 초기화되지 않음 (/api/account/init 필요)")
            virtual_cash = float(row["virtual_cash_usd"])
            if virtual_cash < usd_amount:
                raise HTTPException(400, "가상 예수금 부족")

    # 2) 현재가 조회
    price_json = kis_client.get_price(symbol)
    now_prc = float(price_json["output"]["last"])  # 자동 parsing

    qty = int(usd_amount // now_prc)
    if qty <= 0:
        raise HTTPException(400, "금액이 너무 적어서 매수 불가")

    # 3) KIS 모의 매수
    order_res = kis_client.buy(symbol, qty)

    # 4) 성공 시 virtual cash 감소
    new_cash = virtual_cash - (qty * now_prc)
    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE overseas_account_state
                SET virtual_cash_usd = %s, updated_at = NOW()
                WHERE user_id = %s
            """, (new_cash, current_user["id"]))
        conn.commit()

    return {
        "status": "ok",
        "symbol": symbol,
        "qty": qty,
        "filled_value": qty * now_prc,
        "remaining_cash": new_cash,
        "kis_order": order_res
    }
@app.get("/price/{symbol}")
def get_current_price(symbol: str):
    """
    KIS 해외주식 현재가 조회 (모의투자)
    """
    try:
        # 국내/해외 판별 필요하면 symbol → EXCD 매핑 테이블 만들 수 있음
        # 일단 기본값 NASD로 처리
        data = kis_client.get_price(symbol.upper())

        if "output" not in data:
            raise HTTPException(status_code=400, detail="KIS 응답 오류")

        last_price = float(data["output"]["last"])
        return {
            "symbol": symbol.upper(),
            "price": last_price,
            "raw": data
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

class QAPayload(BaseModel):
    query: str

def get_pg_conn():
    return psycopg2.connect(os.getenv("PG_DSN"))

@app.post("/api/qa")
def api_qa(payload: QAPayload):
    try:
        client = OpenAI(api_key=os.getenv("OPENAI_API_KEY"))

        # ------------------------------------------------------------
        # 1) 라우터 AI로 질문 분류 (DB 기반 / 일반 모드)
        # ------------------------------------------------------------
        router_prompt = f"""
        너는 Finflow 시스템의 라우팅 AI다.

        사용자 질문이 다음 중 어떤 유형인지 판단해라:
        1) 데이터 기반 질문  
           - 최신 뉴스, 시황, 종목 분석, 감성 점수, delta_score, ticker 관련 분석
           - 예: "AAPL 최신 뉴스 요약", "TSLA 최근 뉴스", "시장 어떻게 돼?"

        2) 일반 대화  
           - 상식, 감정, 일상대화 등 아무거나
           - 예: "안녕", "무슨 모델이야?"

        반환 형식은 반드시 다음 둘 중 하나:
        - "db"
        - "general"

        사용자 질문: {payload.query}
        """

        router = client.chat.completions.create(
            model="gpt-4o-mini",
            messages=[{"role": "system", "content": "라우팅 AI"}, 
                      {"role": "user", "content": router_prompt}]
        )

        route = router.choices[0].message.content.strip().lower()

        # ------------------------------------------------------------
        # 2) 일반 질문이면 일반 챗봇 모드로 끝
        # ------------------------------------------------------------
        if route == "general":
            gen_reply = client.chat.completions.create(
                model="gpt-4o-mini",
                messages=[
                    {"role": "system", "content": "너는 친절하고 지적인 대화형 챗봇이다."},
                    {"role": "user", "content": payload.query}
                ]
            )
            return {"answer": gen_reply.choices[0].message.content}

        # ------------------------------------------------------------
        # 3) DB 기반 질문이면 PostgreSQL에서 뉴스 + 영향도 가져오기
        # ------------------------------------------------------------
        sql = """
            SELECT 
                ne.news_id,
                ne.title,
                ne.published_ts,
                ne.s_sent AS news_sent,
                ne.domain_top,
                ne.tickers_explicit,
                ne.raw,
                nes.ticker,
                nes.delta_score,
                nes.weight,
                nes.s_sent AS equity_sent
            FROM news_enriched ne
            LEFT JOIN news_equity_scores nes
                ON ne.news_id = nes.news_id
            ORDER BY ne.published_ts DESC
            LIMIT 20;
        """

        with get_pg_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(sql)
                rows = cur.fetchall()

        def extract_summary(raw):
            if not raw:
                return None
            for key in ["summary", "body", "content", "text", "article"]:
                if key in raw and isinstance(raw[key], str) and len(raw[key]) > 20:
                    return raw[key]
            return None

        grouped = {}
        for r in rows:
            nid = r["news_id"]
            if nid not in grouped:
                grouped[nid] = {
                    "title": r["title"],
                    "published_ts": r["published_ts"],
                    "news_sent": r["news_sent"],
                    "domain_top": r["domain_top"],
                    "tickers": r["tickers_explicit"],
                    "summary": extract_summary(r["raw"]),
                    "equities": []
                }

            if r["ticker"]:
                grouped[nid]["equities"].append({
                    "ticker": r["ticker"],
                    "delta_score": r["delta_score"],
                    "weight": r["weight"],
                    "equity_sent": r["equity_sent"],
                })

        news_context = ""
        for nid, item in grouped.items():
            summary = item["summary"] if item["summary"] else "(본문 없음)"
            news_context += f"""
==============================
[뉴스] {item['title']}
시각: {item['published_ts']}
감성: {item['news_sent']}
도메인: {item['domain_top']}
티커: {item['tickers']}

[종목 영향도]
"""
            if len(item["equities"]) == 0:
                news_context += "  - 없음\n"
            else:
                for eq in item["equities"]:
                    news_context += (
                        f"  - {eq['ticker']}: delta={eq['delta_score']}, "
                        f"weight={eq['weight']}, sent={eq['equity_sent']}\n"
                    )

            news_context += f"\n[요약] {summary}\n----------------------------------\n"

        # ------------------------------------------------------------
        # 4) LLM 최종 분석 답변 생성
        # ------------------------------------------------------------
        prompt = f"""
다음은 PostgreSQL에서 가져온 최신 뉴스 + 종목 영향도 데이터입니다:

{news_context}

사용자 질문:
{payload.query}

위 데이터를 기반으로 종합적인 금융 인사이트, 시황 분석,
종목별 투자 의견을 전문가 수준으로 답변하세요.
"""

        final = client.chat.completions.create(
            model="gpt-4o-mini",
            messages=[
                {"role": "system", "content": "너는 금융·경제 전문 애널리스트다."},
                {"role": "user", "content": prompt},
            ]
        )

        return {"answer": final.choices[0].message.content}

    except Exception as e:
        print("[AI QA ERROR]", e)
        raise HTTPException(500, "챗봇 처리 중 오류 발생")





