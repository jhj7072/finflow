# backend/news_service.py
import os
from typing import List, Tuple, Dict, Optional

import psycopg2
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(__file__)
load_dotenv(os.path.join(BASE_DIR, ".env"), override=False)

PG_DSN = os.getenv(
    "PG_DSN",
    "dbname=finflow user=finflow password=finflow_pw host=localhost port=5432",
)


def get_pg_conn():
    return psycopg2.connect(PG_DSN)


def get_top_symbols_by_news(
    threshold: float,
    top_k: int = 200,
) -> List[Tuple[str, float]]:
    """
    뉴스 스코어 current_score >= threshold 인 종목을
    score 내림차순으로 상위 top_k개 반환.
    return: [(ticker, current_score), ...]
    """
    sql = """
    SELECT
      ticker,
      current_score
    FROM equity_news_state
    WHERE current_score >= %s
    ORDER BY current_score DESC
    LIMIT %s
    """
    with get_pg_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, (threshold, top_k))
            rows = cur.fetchall()

    return [(r["ticker"], float(r["current_score"])) for r in rows]


def get_news_scores_for_symbols(
    symbols: List[str],
) -> Dict[str, Optional[float]]:
    """
    특정 심볼 리스트에 대해 현재 뉴스 스코어를 dict로 반환.
    - 존재하지 않는 심볼은 value = None
    """
    if not symbols:
        return {}

    # 중복 제거
    uniq_syms = sorted(set([s.strip().upper() for s in symbols if s]))

    sql = """
    SELECT
      ticker,
      current_score
    FROM equity_news_state
    WHERE ticker = ANY(%s)
    """
    out: Dict[str, Optional[float]] = {s: None for s in uniq_syms}

    with get_pg_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, (uniq_syms,))
            rows = cur.fetchall()

    for r in rows:
        out[r["ticker"]] = float(r["current_score"])

    return out
