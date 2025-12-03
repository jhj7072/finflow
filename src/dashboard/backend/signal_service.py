# backend/signal_service.py
import os
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional

from elasticsearch import Elasticsearch
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(__file__)
load_dotenv(os.path.join(BASE_DIR, ".env"), override=False)

DEFAULT_LOOKBACK_DAYS = int(os.getenv("DEFAULT_LOOKBACK_DAYS", "2"))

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


def _get_es() -> Elasticsearch:
    host = os.getenv("ES_HOST") or os.getenv("ES_URL") or "http://localhost:9200"
    user = os.getenv("ES_USER") or None
    pwd = os.getenv("ES_PASS") or None

    headers = {
        "Accept": "application/vnd.elasticsearch+json; compatible-with=8",
        "Content-Type": "application/vnd.elasticsearch+json; compatible-with=8",
    }

    opts = {
        "hosts": [host],
        "headers": headers,
    }
    if user and pwd:
        opts["basic_auth"] = (user, pwd)
        opts["verify_certs"] = False

    return Elasticsearch(**opts)


def _fetch_latest_candle(symbol: str, interval: str = "5m") -> Optional[dict]:
    """
    ES에서 특정 심볼의 가장 최근 캔들 1개만 가져옴.
    Signal 필드 포함.
    """
    es = _get_es()
    index = ES_INDEX_MAP.get(interval, "candles-5m*")

    end_utc = datetime.now(timezone.utc)
    start_utc = end_utc - timedelta(days=DEFAULT_LOOKBACK_DAYS)

    body = {
        "size": 1,
        "query": {
            "bool": {
                "filter": [
                    {"term": {"symbol.keyword": symbol}},
                    {
                        "range": {
                            "ts": {
                                "gte": start_utc.isoformat(),
                                "lte": end_utc.isoformat(),
                            }
                        }
                    },
                ]
            }
        },
        "sort": [{"ts": {"order": "desc"}}],
        "_source": ["symbol", "ts", "o", "h", "l", "c", "v", "Signal"],
    }

    resp = es.search(index=index, body=body)
    hits = resp.get("hits", {}).get("hits", [])
    if not hits:
        return None
    return hits[0]["_source"]


def get_latest_signal(symbol: str) -> str:
    """
    ES에서 최근 5분봉을 조회하여 Signal 문자열을 그대로 반환.
    Signal이 없거나 None이면 "Null" 반환.
    """
    row = _fetch_latest_candle(symbol)
    if not row:
        return "Null"

    sig = row.get("Signal")

    if sig is None:
        return "Null"

    # ES에서 문자열이 오기 때문에 그대로 반환
    return str(sig)


def get_signals_for_symbols(symbols: List[str]) -> Dict[str, Optional[str]]:
    """
    여러 심볼에 대해 {심볼: Signal 또는 None} 반환
    """
    out: Dict[str, Optional[str]] = {}
    uniq_syms = sorted(set([s.strip().upper() for s in symbols if s]))

    for sym in uniq_syms:
        out[sym] = get_latest_signal(sym)

    return out
