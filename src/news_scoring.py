# src/news_scoring.py
import math
import re
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from typing import Dict, List, Optional, Tuple

# --------------------------------------------------
# 설정값: 여기 숫자만 손대면 전략 튜닝 가능
# --------------------------------------------------
###
# 특정 섹터 뉴스가 너무 전체 시장에 퍼진다 →
# top_k_sectors 줄이거나, alpha_sector 더 키우기.

# macro 뉴스 영향이 너무 강하다 →
# base_importance_macro 낮추거나 hl_macro_hours 늘리기.

# 단일 종목 뉴스가 거의 안 보인다 →
# scope 추론 규칙에 keywords 더 추가, single_stock half-life 줄이기 등.
####
@dataclass
class NewsScoringConfig:
    alpha_sector: float = 2.0          # 섹터 score 파워 (1.5 → 2.0)
    top_k_sectors: int = 3             # domain_scores 상위 K개만 사용
    explicit_share: float = 0.8        # explicit ticker에 배분할 비중
    sector_share: float = 0.2          # 섹터 전체에 배분할 비중
    min_weight: float = 1e-4           # 이보다 작은 weight는 버림
    max_age_days: int = 10             # 이보다 오래된 뉴스는 무시

    # half-life (시간 감쇠) 설정 (시간 단위)
    hl_single_stock_hours: float = 24.0
    hl_sector_hours: float = 48.0
    hl_macro_hours: float = 72.0
    hl_default_hours: float = 36.0

    # 중요도 기본값
    base_importance_single_stock: float = 0.9
    base_importance_sector: float = 0.7
    base_importance_macro: float = 0.6
    base_importance_other: float = 0.5


DEFAULT_CONFIG = NewsScoringConfig()


@dataclass
class NewsMeta:
    news_id: str
    title: str
    full_text: str
    source: str
    link: str
    published_ts: datetime
    ingested_ts: Optional[datetime]
    sentiment_score: float            # [-1, 1]
    sentiment_label: str              # "neg"/"neu"/"pos"
    importance: float = 1.0           # [0, 1]
    scope_type: str = "sector"        # single_stock / sector / macro
    event_type: str = "generic"
    domain_top: Optional[str] = None
    domain_scores: Optional[Dict[str, float]] = None
    tickers_explicit: Optional[List[str]] = None
    cluster_id: Optional[str] = None


# --------------------------------------------------
# 기본 파싱/유틸
# --------------------------------------------------

def parse_published_ts(msg: Dict) -> datetime:
    for key in ("ingested_at", "fetched_at", "classified_at", "published_ts"):
        v = msg.get(key)
        if isinstance(v, str):
            try:
                return datetime.fromisoformat(v.replace("Z", "+00:00"))
            except Exception:
                pass
    pub = msg.get("published")
    if isinstance(pub, str):
        try:
            dt = parsedate_to_datetime(pub)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        except Exception:
            pass
    return datetime.now(timezone.utc)


def compute_sector_weights(domain_scores: Dict[str, float],
                           config: NewsScoringConfig) -> Dict[str, float]:
    """domain_scores에서 상위 K개만 남기고 α승 후 정규화."""
    if not domain_scores:
        return {}

    # 1) 점수 높은 순으로 정렬
    sorted_items = sorted(domain_scores.items(),
                          key=lambda x: x[1],
                          reverse=True)

    top_items = sorted_items[: config.top_k_sectors]
    powered = {s: max(v, 0.0) ** config.alpha_sector for s, v in top_items}
    total = sum(powered.values()) or 1.0
    return {s: v / total for s, v in powered.items()}


def half_life_hours(scope_type: str, config: NewsScoringConfig) -> float:
    if scope_type == "single_stock":
        return config.hl_single_stock_hours
    if scope_type == "sector":
        return config.hl_sector_hours
    if scope_type == "macro":
        return config.hl_macro_hours
    return config.hl_default_hours


def compute_time_weight(published: datetime,
                        scope_type: str,
                        now: Optional[datetime],
                        config: NewsScoringConfig) -> float:
    now = now or datetime.now(timezone.utc)
    dt_hours = max((now - published).total_seconds() / 3600.0, 0.0)
    hl = half_life_hours(scope_type, config)
    return math.exp(-math.log(2.0) * dt_hours / hl)


def compute_dup_weight(cluster_size: int = 1,
                       unique_sources: int = 1) -> float:
    """
    중복 뉴스에 대한 weight.
    - 같은 내용이지만 소스 적으면 거의 1
    - 여러 소스에서 동시에 나오면 최대 1.5
    """
    base = 0.5 + 0.5 * math.log(1.0 + max(unique_sources, 1))
    return min(1.5, base)


# --------------------------------------------------
# 휴리스틱으로 scope / event / importance / explicit tickers 추론
# --------------------------------------------------

def infer_scope_event_importance(
    msg: Dict,
    text_for_nlp: str,
    domain_top: Optional[str],
    config: NewsScoringConfig
) -> Tuple[str, str, float]:
    title = (msg.get("title") or "").lower()

    # 1) earnings / 실적 관련
    if any(k in title for k in ["q1", "q2", "q3", "q4", "earnings", "results", "guidance"]):
        scope_type = "single_stock"
        event_type = "earnings"
        importance = config.base_importance_single_stock

    # 2) 인플레이션, 금리, 중앙은행, 고용지표 등 → macro
    elif any(k in text_for_nlp.lower() for k in
             ["inflation", "interest rate", "central bank",
              "fed ", "ecb", "bank of england", "cpi ", "ppi ", "jobs report"]):
        scope_type = "macro"
        event_type = "macro"
        importance = config.base_importance_macro

    # 3) 정치/규제/정책 관련
    elif any(k in text_for_nlp.lower() for k in
             ["regulation", "policy", "government", "tariff", "sanction"]):
        scope_type = "sector" if domain_top else "macro"
        event_type = "policy"
        importance = config.base_importance_sector

    # 4) 나머지: 섹터 수준 뉴스
    else:
        scope_type = "sector"
        event_type = "generic"
        importance = config.base_importance_sector

    # 부정/긍정 강도에 따라 중요도 살짝 조정 (감성 절댓값)
    s_sent = float(msg.get("sentiment_score", 0.0))
    amp = min(abs(s_sent), 1.0)
    importance = max(0.1, min(1.0, importance * (0.7 + 0.6 * amp)))

    return scope_type, event_type, importance


def extract_explicit_tickers(
    text: str,
    ticker_to_sector: Dict[str, str],
    max_tickers: int = 5
) -> List[str]:
    """
    아주 단순한 휴리스틱:
    - 본문에서 exact ticker (대문자, 길이 1~5) 가 등장하면 잡는다.
    나중에 회사명 기반 NER/LLM로 대체 가능.
    """
    tickers_set = set(ticker_to_sector.keys())
    # 대문자 단어 근사치 찾기
    candidates = set(re.findall(r"\b[A-Z]{1,5}\b", text))
    explicit = [t for t in candidates if t in tickers_set]
    return explicit[:max_tickers]


# --------------------------------------------------
# 메인: 뉴스 한 건 → (NewsMeta, 종목별 Δscore 리스트)
# --------------------------------------------------

def compute_news_contributions(
    msg: Dict,
    ticker_to_sector: Dict[str, str],
    sector_to_tickers: Dict[str, List[str]],
    now: Optional[datetime] = None,
    config: NewsScoringConfig = DEFAULT_CONFIG,
) -> Tuple[NewsMeta, List[Dict]]:
    now = now or datetime.now(timezone.utc)

    published_ts = parse_published_ts(msg)
    # 너무 오래된 뉴스면 바로 버리기
    if (now - published_ts) > timedelta(days=config.max_age_days):
        # dummy meta라도 리턴해야 해서 sentiment=0으로 구성
        meta = NewsMeta(
            news_id=msg.get("news_id"),
            title=msg.get("title", ""),
            full_text=msg.get("full_text") or msg.get("Full_text") or msg.get("summary", ""),
            source=msg.get("source", ""),
            link=msg.get("link", ""),
            published_ts=published_ts,
            ingested_ts=None,
            sentiment_score=float(msg.get("sentiment_score", 0.0)),
            sentiment_label=msg.get("sentiment_label", "neu"),
        )
        return meta, []

    full_text = msg.get("full_text") or msg.get("Full_text") or msg.get("summary", "")
    text_for_nlp = (msg.get("title", "") + "\n" + full_text).strip()

    # 기존 필드가 없으면 휴리스틱으로 채우기
    scope_type = msg.get("scope_type")
    event_type = msg.get("event_type")
    importance = msg.get("importance")

    if scope_type is None or event_type is None or importance is None:
        scope_type, event_type, importance = infer_scope_event_importance(
            msg, text_for_nlp, msg.get("domain_top"), config
        )

    explicit = msg.get("tickers_explicit")
    if explicit is None:
        explicit = extract_explicit_tickers(text_for_nlp, ticker_to_sector)

    domain_scores = msg.get("domain_scores") or {}

    meta = NewsMeta(
        news_id=msg.get("news_id"),
        title=msg.get("title", ""),
        full_text=full_text,
        source=msg.get("source", ""),
        link=msg.get("link", ""),
        published_ts=published_ts,
        ingested_ts=None,
        sentiment_score=float(msg.get("sentiment_score", 0.0)),
        sentiment_label=msg.get("sentiment_label", "neu"),
        importance=float(importance),
        scope_type=scope_type,
        event_type=event_type,
        domain_top=msg.get("domain_top"),
        domain_scores=domain_scores,
        tickers_explicit=explicit,
        cluster_id=msg.get("cluster_id"),
    )

    # 1) 섹터 weight (상위 K개만)
    sector_w = compute_sector_weights(domain_scores, config)

    # 섹터 → 종목 분배
    sector_per_ticker: Dict[str, float] = {}
    for sector, w_s in sector_w.items():
        tickers = sector_to_tickers.get(sector, [])
        if not tickers:
            continue
        per = w_s / len(tickers)
        for t in tickers:
            sector_per_ticker[t] = sector_per_ticker.get(t, 0.0) + per

    # 2) 시간/중복/중요도 weight
    time_w = compute_time_weight(meta.published_ts, meta.scope_type, now, config)
    dup_w = compute_dup_weight(
        cluster_size=msg.get("cluster_size", 1) or 1,
        unique_sources=msg.get("cluster_unique_sources", 1) or 1,
    )
    base_mult = meta.importance * time_w * dup_w

    all_tickers = set(ticker_to_sector.keys())
    explicit_set = set(explicit or [])

    results: List[Dict] = []

    for t in all_tickers:
        w_sector = sector_per_ticker.get(t, 0.0)

        # scope에 따라 분배 방식 조정
        if meta.scope_type == "single_stock":
            # explicit 티커만 의미 있게 반영 (섹터 분배는 거의 무시)
            if t in explicit_set:
                w_ticker = 1.0 / max(len(explicit_set), 1)
            else:
                continue

        elif meta.scope_type == "macro":
            # macro 뉴스: 모든 섹터에 좀 더 넓게 퍼뜨리되 sector weight는 그대로 사용
            # explicit 있으면 50%, 나머지 50%는 섹터 기반
            if explicit_set:
                if t in explicit_set:
                    w_ticker = 0.5 / len(explicit_set) + 0.5 * w_sector
                else:
                    w_ticker = 0.5 * w_sector
            else:
                w_ticker = w_sector if w_sector > 0 else 1.0 / len(all_tickers)

        else:  # sector 뉴스 (default)
            if explicit_set:
                if t in explicit_set:
                    w_ticker = config.explicit_share / len(explicit_set) + config.sector_share * w_sector
                else:
                    w_ticker = config.sector_share * w_sector
            else:
                w_ticker = w_sector

        w_total = w_ticker * base_mult
        if w_total < config.min_weight:
            continue

        delta_score = w_total * meta.sentiment_score

        results.append(
            {
                "news_id": meta.news_id,
                "ticker": t,
                "delta_score": float(delta_score),
                "weight": float(w_total),
                "s_sent": float(meta.sentiment_score),
                "published_ts": meta.published_ts,
            }
        )

    return meta, results
