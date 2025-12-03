# src/news_llm_annotator.py
import os
import json
from typing import Dict, List

import requests
from kafka import KafkaConsumer, KafkaProducer
from datetime import datetime, timezone

import pandas as pd
from minio import Minio


BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC_IN = os.getenv("KAFKA_TOPIC_IN", "topic_news_enriched")
TOPIC_OUT = os.getenv("KAFKA_TOPIC_OUT", "topic_news_llm_annotated")
GROUP_ID = os.getenv("GROUP_ID", "finflow-news-llm-annotator")

OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://ollama:11434")
LLM_MODEL = os.getenv("LLM_MODEL", "llama3.1")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "minio")
MINIO_PW = os.getenv("MINIO_ROOT_PASSWORD", "minio_pw")
REF_BUCKET = os.getenv("REF_BUCKET", "finflow-refdata")
REF_KEY = os.getenv("REF_KEY", "refdata/sp500/latest.csv")


def load_sp500_tickers() -> List[str]:
    """MinIO에서 S&P500 ticker 리스트 가져오기."""
    mc = Minio(MINIO_ENDPOINT, access_key=MINIO_USER,
               secret_key=MINIO_PW, secure=False)
    obj = mc.get_object(REF_BUCKET, REF_KEY)
    df = pd.read_csv(obj)
    df["symbol"] = df["symbol"].astype(str).str.upper().str.strip()
    tickers = sorted(df["symbol"].tolist())
    print(f"✅ loaded {len(tickers)} SP500 tickers for LLM annotator")
    return tickers


def safe_deserialize(x: bytes):
    try:
        s = x.decode("utf-8").strip()
        if not s:
            return None
        return json.loads(s)
    except Exception as e:
        print(f"⚠️ JSON decode failed: {e}. raw={x[:100]!r}")
        return None


def build_prompt(news: Dict, tickers: List[str]) -> str:
    """LLM에게 줄 프롬프트 생성."""
    # context 줄이려고 ticker 리스트는 문자열만 간단히
    tickers_text = ", ".join(tickers)

    # LLM에 넘길 축약된 뉴스 JSON (필요한 필드만)
    news_for_llm = {
        "news_id": news.get("news_id"),
        "title": news.get("title"),
        "summary": news.get("summary"),
        "full_text": news.get("full_text") or news.get("Full_text"),
        "domain_top": news.get("domain_top"),
        "domain_scores": news.get("domain_scores"),
        "sentiment_score": news.get("sentiment_score"),
        "sentiment_label": news.get("sentiment_label"),
        "published": news.get("published"),
        "source": news.get("source"),
    }

    prompt = f"""
You are an assistant that annotates financial news for a trading system.

Your task:
Given a news article JSON and a list of valid S&P 500 tickers,
return a JSON object with the following fields only:

- scope_type: one of ["single_stock", "sector", "macro"]
- event_type: one of ["earnings", "macro", "policy", "company_action", "generic"]
- importance: a float between 0 and 1 (higher = more important)
- tickers_explicit: a list of tickers (strings) that are explicitly affected by this news.
  Use only tickers from the provided S&P 500 list.

Rules:
- If the news clearly focuses on one or a few companies, use "single_stock".
- If it is about a whole sector or industry, use "sector".
- If it is about the whole economy, interest rates, CPI, wars, broad politics, use "macro".
- importance should be higher when the news has large and direct financial impact.
- If no ticker is clearly affected, return an empty list for tickers_explicit.

Return ONLY a JSON object with these 4 fields, no additional text.

<SP500_TICKERS>
{tickers_text}
</SP500_TICKERS>

<NEWS_JSON>
{json.dumps(news_for_llm, ensure_ascii=False)}
</NEWS_JSON>
"""
    return prompt.strip()


def call_llm_annotator(news: Dict, tickers: List[str]) -> Dict:
    """Ollama LLM을 호출해 annotation JSON 얻기."""
    prompt = build_prompt(news, tickers)

    payload = {
        "model": LLM_MODEL,
        "stream": False,
        "messages": [
            {"role": "system", "content": "You are a precise JSON-only annotator."},
            {"role": "user", "content": prompt},
        ],
    }

    try:
        resp = requests.post(
            f"{OLLAMA_HOST}/api/chat",
            json=payload,
            timeout=60,
        )
        resp.raise_for_status()
        data = resp.json()
        content = data["message"]["content"]

        # LLM이 문자열로 준 JSON 파싱
        content = content.strip()
        # 앞뒤 코드블록 ```json 제거 가능성 대비
        if content.startswith("```"):
            content = content.strip("`")
            # 첫 줄이 json / JSON 등일 수도 있으니 줄 단위 처리
            lines = [ln for ln in content.splitlines() if not ln.lower().startswith("json")]
            content = "\n".join(lines).strip()

        ann = json.loads(content)
        return {
            "scope_type": ann.get("scope_type"),
            "event_type": ann.get("event_type"),
            "importance": float(ann.get("importance", 0.5)),
            "tickers_explicit": ann.get("tickers_explicit") or [],
        }
    except Exception as e:
        print(f"⚠️ LLM annotator failed: {e}")
        # 실패하면 아무것도 안 채워서 내려보내고 news_scoring의 휴리스틱에 맡김
        return {}


def main_loop():
    tickers = load_sp500_tickers()

    consumer = KafkaConsumer(
        TOPIC_IN,
        bootstrap_servers=[BROKER],
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=safe_deserialize,
    )

    producer = KafkaProducer(
        bootstrap_servers=[BROKER],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"🔁 news-llm-annotator listening on {TOPIC_IN}")
    for msg in consumer:
        payload = msg.value
        if payload is None:
            continue

        ann = call_llm_annotator(payload, tickers)

        # LLM 결과를 payload에 merge
        if ann:
            payload["scope_type"] = ann.get("scope_type")
            payload["event_type"] = ann.get("event_type")
            payload["importance"] = ann.get("importance")
            payload["tickers_explicit"] = ann.get("tickers_explicit")

        payload["llm_annotated_at"] = datetime.now(timezone.utc).isoformat()

        producer.send(TOPIC_OUT, payload)
        print(f"✅ LLM annotated news_id={payload.get('news_id')} "
              f"scope={payload.get('scope_type')} "
              f"importance={payload.get('importance')} "
              f"tickers_explicit={len(payload.get('tickers_explicit') or [])}")

if __name__ == "__main__":
    main_loop()
