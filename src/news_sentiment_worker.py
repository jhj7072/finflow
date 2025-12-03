from kafka import KafkaConsumer, KafkaProducer
import os, json, time
from datetime import datetime, timezone

from transformers import AutoTokenizer, AutoModelForSequenceClassification
import torch

FINBERT_MODEL_NAME = "ProsusAI/finbert"

tokenizer = AutoTokenizer.from_pretrained(FINBERT_MODEL_NAME)
model = AutoModelForSequenceClassification.from_pretrained(FINBERT_MODEL_NAME)
model.eval()

# label 인덱스 → 이름 매핑 (ProsusAI/finbert 기준)
# 보통: 0: negative, 1: neutral, 2: positive
FINBERT_ID2LABEL = {0: "neg", 1: "neu", 2: "pos"}
FINBERT_LABEL2SCORE = {
    "neg": -1.0,
    "neu": 0.0,
    "pos": 1.0,
}

@torch.no_grad()
def score_sentiment(text: str) -> tuple[float, str]:
    """
    FinBERT로 긴 뉴스 전체를 커버하는 감성 스코어 계산.
    - 뉴스를 512 토큰 단위로 여러 chunk로 쪼갠 뒤
    - 각 chunk의 확률을 토큰 수로 가중 평균
    - 최종 P(pos), P(neg), P(neu)로부터 [-1,1] 스코어 계산
    """
    if not text or text.isspace():
        return 0.0, "neu"

    encoding = tokenizer(
        text,
        truncation=True,
        max_length=512,
        return_overflowing_tokens=True,
        stride=64,
        padding="max_length",     # 👈 추가
        return_tensors="pt",
    )

    input_dict = {
        k: v
        for k, v in encoding.items()
        if k in ("input_ids", "attention_mask", "token_type_ids")
    }

    outputs = model(**input_dict)
    logits = outputs.logits          # (num_chunks, 3)
    probs = torch.softmax(logits, dim=-1)

    attention_mask = encoding["attention_mask"]
    token_counts = attention_mask.sum(dim=1).float()
    token_counts = token_counts / token_counts.sum()

    weighted_probs = (probs * token_counts.unsqueeze(-1)).sum(dim=0)

    p_neg = float(weighted_probs[0].item())
    p_neu = float(weighted_probs[1].item())
    p_pos = float(weighted_probs[2].item())

    label_id = int(torch.argmax(weighted_probs).item())
    label = FINBERT_ID2LABEL[label_id]

    score = p_pos * 1.0 + p_neg * (-1.0) + p_neu * 0.0
    score = max(-1.0, min(1.0, score))

    return score, label

def infer_llm_meta(msg: dict) -> dict:
    """
    TODO: 실제론 OpenAI/LLM 호출해서:
    - scope_type, event_type, importance, tickers_explicit 등 추론.
    지금은 아주 단순한 규칙 기반 placeholder.
    """
    title = msg.get("title", "").lower()
    scope_type = "market_macro"
    event_type = "generic"
    importance = 0.5
    tickers_explicit = []

    if "earnings" in title or "q" in title and "results" in title:
        scope_type = "single_stock"
        event_type = "earnings"
        importance = 0.9

    return {
        "scope_type": scope_type,
        "event_type": event_type,
        "importance": importance,
        "tickers_explicit": tickers_explicit,
    }

def safe_deserialize(x: bytes):
    try:
        s = x.decode("utf-8").strip()
        if not s:
            return None
        return json.loads(s)
    except Exception as e:
        # 디버깅용으로 원시 값 일부만 찍기
        print(f"⚠️ JSON decode failed: {e}. raw={x[:100]!r}")
        return None


BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC_IN = os.getenv("KAFKA_TOPIC_IN", "topic_news_domain_classified")
TOPIC_OUT = os.getenv("KAFKA_TOPIC_OUT", "topic_news_enriched")
GROUP_ID = os.getenv("GROUP_ID", "finflow-news-sentiment")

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
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def main_loop():
    print(f"🔁 news-sentiment worker listening on {TOPIC_IN}")
    for msg in consumer:
        payload = msg.value
        if payload is None:
            # JSON decode 실패 or 빈 메시지 → 그냥 무시
            continue

        text = (
            payload.get("title", "") + "\n" +
            (payload.get("Full_text") or payload.get("full_text") or payload.get("summary", ""))
        ).strip()

        s_sent, s_label = score_sentiment(text)

        enriched = {
            **payload,
            "sentiment_score": s_sent,
            "sentiment_label": s_label,
            "sentiment_model": "ProsusAI/finbert",
            "sentiment_at": datetime.now(timezone.utc).isoformat(),
        }

        producer.send(TOPIC_OUT, enriched)
        print(f"[FinBERT] news_id={enriched.get('news_id')} score={s_sent:.3f} label={s_label}")


if __name__ == "__main__":
    main_loop()