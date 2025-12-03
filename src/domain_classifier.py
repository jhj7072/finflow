import os, json, time, io
from kafka import KafkaConsumer, KafkaProducer
from transformers import pipeline
from minio import Minio
import pandas as pd

# ==========================================================
# 환경 변수
# ==========================================================
BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC_IN = os.getenv("KAFKA_TOPIC_IN", "topic_news_preprocessed")
TOPIC_OUT = os.getenv("KAFKA_TOPIC_OUT", "topic_news_domain_classified")
GROUP_ID = os.getenv("GROUP_ID", "finflow-domain-classifier")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ROOT_USER = os.getenv("MINIO_ROOT_USER", "minio")
MINIO_ROOT_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "minio_pw")
REF_BUCKET = os.getenv("REF_BUCKET", "finflow-refdata")
REF_KEY = os.getenv("REF_KEY", "refdata/sp500/latest.csv")

print(f"🚀 Domain Classifier starting ({TOPIC_IN} → {TOPIC_OUT})")

# ==========================================================
# Load GICS domain list from MinIO
# ==========================================================
def load_domains_from_minio():
    try:
        client = Minio(
            MINIO_ENDPOINT,
            access_key=MINIO_ROOT_USER,
            secret_key=MINIO_ROOT_PASSWORD,
            secure=False,
        )

        obj = client.get_object(REF_BUCKET, REF_KEY)
        df = pd.read_csv(io.BytesIO(obj.read()), dtype=str)

        domains = sorted(df["gics_sector"].dropna().unique().tolist())
        print(f"✅ Loaded domains: {domains}")
        return domains
    except Exception as e:
        print(f"⚠️ Failed to load domains: {e}")
        return ["Finance", "Technology", "Energy", "Healthcare", "Industrials"]

DOMAINS = load_domains_from_minio()

# ==========================================================
# Zero-shot model
# ==========================================================
classifier = pipeline(
    "zero-shot-classification",
    model="valhalla/distilbart-mnli-12-3",
    device=-1
)

# ==========================================================
# Kafka Consumer/Producer
# ==========================================================
consumer = KafkaConsumer(
    TOPIC_IN,
    bootstrap_servers=[BROKER],
    group_id=GROUP_ID,
    auto_offset_reset="latest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
)

print("🧭 Domain classifier running...")

# ==========================================================
# Main Loop
# ==========================================================
for msg in consumer:
    try:
        data = msg.value
        full_text = (
            data.get("full_text") 
            or data.get("summary") 
            or data.get("title")
        )

        if not full_text or len(full_text) < 100:
            continue

        result = classifier(full_text[:1000], DOMAINS, multi_label=True)

        scores = {
            label: round(score, 4)
            for label, score in zip(result["labels"], result["scores"])
        }

        data["domain_top"] = result["labels"][0]
        data["domain_scores"] = scores
        data["classified_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ")

        producer.send(TOPIC_OUT, data)
        print(f"🧭 {data['news_id'][:8]} → {data['domain_top']}")

    except Exception as e:
        print(f"⚠️ Error: {e}")
        continue
