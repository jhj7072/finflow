# src/preprocessor.py
from kafka import KafkaConsumer
from minio import Minio
import os, json, io
from datetime import datetime, UTC  # Py3.12 기준

def now_utc_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat()

BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "finflow-preprocessor")
TOPICS = os.getenv("KAFKA_TOPICS", "topic_news,topic_market").split(",")

consumer = KafkaConsumer(
    *[t.strip() for t in TOPICS],
    bootstrap_servers=[BROKER],
    group_id=GROUP_ID,
    auto_offset_reset=os.getenv("AUTO_OFFSET_RESET", "latest"),  # 필요 시 "earliest"
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
)

minio_client = Minio(
    os.getenv("MINIO_ENDPOINT", "minio:9000"),
    access_key=os.getenv("MINIO_ROOT_USER", "minio"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD", "minio_pw"),
    secure=False,
)

BUCKET = os.getenv("PROCESSED_BUCKET", "finflow-processed")
if not minio_client.bucket_exists(BUCKET):
    minio_client.make_bucket(BUCKET)
    print(f"✅ Created MinIO bucket: {BUCKET}")
else:
    print(f"🪣 Using existing bucket: {BUCKET}")

def to_common_schema(topic: str, data: dict) -> dict:
    if topic == "topic_market":
        return {
            "type": "market",
            "symbol": data.get("symbol"),
            "event_time": data.get("timestamp"),
            "open": data.get("open"),
            "high": data.get("high"),
            "low": data.get("low"),
            "close": data.get("close"),
            "volume": data.get("volume"),
            "ingested_at": now_utc_iso(),
            "source": "yfinance",
        }
    elif topic == "topic_news":
        return {
            "type": "news",
            "title": data.get("title"),
            "link": data.get("link"),
            "published": data.get("published"),
            "summary": data.get("summary"),
            "ingested_at": now_utc_iso(),
            "source": data.get("source"),
        }
    else:
        return {"type": "unknown", "raw": data, "ingested_at": now_utc_iso()}

print("🚀 Preprocessor started. Streaming & normalizing…")

for msg in consumer:
    try:
        topic = msg.topic
        normalized = to_common_schema(topic, msg.value)

        # ⬇️ 각 메시지 처리 시점의 UTC 타임스탬프 생성
        now = datetime.now(UTC)
        date_folder = now.strftime("%Y-%m-%d")
        ts = now.strftime("%Y%m%dT%H%M%S")

        # 경로 규칙: processed/<topic>/<YYYY-mm-dd>/<ISO8601>_<offset>.json (offset으로 파일명 충돌 방지)
        object_path = f"processed/{topic}/{date_folder}/{ts}_{msg.partition}_{msg.offset}.json"

        payload = json.dumps(normalized, ensure_ascii=False).encode("utf-8")
        minio_client.put_object(
            BUCKET, object_path, io.BytesIO(payload), length=len(payload), content_type="application/json"
        )
        print(f"✅ processed → {BUCKET}/{object_path}")
    except Exception as e:
        print(f"⚠️ Error processing message on {msg.topic}: {e}")
