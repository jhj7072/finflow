from kafka import KafkaConsumer
from minio import Minio
import json, os, time, io, datetime

# Kafka 연결 설정
broker = os.getenv("KAFKA_BROKER", "kafka:9092")
topics = ["topic_news", "topic_market"]

consumer = KafkaConsumer(
    *topics,
    bootstrap_servers=[broker],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

# MinIO 설정 (S3 호환)
minio_client = Minio(
    os.getenv("MINIO_ENDPOINT", "minio:9000"),
    access_key=os.getenv("MINIO_ROOT_USER", "minio"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD", "minio_pw"),
    secure=False
)

bucket_name = "finflow-raw"

# 버킷이 없으면 생성
if not minio_client.bucket_exists(bucket_name):
    minio_client.make_bucket(bucket_name)
    print(f"✅ Created MinIO bucket: {bucket_name}")
else:
    print(f"🪣 Using existing bucket: {bucket_name}")

print("🚀 Kafka → MinIO consumer started...")

while True:
    for msg in consumer:
        topic = msg.topic
        data = msg.value

        # 파일명: topic/date/hour/timestamp.json
        timestamp = datetime.datetime.utcnow().strftime("%Y%m%dT%H%M%S")
        date_folder = datetime.datetime.utcnow().strftime("%Y-%m-%d")
        object_path = f"{topic}/{date_folder}/{timestamp}.json"

        # JSON 직렬화 후 업로드
        json_bytes = json.dumps(data, indent=2).encode("utf-8")
        json_stream = io.BytesIO(json_bytes)

        minio_client.put_object(
            bucket_name,
            object_path,
            json_stream,
            length=len(json_bytes),
            content_type="application/json"
        )

        print(f"✅ Uploaded to MinIO: {object_path}")
    time.sleep(1)
