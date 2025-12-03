from kafka import KafkaProducer
from minio import Minio
import yfinance as yf
import pandas as pd
import json, os, time, datetime, io

# -----------------------------
# 1️⃣ 환경변수 설정
# -----------------------------
broker = os.getenv("KAFKA_BROKER", "kafka:9092")
producer = KafkaProducer(
    bootstrap_servers=[broker],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "minio")
MINIO_PW = os.getenv("MINIO_ROOT_PASSWORD", "minio_pw")
REF_BUCKET = os.getenv("REF_BUCKET", "finflow-refdata")
REF_KEY = os.getenv("REF_KEY", "refdata/sp500/latest.csv")

# -----------------------------
# 2️⃣ MinIO 연결 및 종목 로드 함수
# -----------------------------
def load_sp500_symbols():
    """MinIO에서 최신 S&P500 종목 CSV를 읽어 symbol 리스트 반환"""
    try:
        client = Minio(
            MINIO_ENDPOINT,
            access_key=MINIO_USER,
            secret_key=MINIO_PW,
            secure=False
        )

        response = client.get_object(REF_BUCKET, REF_KEY)
        data = response.read()
        df = pd.read_csv(io.BytesIO(data))
        symbols = df["symbol"].dropna().astype(str).str.upper().unique().tolist()
        print(f"✅ Loaded {len(symbols)} tickers from s3://{REF_BUCKET}/{REF_KEY}")
        return symbols
    except Exception as e:
        print(f"⚠️ Failed to load tickers from MinIO: {e}")
        # fallback: 기본 주요 15개 종목
        return [
            "AAPL", "MSFT", "GOOG", "META", "NVDA",
            "TSLA", "JPM", "MA", "PG", "AMZN",
            "NFLX", "DIS", "XOM", "INTC", "SBUX"
        ]

# -----------------------------
# 3️⃣ Kafka Producer 실행 루프
# -----------------------------
print("🚀 Market producer started... Streaming stock prices to Kafka topic 'topic_market'")

while True:
    TICKERS = load_sp500_symbols()  # ← 매 루프마다 최신 CSV 읽음
    for ticker in TICKERS:
        try:
            # Yahoo Finance에서 1분 단위 시세 가져오기
            data = yf.Ticker(ticker).history(period="1d", interval="1m")
            if len(data) == 0:
                continue

            latest = data.tail(1).to_dict(orient="records")[0]
            msg = {
                "symbol": ticker,
                "timestamp": datetime.datetime.now(datetime.UTC).isoformat(),
                "open": round(latest["Open"], 2),
                "high": round(latest["High"], 2),
                "low": round(latest["Low"], 2),
                "close": round(latest["Close"], 2),
                "volume": int(latest["Volume"])
            }

            producer.send("topic_market", msg)
            print(f"✅ Sent {ticker}: {msg['close']} at {msg['timestamp']}")
            time.sleep(0.5)
        except Exception as e:
            print(f"⚠️ Error fetching {ticker}: {e}")

    # 1분마다 최신 데이터 수집
    print("⏳ Sleeping 60s before next update...\n")
    time.sleep(60)
