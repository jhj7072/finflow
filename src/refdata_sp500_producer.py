# src/refdata_sp500_producer.py
import os, time, json, traceback
import pandas as pd
import requests
from kafka import KafkaProducer
from datetime import datetime, UTC
from io import StringIO, BytesIO
from minio import Minio
from minio.commonconfig import CopySource  # (atomic 업서트용)
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

def ensure_topic(bootstrap_servers: str, topic: str):
    """idempotent: 있으면 통과, 없으면 생성"""
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers, client_id="refdata-init")
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=1, replication_factor=1)])
        print(f"✅ created topic: {topic}")
    except TopicAlreadyExistsError:
        print(f"ℹ️ topic exists: {topic}")
    finally:
        admin.close()

WIKI_URL = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"

# --- 환경변수 ---
BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC  = os.getenv("TOPIC_OUT", "topic_refdata_sp500")
INTERVAL_MIN = int(os.getenv("RUN_INTERVAL_MIN", "360"))  # 기본 6시간
SNAPSHOT_PATH = os.getenv("SNAPSHOT_PATH", "/app/data/sp500_snapshot.csv")
FORCE_FULL_PUBLISH = os.getenv("FORCE_FULL_PUBLISH", "0") == "1"  # 테스트용 강제 전체 발행

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "minio")
MINIO_PW = os.getenv("MINIO_ROOT_PASSWORD", "minio_pw")
REF_BUCKET = os.getenv("REF_BUCKET", "finflow-refdata")
REF_KEY = os.getenv("REF_KEY", "refdata/sp500/latest.csv")  # ← 항상 이 키로 덮어쓰기

UA = {"User-Agent": "Mozilla/5.0 (FinflowRefdataBot/1.0; +https://example.com)"}

# --- 클라이언트 ---
mc = Minio(MINIO_ENDPOINT, access_key=MINIO_USER, secret_key=MINIO_PW, secure=False)

def ensure_bucket(name: str):
    if not mc.bucket_exists(name):
        mc.make_bucket(name)

def ensure_parent_dir(path: str):
    d = os.path.dirname(path)
    if d and not os.path.exists(d):
        os.makedirs(d, exist_ok=True)

# 최종 키로 바로 업서트(가장 단순·안전)
def put_csv(df: pd.DataFrame, bucket: str, key: str):
    csv_bytes = df.to_csv(index=False).encode("utf-8")
    mc.put_object(
        bucket, key, BytesIO(csv_bytes),
        length=len(csv_bytes),
        content_type="text/csv; charset=utf-8"
    )
    print(f"🪣 upserted → s3://{bucket}/{key} ({len(csv_bytes)} bytes)")

# (선택) 원자적 업서트: 임시 업로드 → 서버측 copy → 임시 삭제
def put_csv_atomic(df: pd.DataFrame, bucket: str, key: str):
    csv_bytes = df.to_csv(index=False).encode("utf-8")
    tmp_key = key + ".tmp"
    mc.put_object(bucket, tmp_key, BytesIO(csv_bytes), length=len(csv_bytes),
                  content_type="text/csv; charset=utf-8")
    mc.copy_object(bucket, key, CopySource(bucket, tmp_key))
    mc.remove_object(bucket, tmp_key)
    print(f"🪣 upserted (atomic) → s3://{bucket}/{key} ({len(csv_bytes)} bytes)")

def now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat()

def fetch_table(max_retries=3, backoff=2.0) -> pd.DataFrame:
    last_err = None
    for attempt in range(1, max_retries + 1):
        try:
            # UA 지정 후 HTML 받아서 파싱
            resp = requests.get(WIKI_URL, headers=UA, timeout=30)
            resp.raise_for_status()
            html = resp.text

            tables = pd.read_html(StringIO(html))
            # "GICS Sector" 컬럼 포함 테이블 선택
            for i, df in enumerate(tables):
                cols = [str(c) for c in df.columns]
                if any("GICS Sector" in c for c in cols) and any("Symbol" in c for c in cols):
                    out = df.rename(columns={
                        "Symbol": "symbol",
                        "Security": "security",
                        "GICS Sector": "gics_sector",
                        "GICS Sub-Industry": "gics_sub_industry",
                        "CIK": "cik"
                    }).copy()
                    if "symbol" not in out.columns:
                        continue
                    out["symbol"] = out["symbol"].astype(str).str.upper().str.strip()
                    if "cik" in out.columns:
                        out["cik"] = (
                            out["cik"].astype(str).str.replace(".0", "", regex=False).str.zfill(10)
                        )
                    else:
                        out["cik"] = ""
                    for k in ["security", "gics_sector", "gics_sub_industry"]:
                        if k not in out.columns:
                            out[k] = ""
                    out = out[["symbol", "security", "gics_sector", "gics_sub_industry", "cik"]].dropna(how="all")
                    print(f"✅ parsed Wikipedia table idx={i}, rows={len(out)}")
                    return out
            raise RuntimeError(f"Could not find S&P 500 table. Parsed {len(tables)} tables.")
        except Exception as e:
            last_err = e
            print(f"⚠️ fetch_table attempt {attempt} failed: {e}")
            time.sleep(backoff * attempt)
    raise last_err

def load_prev() -> pd.DataFrame:
    if os.path.exists(SNAPSHOT_PATH):
        try:
            df = pd.read_csv(SNAPSHOT_PATH, dtype=str)
            print(f"📦 loaded snapshot {SNAPSHOT_PATH}, rows={len(df)}")
            return df
        except Exception as e:
            print(f"⚠️ snapshot read failed: {e}")
    return pd.DataFrame(columns=["symbol","security","gics_sector","gics_sub_industry","cik"])

def diff_and_events(prev: pd.DataFrame, cur: pd.DataFrame, force_full=False):
    prev = prev.fillna("")
    cur = cur.fillna("")
    prev_idx = prev.set_index("symbol") if not prev.empty else pd.DataFrame().set_index(pd.Index([]))
    cur_idx  = cur.set_index("symbol")  if not cur.empty  else pd.DataFrame().set_index(pd.Index([]))

    upserts, deletes = [], []

    if force_full or prev.empty:
        for sym, row in cur_idx.iterrows():
            upserts.append({"symbol": sym, **row.to_dict(), "event": "UPSERT"})
        return upserts, deletes

    for sym, row in cur_idx.iterrows():
        if sym not in prev_idx.index or not row.equals(prev_idx.loc[sym]):
            upserts.append({"symbol": sym, **row.to_dict(), "event": "UPSERT"})

    for sym in prev_idx.index:
        if sym not in cur_idx.index:
            deletes.append({"symbol": sym, "event": "DELETE"})

    return upserts, deletes

def main_loop():
    ensure_topic(BROKER, TOPIC)
    producer = KafkaProducer(
        bootstrap_servers=[BROKER],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda v: v.encode("utf-8")
    )
    ensure_parent_dir(SNAPSHOT_PATH)
    ensure_bucket(REF_BUCKET)

    while True:
        try:
            cur = fetch_table()
            prev = load_prev()
            upserts, deletes = diff_and_events(prev, cur, force_full=FORCE_FULL_PUBLISH)

            asof = now_iso()
            cnt_u, cnt_d = 0, 0
            for rec in upserts:
                rec["asof"] = asof
                producer.send(TOPIC, key=rec["symbol"], value=rec); cnt_u += 1
            for rec in deletes:
                rec["asof"] = asof
                producer.send(TOPIC, key=rec["symbol"], value=rec); cnt_d += 1
            producer.flush()

            # 스냅샷 저장(성공한 경우에만)
            try:
                cur.to_csv(SNAPSHOT_PATH, index=False)
            except Exception as e:
                print(f"⚠️ snapshot write failed: {e}")

            # MinIO 최신 CSV 업서트 (항상 1개 유지)
            try:
                time.sleep(30)
                put_csv(cur, REF_BUCKET, REF_KEY)
                # (원하면 atomic 방식 사용) put_csv_atomic(cur, REF_BUCKET, REF_KEY)
            except Exception as e:
                print(f"❌ minio upsert failed: {e}")

            print(f"🟢 published: upserts={cnt_u}, deletes={cnt_d}")
        except Exception as e:
            print("❌ fatal in loop:", e)
            traceback.print_exc()

        time.sleep(INTERVAL_MIN * 60)

if __name__ == "__main__":
    main_loop()
