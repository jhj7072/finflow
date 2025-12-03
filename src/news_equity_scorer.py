# src/news_equity_scorer.py
import os, json
from datetime import datetime, timezone
from typing import Dict, List

from kafka import KafkaConsumer
import psycopg2
import pandas as pd
from minio import Minio

from news_scoring import compute_news_contributions, NewsMeta, DEFAULT_CONFIG

BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC_IN = os.getenv("KAFKA_TOPIC_IN", "topic_news_enriched")
GROUP_ID = os.getenv("GROUP_ID", "finflow-news-equity-scorer")

PG_HOST = os.getenv("PG_HOST", "postgres")
PG_DB = os.getenv("PG_DB", "finflow")
PG_USER = os.getenv("PG_USER", "finflow")
PG_PASSWORD = os.getenv("PG_PASSWORD", "finflow_pw")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "minio")
MINIO_PW = os.getenv("MINIO_ROOT_PASSWORD", "minio_pw")
REF_BUCKET = os.getenv("REF_BUCKET", "finflow-refdata")
REF_KEY = os.getenv("REF_KEY", "refdata/sp500/latest.csv")

def load_refdata_from_minio() -> tuple[Dict[str, str], Dict[str, List[str]]]:
    mc = Minio(MINIO_ENDPOINT, access_key=MINIO_USER, secret_key=MINIO_PW, secure=False)
    obj = mc.get_object(REF_BUCKET, REF_KEY)
    df = pd.read_csv(obj)
    df["symbol"] = df["symbol"].astype(str).str.upper().str.strip()
    ticker_to_sector = {row["symbol"]: row["gics_sector"] for _, row in df.iterrows()}
    sector_to_tickers: Dict[str, List[str]] = {}
    for t, s in ticker_to_sector.items():
        sector_to_tickers.setdefault(s, []).append(t)
    print(f"✅ loaded refdata: {len(ticker_to_sector)} tickers, {len(sector_to_tickers)} sectors")
    return ticker_to_sector, sector_to_tickers

def ensure_tables(cur):
    cur.execute("""
    CREATE TABLE IF NOT EXISTS news_enriched (
        news_id           TEXT PRIMARY KEY,
        published_ts      TIMESTAMPTZ,
        ingested_ts       TIMESTAMPTZ,
        source            TEXT,
        title             TEXT,
        link              TEXT,
        s_sent            REAL,
        sentiment_label   TEXT,
        importance        REAL,
        scope_type        TEXT,
        event_type        TEXT,
        domain_top        TEXT,
        domain_scores     JSONB,
        tickers_explicit  TEXT[],
        cluster_id        TEXT,
        raw               JSONB,
        created_at        TIMESTAMPTZ DEFAULT now()
    );
    """)
    cur.execute("""
    CREATE TABLE IF NOT EXISTS news_equity_scores (
        news_id      TEXT,
        ticker       TEXT,
        delta_score  REAL,
        weight       REAL,
        s_sent       REAL,
        published_ts TIMESTAMPTZ,
        created_at   TIMESTAMPTZ DEFAULT now(),
        PRIMARY KEY (news_id, ticker)
    );
    """)
    cur.execute("""
    CREATE TABLE IF NOT EXISTS equity_news_state (
        ticker        TEXT PRIMARY KEY,
        n_acc         REAL NOT NULL,
        d_acc         REAL NOT NULL,
        current_score REAL NOT NULL,
        last_update   TIMESTAMPTZ NOT NULL
    );
    """)

def upsert_news_enriched(cur, meta: NewsMeta, raw_msg: dict):
    cur.execute("""
    INSERT INTO news_enriched (
        news_id, published_ts, ingested_ts, source, title, link,
        s_sent, sentiment_label, importance, scope_type, event_type,
        domain_top, domain_scores, tickers_explicit, cluster_id, raw
    ) VALUES (
        %(news_id)s, %(published_ts)s, %(ingested_ts)s, %(source)s, %(title)s, %(link)s,
        %(s_sent)s, %(sentiment_label)s, %(importance)s, %(scope_type)s, %(event_type)s,
        %(domain_top)s, %(domain_scores)s, %(tickers_explicit)s, %(cluster_id)s, %(raw)s
    )
    ON CONFLICT (news_id) DO NOTHING;
    """, {
        "news_id": meta.news_id,
        "published_ts": meta.published_ts,
        "ingested_ts": meta.ingested_ts,
        "source": meta.source,
        "title": meta.title,
        "link": meta.link,
        "s_sent": meta.sentiment_score,
        "sentiment_label": meta.sentiment_label,
        "importance": meta.importance,
        "scope_type": meta.scope_type,
        "event_type": meta.event_type,
        "domain_top": meta.domain_top,
        "domain_scores": json.dumps(meta.domain_scores or {}),
        "tickers_explicit": meta.tickers_explicit,
        "cluster_id": meta.cluster_id,
        "raw": json.dumps(raw_msg),
    })

def insert_news_equity_scores(cur, rows: List[dict]):
    for r in rows:
        cur.execute("""
        INSERT INTO news_equity_scores (news_id, ticker, delta_score, weight, s_sent, published_ts)
        VALUES (%(news_id)s, %(ticker)s, %(delta_score)s, %(weight)s, %(s_sent)s, %(published_ts)s)
        ON CONFLICT (news_id, ticker) DO NOTHING;
        """, r)

def update_equity_state(cur, rows: List[dict]):
    for r in rows:
        cur.execute("""
        INSERT INTO equity_news_state (ticker, n_acc, d_acc, current_score, last_update)
        VALUES (
            %(ticker)s,
            %(delta_score)s,
            %(weight)s,
            LEAST(1.0, GREATEST(-1.0, %(delta_score)s / NULLIF(%(weight)s, 0))),
            %(now)s
        )
        ON CONFLICT (ticker)
        DO UPDATE SET
            n_acc = equity_news_state.n_acc + EXCLUDED.n_acc,
            d_acc = equity_news_state.d_acc + EXCLUDED.d_acc,
            current_score = LEAST(
                1.0,
                GREATEST(
                    -1.0,
                    (equity_news_state.n_acc + EXCLUDED.n_acc)
                    / NULLIF(equity_news_state.d_acc + EXCLUDED.d_acc, 0)
                )
            ),
            last_update = EXCLUDED.last_update;
        """, {**r, "now": datetime.now(timezone.utc)})

def safe_deserialize(x: bytes):
    try:
        s = x.decode("utf-8").strip()
        if not s:
            return None
        return json.loads(s)
    except Exception as e:
        print(f"⚠️ JSON decode failed: {e}. raw={x[:80]!r}")
        return None

def main_loop():
    ticker_to_sector, sector_to_tickers = load_refdata_from_minio()

    conn = psycopg2.connect(
        host=PG_HOST, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD
    )
    conn.autocommit = True
    cur = conn.cursor()
    ensure_tables(cur)

    consumer = KafkaConsumer(
        TOPIC_IN,
        bootstrap_servers=[BROKER],
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=safe_deserialize,
    )

    print(f"🔁 news-equity-scorer listening on {TOPIC_IN}")
    for msg in consumer:
        payload = msg.value
        if payload is None:
            continue

        meta, contribs = compute_news_contributions(
            payload,
            ticker_to_sector,
            sector_to_tickers,
            config=DEFAULT_CONFIG,   # 여기 추가
        )
        if not contribs:
            continue

        upsert_news_enriched(cur, meta, payload)
        insert_news_equity_scores(cur, contribs)
        update_equity_state(cur, contribs)

        print(f"✅ scored news_id={meta.news_id} for {len(contribs)} tickers")

if __name__ == "__main__":
    main_loop()
