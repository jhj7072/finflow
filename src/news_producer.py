# src/news_producer.py
from kafka import KafkaProducer
import json, os, time, feedparser, hashlib
from urllib.parse import urlparse

# ==========================================================
# 환경 변수
# ==========================================================
BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC_OUT = os.getenv("TOPIC_OUT", "topic_news")
FETCH_INTERVAL_SEC = int(os.getenv("FETCH_INTERVAL_SEC", "300"))  # 기본 5분
CACHE_TTL_SEC = int(os.getenv("CACHE_TTL_SEC", "86400"))          # 기본 24시간

producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
)

# ==========================================================
# RSS 피드 목록 (paywall/403 이슈 출처 제거 버전 권장)
# ==========================================================
RSS_URLS = [
    "https://feeds.reuters.com/reuters/businessNews",
    "https://rss.nytimes.com/services/xml/rss/nyt/Business.xml",
    "https://www.cnbc.com/id/100003114/device/rss/rss.html",
    "https://feeds.bbci.co.uk/news/business/rss.xml",
    "https://storage.googleapis.com/afs-prod/feeds/rss/business.xml",
    "https://techcrunch.com/feed/",
]

print(f"🚀 News producer started: {TOPIC_OUT}, interval={FETCH_INTERVAL_SEC}s")

# ✅ 상태 저장 파일 경로 (컨테이너 내부 경로)
STATE_FILE = "/app/data/news_producer_state.json"

# ==========================================================
# 중복 방지 캐시: {news_id: last_seen_ts}
# ==========================================================
seen_ids = {}

def load_state():
    global seen_ids
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r") as f:
                seen_ids = json.load(f)
            print(f"📂 Loaded state: {len(seen_ids)} IDs from {STATE_FILE}")
        except Exception as e:
            print(f"⚠️ Failed to load state: {e}")

def save_state():
    try:
        # 데이터가 너무 많으면 정리 후 저장
        now_ts = time.time()
        if len(seen_ids) > 50000:
            cutoff = now_ts - CACHE_TTL_SEC
            # 딕셔너리 comprehension으로 오래된 것 제거
            clean_ids = {k: v for k, v in seen_ids.items() if v > cutoff}
            seen_ids.clear()
            seen_ids.update(clean_ids)
            
        with open(STATE_FILE, "w") as f:
            json.dump(seen_ids, f)
    except Exception as e:
        print(f"⚠️ Failed to save state: {e}")

# 시작 시 로드
load_state()

def make_news_id(entry, rss_url: str) -> str:
    """
    최대한 안정적인 기준으로 뉴스 ID 생성:
    1) RSS 고유 ID/링크/제목 + 2) published/updated + 3) source host
    """
    title = (entry.get("title") or "").strip()
    link = (entry.get("link") or "").strip()
    published = (entry.get("published") or entry.get("updated") or "").strip()
    guid = (entry.get("id") or entry.get("guid") or "").strip()

    # source host (같은 제목이라도 다른 매체면 다르게)
    host = urlparse(link).netloc or urlparse(rss_url).netloc

    base = "|".join(x for x in [guid, link, title, published, host] if x)
    if not base:
        # 최악의 경우 전체 entry를 stringify
        base = json.dumps(entry, sort_keys=True)

    return hashlib.sha256(base.encode("utf-8")).hexdigest()


def should_send(news_id: str, now_ts: float) -> bool:
    """24시간(TTL) 내에 이미 본 news_id면 스킵."""
    last_ts = seen_ids.get(news_id)
    if last_ts is None:
        return True
    # TTL 지난 건 새로 허용
    if now_ts - last_ts > CACHE_TTL_SEC:
        return True
    return False


def touch_id(news_id: str, now_ts: float):
    """캐시에 timestamp 업데이트 & 오래된 것 정리."""
    seen_ids[news_id] = now_ts

    # 주기적으로 TTL 지난 ID 정리
    if len(seen_ids) > 50000:  # 너무 커지면 슬림하게 정리
        cutoff = now_ts - CACHE_TTL_SEC
        for nid, ts in list(seen_ids.items()):
            if ts < cutoff:
                del seen_ids[nid]


# ==========================================================
# 메인 루프
# ==========================================================
while True:
    now = time.time()
    sent_count = 0

    for rss in RSS_URLS:
        try:
            feed = feedparser.parse(rss)
        except Exception as e:
            print(f"⚠️ Failed to fetch RSS: {rss} ({e})")
            continue

        for entry in feed.entries:
            title = (entry.get("title") or "").strip()
            link = (entry.get("link") or "").strip()
            summary = (entry.get("summary") or "").strip()
            published = (entry.get("published") or entry.get("updated") or "").strip()

            if not title or not link:
                continue

            news_id = make_news_id(entry, rss)

            # ✅ 중복 필터
            if not should_send(news_id, now):
                continue

            touch_id(news_id, now)

            msg = {
                "news_id": news_id,
                "source": rss,
                "title": title,
                "link": link,
                "published": published,
                "summary": summary,
                "ingested_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            }

            producer.send(TOPIC_OUT, msg)
            sent_count += 1
            print(f"📰 {news_id[:8]} | {title[:80]}")

    print(f"✅ Cycle complete — new articles sent: {sent_count}")
    time.sleep(FETCH_INTERVAL_SEC)
