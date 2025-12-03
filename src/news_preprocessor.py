# src/news_preprocessor.py
import os, json, hashlib, re, time, requests
from datetime import datetime, UTC
from kafka import KafkaConsumer, KafkaProducer
from bs4 import BeautifulSoup
from langdetect import detect, DetectorFactory
from newspaper import Article, Config
DetectorFactory.seed = 0

# ==========================================================
# 환경 변수 설정
# ==========================================================
BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC_IN = os.getenv("KAFKA_IN_TOPIC", "topic_news")
TOPIC_OUT = os.getenv("KAFKA_OUT_TOPIC", "topic_news_preprocessed")
GROUP_ID = os.getenv("GROUP_ID", "finflow-news-preprocessor")
LANG_ALLOW = [x.strip() for x in os.getenv("LANG_ALLOW", "en").split(",")]
SEEN_CACHE_LIMIT = int(os.getenv("SEEN_CACHE_LIMIT", "50000"))

# ==========================================================
# 기본 함수
# ==========================================================
def now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat()

def clean_html(text: str) -> str:
    if not text:
        return ""
    text = BeautifulSoup(text, "html.parser").get_text(" ", strip=True)
    text = re.sub(r"\s+", " ", text)
    return text.strip()

def detect_lang(text: str) -> str:
    try:
        return detect(text)
    except Exception:
        return "unknown"

def make_id(title: str, published: str, link: str) -> str:
    base = f"{title}|{published}|{link}".encode("utf-8")
    return hashlib.sha256(base).hexdigest()

# ==========================================================
# 본문 크롤링 설정
# ==========================================================
user_agent = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
)
config = Config()
config.browser_user_agent = user_agent
config.request_timeout = 10

def fetch_fulltext(link: str) -> str:
    """기사 본문을 최대한 크롤링. 실패 시 fallback."""
    if not link:
        return ""
    try:
        art = Article(link, config=config)
        art.download()
        art.parse()
        text = art.text.strip()
        if len(text) > 200:
            return text
        # 200자 미만이면 fallback 시도
        raise Exception("too short")
    except Exception as e:
        # paywall / forbidden / empty → fallback
        if "403" in str(e):
            print(f"🚫 paywall skip: {link}")
        try:
            r = requests.get(link, headers={"User-Agent": user_agent}, timeout=8)
            soup = BeautifulSoup(r.text, "html.parser")
            paragraphs = [p.get_text() for p in soup.find_all("p")]
            text = " ".join(paragraphs).strip()
            return text if len(text) > 100 else ""
        except Exception as e2:
            print(f"⚠️ fallback fail {link[:80]}: {e2}")
            return ""

def safe_json_deserializer(x):
    if not x:
        return None
    try:
        return json.loads(x.decode("utf-8"))
    except Exception as e:
        print(f"⚠️ Invalid JSON skipped: {x} ({e})")
        return None

# ==========================================================
# Kafka 설정
# ==========================================================
consumer = KafkaConsumer(
    TOPIC_IN,
    bootstrap_servers=[BROKER],
    group_id=GROUP_ID,
    auto_offset_reset="latest",
    enable_auto_commit=True,
    value_deserializer=safe_json_deserializer,
)
producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
)

print(f"🚀 news_preprocessor started ({TOPIC_IN} → {TOPIC_OUT}), LANG={LANG_ALLOW}")

seen_list, seen_set = [], set()
def remember_id(news_id: str):
    if news_id in seen_set:
        return
    seen_list.append(news_id)
    seen_set.add(news_id)
    if len(seen_list) > SEEN_CACHE_LIMIT:
        old = seen_list.pop(0)
        seen_set.discard(old)

# ==========================================================
# 메인 루프
# ==========================================================
for msg in consumer:
    try:
        d = msg.value

        # ✅ 빈 메시지는 스킵
        if not d:
            print("⚠️ Skip empty message")
            continue

        title = clean_html(d.get("title", ""))
        summary = clean_html(d.get("summary", ""))
        link = d.get("link", "")
        published = d.get("published", "")
        source = d.get("source", "")

        if not title and not summary:
            print("⚠️ Skip message with no title/summary")
            continue

        # 언어 감지
        lang = detect_lang(title + " " + summary)
        if lang not in LANG_ALLOW:
            print(f"🌐 Skip (lang={lang}) → {title[:80]}")
            continue

        news_id = make_id(title, published, link)
        if news_id in seen_set:
            continue
        remember_id(news_id)

        # full_text 크롤링 시도
        full_text = fetch_fulltext(link)

        cleaned = {
            "news_id": news_id,
            "title": title,
            "summary": summary,
            "full_text": full_text,
            "lang": lang,
            "link": link,
            "source": source,
            "published": published,
            "ingested_at": now_iso(),
            "fetched_at": now_iso() if full_text else None
        }

        producer.send(TOPIC_OUT, cleaned)
        print(f"✅ forwarded {news_id[:8]} | fulltext={len(full_text)} chars")

    except Exception as e:
        print(f"⚠️ Error in preprocessor: {e}")
        continue
