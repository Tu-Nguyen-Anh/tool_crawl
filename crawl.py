# ==================== RSS CRAWLER V10 ====================
# Production-ready + Full logging
# ========================================================

import feedparser
import logging
from logging.handlers import RotatingFileHandler
import time
import requests
import re
import html
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor
import psycopg2
from psycopg2.extras import execute_batch
from pybloom_live import ScalableBloomFilter
import atexit
import pickle

# ==================== CONFIG ====================
API_BASE = "http://localhost:8188/api/v1"

LOGIN_URL = f"{API_BASE}/auth/login"
SOURCES_URL = f"{API_BASE}/sources/all-with-topics"

USERNAME = "admin"
PASSWORD = "News@2025"

POLL_INTERVAL = 300
MAX_WORKERS = 3
BATCH_SIZE = 50
BLOOM_FILE = "multi_source_seen.bloom"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (NewsCrawler/1.0)"
}

# ==================== LOGGING ====================
logger = logging.getLogger("crawler")
logger.setLevel(logging.INFO)

formatter = logging.Formatter(
    "%(asctime)s | %(levelname)s | %(message)s"
)

console = logging.StreamHandler()
console.setFormatter(formatter)

file_handler = RotatingFileHandler(
    "crawler.log",
    maxBytes=50_000_000,
    backupCount=5
)
file_handler.setFormatter(formatter)

logger.addHandler(console)
logger.addHandler(file_handler)

# ==================== BLOOM ====================
try:
    with open(BLOOM_FILE, "rb") as f:
        bloom = pickle.load(f)
    logger.info(f"Load Bloom: {len(bloom)}")
except:
    bloom = ScalableBloomFilter(initial_capacity=20_000_000, error_rate=0.001)
    logger.info("Tạo Bloom mới")

def save_bloom():
    with open(BLOOM_FILE, "wb") as f:
        pickle.dump(bloom, f)
    logger.info("Saved Bloom Filter")

atexit.register(save_bloom)

# ==================== DB ====================
conn = psycopg2.connect(
    host="localhost",
    database="news_db",
    user="postgres",
    password="postgres",
    port=5432
)
conn.autocommit = False

# ==================== AUTH ====================
session = requests.Session()
token = None
sources_with_topics = []

def login():
    global token
    resp = session.post(LOGIN_URL, json={
        "username": USERNAME,
        "password": PASSWORD
    }, timeout=10)

    resp.raise_for_status()
    token = resp.json()["data"]["access_token"]

    session.headers.update({
        "Authorization": f"Bearer {token}"
    })

    logger.info("Login success")

def load_sources():
    global sources_with_topics

    resp = session.get(SOURCES_URL, timeout=10)
    resp.raise_for_status()

    data = resp.json()["data"]

    topics = []
    for s in data:
        for t in s.get("topics", []):
            if t.get("rss_url"):
                topics.append({
                    "topic_id": t["id"],
                    "topic_name": t["name"],
                    "source_name": s["name"],
                    "rss_url": t["rss_url"]
                })

    sources_with_topics = topics
    logger.info(f"Loaded {len(topics)} RSS topics")

login()
load_sources()

# ==================== HELPERS ====================

def fetch_with_retry(url, retries=3):
    for i in range(retries):
        try:
            res = requests.get(url, headers=HEADERS, timeout=10)
            res.encoding = "utf-8"

            if res.status_code != 200:
                logger.warning(f"[HTTP {res.status_code}] {url}")

            return res

        except Exception as e:
            logger.warning(f"[RETRY {i+1}] {url} | {e}")
            time.sleep(2 ** i)

    logger.error(f"[FETCH FAIL] {url}")
    return None


def safe_parse(url):
    res = fetch_with_retry(url)
    if not res:
        return None

    content = res.content

    # Fix XML lỗi
    content = content.replace(b'&nbsp;', b' ')
    content = re.sub(b'&(?!amp;|lt;|gt;|quot;)', b'&amp;', content)

    return feedparser.parse(content)


def extract_image(entry):
    if entry.get("media_content"):
        return entry.media_content[0].get("url")

    if entry.get("enclosures"):
        return entry.enclosures[0].get("url")

    desc = entry.get("description", "")
    match = re.search(r'<img[^>]+src=["\']([^"\']+)', desc)
    return match.group(1) if match else None


def clean_title(title):
    title = html.unescape(title or "")
    return re.sub(r'\s+', ' ', title).strip()


def get_pub_date(entry):
    if entry.get("published_parsed"):
        dt = datetime(*entry.published_parsed[:6], tzinfo=timezone.utc)
    else:
        dt = datetime.now(timezone.utc)
    return int(dt.timestamp() * 1000)


def get_key(entry):
    return entry.get("id") or entry.get("link") or entry.get("title")

# ==================== CRAWL ====================

def crawl_topic(topic):
    url = topic["rss_url"]
    source = topic["source_name"]
    topic_name = topic["topic_name"]

    logger.info(f"[START] {source} - {topic_name}")

    feed = safe_parse(url)

    if not feed:
        logger.error(f"[FETCH FAIL] {url}")
        return []

    if feed.bozo:
        logger.warning(f"[PARSE ERROR] {source} - {topic_name} | {feed.bozo_exception}")
        return []

    results = []

    for entry in feed.entries:
        try:
            key = get_key(entry)

            if key in bloom:
                logger.debug(f"[SKIP DUP] {entry.get('title')[:60]}")
                continue

            bloom.add(key)

            title = clean_title(entry.title)

            logger.info(f"[NEW] {source} - {topic_name} | {title[:80]}")

            results.append((
                title[:1024],
                entry.get("link"),
                entry.get("id"),
                (entry.get("description") or "")[:100000],
                get_pub_date(entry),
                extract_image(entry),
                topic["topic_id"]
            ))

        except Exception as e:
            logger.error(f"[ENTRY ERROR] {source} | {e}", exc_info=True)

    logger.info(f"[DONE] {source} - {topic_name} | {len(results)} bài mới")

    time.sleep(0.2)
    return results


def save_batch(batch):
    if not batch:
        return

    cur = conn.cursor()

    try:
        execute_batch(cur, """
            INSERT INTO articles 
            (title, link, guid, description, pub_date, image_link, topic_id,
             created_by, created_at, last_updated_by, last_updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s,
                    'admin', EXTRACT(EPOCH FROM NOW())*1000,
                    'admin', EXTRACT(EPOCH FROM NOW())*1000)
            ON CONFLICT(link) DO NOTHING
        """, batch)

        conn.commit()
        logger.info(f"[DB INSERT] {len(batch)} rows")

    except Exception as e:
        conn.rollback()
        logger.error(f"[DB ERROR] {e}", exc_info=True)

    finally:
        cur.close()

# ==================== MAIN ====================

def crawl_once():
    start = time.time()
    total_new = 0

    logger.info(f"=== START CRAWL {len(sources_with_topics)} RSS ===")

    all_data = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        for result in executor.map(crawl_topic, sources_with_topics):
            total_new += len(result)
            all_data.extend(result)

            if len(all_data) >= BATCH_SIZE:
                save_batch(all_data)
                all_data.clear()

    save_batch(all_data)

    duration = round(time.time() - start, 2)

    logger.info(f"=== DONE | {total_new} bài | {duration}s ===")

# ==================== RUN ====================
if __name__ == "__main__":
    logger.info("=== START RSS CRAWLER V10 ===")

    try:
        while True:
            crawl_once()
            time.sleep(POLL_INTERVAL)

    except KeyboardInterrupt:
        logger.info("Stopped by user")

    finally:
        save_bloom()
        conn.close()
        logger.info("Shutdown complete")