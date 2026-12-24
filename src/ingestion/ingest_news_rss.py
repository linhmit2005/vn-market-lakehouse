import json
import logging
import os
from datetime import datetime
from pathlib import Path
import feedparser

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

RSS_FEEDS = {
    "vnexpress_kinhdoanh": "https://vnexpress.net/rss/kinh-doanh.rss",
    "cafef_chungkhoan": "https://cafef.vn/thi-truong-chung-khoan.rss",
}


def ingest_news_rss(run_date: str | None = None) -> str:
    if run_date is None:
        run_date = datetime.now().strftime("%Y-%m-%d")

    base_path = Path(os.getenv("LAKEHOUSE_BASE_PATH", "data"))
    output_dir = base_path / "bronze" / "news" / f"dt={run_date}"
    output_dir.mkdir(parents=True, exist_ok=True)

    articles = []
    for source_name, url in RSS_FEEDS.items():
        try:
            feed = feedparser.parse(url)
            for entry in feed.entries:
                articles.append({
                    "source": source_name,
                    "title": entry.get("title", ""),
                    "link": entry.get("link", ""),
                    "summary": entry.get("summary", ""),
                    "published": entry.get("published", ""),
                    "ingested_at": datetime.utcnow().isoformat(),
                })
            logger.info("Fetched %d articles from %s", len(feed.entries), source_name)
        except Exception as e:
            logger.error("Error parsing RSS %s: %s", source_name, e)

    if not articles:
        raise RuntimeError("No RSS articles fetched.")

    output_file = output_dir / "news.json"
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(articles, f, ensure_ascii=False, indent=2)

    logger.info("Saved %d articles to %s", len(articles), output_file)
    return str(output_file)


if __name__ == "__main__":
    ingest_news_rss()
