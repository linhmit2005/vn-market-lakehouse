import json
import logging
import os
from datetime import datetime, timedelta
from pathlib import Path
import yfinance as yf

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

SYMBOLS = ["FPT.VN", "VCB.VN", "HPG.VN", "VNM.VN", "MWG.VN"]


def ingest_market_prices(run_date: str | None = None) -> str:
    if run_date is None:
        run_date = datetime.now().strftime("%Y-%m-%d")

    end_dt = datetime.strptime(run_date, "%Y-%m-%d") + timedelta(days=1)
    start_date = (datetime.strptime(run_date, "%Y-%m-%d") - timedelta(days=30)).strftime("%Y-%m-%d")
    end_date = end_dt.strftime("%Y-%m-%d")

    base_path = Path(os.getenv("LAKEHOUSE_BASE_PATH", "data"))
    output_dir = base_path / "bronze" / "market" / f"dt={run_date}"
    output_dir.mkdir(parents=True, exist_ok=True)

    records = []
    for ticker_symbol in SYMBOLS:
        try:
            df = yf.Ticker(ticker_symbol).history(start=start_date, end=end_date, interval="1d")
            if df is None or df.empty:
                logger.warning("No data returned for %s", ticker_symbol)
                continue

            df = df.reset_index()
            df["symbol"] = ticker_symbol.replace(".VN", "")
            df["time"] = df["Date"].dt.strftime("%Y-%m-%d")
            df = df.rename(columns={
                "Open": "open",
                "High": "high",
                "Low": "low",
                "Close": "close",
                "Volume": "volume",
            })[["time", "open", "high", "low", "close", "volume", "symbol"]]
            df["ingested_at"] = datetime.utcnow().isoformat()

            records.extend(df.to_dict(orient="records"))
            logger.info("Fetched %d rows for %s", len(df), ticker_symbol)
        except Exception as e:
            logger.error("Error fetching %s: %s", ticker_symbol, e)

    if not records:
        raise RuntimeError("No market price records fetched from any symbol.")

    output_file = output_dir / "prices.json"
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(records, f, ensure_ascii=False, indent=2)

    logger.info("Saved %d records to %s", len(records), output_file)
    return str(output_file)


if __name__ == "__main__":
    ingest_market_prices()
