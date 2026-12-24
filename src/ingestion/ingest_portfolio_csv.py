import logging
import os
from pathlib import Path
import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def generate_portfolio_csv() -> str:
    base_path = Path(os.getenv("LAKEHOUSE_BASE_PATH", "data"))
    output_dir = base_path / "bronze" / "portfolio"
    output_dir.mkdir(parents=True, exist_ok=True)

    data = [
        {"tx_id": "TX001", "tx_date": "2026-11-10", "symbol": "FPT", "action": "BUY", "quantity": 100, "price": 135.0},
        {"tx_id": "TX002", "tx_date": "2026-11-15", "symbol": "VCB", "action": "BUY", "quantity": 200, "price": 92.5},
        {"tx_id": "TX003", "tx_date": "2026-11-20", "symbol": "HPG", "action": "BUY", "quantity": 500, "price": 27.0},
        {"tx_id": "TX004", "tx_date": "2026-12-01", "symbol": "VNM", "action": "BUY", "quantity": 150, "price": 66.0},
        {"tx_id": "TX005", "tx_date": "2026-12-05", "symbol": "MWG", "action": "BUY", "quantity": 200, "price": 60.5},
        {"tx_id": "TX006", "tx_date": "2026-12-10", "symbol": "FPT", "action": "BUY", "quantity": 50, "price": 140.0},
    ]
    df = pd.DataFrame(data)
    output_file = output_dir / "transactions.csv"
    df.to_csv(output_file, index=False)

    logger.info("Saved %d portfolio transactions to %s", len(df), output_file)
    return str(output_file)


if __name__ == "__main__":
    generate_portfolio_csv()
