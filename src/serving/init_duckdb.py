import logging
import os
from pathlib import Path
import duckdb

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

BASE_PATH = Path(os.getenv("LAKEHOUSE_BASE_PATH", "data")).resolve()
GOLD_PATH = BASE_PATH / "gold"
DB_PATH = BASE_PATH / "serving_lakehouse.duckdb"

GOLD_TABLES = [
    "dim_asset",
    "dim_portfolio",
    "dim_market_signal",
    "dim_date",
    "fact_asset_daily",
]


def create_analytics_views(con: duckdb.DuckDBPyConnection) -> None:
    # 1. View tổng hợp mới nhất của từng mã (dùng cho bảng KPI / Portfolio trên Power BI)
    con.execute("""
        CREATE OR REPLACE VIEW vw_latest_portfolio_snapshot AS
        WITH ranked AS (
            SELECT
                f.*,
                a.exchange,
                a.sector,
                p.portfolio_name,
                p.risk_level,
                s.signal_name,
                ROW_NUMBER() OVER (PARTITION BY f.symbol ORDER BY f.trade_date DESC) AS rn
            FROM fact_asset_daily f
            LEFT JOIN dim_asset a ON f.symbol = a.symbol AND a.is_current = true
            LEFT JOIN dim_portfolio p ON f.portfolio_key = p.portfolio_key
            LEFT JOIN dim_market_signal s ON f.signal_key = s.signal_key
        )
        SELECT
            trade_date, symbol, exchange, sector, portfolio_name, risk_level,
            close AS latest_close, daily_return_pct, signal_name,
            ma_7d, ma_30d, holding_qty, avg_cost, market_value, unrealized_pnl,
            CASE
                WHEN holding_qty > 0 AND avg_cost > 0
                THEN ROUND((unrealized_pnl / (holding_qty * avg_cost)) * 100, 2)
                ELSE 0.0
            END AS unrealized_pnl_pct
        FROM ranked
        WHERE rn = 1;
    """)

    # 2. View phân bố tín hiệu thị trường theo mã
    con.execute("""
        CREATE OR REPLACE VIEW vw_signal_distribution AS
        SELECT
            f.symbol,
            a.sector,
            s.signal_name,
            COUNT(*) AS trading_days,
            ROUND(AVG(f.daily_return_pct), 2) AS avg_daily_return_pct,
            SUM(f.news_mention_count) AS total_news_mentions
        FROM fact_asset_daily f
        LEFT JOIN dim_asset a ON f.symbol = a.symbol AND a.is_current = true
        LEFT JOIN dim_market_signal s ON f.signal_key = s.signal_key
        GROUP BY f.symbol, a.sector, s.signal_name
        ORDER BY f.symbol, trading_days DESC;
    """)

    # 3. View hiệu suất theo danh mục
    con.execute("""
        CREATE OR REPLACE VIEW vw_portfolio_summary AS
        SELECT
            portfolio_name,
            risk_level,
            COUNT(symbol) AS asset_count,
            SUM(holding_qty) AS total_shares,
            ROUND(SUM(market_value), 2) AS total_market_value,
            ROUND(SUM(unrealized_pnl), 2) AS total_unrealized_pnl
        FROM vw_latest_portfolio_snapshot
        GROUP BY portfolio_name, risk_level
        ORDER BY total_market_value DESC;
    """)
    logger.info("Created 3 DuckDB analytics views: vw_latest_portfolio_snapshot, vw_signal_distribution, vw_portfolio_summary")


def init_duckdb_views() -> None:
    con = duckdb.connect(str(DB_PATH))
    try:
        con.execute("INSTALL delta; LOAD delta;")
        for table in GOLD_TABLES:
            table_path = (GOLD_PATH / table).as_posix()
            # Drop view cũ (nếu còn tồn tại) trước khi tạo TABLE vật lý
            con.execute(f"DROP VIEW IF EXISTS {table};")
            con.execute(f"""
                CREATE OR REPLACE TABLE {table} AS
                SELECT * FROM delta_scan('{table_path}');
            """)
            row_count = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            logger.info("Materialized DuckDB table '%s' from %s (%d rows)", table, table_path, row_count)

        create_analytics_views(con)
    finally:
        con.close()


if __name__ == "__main__":
    init_duckdb_views()
