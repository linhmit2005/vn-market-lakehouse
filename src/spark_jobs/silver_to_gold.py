import logging
import os
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

from src.spark_jobs.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

BASE_PATH = Path(os.getenv("LAKEHOUSE_BASE_PATH", "data"))
SILVER_PATH = BASE_PATH / "silver"
GOLD_PATH = BASE_PATH / "gold"


def build_dim_asset_scd2(spark) -> None:
    """Xây dựng / cập nhật dim_asset theo chuẩn SCD Type 2 bằng Delta Lake MERGE."""
    asset_data = [
        ("FPT", "HOSE", "Technology", "Growth Tech"),
        ("VCB", "HOSE", "Banking", "Core Holdings"),
        ("HPG", "HOSE", "Steel & Materials", "Core Holdings"),
        ("VNM", "HOSE", "Consumer Staples", "Dividend"),
        ("MWG", "HOSE", "Retail", "Growth Tech"),
    ]
    raw_df = spark.createDataFrame(asset_data, ["symbol", "exchange", "sector", "portfolio_name"])

    target_path = str((GOLD_PATH / "dim_asset").resolve())
    today = F.current_date()

    staged_df = (
        raw_df
        .select("symbol", "exchange", "sector", "portfolio_name")
        .dropDuplicates(["symbol"])
        .withColumn(
            "row_hash",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.coalesce(F.col("exchange"), F.lit("")),
                    F.coalesce(F.col("sector"), F.lit("")),
                    F.coalesce(F.col("portfolio_name"), F.lit("")),
                ),
                256,
            ),
        )
    )

    # Lần chạy đầu tiên: bảng chưa tồn tại -> khởi tạo toàn bộ với is_current = True
    if not DeltaTable.isDeltaTable(spark, target_path):
        init_df = (
            staged_df
            .withColumn("asset_key", F.sha2(F.concat_ws("||", F.col("symbol"), today.cast("string")), 256))
            .withColumn("effective_from", today)
            .withColumn("effective_to", F.lit(None).cast("date"))
            .withColumn("is_current", F.lit(True))
        )
        init_df.write.format("delta").mode("overwrite").save(target_path)
        logger.info("Initialized SCD2 dim_asset (%d rows)", init_df.count())
        return

    # Các lần chạy sau: thực hiện SCD2 Merge (Close old + Insert new)
    target_dt = DeltaTable.forPath(spark, target_path)
    target_current_df = (
        target_dt.toDF()
        .filter(F.col("is_current") == True)
        .select("symbol", F.col("row_hash").alias("target_hash"))
    )

    changes_df = (
        staged_df.alias("s")
        .join(target_current_df.alias("t"), on="symbol", how="left")
        .filter(F.col("t.target_hash").isNull() | (F.col("s.row_hash") != F.col("t.target_hash")))
        .select("s.*")
    )

    if changes_df.isEmpty():
        logger.info("No SCD2 changes detected for dim_asset.")
        return

    existing_symbols = [r["symbol"] for r in target_current_df.select("symbol").collect()]

    rows_to_expire = changes_df.filter(F.col("symbol").isin(existing_symbols)).withColumn("merge_key", F.col("symbol"))
    rows_to_insert = changes_df.withColumn("merge_key", F.lit(None).cast("string"))
    upsert_df = rows_to_expire.unionByName(rows_to_insert)

    (
        target_dt.alias("t")
        .merge(
            upsert_df.alias("s"),
            "t.symbol = s.merge_key AND t.is_current = true",
        )
        .whenMatchedUpdate(
            set={
                "is_current": "false",
                "effective_to": "current_date()",
            }
        )
        .whenNotMatchedInsert(
            values={
                "asset_key": "sha2(concat_ws('||', s.symbol, cast(current_date() as string)), 256)",
                "symbol": "s.symbol",
                "exchange": "s.exchange",
                "sector": "s.sector",
                "portfolio_name": "s.portfolio_name",
                "row_hash": "s.row_hash",
                "effective_from": "current_date()",
                "effective_to": "null",
                "is_current": "true",
            }
        )
        .execute()
    )
    logger.info("Applied SCD2 MERGE to dim_asset (%d changed/new symbols).", changes_df.count())


def build_dim_portfolio(spark) -> None:
    portfolio_data = [
        (1, "Core Holdings", "Medium", "VND", "Long-term blue-chip holdings"),
        (2, "Growth Tech", "High", "VND", "High-growth technology and retail stocks"),
        (3, "Dividend", "Low", "VND", "Defensive dividend-paying stocks"),
    ]
    dim_portfolio = spark.createDataFrame(
        portfolio_data,
        ["portfolio_key", "portfolio_name", "risk_level", "currency", "description"],
    )
    dim_portfolio.write.format("delta").mode("overwrite").save(str(GOLD_PATH / "dim_portfolio"))
    logger.info("Saved dim_portfolio (%d rows)", dim_portfolio.count())


def build_dim_market_signal(spark) -> None:
    signal_data = [
        (1, "Strong Up", "> +2%", "Significant daily gain"),
        (2, "Up", "0% to +2%", "Moderate daily gain"),
        (3, "Sideway", "0%", "Flat or no prior close"),
        (4, "Down", "-2% to 0%", "Moderate daily decline"),
        (5, "Strong Down", "< -2%", "Significant daily decline"),
    ]
    dim_signal = spark.createDataFrame(
        signal_data,
        ["signal_key", "signal_name", "threshold_range", "description"],
    )
    dim_signal.write.format("delta").mode("overwrite").save(str(GOLD_PATH / "dim_market_signal"))
    logger.info("Saved dim_market_signal (%d rows)", dim_signal.count())


def build_dim_date(prices_df) -> None:
    dim_date = (
        prices_df.select("trade_date")
        .distinct()
        .withColumn("date_key", F.date_format("trade_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("trade_date"))
        .withColumn("quarter", F.quarter("trade_date"))
        .withColumn("month", F.month("trade_date"))
        .withColumn("day", F.dayofmonth("trade_date"))
        .withColumn("day_of_week", F.dayofweek("trade_date"))
        .withColumn("is_weekend", F.col("day_of_week").isin([1, 7]))
        .orderBy("trade_date")
    )
    dim_date.write.format("delta").mode("overwrite").save(str(GOLD_PATH / "dim_date"))
    logger.info("Saved dim_date (%d rows)", dim_date.count())


def build_fact_asset_daily(spark, prices_df) -> None:
    # 1. Tính các chỉ số kỹ thuật trên bảng giá (Window Functions)
    w_symbol_date = Window.partitionBy("symbol").orderBy("trade_date")
    w_7d = w_symbol_date.rowsBetween(-6, 0)
    w_30d = w_symbol_date.rowsBetween(-29, 0)

    price_metrics = (
        prices_df
        .withColumn("date_key", F.date_format("trade_date", "yyyyMMdd").cast("int"))
        .withColumn("prev_close", F.lag("close", 1).over(w_symbol_date))
        .withColumn(
            "daily_return_pct",
            F.when(
                F.col("prev_close").isNotNull() & (F.col("prev_close") > 0),
                F.round((F.col("close") - F.col("prev_close")) / F.col("prev_close") * 100, 2),
            ).otherwise(F.lit(None)),
        )
        .withColumn("ma_7d", F.round(F.avg("close").over(w_7d), 2))
        .withColumn("ma_30d", F.round(F.avg("close").over(w_30d), 2))
        .withColumn(
            "signal_key",
            F.when(F.col("daily_return_pct") > 2, 1)
            .when(F.col("daily_return_pct") > 0, 2)
            .when((F.col("daily_return_pct") == 0) | F.col("daily_return_pct").isNull(), 3)
            .when(F.col("daily_return_pct") >= -2, 4)
            .otherwise(5),
        )
    )

    # 2. Pre-aggregate số lượng tin tức về grain (symbol, trade_date)
    news_df = spark.read.format("delta").load(str(SILVER_PATH / "news_articles"))
    news_agg = (
        news_df
        .filter(F.col("mentioned_symbol") != "")
        .groupBy(F.col("news_date").alias("trade_date"), F.col("mentioned_symbol").alias("symbol"))
        .agg(F.count("*").alias("news_mention_count"))
    )

    # 3. Tính vị thế danh mục lũy kế theo ngày (running holding qty & avg cost)
    portfolio_df = spark.read.format("delta").load(str(SILVER_PATH / "portfolio_transactions"))
    tx_signed = (
        portfolio_df
        .withColumn("signed_qty", F.when(F.col("action") == "BUY", F.col("quantity")).otherwise(-F.col("quantity")))
        .withColumn("tx_cost", F.col("signed_qty") * F.col("price"))
        .groupBy("symbol", "tx_date")
        .agg(
            F.sum("signed_qty").alias("day_qty"),
            F.sum("tx_cost").alias("day_cost"),
        )
    )

    # 4. Ánh xạ portfolio_key từ dim_asset (bản ghi hiện hành) + dim_portfolio
    dim_asset = (
        spark.read.format("delta").load(str(GOLD_PATH / "dim_asset"))
        .filter(F.col("is_current") == True)
        .select("symbol", "portfolio_name")
    )
    dim_portfolio = (
        spark.read.format("delta").load(str(GOLD_PATH / "dim_portfolio"))
        .select("portfolio_key", "portfolio_name")
    )
    asset_portfolio = dim_asset.join(dim_portfolio, on="portfolio_name", how="left").select("symbol", "portfolio_key")

    # 5. Ghép tất cả vào Fact duy nhất: fact_asset_daily
    fact_df = (
        price_metrics
        .join(news_agg, on=["symbol", "trade_date"], how="left")
        .join(tx_signed.withColumnRenamed("tx_date", "trade_date"), on=["symbol", "trade_date"], how="left")
        .join(asset_portfolio, on="symbol", how="left")
        .withColumn("news_mention_count", F.coalesce(F.col("news_mention_count"), F.lit(0)))
        .withColumn("day_qty", F.coalesce(F.col("day_qty"), F.lit(0)))
        .withColumn("day_cost", F.coalesce(F.col("day_cost"), F.lit(0.0)))
        .withColumn("holding_qty", F.sum("day_qty").over(w_symbol_date))
        .withColumn("cumulative_cost", F.sum("day_cost").over(w_symbol_date))
        .withColumn(
            "avg_cost",
            F.when(F.col("holding_qty") > 0, F.round(F.col("cumulative_cost") / F.col("holding_qty"), 2)).otherwise(F.lit(0.0)),
        )
        .withColumn("market_value", F.round(F.col("holding_qty") * F.col("close"), 2))
        .withColumn("unrealized_pnl", F.round(F.col("market_value") - F.col("cumulative_cost"), 2))
        .select(
            "date_key",
            "trade_date",
            "symbol",
            "portfolio_key",
            "signal_key",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "prev_close",
            "daily_return_pct",
            "ma_7d",
            "ma_30d",
            "news_mention_count",
            "holding_qty",
            "avg_cost",
            "market_value",
            "unrealized_pnl",
        )
    )

    target_path = str((GOLD_PATH / "fact_asset_daily").resolve())
    (
        fact_df
        .withColumn("year_month", F.date_format("trade_date", "yyyy-MM"))
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("year_month")
        .save(target_path)
    )

    # Tối ưu kích thước file Parquet (compaction) & sắp xếp vật lý (Z-ORDER)
    spark.sql(f"OPTIMIZE delta.`{target_path}` ZORDER BY (symbol, trade_date)")
    logger.info("Optimized fact_asset_daily with partitionBy(year_month) and ZORDER BY(symbol, trade_date)")


def run_silver_to_gold() -> None:
    spark = get_spark_session("SilverToGold")
    try:
        prices_df = spark.read.format("delta").load(str(SILVER_PATH / "market_prices"))
        build_dim_asset_scd2(spark)
        build_dim_portfolio(spark)
        build_dim_market_signal(spark)
        build_dim_date(prices_df)
        build_fact_asset_daily(spark, prices_df)
    finally:
        spark.stop()


if __name__ == "__main__":
    run_silver_to_gold()
