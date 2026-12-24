import logging
import os
from datetime import datetime
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from src.spark_jobs.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

BASE_PATH = Path(os.getenv("LAKEHOUSE_BASE_PATH", "data"))
BRONZE_PATH = BASE_PATH / "bronze"
SILVER_PATH = BASE_PATH / "silver"
QUARANTINE_PATH = BRONZE_PATH / "quarantine"
MAX_ERROR_RATE = 0.10  # Chặn pipeline nếu > 10% bản ghi bị lỗi

MARKET_SCHEMA = StructType([
    StructField("time", StringType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), True),
    StructField("volume", LongType(), True),
    StructField("symbol", StringType(), True),
    StructField("ingested_at", StringType(), True),
])

SYMBOLS = ["FPT", "VCB", "HPG", "VNM", "MWG"]


def upsert_delta(spark, df, target_path: Path, merge_condition: str, partition_col: str | None = None) -> None:
    target_str = str(target_path)
    if DeltaTable.isDeltaTable(spark, target_str):
        delta_table = DeltaTable.forPath(spark, target_str)
        (
            delta_table.alias("target")
            .merge(df.alias("source"), merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info("Merged %d rows into Delta table %s", df.count(), target_str)
    else:
        writer = df.write.format("delta").mode("overwrite")
        if partition_col:
            writer = writer.partitionBy(partition_col)
        writer.save(target_str)
        logger.info("Created Delta table %s with %d rows", target_str, df.count())


def process_market_prices(spark, run_date: str) -> None:
    input_file = str(BRONZE_PATH / "market" / f"dt={run_date}" / "prices.json")
    raw_df = spark.read.option("multiline", "true").schema(MARKET_SCHEMA).json(input_file)

    transformed = (
        raw_df
        .withColumn("trade_date", F.to_date(F.col("time"), "yyyy-MM-dd"))
        .withColumn("symbol", F.upper(F.trim(F.col("symbol"))))
        .withColumn("ingested_at", F.to_timestamp(F.col("ingested_at")))
        .drop("time")
    )

    total_count = transformed.count()
    if total_count == 0:
        raise ValueError(f"DQ Gate FAILED: Bronze market_prices is empty for dt={run_date}!")

    # Gắn lý do lỗi chi tiết cho từng dòng (hợp lệ -> error_reason = NULL)
    validated_df = transformed.withColumn(
        "error_reason",
        F.when(F.col("symbol").isNull() | (F.col("symbol") == ""), F.lit("missing_symbol"))
        .when(F.col("trade_date").isNull(), F.lit("invalid_trade_date"))
        .when(F.col("close").isNull() | (F.col("close") <= 0), F.lit("invalid_close_price"))
        .when(F.col("volume").isNotNull() & (F.col("volume") < 0), F.lit("negative_volume"))
        .otherwise(F.lit(None)),
    )

    bad_df = (
        validated_df.filter(F.col("error_reason").isNotNull())
        .withColumn("rejected_at", F.current_timestamp())
    )
    bad_count = bad_df.count()
    if bad_count > 0:
        bad_df.write.format("parquet").mode("append").save(
            str(QUARANTINE_PATH / "market" / f"dt={run_date}")
        )
        logger.warning("Quarantined %d/%d invalid market rows", bad_count, total_count)

    # Data Quality Gate: chặn đẩy dữ liệu xấu lên Silver/Gold nếu tỷ lệ lỗi > 10%
    error_rate = bad_count / total_count
    if error_rate > MAX_ERROR_RATE:
        raise ValueError(
            f"DQ Gate FAILED: error_rate={error_rate:.2%} exceeds threshold {MAX_ERROR_RATE:.0%} "
            f"({bad_count}/{total_count} rows rejected)."
        )

    clean_df = (
        validated_df.filter(F.col("error_reason").isNull())
        .drop("error_reason")
        .dropDuplicates(["symbol", "trade_date"])
    )
    logger.info(
        "DQ Gate PASSED: %d valid rows, %d quarantined (error_rate=%.2f%%)",
        clean_df.count(), bad_count, error_rate * 100,
    )

    upsert_delta(
        spark,
        clean_df,
        SILVER_PATH / "market_prices",
        "target.symbol = source.symbol AND target.trade_date = source.trade_date",
        partition_col="trade_date",
    )


def process_news(spark, run_date: str) -> None:
    input_file = str(BRONZE_PATH / "news" / f"dt={run_date}" / "news.json")
    raw_df = spark.read.option("multiline", "true").json(input_file)

    symbol_pattern = "|".join(SYMBOLS)
    clean_df = (
        raw_df
        .filter(F.col("link").isNotNull() & (F.trim(F.col("link")) != ""))
        .withColumn("article_id", F.sha2(F.col("link"), 256))
        .withColumn("title", F.trim(F.col("title")))
        .withColumn("summary_clean", F.trim(F.regexp_replace(F.coalesce(F.col("summary"), F.lit("")), "<[^>]+>", "")))
        .withColumn("mentioned_symbol", F.regexp_extract(F.concat_ws(" ", F.col("title"), F.col("summary_clean")), f"\\b({symbol_pattern})\\b", 1))
        .withColumn("news_date", F.lit(run_date).cast("date"))
        .withColumn("ingested_at", F.to_timestamp(F.col("ingested_at")))
        .select("article_id", "news_date", "source", "title", "link", "summary_clean", "mentioned_symbol", "published", "ingested_at")
        .dropDuplicates(["article_id"])
    )

    upsert_delta(
        spark,
        clean_df,
        SILVER_PATH / "news_articles",
        "target.article_id = source.article_id",
        partition_col="news_date",
    )


def process_portfolio(spark) -> None:
    input_file = str(BRONZE_PATH / "portfolio" / "transactions.csv")
    raw_df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_file)

    clean_df = (
        raw_df
        .withColumn("tx_date", F.to_date(F.col("tx_date"), "yyyy-MM-dd"))
        .withColumn("symbol", F.upper(F.trim(F.col("symbol"))))
        .withColumn("action", F.upper(F.trim(F.col("action"))))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("price", F.col("price").cast("double"))
        .filter(F.col("tx_id").isNotNull() & (F.col("quantity") > 0) & (F.col("price") > 0))
        .dropDuplicates(["tx_id"])
    )

    upsert_delta(
        spark,
        clean_df,
        SILVER_PATH / "portfolio_transactions",
        "target.tx_id = source.tx_id",
    )


def run_bronze_to_silver(run_date: str | None = None) -> None:
    if run_date is None:
        run_date = datetime.now().strftime("%Y-%m-%d")

    spark = get_spark_session("BronzeToSilver")
    try:
        process_market_prices(spark, run_date)
        process_news(spark, run_date)
        process_portfolio(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    run_bronze_to_silver()
