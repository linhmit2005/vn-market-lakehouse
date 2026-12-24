from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
import logging
import os
import requests

def on_task_failure(context):
    """Gửi cảnh báo qua Telegram khi có task trong DAG bị fail sau khi hết retries."""
    ti = context["task_instance"]
    exception = context.get("exception")

    message = (
        f"🚨 *VN Market Lakehouse - Task FAILED*\n"
        f"• *DAG:* `{ti.dag_id}`\n"
        f"• *Task:* `{ti.task_id}`\n"
        f"• *Run ID:* `{ti.run_id}`\n"
        f"• *Error:* `{str(exception)[:300]}`\n"
        f"• *Log:* {ti.log_url}"
    )

    logging.error(message)

    bot_token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if bot_token and chat_id:
        try:
            requests.post(
                f"https://api.telegram.org/bot{bot_token}/sendMessage",
                json={
                    "chat_id": chat_id,
                    "text": message,
                    "parse_mode": "Markdown",
                },
                timeout=10,
            )
        except Exception as e:
            logging.warning("Không gửi được cảnh báo Telegram: %s", e)

default_args = {
    "owner": "linh_de",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="vn_market_lakehouse_pipeline",
    default_args=default_args,
    description="End-to-end VN Market Lakehouse: Ingestion -> Bronze -> Silver -> Gold (Delta) -> DuckDB Views",
    schedule_interval="0 18 * * 1-5",  # 18:00 từ thứ 2 đến thứ 6 (sau giờ đóng cửa HOSE)
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["lakehouse", "pyspark", "delta", "duckdb"],
) as dag:

    ingest_market = BashOperator(
        task_id="ingest_market_api",
        bash_command="cd /opt/airflow && python -m src.ingestion.ingest_market_api",
    )

    ingest_news = BashOperator(
        task_id="ingest_news_rss",
        bash_command="cd /opt/airflow && python -m src.ingestion.ingest_news_rss",
    )

    ingest_portfolio = BashOperator(
        task_id="ingest_portfolio_csv",
        bash_command="cd /opt/airflow && python -m src.ingestion.ingest_portfolio_csv",
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver_delta",
        bash_command="cd /opt/airflow && python -m src.spark_jobs.bronze_to_silver",
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold_star_schema",
        bash_command="cd /opt/airflow && python -m src.spark_jobs.silver_to_gold",
    )

    refresh_duckdb_views = BashOperator(
        task_id="refresh_duckdb_serving_views",
        bash_command="cd /opt/airflow && python -m src.serving.init_duckdb",
    )

    # Luồng chạy: 3 nguồn Ingestion song song -> Silver -> Gold -> DuckDB Views
    [ingest_market, ingest_news, ingest_portfolio] >> bronze_to_silver >> silver_to_gold >> refresh_duckdb_views
