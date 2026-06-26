"""
dagster_pipeline/pipeline.py

Dagster pipeline for the Medical Telegram Data Platform
"""

import os
import subprocess
import sys
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    AssetIn,
    Definitions,
    ScheduleDefinition,
    asset,
    define_asset_job,
)

# Project paths
PROJECT_ROOT = Path(__file__).parent.parent
SCRAPER_PATH = PROJECT_ROOT / "src" / "scraper.py"
YOLO_PATH = PROJECT_ROOT / "src" / "yolo_detect.py"
DBT_PATH = PROJECT_ROOT / "medical_warehouse"
VENV_PYTHON = PROJECT_ROOT / "venv" / "Scripts" / "python.exe"
DBT_CMD = PROJECT_ROOT / "venv" / "Scripts" / "dbt.exe"

# Fallbacks
if not VENV_PYTHON.exists():
    VENV_PYTHON = Path(sys.executable)
if not DBT_CMD.exists():
    DBT_CMD = PROJECT_ROOT / "venv" / "Scripts" / "dbt"

@asset
def scrape_telegram_data(context: AssetExecutionContext):
    """Asset 1: Scrape data from Telegram channels"""
    context.log.info("Starting Telegram scraper...")
    
    if not SCRAPER_PATH.exists():
        context.log.error(f"Scraper not found at {SCRAPER_PATH}")
        return "FAILED"
    
    try:
        result = subprocess.run(
            [str(VENV_PYTHON), str(SCRAPER_PATH)],
            capture_output=True,
            text=True,
            check=True,
            cwd=str(PROJECT_ROOT),
            timeout=300  # 5 minutes timeout
        )
        context.log.info(f"Scraper output: {result.stdout}")
        context.log.info("✅ Scraping completed!")
        return "SUCCESS"
    except subprocess.TimeoutExpired:
        context.log.error("❌ Scraping timed out after 5 minutes")
        return "FAILED"
    except subprocess.CalledProcessError as e:
        context.log.error(f"❌ Scraping failed: {e.stderr}")
        return "FAILED"

@asset(
    ins={"scrape_telegram_data": AssetIn(key="scrape_telegram_data")}
)
def load_raw_to_postgres(context: AssetExecutionContext, scrape_telegram_data):
    """Asset 2: Load scraped data into PostgreSQL"""
    context.log.info("Loading data to PostgreSQL...")
    
    if scrape_telegram_data != "SUCCESS":
        context.log.warning("Scraping did not succeed, but continuing...")
    
    try:
        import json
        import pandas as pd
        from sqlalchemy import create_engine, text
        
        engine = create_engine("postgresql://postgres:postgres@localhost:5432/medical_warehouse")
        
        data_path = PROJECT_ROOT / "data" / "raw" / "telegram_messages"
        all_messages = []
        for json_file in data_path.glob("**/*.json"):
            with open(json_file, 'r', encoding='utf-8') as f:
                data = json.load(f)
                all_messages.extend(data)
        
        if not all_messages:
            context.log.warning("No messages found to load")
            return "SKIPPED"
        
        df = pd.DataFrame(all_messages)
        df['message_date'] = pd.to_datetime(df['message_date'])
        df['message_text'] = df['message_text'].fillna('')
        df['image_path'] = df['image_path'].fillna('')
        
        with engine.connect() as conn:
            conn.execute(text("CREATE SCHEMA IF NOT EXISTS raw"))
            conn.commit()
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS raw.telegram_messages (
                    message_id BIGINT,
                    channel_name VARCHAR(100),
                    message_date TIMESTAMP,
                    message_text TEXT,
                    has_media BOOLEAN,
                    views INT,
                    forwards INT,
                    image_path TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """))
            conn.commit()
        
        df.to_sql('telegram_messages', engine, schema='raw', if_exists='replace', index=False)
        context.log.info(f"✅ Loaded {len(df)} records into raw.telegram_messages")
        return "SUCCESS"
        
    except Exception as e:
        context.log.error(f"❌ Load failed: {e}")
        return "FAILED"

@asset(
    ins={"load_raw_to_postgres": AssetIn(key="load_raw_to_postgres")}
)
def run_dbt_transformations(context: AssetExecutionContext, load_raw_to_postgres):
    """Asset 3: Run dbt transformations"""
    context.log.info("Running dbt transformations...")
    
    if load_raw_to_postgres != "SUCCESS":
        context.log.warning("Data load did not succeed, but continuing...")
    
    if not DBT_CMD.exists():
        context.log.error(f"dbt not found at {DBT_CMD}")
        return "FAILED"
    
    try:
        result = subprocess.run(
            [str(DBT_CMD), "run"],
            capture_output=True,
            text=True,
            check=True,
            cwd=str(DBT_PATH),
            timeout=300
        )
        context.log.info(f"dbt output: {result.stdout}")
        context.log.info("✅ dbt transformations completed!")
        return "SUCCESS"
    except subprocess.TimeoutExpired:
        context.log.error("❌ dbt timed out after 5 minutes")
        return "FAILED"
    except subprocess.CalledProcessError as e:
        context.log.error(f"❌ dbt failed: {e.stderr}")
        return "FAILED"

@asset(
    ins={"run_dbt_transformations": AssetIn(key="run_dbt_transformations")}
)
def run_yolo_enrichment(context: AssetExecutionContext, run_dbt_transformations):
    """Asset 4: Run YOLO object detection"""
    context.log.info("Running YOLO enrichment...")
    
    if run_dbt_transformations != "SUCCESS":
        context.log.warning("dbt did not succeed, but continuing...")
    
    if not YOLO_PATH.exists():
        context.log.error(f"YOLO script not found at {YOLO_PATH}")
        return "FAILED"
    
    try:
        result = subprocess.run(
            [str(VENV_PYTHON), str(YOLO_PATH)],
            capture_output=True,
            text=True,
            check=True,
            cwd=str(PROJECT_ROOT),
            timeout=600  # YOLO may take longer
        )
        context.log.info(f"YOLO output: {result.stdout}")
        context.log.info("✅ YOLO enrichment completed!")
        return "SUCCESS"
    except subprocess.TimeoutExpired:
        context.log.error("❌ YOLO timed out after 10 minutes")
        return "FAILED"
    except subprocess.CalledProcessError as e:
        context.log.error(f"❌ YOLO failed: {e.stderr}")
        return "FAILED"

# Define the job with dependencies
full_pipeline = define_asset_job(
    name="full_pipeline",
    selection=[
        scrape_telegram_data,
        load_raw_to_postgres,
        run_dbt_transformations,
        run_yolo_enrichment,
    ],
)

# Daily schedule
daily_schedule = ScheduleDefinition(
    name="daily_pipeline_schedule",
    cron_schedule="0 6 * * *",
    job=full_pipeline,
    execution_timezone="UTC",
)

# Definitions
defs = Definitions(
    assets=[
        scrape_telegram_data,
        load_raw_to_postgres,
        run_dbt_transformations,
        run_yolo_enrichment,
    ],
    schedules=[daily_schedule],
    jobs=[full_pipeline],
)

if __name__ == "__main__":
    print("=" * 60)
    print("Medical Telegram Data Pipeline")
    print("=" * 60)
    print("To run with Dagster UI:")
    print("  dagster dev -f dagster_pipeline/pipeline.py")
    print("  Then open http://localhost:3000")
    print("=" * 60)