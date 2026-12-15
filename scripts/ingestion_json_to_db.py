"""Automated chunked ETL/ELT ingestion pipeline for loading raw Yelp JSON datasets into MySQL."""

# 1. Import Libraries
import os
import time
import logging
import pandas as pd
from dotenv import load_dotenv
from urllib.parse import quote_plus
from sqlalchemy import create_engine, text
from sqlalchemy.dialects.mysql import LONGTEXT

# 2. Setup Logging
os.makedirs("logs", exist_ok=True)
logging.basicConfig(
    filename="logs/ingestion_json_to_db.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filemode="a",
    force=True,
)

data_path = "/Users/apple/Downloads/data"

# 3. Database Engine
load_dotenv("mysql.env")
raw_password = os.getenv("MYSQL_PASSWORD")
if not raw_password:
    raise ValueError("MYSQL_PASSWORD is not set in mysql.env")

password = quote_plus(raw_password)
engine = create_engine(
    f"mysql+pymysql://root:{password}@localhost:3306/yelp_business_analysis"
)

logging.info("MYSQL connection ready")
print("MYSQL connection ready")

with engine.connect() as conn:
    print("Connection test:", conn.execute(text("SELECT 1")).fetchone())


# 4. Ingest DataFrame into Database Function
def ingest_json_to_db(df, table_name, engine, mode="replace"):
    """Converts nested dicts/lists to strings, maps text columns to LONGTEXT, and ingests DataFrame into MySQL."""
    for col in df.columns:
        if df[col].apply(lambda x: isinstance(x, (dict, list))).any():
            df[col] = df[col].astype(str)

    # Map all string columns to LONGTEXT so friends, text, attributes, or checkin dates never overflow
    dtype_map = {col: LONGTEXT for col in df.select_dtypes(include=["object", "string"]).columns}
    df.to_sql(
        table_name,
        con=engine,
        if_exists=mode,
        index=False,
        dtype=dtype_map,
        chunksize=10000,
    )


# 5. Post-Load Reconciliation Check
def reconcile_table(table_name: str, expected_rows: int) -> None:
    """Verify MySQL table row count matches total rows read across JSON chunks."""
    with engine.connect() as conn:
        actual_rows = int(
            conn.execute(text(f"SELECT COUNT(*) FROM `{table_name}`")).scalar_one()
        )

    diff = actual_rows - expected_rows
    logging.info(
        f"Reconcile [{table_name}]: expected={expected_rows:,} | actual_db={actual_rows:,} | diff={diff:+,}"
    )
    assert expected_rows > 0, f"No rows read from JSON source for table '{table_name}'!"
    assert actual_rows == expected_rows, (
        f"Ingestion reconciliation failed for '{table_name}'! Expected={expected_rows:,}, Actual={actual_rows:,}, Diff={diff:+,}"
    )
    logging.info(f"Reconciliation PASSED for '{table_name}': {actual_rows:,} rows verified.")
    print(f"Reconciliation PASSED [{table_name}]: {actual_rows:,} rows")


# 6. Load Raw JSON Data and Ingest into Database
def load_raw_data():
    """Reads JSON files in 100k-row chunks to avoid RAM crashes, ingests into MySQL, and reconciles counts."""
    start = time.time()
    json_files = sorted(f for f in os.listdir(data_path) if f.endswith(".json"))

    for file in json_files:
        table_name = file[:-5]
        file_start = time.time()
        total_chunk_rows = 0

        logging.info(f"INSERTING {file} into table '{table_name}'...")
        print(f"\nIngesting {file} -> {table_name}...")

        chunks = pd.read_json(
            os.path.join(data_path, file), lines=True, chunksize=100000
        )
        for i, chunk in enumerate(chunks):
            mode = "replace" if i == 0 else "append"
            ingest_json_to_db(chunk, table_name, engine, mode=mode)
            total_chunk_rows += len(chunk)
            logging.info(
                f"{table_name}: chunk {i + 1} inserted ({len(chunk):,} rows; cumulative={total_chunk_rows:,})"
            )

        reconcile_table(table_name, total_chunk_rows)
        file_elapsed = (time.time() - file_start) / 60
        logging.info(f"Finished {table_name} in {file_elapsed:.2f} minutes.")

    end = time.time()
    total_time = (end - start) / 60
    logging.info("-----------Ingestion & reconciliation complete----------")
    logging.info(f"Total Time Taken: {total_time:.2f} minutes")
    print(f"\nDone! All {len(json_files)} JSON files ingested and verified in {total_time:.2f} minutes.")


# 7. Main Execution
if __name__ == "__main__":
    load_raw_data()