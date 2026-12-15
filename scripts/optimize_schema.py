"""Automated schema optimization ETL/ELT pipeline structuring raw Yelp tables with primary keys, foreign keys, and B-tree indexes."""

# 1. Import Libraries
import os
import time
import logging
import pandas as pd
from dotenv import load_dotenv
from urllib.parse import quote_plus
from sqlalchemy import create_engine, text

# 2. Setup Logging
os.makedirs("logs", exist_ok=True)
logging.basicConfig(
    filename="logs/optimize_schema.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    force=True,
)

# 3. Database Engine
load_dotenv("mysql.env")
mysql_password = os.getenv("MYSQL_PASSWORD")
if not mysql_password:
    raise ValueError("MYSQL_PASSWORD is not set in mysql.env")

engine = create_engine(
    f"mysql+pymysql://root:{quote_plus(mysql_password)}@localhost:3306/yelp_business_analysis"
)

TABLES = ["business", "user", "review", "tip", "checkin"]

# 4. Count query for all tables to verify row counts before and after optimization
COUNT_QUERY = text("""
SELECT 'business' AS table_name, COUNT(*) AS row_count FROM business
UNION ALL
SELECT 'user', COUNT(*) FROM user
UNION ALL
SELECT 'review', COUNT(*) FROM review
UNION ALL
SELECT 'tip', COUNT(*) FROM tip
UNION ALL
SELECT 'checkin', COUNT(*) FROM checkin;
""")

# 5. Index Queries for Primary Keys and Indexes
INDEX_QUERIES = [
    """
    -- 1. BUSINESS (Parent table)
    ALTER TABLE business
        MODIFY COLUMN business_id VARCHAR(25) NOT NULL,
        ADD PRIMARY KEY (business_id);
    """,
    """
    -- 2. USER (Parent table)
    ALTER TABLE user
        MODIFY COLUMN user_id VARCHAR(25) NOT NULL,
        ADD PRIMARY KEY (user_id);
    """,
    """
    -- 3. CHECKIN (1-to-1 with business)
    ALTER TABLE checkin
        MODIFY COLUMN business_id VARCHAR(25) NOT NULL,
        ADD PRIMARY KEY (business_id);
    """,
    """
    -- 4. TIP (Child of business & user)
    ALTER TABLE tip
        MODIFY COLUMN business_id VARCHAR(25) NOT NULL,
        MODIFY COLUMN user_id VARCHAR(25) NOT NULL,
        ADD INDEX idx_tip_business (business_id),
        ADD INDEX idx_tip_user (user_id);
    """,
    """
    -- 5. REVIEW (Largest table: ~7M rows)
    ALTER TABLE review
        MODIFY COLUMN review_id VARCHAR(25) NOT NULL,
        MODIFY COLUMN business_id VARCHAR(25) NOT NULL,
        MODIFY COLUMN user_id VARCHAR(25) NOT NULL,
        ADD PRIMARY KEY (review_id),
        ADD INDEX idx_review_business (business_id),
        ADD INDEX idx_review_user (user_id);
    """,
]

# 6. Foreign Key Queries for child tables referencing parent tables
FK_QUERIES = [
    """
    -- 1. CHECKIN -> BUSINESS
    ALTER TABLE checkin
        ADD CONSTRAINT fk_checkin_business
        FOREIGN KEY (business_id) REFERENCES business(business_id);
    """,
    """
    -- 2. TIP -> BUSINESS & USER
    ALTER TABLE tip
        ADD CONSTRAINT fk_tip_business
        FOREIGN KEY (business_id) REFERENCES business(business_id),
        ADD CONSTRAINT fk_tip_user
        FOREIGN KEY (user_id) REFERENCES user(user_id);
    """,
    """
    -- 3. REVIEW -> BUSINESS & USER
    ALTER TABLE review
        ADD CONSTRAINT fk_review_business
        FOREIGN KEY (business_id) REFERENCES business(business_id),
        ADD CONSTRAINT fk_review_user
        FOREIGN KEY (user_id) REFERENCES user(user_id);
    """,
]


# 7. Verification & Reconciliation Functions
def get_counts_df() -> pd.DataFrame:
    """Returns current row counts across all Yelp tables."""
    with engine.connect() as conn:
        df = pd.read_sql(COUNT_QUERY, conn)
    df["row_count"] = df["row_count"].astype(int)
    return df


def verify_counts(label: str = "Snapshot") -> dict[str, int]:
    """Logs and prints row counts for all Yelp tables; returns a table->count map."""
    df = get_counts_df()
    counts = dict(zip(df["table_name"], df["row_count"]))
    logging.info(f"[{label}] Row counts: {counts}")
    print(f"\n--- {label} Row Counts ---")
    print(df.to_string(index=False))
    return counts


def reconcile_counts(pre_counts: dict[str, int], post_counts: dict[str, int]) -> None:
    """Assert that every table retains its exact row count after schema optimization."""
    mismatches = []
    for tbl in TABLES:
        before = pre_counts.get(tbl, -1)
        after = post_counts.get(tbl, -1)
        diff = after - before
        logging.info(f"Reconciliation [{tbl}]: before={before:,} | after={after:,} | diff={diff:+,}")
        if before != after:
            mismatches.append((tbl, before, after, diff))

    assert not mismatches, (
        f"Row count reconciliation failed after schema optimization! Mismatches: {mismatches}"
    )
    logging.info("Reconciliation PASSED: All 5 Yelp tables match pre-optimization row counts.")
    print("\nReconciliation PASSED: All 5 Yelp tables retained 100% of rows.")


# 8. Add Indexes Function
def add_indexes() -> None:
    """Converts IDs to VARCHAR(25) and adds primary keys and indexes."""
    with engine.begin() as conn:
        for idx, query in enumerate(INDEX_QUERIES, start=1):
            try:
                logging.info(f"Applying index/PK batch {idx}/{len(INDEX_QUERIES)}...")
                conn.execute(text(query))
            except Exception as e:
                logging.warning(f"Skipped index/PK batch {idx} (may already exist): {e}")


# 9. Add Foreign Keys Function
def add_foreign_keys() -> None:
    """Adds foreign key constraints across child tables."""
    with engine.begin() as conn:
        for idx, query in enumerate(FK_QUERIES, start=1):
            try:
                logging.info(f"Applying foreign key batch {idx}/{len(FK_QUERIES)}...")
                conn.execute(text(query))
            except Exception as e:
                logging.warning(f"Skipped FK batch {idx}: {e}")


# 10. Main Execution
if __name__ == "__main__":
    start = time.time()
    logging.info("Starting Yelp schema optimization pipeline...")

    pre_counts = verify_counts("Pre-Optimization")
    add_indexes()
    add_foreign_keys()
    post_counts = verify_counts("Post-Optimization")
    reconcile_counts(pre_counts, post_counts)

    elapsed_min = (time.time() - start) / 60
    logging.info(f"Schema optimization completed in {elapsed_min:.2f} minutes.")
    print(f"Optimization complete in {elapsed_min:.2f} minutes!")
