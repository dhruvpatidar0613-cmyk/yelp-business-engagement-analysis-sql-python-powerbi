"""Automated schema optimization ETL/ELT pipeline structuring raw Yelp tables with primary keys, foreign keys, and B-tree indexes."""

# 1. Import Libraries
import os
import logging
import pandas as pd
from dotenv import load_dotenv
from urllib.parse import quote_plus
from sqlalchemy import create_engine, text

# 2. Setup Logging
os.makedirs('logs', exist_ok=True)
logging.basicConfig(
    filename='logs/optimize_schema.log',
    level=logging.INFO,
    format='%(asctime)s - %(message)s',
    force=True
)

# 3. Database Engine
load_dotenv('mysql.env')
engine = create_engine(
    f"mysql+pymysql://root:{quote_plus(os.getenv('MYSQL_PASSWORD'))}@localhost:3306/yelp_business_analysis"
)

# 4. count queries for all tables to verify row counts before and after optimization
COUNT_QUERY = """
SELECT 'business' AS table_name, COUNT(*) AS row_count FROM business
UNION ALL
SELECT 'user', COUNT(*) FROM user
UNION ALL
SELECT 'review', COUNT(*) FROM review
UNION ALL
SELECT 'tip', COUNT(*) FROM tip
UNION ALL
SELECT 'checkin', COUNT(*) FROM checkin;
"""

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
    """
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
    """
]

# 7. Verification Function
def verify_counts():
    """Prints row counts for all Yelp tables."""
    print(pd.read_sql(COUNT_QUERY, engine).to_string(index=False))

# 8. Add Indexes function
def add_indexes():
    """Converts IDs to VARCHAR(25) and adds primary keys and indexes."""
    with engine.begin() as conn:
        for query in INDEX_QUERIES:
            conn.execute(text(query))

# 9. Add Foreign Keys function
def add_foreign_keys():
    """Adds foreign key constraints across child tables."""
    with engine.begin() as conn:
        for query in FK_QUERIES:
            try:
                conn.execute(text(query))
            except Exception as e:
                logging.warning(f"Skipped FK: {e}")

# 10. Main Execution
if __name__ == '__main__':
    verify_counts()
    add_indexes()
    add_foreign_keys()
    print("Optimization complete!")