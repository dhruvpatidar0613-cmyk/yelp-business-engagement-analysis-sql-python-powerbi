"""Automated BI data mart export ETL/ELT pipeline aggregating 7M+ Yelp records into lightweight Power BI summary tables."""

# ---------------------------------------------------------
# 1. Import Libraries
# ---------------------------------------------------------
import os
import logging
import pandas as pd
from dotenv import load_dotenv
from urllib.parse import quote_plus
from sqlalchemy import create_engine, text

# ---------------------------------------------------------
# 2. Setup Logging & Output Directory
# ---------------------------------------------------------
os.makedirs("logs", exist_ok=True)
os.makedirs("data/powerbi", exist_ok=True)

logging.basicConfig(
    filename="logs/export_powerbi_data.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filemode="a",
)

# ---------------------------------------------------------
# 3. Database Connection (mysql.env)
# ---------------------------------------------------------
load_dotenv("mysql.env")
password = quote_plus(os.getenv("MYSQL_PASSWORD"))

engine = create_engine(
    f"mysql+pymysql://root:{password}@localhost:3306/yelp_business_analysis"
)

print("MYSQL connection ready")

with engine.connect() as conn:
    print("Connection test:", conn.execute(text("SELECT 1")).fetchone())


def ensure_target_business_table(conn):
    """Ensure indexed lookup table of 35,004 open restaurants exists."""
    logging.info("Ensuring temp_target_biz lookup table is populated...")
    conn.execute(text("DROP TABLE IF EXISTS temp_target_biz;"))
    conn.execute(
        text(
            """
            CREATE TABLE temp_target_biz (
                business_id VARCHAR(22) NOT NULL,
                stars FLOAT,
                rating_category VARCHAR(20),
                PRIMARY KEY (business_id(22))
            )
            SELECT
                business_id,
                stars,
                CASE
                    WHEN stars >= 4.0 THEN 'High (4.0-5.0)'
                    WHEN stars >= 3.0 THEN 'Medium (3.0-3.9)'
                    ELSE 'Low (<3.0)'
                END AS rating_category
            FROM business
            WHERE is_open = 1
              AND categories LIKE '%Restaurants%';
            """
        )
    )
    conn.commit()
    logging.info("temp_target_biz created successfully.")


def export_tables():
    with engine.connect() as conn:
        ensure_target_business_table(conn)

    # ---------------------------------------------------------
    # 4. Export 1: restaurant_summary.csv (~35,004 rows)
    # ---------------------------------------------------------
    logging.info("Exporting restaurant_summary.csv...")
    query_restaurant = """
    WITH checkin_agg AS (
        SELECT
            c.business_id,
            SUM(LENGTH(c.date) - LENGTH(REPLACE(c.date, ',', '')) + 1) AS checkin_count
        FROM checkin c
        INNER JOIN temp_target_biz t ON c.business_id = t.business_id
        GROUP BY c.business_id
    ),
    tip_agg AS (
        SELECT
            tp.business_id,
            COUNT(*) AS tip_count
        FROM tip tp
        INNER JOIN temp_target_biz t ON tp.business_id = t.business_id
        GROUP BY tp.business_id
    )
    SELECT
        b.business_id,
        b.name,
        b.city,
        b.state,
        b.latitude,
        b.longitude,
        b.stars,
        b.review_count,
        COALESCE(c.checkin_count, 0) AS checkin_count,
        COALESCE(tp.tip_count, 0) AS tip_count,
        ROUND(
            (b.stars * 20) * 0.50
            + (LEAST(LOG10(b.review_count + 1) / 3.5, 1) * 100) * 0.30
            + (LEAST(LOG10(COALESCE(c.checkin_count, 0) + COALESCE(tp.tip_count, 0) + 1) / 3.5, 1) * 100) * 0.20,
            2
        ) AS success_score,
        t.rating_category
    FROM business b
    INNER JOIN temp_target_biz t ON b.business_id = t.business_id
    LEFT JOIN checkin_agg c ON b.business_id = c.business_id
    LEFT JOIN tip_agg tp ON b.business_id = tp.business_id;
    """
    df_rest = pd.read_sql(text(query_restaurant), engine)
    df_rest.to_csv("data/powerbi/restaurant_summary.csv", index=False)
    logging.info(f"Saved restaurant_summary.csv ({len(df_rest):,} rows)")
    print(f"[1/4] restaurant_summary.csv exported -> {len(df_rest):,} rows")

    # ---------------------------------------------------------
    # 5. Export 2: monthly_engagement.csv
    # ---------------------------------------------------------
    logging.info("Exporting monthly_engagement.csv...")
    query_monthly = """
    WITH monthly_reviews AS (
        SELECT
            DATE_FORMAT(r.date, '%Y-%m') AS year_month_str,
            t.rating_category,
            COUNT(*) AS review_count,
            ROUND(AVG(r.stars), 2) AS avg_review_stars
        FROM review r
        INNER JOIN temp_target_biz t ON r.business_id = t.business_id
        GROUP BY DATE_FORMAT(r.date, '%Y-%m'), t.rating_category
    ),
    monthly_tips AS (
        SELECT
            DATE_FORMAT(tp.date, '%Y-%m') AS year_month_str,
            t.rating_category,
            COUNT(*) AS tip_count
        FROM tip tp
        INNER JOIN temp_target_biz t ON tp.business_id = t.business_id
        GROUP BY DATE_FORMAT(tp.date, '%Y-%m'), t.rating_category
    )
    SELECT
        r.year_month_str AS `year_month`,
        CONCAT(r.year_month_str, '-01') AS month_date,
        r.rating_category,
        r.review_count,
        COALESCE(tp.tip_count, 0) AS tip_count,
        r.avg_review_stars
    FROM monthly_reviews r
    LEFT JOIN monthly_tips tp
        ON r.year_month_str = tp.year_month_str
       AND r.rating_category = tp.rating_category
    ORDER BY r.year_month_str, r.rating_category;
    """
    df_monthly = pd.read_sql(text(query_monthly), engine)
    df_monthly.to_csv("data/powerbi/monthly_engagement.csv", index=False)
    logging.info(f"Saved monthly_engagement.csv ({len(df_monthly):,} rows)")
    print(f"[2/4] monthly_engagement.csv exported -> {len(df_monthly):,} rows")

    # ---------------------------------------------------------
    # 6. Export 3: hourly_engagement.csv (Hours 0-23 UTC)
    # ---------------------------------------------------------
    logging.info("Exporting hourly_engagement.csv...")
    query_hourly = """
    WITH hours AS (
        SELECT 0 AS hour_utc UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3
        UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7
        UNION ALL SELECT 8 UNION ALL SELECT 9 UNION ALL SELECT 10 UNION ALL SELECT 11
        UNION ALL SELECT 12 UNION ALL SELECT 13 UNION ALL SELECT 14 UNION ALL SELECT 15
        UNION ALL SELECT 16 UNION ALL SELECT 17 UNION ALL SELECT 18 UNION ALL SELECT 19
        UNION ALL SELECT 20 UNION ALL SELECT 21 UNION ALL SELECT 22 UNION ALL SELECT 23
    ),
    rev_hr AS (
        SELECT HOUR(r.date) AS hr, COUNT(*) AS review_count
        FROM review r
        INNER JOIN temp_target_biz t ON r.business_id = t.business_id
        GROUP BY HOUR(r.date)
    ),
    tip_hr AS (
        SELECT HOUR(tp.date) AS hr, COUNT(*) AS tip_count
        FROM tip tp
        INNER JOIN temp_target_biz t ON tp.business_id = t.business_id
        GROUP BY HOUR(tp.date)
    ),
    chk_hr AS (
        SELECT
            CAST(SUBSTRING(TRIM(jt.chk_dt), 12, 2) AS UNSIGNED) AS hr,
            COUNT(*) AS checkin_count
        FROM checkin c
        INNER JOIN temp_target_biz t ON c.business_id = t.business_id
        JOIN JSON_TABLE(
            CONCAT('["', REPLACE(c.date, ', ', '","'), '"]'),
            '$[*]' COLUMNS (chk_dt VARCHAR(25) PATH '$')
        ) jt
        GROUP BY hr
    )
    SELECT
        h.hour_utc,
        LPAD(h.hour_utc, 2, '0') AS hour_label,
        COALESCE(r.review_count, 0) AS review_count,
        COALESCE(tp.tip_count, 0) AS tip_count,
        COALESCE(ck.checkin_count, 0) AS checkin_count
    FROM hours h
    LEFT JOIN rev_hr r ON h.hour_utc = r.hr
    LEFT JOIN tip_hr tp ON h.hour_utc = tp.hr
    LEFT JOIN chk_hr ck ON h.hour_utc = ck.hr
    ORDER BY h.hour_utc;
    """
    df_hourly = pd.read_sql(text(query_hourly), engine)
    df_hourly.to_csv("data/powerbi/hourly_engagement.csv", index=False)
    logging.info(f"Saved hourly_engagement.csv ({len(df_hourly):,} rows)")
    print(f"[3/4] hourly_engagement.csv exported -> {len(df_hourly):,} rows")

    # ---------------------------------------------------------
    # 7. Export 4: elite_summary.csv
    # ---------------------------------------------------------
    logging.info("Exporting elite_summary.csv...")
    query_elite = """
    SELECT
        CASE
            WHEN elite IS NOT NULL AND TRIM(elite) <> '' THEN 'Elite'
            ELSE 'Not Elite'
        END AS user_tier,
        COUNT(*) AS user_count,
        ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS user_share_pct,
        SUM(review_count) AS total_reviews,
        ROUND(SUM(review_count) * 100.0 / SUM(SUM(review_count)) OVER (), 2) AS review_share_pct,
        ROUND(AVG(review_count), 2) AS avg_reviews_per_user,
        ROUND(AVG(average_stars), 2) AS avg_rating_given
    FROM user
    GROUP BY user_tier
    ORDER BY user_tier;
    """
    df_elite = pd.read_sql(text(query_elite), engine)
    df_elite.to_csv("data/powerbi/elite_summary.csv", index=False)
    logging.info(f"Saved elite_summary.csv ({len(df_elite):,} rows)")
    print(f"[4/4] elite_summary.csv exported -> {len(df_elite):,} rows")

    logging.info("All 4 Power BI CSVs exported successfully.")
    print("\nDone! All 4 files saved in data/powerbi/.")


if __name__ == "__main__":
    export_tables()
