# Yelp Restaurant Success & Engagement Analysis

Analyzing restaurant success, customer engagement dynamics, and Yelp Elite influence across 7M+ records using SQL, Python, and Power BI.


## 📌 Table of Contents

- [Overview](#overview)
- [Business Problem](#business-problem)
- [Dataset](#dataset)
- [Tools & Technologies](#tools--technologies)
- [Project Structure](#project-structure)
- [Data Cleaning & Preparation](#data-cleaning--preparation)
- [Exploratory Data Analysis (EDA)](#exploratory-data-analysis-eda)
- [Research Questions & Key Findings](#research-questions--key-findings)
- [Dashboard](#dashboard)
- [Final Recommendations](#final-recommendations)
- [How to Run This Project](#how-to-run-this-project)
- [Author & Contact](#author--contact)

---
## Overview

This project evaluates restaurant performance and diner engagement across 35,004 open Yelp restaurants (2017–2022) to uncover what drives high ratings, review volume, and sustained customer interaction. An end-to-end ETL/ELT pipeline was built using MySQL for chunked ingestion and relational indexing, Python for statistical and temporal modeling, and Power BI for interactive KPI reporting.

---
## Business Problem

Restaurant operators and hospitality groups need data-backed strategies to convert foot traffic into sustained digital reputation. This project aims to:
- Measure how reviews, check-ins, and tips interact across star-rating tiers
- Quantify the disproportionate review volume driven by Yelp Elite members
- Identify high-performing metropolitan restaurant hubs for benchmarking and expansion
- Uncover 24-hour UTC engagement surges and multi-year seasonal trends (2017–2022)
- Build a composite `success_score` to rank top-performing restaurants

---
## Dataset

- 5 raw Yelp Open Dataset JSON files ingested into MySQL database `yelp_business_analysis` (`business`, `review`, `user`, `tip`, `checkin`)
- Relational schema optimized with primary keys, foreign keys, `JSON_TABLE` parsing, and B-tree indexes
- 4 pre-aggregated analytical data marts exported for Python and Power BI (`restaurant_summary.csv`, `hourly_engagement.csv`, `monthly_engagement.csv`, `elite_summary.csv`)

### Database Schema (ERD)

![Yelp Database ERD](images/yelp_database_erd.png)

---
## Tools & Technologies

- **SQL (MySQL):** Chunked ETL/ELT Ingestion, Primary/Foreign Keys, B-Tree Indexes, CTEs, `JSON_TABLE`
- **Python:** Pandas, NumPy, SQLAlchemy, PyMySQL, Matplotlib, Seaborn, Plotly, Statsmodels, SciPy
- **Power BI:** Interactive KPI Dashboard & Regional/Rating Slicers
- **Git & GitHub:** Version Control

---
## Project Structure

```
yelp-business-engagement-analysis-sql-python-powerbi/
│
├── README.md
├── .gitignore
├── requirements.txt
├── yelp_business_analysis_report.pdf
│
├── scripts/                          # Python ETL/ELT ingestion, schema optimization & export scripts
│   ├── ingestion_json_to_db.py
│   ├── optimize_schema.py
│   └── export_powerbi_data.py
│
├── notebooks/                        # Jupyter notebooks (static GitHub preview & interactive nbviewer)
│   ├── yelp_business_engagement_analysis_static.ipynb
│   └── yelp_business_engagement_analysis_interactive.ipynb
│
├── charts/                           # Exported analytical charts (PNGs)
│   ├── 01_rating_engagement_correlation.png
│   ├── 02_avg_engagement_by_rating.png
│   ├── 03_business_engagement_correlation.png
│   ├── 04_top_cities_success_map.png
│   ├── 05_engagement_over_time.png
│   ├── 06_tip_seasonal_decomposition.png
│   ├── 07_review_seasonal_decomposition.png
│   ├── 08_rating_seasonal_decomposition.png
│   ├── 09_sentiment_success_correlation.png
│   ├── 10_elite_vs_non_elite_engagement.png
│   └── 11_hourly_engagement_by_type.png
│
├── data/                             # Exported Power BI summary data marts
│   └── powerbi/
│       ├── restaurant_summary.csv
│       ├── monthly_engagement.csv
│       ├── hourly_engagement.csv
│       └── elite_summary.csv
│
├── dashboard/                        # Power BI dashboard file
│   └── yelp_dashboard.pbix
│
├── presentation/                     # Executive slide deck (PDF & editable PPTX)
│   ├── yelp_business_analysis_presentation.pdf
│   └── yelp_business_analysis_presentation.pptx
│
└── images/                           # Dashboard & Database ERD PNGs
    ├── yelp_database_erd.png
    └── yelp_dashboard.png
```

---
## Data Cleaning & Preparation

- Filtered Yelp businesses to retain **35,004 active (`is_open = 1`) restaurants** across major North American metro hubs (**34,987 modeled** with complete engagement metrics in Power BI).
- Engineered a 100-point composite `success_score` combining min-max scaled star ratings (40 pts) with $\log_{10}(x+1)$ normalized review, check-in, and useful vote counts (60 pts) to prevent mega-venue skew.
- Indexed foreign keys (`business_id`, `user_id`) and pre-aggregated hourly and monthly time-series tables in MySQL to accelerate downstream queries.

---
## Exploratory Data Analysis (EDA)

**Engagement Distribution & Rating Tiers:**
- Average portfolio rating: **3.52 stars** | Average reviews per venue: **104.14**
- Engagement peaks at the **4.0-star tier** (73.1 avg reviews, 125.9 check-ins, 10.3 tips) before tapering at 5.0 stars (niche/newer specialty spots)

**Correlation Analysis:**
- Venue-level cross-channel synergy ($n = 35,004$): `review ↔ checkin` ($r = 0.72$), `review ↔ tip` ($r = 0.76$), `checkin ↔ tip` ($r = 0.76$)
- Sentiment votes vs. `success_score`: `cool` ($r = 0.66$) and `useful` ($r = 0.64$) align strongly, whereas `funny` ($r = 0.45$) shows weaker association

**Temporal & Seasonal Patterns (2017–2022):**
- Bimodal 24-hour UTC surges at **lunch (17:00–18:00 UTC)** and **dinner (23:00–01:00 UTC)**, with post-meal reviews/tips lagging arrival check-ins by 1–2 hours
- Multiplicative seasonal decomposition confirms mid-year summer peaks, late-year troughs, and a sharp early-2020 COVID contraction followed by 2021 recovery

**Interactive & Static Notebooks:**
- **[Static Notebook (GitHub Preview)](notebooks/yelp_business_engagement_analysis_static.ipynb):** Renders all 11 charts natively on GitHub.
- **[Interactive Notebook (nbviewer)](https://nbviewer.org/github/dhruvpatidar0613-cmyk/yelp-business-engagement-analysis-sql-python-powerbi/blob/main/notebooks/yelp_business_engagement_analysis_interactive.ipynb):** Full interactive Plotly visualizations with hover tooltips, zoom, and filtering.

---
## Research Questions & Key Findings

1. **Optimal Rating Tier**: 4.0-star restaurants capture peak customer volume across reviews, check-ins, and tips
2. **Cross-Channel Synergy**: High-engagement venues grow across all channels simultaneously ($r = 0.72\text{–}0.76$ at venue level; tier aggregation inflates $r$ to $0.91\text{–}1.00$)
3. **Yelp Elite Impact**: Just **4.59% of users** (91,198 Elite accounts) generate **44.05% of all reviews** (20.48M), averaging **224.62 reviews** vs. **13.72** for non-Elite diners ($16.4\times$ output)
4. **Top Metro Hubs**: Philadelphia (42.6), Tampa (41.3), and New Orleans (41.1) lead top-10 volume cities in average `success_score`
5. **Post-Meal Lag Window**: Written reviews and tips peak **1–2 hours after** arrival check-ins
6. **Top Ranked Restaurants**: Led by **Blues City Deli (95.68)** alongside 4.5-star leaders including **Cochon Butcher**, **Commander's Palace**, and **Hattie B's Hot Chicken (95.00)**

---
## Dashboard

- **Power BI Dashboard** (`dashboard/yelp_dashboard.pbix`) features:
  - Headline KPI cards (`34,987` Open Restaurants, `3.52` Avg Stars, `104.14` Avg Reviews, `44.05%` Elite Share, `16:00–01:00` Peak UTC Window)
  - Dynamic **State** and **Rating Tier** slicers
  - 2017–2022 Longitudinal Sentiment Trends & 24-Hour UTC Engagement Wave
  - North America Geographic Hotspot Map & Top 10 High-Performing Restaurants Leaderboard

![Yelp Power BI Dashboard](images/yelp_dashboard.png)

| Deliverable | File Link |
| :--- | :--- |
| **Executive Report (PDF)** | [yelp_business_analysis_report.pdf](yelp_business_analysis_report.pdf) |
| **Presentation Deck (PDF)** | [yelp_business_analysis_presentation.pdf](presentation/yelp_business_analysis_presentation.pdf) |
| **Editable Slides (PPTX)** | [yelp_business_analysis_presentation.pptx](presentation/yelp_business_analysis_presentation.pptx) |

---
## Final Recommendations

- **Prioritize Review Volume & Response Speed**: Actively prompt detailed diner feedback and respond promptly, as review volume ($r = 0.70$) and `useful`/`cool` votes drive `success_score`
- **Cultivate Yelp Elite Advocates**: Host Elite tasting events and local community previews—4.59% of reviewers drive 44.05% of review volume
- **Trigger Post-Meal Review Prompts (1–2 Hour Lag)**: Time SMS/app review requests 1–2 hours after peak lunch (`17:00–18:00 UTC`) and dinner (`23:00–01:00 UTC`) check-ins
- **Align Promotions with Seasonality**: Launch summer menu campaigns to maximize mid-year surges and off-peak specials to soften late-year troughs
- **Benchmark High-Success Metro Hubs**: Model operations and expansion strategies on high-scoring culinary hubs like Philadelphia, Tampa, and New Orleans

---
## How to Run This Project

1. Clone the repository:
```bash
git clone [https://github.com/dhruvpatidar0613-cmyk/yelp-business-engagement-analysis-sql-python-powerbi.git](https://github.com/dhruvpatidar0613-cmyk/yelp-business-engagement-analysis-sql-python-powerbi.git)
```
2. Configure your local MySQL credentials in `mysql.env` (`DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME=yelp_business_analysis`) and install dependencies:
```bash
pip install -r requirements.txt
```
3. Ingest raw Yelp JSON files into MySQL (`data/`):
```bash
python scripts/ingestion_json_to_db.py
```
4. Apply primary keys, foreign keys, and B-tree indexes:
```bash
python scripts/optimize_schema.py
```
5. Export aggregated Power BI and Python data marts (`data/powerbi/`):
```bash
python scripts/export_powerbi_data.py
```
6. Open and run notebooks:
- `notebooks/yelp_business_engagement_analysis_static.ipynb`
- `notebooks/yelp_business_engagement_analysis_interactive.ipynb`

7. Open Power BI Dashboard:
- `dashboard/yelp_dashboard.pbix`

---
## Author & Contact

**Dhruv Patidar**  
Aspiring Data Analyst | SQL • Python • Power BI • Excel  

[![GitHub](https://img.shields.io/badge/GitHub-181717?style=for-the-badge&logo=github&logoColor=white)](https://github.com/dhruvpatidar0613-cmyk)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/dhruv-patidar-data)
[![Email](https://img.shields.io/badge/Gmail-D14836?style=for-the-badge&logo=gmail&logoColor=white)](mailto:dhruvpatidar0613@gmail.com)
