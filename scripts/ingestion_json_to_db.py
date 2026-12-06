"""Automated chunked ETL/ELT ingestion pipeline for loading raw Yelp JSON datasets into MySQL."""

# 1.Import Libraries
import os
import time
import logging
import pandas as pd
from dotenv import load_dotenv
from urllib.parse import quote_plus
from sqlalchemy import create_engine, text
from sqlalchemy.dialects.mysql import LONGTEXT

# 2. Setup Logging
os.makedirs('logs', exist_ok=True)
logging.basicConfig(
    filename='logs/ingestion_json_to_db.log',
    level=logging.DEBUG,
    format='%(asctime)s - %(levelname)s - %(message)s',
    filemode='a',
    force=True
)

data_path = '/Users/apple/Downloads/data'

# 3. Database Engine
load_dotenv('mysql.env')
password = quote_plus(os.getenv('MYSQL_PASSWORD'))

engine = create_engine(
    f'mysql+pymysql://root:{password}@localhost:3306/yelp_business_analysis'
)

print('MYSQL connection ready')

with engine.connect() as conn:
    print('Connection test:', conn.execute(text('select 1')).fetchone())

# 4. Ingest DataFrame into Database function
def ingest_json_to_db(df, table_name, engine, mode='replace'):
    '''Converts nested dicts/lists to strings, maps text columns to LONGTEXT, and ingests DataFrame into MySQL.'''
    for col in df.columns:
        if df[col].apply(lambda x: isinstance(x, (dict, list))).any():
            df[col] = df[col].astype(str)
            
    # Map all string columns to LONGTEXT so friends, text, attributes, or checkin dates never overflow
    dtype_map = {col: LONGTEXT for col in df.select_dtypes(include=['object', 'string']).columns}
    df.to_sql(table_name, con=engine, if_exists=mode, index=False, dtype=dtype_map, chunksize=10000)

# 5. Load Raw JSON Data and Ingest into Database
def load_raw_data():
    '''Reads JSON files in 100k-row chunks to avoid RAM crashes and ingests them into MySQL.'''
    start = time.time()
    for file in os.listdir(data_path):
        if file.endswith('.json'):
            table_name = file[:-5]
            logging.info(f'INSERTING {file} in db')
            
            # Read 100k rows at a time so 10GB doesn't crash RAM
            chunks = pd.read_json(os.path.join(data_path, file), lines=True, chunksize=100000)
            for i, chunk in enumerate(chunks):
                mode = 'replace' if i == 0 else 'append'
                ingest_json_to_db(chunk, table_name, engine, mode=mode)
                logging.info(f'{table_name}: chunk {i+1} inserted')
                
    end = time.time()
    total_time = (end - start)/60
    logging.info('-----------Ingestion complete----------')
    logging.info(f'\nTotal Time Taken: {total_time} minutes')

# 6. Main Execution
if __name__ == '__main__':
    load_raw_data()