import os
import pandas as pd
import psycopg2
from google.cloud import bigquery
from google.cloud.bigquery import SchemaField
from prefect import flow, task, get_run_logger
from dotenv import load_dotenv

load_dotenv()

# overkill but chunk the results in case of timeouts and to simulate a large queue running
CHUNK_SIZE = 10_000

# explicitly define the schema for BigQuery
BQ_SCHEMA = [
    SchemaField("order_id", "STRING"),
    SchemaField("customer_name", "STRING"),
    SchemaField("customer_email", "STRING"),
    SchemaField("product_id", "STRING"),
    SchemaField("quantity", "INTEGER"),
    SchemaField("unit_price", "FLOAT"),
    SchemaField("total_price", "FLOAT"),
    SchemaField("status", "STRING"),
    SchemaField("created_at", "DATETIME"),
]

def get_pg_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST"),
        port=os.getenv("POSTGRES_PORT"),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD")
    )

# Get the last loaded order id from the watermark
@task
def get_last_loaded_id():
    logger = get_run_logger()
    conn = get_pg_connection()
    cur = conn.cursor()
    cur.execute("SELECT last_order_id FROM bq_watermark ORDER BY loaded_at DESC LIMIT 1")
    row = cur.fetchone()
    conn.close()
    if row:
        logger.info(f"Last loaded order_id: {row[0]}")
        return row[0]
    logger.info("No watermark found, loading all")
    return None

# Update the watermark if the run was successful
@task
def update_watermark(last_order_id: str):
    logger = get_run_logger()
    conn = get_pg_connection()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO bq_watermark (last_order_id) VALUES (%s)",
        (last_order_id,)
    )
    conn.commit()
    conn.close()
    logger.info(f"Watermark updated to {last_order_id}")

# Get the latest orders from postgres and post to bigquery
@flow(name="postgres-to-bigquery")
def daily_load():
    logger = get_run_logger()
    logger.info("Starting daily Postgres → BigQuery load")

    last_id = get_last_loaded_id()
    df = extract_orders(last_id)
    load_to_bigquery(df)

    if not df.empty:
        update_watermark(str(df["order_id"].max()))

    logger.info("Flow complete")

# Get the orders from last order_id OR all orders if new. Go through the rows in chunks
@task(retries=3, retry_delay_seconds=30)
def extract_orders(last_id):
    logger = get_run_logger()
    conn = get_pg_connection()

    if last_id:
        query = "SELECT * FROM orders WHERE order_id > %s ORDER BY order_id"
        params = (last_id,)
    else:
        query = "SELECT * FROM orders ORDER BY order_id"
        params = None

    chunks = []
    for chunk in pd.read_sql(query, conn, params=params, chunksize=CHUNK_SIZE):
        chunks.append(chunk)
        logger.info(f"Fetched chunk of {len(chunk)} rows")

    conn.close()

    if not chunks:
        logger.info("No new rows found in Postgres")
        return pd.DataFrame()

    df = pd.concat(chunks, ignore_index=True)
    logger.info(f"Total extracted: {len(df)} rows")
    return df

# Load the pandas df into big query in chunks
@task(retries=3, retry_delay_seconds=30)
def load_to_bigquery(df: pd.DataFrame):
    logger = get_run_logger()

    if df.empty:
        logger.info("No new rows to load, skipping.")
        return

    client = bigquery.Client(project=os.getenv("GCP_PROJECT_ID"))
    table_id = f"{os.getenv('GCP_PROJECT_ID')}.ecommerce_pipeline.orders"

    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        schema=BQ_SCHEMA,
    )

    # Load in chunks to avoid memory issues
    total_loaded = 0
    for i in range(0, len(df), CHUNK_SIZE):
        chunk = df.iloc[i:i + CHUNK_SIZE]
        job = client.load_table_from_dataframe(chunk, table_id, job_config=job_config)
        job.result()
        total_loaded += len(chunk)
        logger.info(f"Loaded chunk {i // CHUNK_SIZE + 1}: {total_loaded} rows so far")

    logger.info(f"Finished — {total_loaded} total rows loaded into {table_id}")

# Entire flow to run in Prefect
@flow(name="postgres-to-bigquery")
def daily_load():
    logger = get_run_logger()
    logger.info("Starting daily Postgres → BigQuery load")

    last_id = get_last_loaded_id()
    df = extract_orders(last_id)
    load_to_bigquery(df)

    logger.info("Flow complete")

# Run the cron every 2 minutes for testing purposes
if __name__ == "__main__":
    daily_load.serve(
        name="daily-postgres-to-bigquery",
        cron="*/2 * * * *"  # every 2 minutes for testing
    )