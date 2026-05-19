import json
import psycopg2
from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv
import os

load_dotenv()

# Setup the connection
conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST"),
    port=os.getenv("POSTGRES_PORT"),
    dbname=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD")
)
cur = conn.cursor()

# Read from the earliest offest to ensure no messages are missed
consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-processor",
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["orders"])

# In-memory stock tracker
stock = {
    "P001": 10,
    "P002": 25,
    "P003": 50,
    "P004": 50,
    "P005": 15,
}

print("Consumer started, waiting for orders...")

# Poll through the consumer
try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"Error: {msg.error()}")
                break

        data = json.loads(msg.value())

        # Get the stock level and check if there is enough "stock" to assign 'fulfilled' or insufficient_stock
        available = stock.get(data["product_id"], 0)
        status = "fulfilled" if available >= data["quantity"] else "insufficient_stock"

        if status == "fulfilled":
            stock[data["product_id"]] -= data["quantity"]

        # Write to the DB
        cur.execute("""
            INSERT INTO orders (order_id, customer_name, customer_email, product_id, quantity, unit_price, total_price, status)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (order_id) DO NOTHING
        """, (
            data["order_id"],
            data["customer_name"],
            data["customer_email"],
            data["product_id"],
            data["quantity"],
            data["unit_price"],
            data["total_price"],
            status
        ))
        conn.commit()
        print(f"Order {data['order_id']} → {status}")

except KeyboardInterrupt:
    print("Consumer stopped.")
finally:
    consumer.close()
    conn.close()