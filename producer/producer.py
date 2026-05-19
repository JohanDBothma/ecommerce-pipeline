import json
import time
import uuid
import random
from confluent_kafka import Producer
from faker import Faker
from dotenv import load_dotenv

load_dotenv()

fake = Faker()

# List of random products to loop through
PRODUCTS = [
    {"product_id": "P001", "price": 12999.00},
    {"product_id": "P002", "price": 1299.00},
    {"product_id": "P003", "price": 799.00},
    {"product_id": "P004", "price": 399.00},
    {"product_id": "P005", "price": 5499.00},
]

producer = Producer({"bootstrap.servers": "localhost:9092"})

def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")

# Create random orders and publish it until the process is manually halted
def publish_order():
    product = random.choice(PRODUCTS)
    quantity = random.randint(1, 8)
    order = {
        "order_id": str(uuid.uuid4()),
        "customer_name": fake.name(),
        "customer_email": fake.email(),
        "product_id": product["product_id"],
        "quantity": quantity,
        "unit_price": product["price"],
        "total_price": round(product["price"] * quantity, 2),
    }
    producer.produce(
        "orders",
        key=order["order_id"],
        value=json.dumps(order),
        callback=delivery_report
    )
    producer.poll(0)

if __name__ == "__main__":
    print("Producer started, sending orders...")
    while True:
        publish_order()
        time.sleep(1)