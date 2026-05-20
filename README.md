# ECommerce Pipeline - Prefect -> Kafka -> BigQuery

# Step 1 - Project scaffold

Setup of files and folders

## Docker

Zookeeper - Kafka's coordinator. Tracks which brokers are alive and manages leadership.

**Kafka** — the message bus. Decouples the producer (order generator) from the consumer (order processor) so they run independently.

**Postgres** — local transactional store. Where processed orders land before being pushed to BigQuery.

## SQL

### Products

Static reference data, seeded once.

| column | type |
| --- | --- |
| `product_id` | VARCHAR |
| `product_name` | TEXT |
| `category` | TEXT |
| `price` | NUMERIC(10,2) |

### Inventory

Tracks live stock levels, decremented on fulfillment.

| column | type |
| --- | --- |
| `product_id`  | VARCHAR |
| `stock` | INTEGER |
| `updated_at` | TIMESTAMP |

### Orders

The output of the consumer, one row per processed order with its final status.

| column | type |
| --- | --- |
| `order_id` | UUID |
| `customer_name` | TEXT |
| `customer_email` | TEXT |
| `product_id` | VARCHAR |
| `quantity` | INTEGER |
| `unit_price` | NUMERIC |
| `total_price` | NUMERIC |
| `status` | TEXT |
| `created_at` | TIMESTAMP |

## Requirements text file

The requirements that we can just install with 

```
pip install -r requirements.txt
```

```jsx
confluent-kafka==2.3.0
faker==14.2.1
psycopg2-binary==2.9.9
sqlalchemy==2.0.25
prefect==2.14.21
google-cloud-bigquery==3.17.1
google-cloud-bigquery-storage==2.24.0
python-dotenv==1.0.0
pandas==2.2.0
```

## Kafka Topics

Setup the topics for Kafka, specifically for port 9092

```
docker exec -it kafka kafka-topics \
  --create --topic orders \
  --bootstrap-server localhost:9092 \
  --partitions 1 --replication-factor 1

docker exec -it kafka kafka-topics \
  --create --topic inventory \
  --bootstrap-server localhost:9092 \
  --partitions 1 --replication-factor 1
```

# Step 2 - Kafka and BigQuery

## Producer

producer/producer.py

Generates a fake order every second and publishes it to the `orders` Kafka topic. The idea is to mimic what a real e-commerce frontend would do when a customer places an order.

The `delivery_report` callback just confirms Kafka received each message successfully.

## Consumer

consumer/consumer.py

Listens to the `orders` topic, checks each incoming order against an in-memory stock dictionary, marks it `fulfilled` or `insufficient_stock`, then writes the result to Postgres.

### BigQuery

Setup a BigQuery project, dataset and service.

# Step 4 - Running the Prefect Server

For prefect/bg_load_flow.py, we setup a few prefect tasks.

`get_last_loaded_id` - Get the last order_id from the BigQuery data set to avoid duplicate orders
`extract_orders` - Loads all the rows from the local database
`load_to_bigquery`  - Setup the auth with the stored credentials for BigQuery. Takes the extracted orders as a parameter and makes a job to write it to BigQuery.

Running the flow in simultaneous terminal windows

1. Run the prefect server - `prefect server start`
2. Run the producer to fake orders - `python producer/producer.py`
3. Run the consumer to process the orders - `python consumer/consumer.py`
4. Run the task to process it in prefect - `python prefect/bq_load_flow.py`