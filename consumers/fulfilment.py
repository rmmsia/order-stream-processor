import sys
import os
import time
import uuid
import random

from confluent_kafka import Consumer, Producer
from cassandra.cluster import Cluster

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from common.models import OrderEvent

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "order-events"


def get_cassandra_session(retries=10, delay=10):
    for i in range(retries):
        try:
            cluster = Cluster(["localhost"])
            session = cluster.connect()
            session.execute("""
                CREATE KEYSPACE IF NOT EXISTS learner
                WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}
            """)
            session.set_keyspace("learner")
            session.execute("""
                CREATE TABLE IF NOT EXISTS orders (
                    order_id UUID PRIMARY KEY,
                    item TEXT,
                    quantity INT,
                    status TEXT,
                    updated_at TIMESTAMP
                )
            """)
            print("Cassandra connected")
            return session
        except Exception as e:
            print(f"Cassandra not ready, retry {i+1}/{retries}: {e}")
            time.sleep(delay)
    raise RuntimeError("Cassandra unavailable")


def upsert_order(session, event: OrderEvent):
    session.execute("""
        INSERT INTO orders (order_id, item, quantity, status, updated_at)
        VALUES (%s, %s, %s, %s, toTimestamp(now()))
    """, (uuid.UUID(event.order_id), event.item, event.quantity, event.status))


def main():
    session = get_cassandra_session()

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "fulfilment-group",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC])

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

    print("Fulfilment consumer running...")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Error: {msg.error()}")
                continue

            event = OrderEvent.from_bytes(msg.value())

            if event.status != "CREATED":
                continue

            print(f"Processing order {event.order_id}")

            time.sleep(random.randint(5, 20))  # Simulate processing time

            shipped = OrderEvent.transition(event, "SHIPPED")
            upsert_order(session, shipped)

            producer.produce(
                topic=TOPIC,
                key=shipped.order_id,
                value=shipped.to_bytes(),
            )
            producer.flush()
            print(f"Order {event.order_id} → SHIPPED")

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()