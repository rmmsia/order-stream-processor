# Order Stream Processor

A simple application built for the sole purpose of learning [Apache Kafka](https://kafka.apache.org/) and [Cassandra](https://cassandra.apache.org/_/index.html).

The project consists the following architecture, in which a producer (app.py) creates new orders and writes to a topic, while two consumers (delivery.py and fulfilment.py) read from the topic, and write order status updates to the topic as well as writing to Cassandra the current state of each order.

```
+------------------------------------------------------------------+
|                        PRODUCER SERVICE                          |
|------------------------------------------------------------------|
| Flask App + Simple HTML UI                                       |
|                                                                  |
| User submits:                                                    |
| - item                                                           |
| - quantity                                                       |
|                                                                  |
| Producer emits to Kafka topic "orders":                          |
|                                                                  |
| {                                                                |
|   order_id: 123,                                                 |
|   item: "Widget A",                                              |
|   quantity: 2,                                                   |
|   status: "CREATED",                                             |
|   timestamp: "2026-05-28T12:00:00Z"                              |
| }                                                                |
+-----------------------------------+------------------------------+
                                    |
                                    v

                    +-------------------------------+
                    |         KAFKA CLUSTER         |
                    |-------------------------------|
                    | Topic: orders                 |
                    |                               |
                    | Append-only event stream      |
                    +-------------------------------+
                                    |
               +--------------------+--------------------+
               |                                         |
               v                                         v

+------------------------------------+    +------------------------------------+
|             CONSUMER 1             |    |             CONSUMER 2             |
|------------------------------------|    |------------------------------------|
| Fulfilment Service                 |    | Delivery Service                   |
|                                    |    |                                    |
| Reads events from "orders" topic   |    | Reads events from "orders" topic   |
|                                    |    |                                    |
| If event.status == "CREATED":      |    | If event.status == "SHIPPED":      |
|                                    |    |                                    |
|   new_status = "SHIPPED"           |    |   new_status = "DELIVERED"         |
|                                    |    |                                    |
|   emits NEW event to Kafka:        |    |   emits NEW event to Kafka:        |
|                                    |    |                                    |
|   {                                |    |   {                                |
|     order_id: event.order_id,      |    |     order_id: event.order_id,      |
|     item: event.item,              |    |     item: event.item,              |
|     quantity: event.quantity,      |    |     quantity: event.quantity,      |
|     status: "SHIPPED",             |    |     status: "DELIVERED",           |
|     timestamp: now()               |    |     timestamp: now()               |
|   }                                |    |   }                                |
+------------------+-----------------+    +------------------+-----------------+
                   |                                       |
                   +-------------------+-------------------+
                                       |
                                       v

                    +----------------------------------+
                    |            CASSANDRA             |
                    |----------------------------------|
                    | Current State Per Order          |
                    |                                  |
                    | PRIMARY KEY (order_id)           |
                    |                                  |
                    | Example row:                     |
                    |                                  |
                    | order_id: 123                    |
                    | item: "Mechanical Keyboard"      |
                    | quantity: 2                      |
                    | status: "DELIVERED"              |
                    | timestamp: "2026-05-28T12:10Z"   |
                    +----------------------------------+

```

## Requisites
Python 3.13+
Docker 29.4+

## Installation & Running
1. Clone this repository
2. (Optional) Create Python virtual environment
```
python -m venv .venv
source .venv/bin/activate
```
3. Install Python dependencies
```
pip install -r requirements.txt
```

4. Start infrastructure (Kafka, Kafka UI & Cassandra)
```
docker compose up -d
```
5. Start producer and consumers
```
python producer/app.py
python consumers/delivery.py
python consumers/fulfilment.py
```
6. Access the application
- Order System UI: http://localhost:5000
- Kafka UI for topic observability: http://localhost:8080

## Teardown
1. Stop infrastructure
```
docker compose down
```
Or, to remove all persisted data:
```
docker compose down -v
```
2. `Ctrl-C` the producer and consumers.