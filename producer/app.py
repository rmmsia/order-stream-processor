from flask import Flask, request, render_template, jsonify
from confluent_kafka import Producer
import sys
import os

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from common.models import OrderEvent

app = Flask(__name__, template_folder="../templates")

producer = Producer({"bootstrap.servers": "localhost:9092"})


def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/order", methods=["POST"])
def create_order():
    data = request.get_json()
    item = data.get("item")
    quantity = data.get("quantity")

    if not item or not quantity:
        return jsonify({"error": "item and quantity required"}), 400

    event = OrderEvent.create(item=item, quantity=int(quantity))

    producer.produce(
        topic="order-events",
        key=event.order_id,
        value=event.to_bytes(),
        callback=delivery_report,
    )
    producer.flush()

    return jsonify({"order_id": event.order_id, "status": event.status}), 201


if __name__ == "__main__":
    app.run(debug=True, port=5000)