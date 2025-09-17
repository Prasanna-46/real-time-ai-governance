from flask import Flask, jsonify
from kafka import KafkaProducer, KafkaConsumer
import redis
import threading
import json
from datetime import datetime

app = Flask(__name__)

# --- Redis connection ---
redis_client = redis.Redis(host="localhost", port=6379, decode_responses=True)

# --- Kafka Setup ---
KAFKA_BROKER = "localhost:9092"
TOPIC = "governance-metrics"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

# --- Background thread to consume messages ---
def consume_messages():
    for msg in consumer:
        metric = msg.value
        metric["timestamp"] = datetime.now().isoformat()
        print(f"Received: {metric}")
        # Store metrics in Redis list
        redis_client.rpush("metrics_list", json.dumps(metric))
        # Optional: trim list to last 100 entries
        redis_client.ltrim("metrics_list", -100, -1)

threading.Thread(target=consume_messages, daemon=True).start()

# --- API Routes ---
@app.route("/produce/<metric>")
def produce(metric):
    event = {"metric": metric}
    producer.send(TOPIC, event)
    producer.flush()
    return jsonify({"status": "sent", "event": event})

@app.route("/metrics")
def get_metrics():
    metrics = redis_client.lrange("metrics_list", 0, -1)
    metrics = [json.loads(m) for m in metrics]
    return jsonify(metrics)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5001, debug=True)
