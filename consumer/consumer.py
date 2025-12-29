import os
import json
import time
import logging
from datetime import datetime
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# ---------------- LOGGING SETUP ----------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("consumer")

# ---------------- CONFIG ----------------
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor-data")

MAX_MESSAGES = 1000
latencies = []

# ---------------- WAIT FOR KAFKA ----------------
while True:
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_BROKER,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            auto_offset_reset="earliest",
            enable_auto_commit=True,
        )
        logger.info("Consumer connected to Kafka")
        break
    except NoBrokersAvailable:
        logger.warning("Kafka not ready for consumer, retrying in 5 seconds...")
        time.sleep(5)

# ---------------- CONSUME + LATENCY ANALYSIS ----------------
for message in consumer:
    data = message.value

    produced_time = datetime.strptime(
        data["timestamp"], "%Y-%m-%d %H:%M:%S"
    )
    received_time = datetime.now()

    latency = (received_time - produced_time).total_seconds()
    latencies.append(latency)

    logger.info(
        f"Received message | Latency: {latency:.3f}s | Data: {data}"
    )

    if len(latencies) >= MAX_MESSAGES:
        avg_latency = sum(latencies) / len(latencies)
        min_latency = min(latencies)
        max_latency = max(latencies)

        logger.info("----- Latency Analysis Summary -----")
        logger.info(f"Messages analyzed : {len(latencies)}")
        logger.info(f"Average latency   : {avg_latency:.3f} seconds")
        logger.info(f"Minimum latency   : {min_latency:.3f} seconds")
        logger.info(f"Maximum latency   : {max_latency:.3f} seconds")

        break
