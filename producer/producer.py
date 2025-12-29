import os
import time
import json
import random
import logging
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# ---------------- LOGGING SETUP ----------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("producer")

# ---------------- CONFIG ----------------
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor-data")

sensor_id = 1

# ---------------- WAIT FOR KAFKA ----------------
while True:
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        logger.info("Kafka broker connected")
        break
    except NoBrokersAvailable:
        logger.warning("Kafka not ready, retrying in 5 seconds...")
        time.sleep(5)

# ---------------- PRODUCE DATA ----------------
while True:
    data = {
        "sensor_id": sensor_id,
        "temperature": round(random.uniform(20.0, 40.0), 2),
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }

    try:
        producer.send(KAFKA_TOPIC, value=data)
        logger.info(f"Message sent: {data}")
    except Exception as e:
        logger.error("Failed to send message", exc_info=e)

    time.sleep(3)
