# kafka_utils.py
import json
import threading
import time
from confluent_kafka import Producer, Consumer, KafkaException
from typing import Callable
import requests

# Base URL for your FastAPI app
API_BASE = "http://localhost:8000"

# Kafka configuration
BOOTSTRAP_SERVERS = "localhost:9092"

producer_conf = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
}

consumer_conf_base = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": "project_compass_group",
    "auto.offset.reset": "earliest",
}

producer = Producer(producer_conf)

def delivery_report(err, msg):
    if err is not None:
        print(f"[kafka] Delivery failed: {err}")
    else:
        print(f"[kafka] Delivered to {msg.topic()} [{msg.partition()}]")

def send_event(topic: str, event: dict):
    """
    Synchronously produce a JSON event to Kafka and flush.
    """
    try:
        producer.produce(topic, key=event.get("shipment_id"), value=json.dumps(event), callback=delivery_report)
        producer.flush()
    except Exception as e:
        print(f"[kafka] Failed to send event to {topic}: {e}")

# ---- Consumers + chaining logic ----
# Topic names we will use
TOPIC_CREATED   = "shipments_created"
TOPIC_ARRIVED   = "shipments_arrived"
TOPIC_CLEARED   = "shipments_cleared"
TOPIC_DELIVERED = "shipments_delivered"
TOPIC_CANCELLED = "shipments_cancelled"

def _safe_json(msg):
    try:
        return json.loads(msg)
    except Exception:
        return None

def _handle_created_event(event: dict):
    """On created event → call API to mark arrived at port"""
    shipment_id = event.get("shipment_id")
    if not shipment_id:
        return
    print(f"[consumer-created] Received created event for {shipment_id}")

    url = f"{API_BASE}/shipments/{shipment_id}/arrive_port"
    try:
        resp = requests.post(url)
        print(f"[consumer-created] Called {url}, status={resp.status_code}, body={resp.text}")
    except Exception as e:
        print(f"[consumer-created] Error calling API: {e}")

def _handle_arrived_event(event: dict):
    """On arrived event → call API to mark cleared customs"""
    shipment_id = event.get("shipment_id")
    if not shipment_id:
        return
    print(f"[consumer-arrived] Received arrived event for {shipment_id}")

    url = f"{API_BASE}/shipments/{shipment_id}/clear_customs"
    try:
        resp = requests.post(url)
        print(f"[consumer-arrived] Called {url}, status={resp.status_code}, body={resp.text}")
    except Exception as e:
        print(f"[consumer-arrived] Error calling API: {e}")

def _handle_cleared_event(event: dict):
    """On cleared event → call API to mark delivered"""
    shipment_id = event.get("shipment_id")
    if not shipment_id:
        return
    print(f"[consumer-cleared] Received cleared event for {shipment_id}")

    url = f"{API_BASE}/shipments/{shipment_id}/deliver"
    try:
        resp = requests.post(url)
        print(f"[consumer-cleared] Called {url}, status={resp.status_code}, body={resp.text}")
    except Exception as e:
        print(f"[consumer-cleared] Error calling API: {e}")

def _handle_cancelled_event(event: dict):
    """On cancelled event → call API to cancel shipment (optional if already handled by endpoint)."""
    shipment_id = event.get("shipment_id")
    if not shipment_id:
        return
    print(f"[consumer-cancelled] Received cancelled event for {shipment_id}")

    url = f"{API_BASE}/shipments/{shipment_id}/cancel"
    try:
        resp = requests.post(url)
        print(f"[consumer-cancelled] Called {url}, status={resp.status_code}, body={resp.text}")
    except Exception as e:
        print(f"[consumer-cancelled] Error calling API: {e}")

# Mapping topics to handlers
TOPIC_HANDLER_MAP = {
    TOPIC_CREATED: _handle_created_event,
    TOPIC_ARRIVED: _handle_arrived_event,
    TOPIC_CLEARED: _handle_cleared_event,
    TOPIC_CANCELLED: _handle_cancelled_event,
}

def _consumer_thread(topic: str, handler: Callable[[dict], None]):
    conf = dict(consumer_conf_base)
    # use unique group per run to avoid committing offsets globally if desired; keep base group for simplicity
    consumer = Consumer(conf)
    consumer.subscribe([topic])
    print(f"[kafka-consumer] Started consumer for topic: {topic}")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[kafka-consumer] Consumer error: {msg.error()}")
                continue
            value = msg.value().decode("utf-8")
            event = _safe_json(value)
            if event is None:
                print("[kafka-consumer] Received non-json message, skipping.")
                continue
            try:
                handler(event)
            except Exception as e:
                print(f"[kafka-consumer] Handler error for topic {topic}: {e}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        print(f"[kafka-consumer] Consumer for {topic} closed.")

def start_consumers(run_in_threads: bool = True):
    """
    Start consumers for all chaining topics. Call this in a separate process/terminal.
    If run_in_threads==True, starts a thread for each topic and returns immediately.
    """
    threads = []
    for topic, handler in TOPIC_HANDLER_MAP.items():
        if run_in_threads:
            t = threading.Thread(target=_consumer_thread, args=(topic, handler), daemon=True)
            t.start()
            threads.append(t)
        else:
            # blocking single-threaded consumer for the topic (useful for debugging)
            _consumer_thread(topic, handler)
    print("[kafka-utils] All consumers started.")
    return threads

# allow running consumers directly: python kafka_utils.py
if __name__ == "__main__":
    print("Starting Kafka consumers (CTRL+C to stop)...")
    start_consumers(run_in_threads=True)
    # keep the main thread alive
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping consumers.")
