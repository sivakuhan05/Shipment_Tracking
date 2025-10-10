# kafka_utils.py
import json
import threading
import time
from confluent_kafka import Producer, Consumer
from confluent_kafka.admin import AdminClient, NewTopic
from typing import Callable
import requests
import random

# -----------------------------
# Random name lists
# -----------------------------
BROKER_NAMES = [
    "Alice Johnson", "Michael Smith", "Olivia Brown", "James Williams",
    "Sophia Davis", "Benjamin Miller", "Emma Wilson", "Liam Moore",
    "Isabella Taylor", "Noah Anderson"
]

PORT_NAMES = [
    "Port of Singapore", "Port of Rotterdam", "Port of Shanghai",
    "Port of Mumbai", "Port of Los Angeles", "Port of Hamburg",
    "Port of Antwerp", "Port of Dubai", "Port of Busan", "Port of Santos"
]
DELIVERY_AGENTS = [
    "DHL", "FedEx", "BlueDart", "Delhivery", "Amazon Logistics",
    "Gati", "Ecom Express", "UPS", "XpressBees", "Shadowfax"
]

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

# Admin client for topic management
admin_client = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

def ensure_topics_exist(topics: list[str], num_partitions: int = 1, replication_factor: int = 1):
    """
    Ensure the given Kafka topics exist. Creates missing topics with provided
    partition and replication settings. No-op if topics already exist.
    """
    try:
        existing = admin_client.list_topics(timeout=10).topics
        to_create = [
            NewTopic(t, num_partitions=num_partitions, replication_factor=replication_factor)
            for t in topics if t not in existing
        ]
        if not to_create:
            return
        fs = admin_client.create_topics(to_create, request_timeout=15)
        for t, f in fs.items():
            try:
                f.result()
                print(f"[kafka-admin] Topic ensured: {t}")
            except Exception as e:
                # If topic exists or creation races, just log
                print(f"[kafka-admin] Topic ensure error for {t}: {e}")
    except Exception as e:
        print(f"[kafka-admin] Failed to ensure topics: {e}")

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

# ---- Topic names ----
TOPIC_CREATED   = "shipments_created"
TOPIC_ARRIVED   = "shipments_arrived"
TOPIC_CLEARED   = "shipments_cleared"
TOPIC_DELIVERED = "shipments_delivered"

def _safe_json(msg):
    try:
        return json.loads(msg)
    except Exception:
        return None

# -----------------------------
# Event Handlers
# -----------------------------

def _handle_created_event(event: dict):
    """On created event → wait → arrive at port + assign random broker/port"""
    shipment_id = event.get("shipment_id")
    if not shipment_id:
        return
    print(f"[consumer-created] Received created event for {shipment_id}")

    # ⏱ Wait before marking as arrived
    time.sleep(10)

    # Step 1: Mark as arrived at port
    arrive_url = f"{API_BASE}/shipments/{shipment_id}/arrive_port"
    try:
        resp = requests.post(arrive_url)
        print(f"[consumer-created] Called {arrive_url}, status={resp.status_code}")
    except Exception as e:
        print(f"[consumer-created] Error calling arrive_port: {e}")

    # Step 2: Patch port name
    patch_url = f"{API_BASE}/shipments/{shipment_id}"
    patch_body = {
        "port_name": random.choice(PORT_NAMES)
    }
    try:
        resp = requests.patch(patch_url, json=patch_body)
        print(f"[consumer-created] Patched port, status={resp.status_code}")
    except Exception as e:
        print(f"[consumer-created] Error patching port: {e}")

def _handle_arrived_event(event: dict):
    """On arrived event → wait → clear customs"""
    shipment_id = event.get("shipment_id")
    if not shipment_id:
        return
    print(f"[consumer-arrived] Received arrived event for {shipment_id}")

    # ⏱ Wait before clearing customs
    time.sleep(8)

    url = f"{API_BASE}/shipments/{shipment_id}/clear_customs"
    try:
        resp = requests.post(url)
        print(f"[consumer-arrived] Called {url}, status={resp.status_code}")
    except Exception as e:
        print(f"[consumer-arrived] Error calling clear_customs: {e}")

    # Step 2: Patch broker name
    patch_url = f"{API_BASE}/shipments/{shipment_id}"
    patch_body = {
        "broker_name": random.choice(BROKER_NAMES)
    }
    try:
        resp = requests.patch(patch_url, json=patch_body)
        print(f"[consumer-arrived] Patched broker, status={resp.status_code}")
    except Exception as e:
        print(f"[consumer-arrived] Error patching broker: {e}")

def _handle_cleared_event(event: dict):
    """On cleared event → wait → deliver + assign random delivery agent"""
    shipment_id = event.get("shipment_id")
    if not shipment_id:
        return
    print(f"[consumer-cleared] Received cleared event for {shipment_id}")

    # ⏱ Wait before delivery
    time.sleep(8)

    # Step 1: Deliver
    deliver_url = f"{API_BASE}/shipments/{shipment_id}/deliver"
    try:
        resp = requests.post(deliver_url)
        print(f"[consumer-cleared] Called {deliver_url}, status={resp.status_code}")
    except Exception as e:
        print(f"[consumer-cleared] Error calling deliver: {e}")

    # Step 2: Patch delivery agent
    patch_url = f"{API_BASE}/shipments/{shipment_id}"
    patch_body = {
        "delivery_agent_name": random.choice(DELIVERY_AGENTS)
    }
    try:
        resp = requests.patch(patch_url, json=patch_body)
        print(f"[consumer-cleared] Patched delivery agent, status={resp.status_code}")
    except Exception as e:
        print(f"[consumer-cleared] Error patching delivery agent: {e}")

# -----------------------------
# Consumer Threads
# -----------------------------
TOPIC_HANDLER_MAP = {
    TOPIC_CREATED: _handle_created_event,
    TOPIC_ARRIVED: _handle_arrived_event,
    TOPIC_CLEARED: _handle_cleared_event,
}

def _consumer_thread(topic: str, handler: Callable[[dict], None]):
    conf = dict(consumer_conf_base)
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
    # Proactively ensure topics exist before subscribing
    ensure_topics_exist([TOPIC_CREATED, TOPIC_ARRIVED, TOPIC_CLEARED, TOPIC_DELIVERED])
    threads = []
    for topic, handler in TOPIC_HANDLER_MAP.items():
        if run_in_threads:
            t = threading.Thread(target=_consumer_thread, args=(topic, handler), daemon=True)
            t.start()
            threads.append(t)
        else:
            _consumer_thread(topic, handler)
    print("[kafka-utils] All consumers started.")
    return threads

if __name__ == "__main__":
    print("Starting Kafka consumers (CTRL+C to stop)...")
    start_consumers(run_in_threads=True)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping consumers.")
