import json
import logging
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient

TOPIC = "warehouse-events"
DLQ_TOPIC = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
CASSANDRA_DC = "warehouse_dc"
KEYSPACE = "warehouse"
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081").rstrip("/")
CASSANDRA_HOSTS = os.getenv("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3").split(",")
ZONE_CAPACITY = int(os.getenv("WAREHOUSE_ZONE_CAPACITY", "1000000"))
KAFKA_CONFIG = {
    "bootstrap.servers": KAFKA,
    "socket.timeout.ms": 5000,
    "allow.auto.create.topics": False,
}


class ConnectionPending(Exception):
    """An infrastructure operation needs to be retried."""


class EventError(Exception):
    def __init__(self, code, reason):
        super().__init__(reason)
        self.code = code


def configure_logging():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def kafka_admin():
    return AdminClient(KAFKA_CONFIG)


def kafka_producer():
    return Producer({
        **KAFKA_CONFIG, "enable.idempotence": True, "acks": "all",
        "message.timeout.ms": 8000, "message.max.bytes": 8 * 1024 * 1024,
    })


def kafka_consumer(group=GROUP, **overrides):
    return Consumer({
        **KAFKA_CONFIG,
        "group.id": group,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        **overrides,
    })


def send(producer, topic, *, key, value):
    delivered = threading.Event()
    result = []

    def callback(error, message):
        result.extend((error, message))
        delivered.set()

    producer.produce(topic, key=key, value=value, on_delivery=callback)
    deadline = time.monotonic() + 10
    while not delivered.is_set():
        if time.monotonic() >= deadline:
            raise ConnectionPending(f"Delivery confirmation timed out for {topic}")
        producer.poll(0.1)
    error, message = result
    if error is not None:
        raise KafkaException(error)
    return message


def json_bytes(obj):
    return json.dumps(obj, ensure_ascii=True, separators=(",", ":")).encode()


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body, content_type=None):
        if content_type is None:
            body = json_bytes(body)
            content_type = "application/json; charset=utf-8"
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_request(self, code="-", size="-"):
        if str(code).startswith("5"):
            super().log_request(code, size)


def http_server(port, handler):
    server = ThreadingHTTPServer(("0.0.0.0", port), handler)
    server.daemon_threads = True
    return server
