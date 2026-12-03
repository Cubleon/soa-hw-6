import logging
from threading import Event, Thread

from confluent_kafka import KafkaException, TopicPartition
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge, Histogram, REGISTRY, generate_latest
from prometheus_client.core import GaugeMetricFamily

from app.common import GROUP, TOPIC, Handler, configure_logging, http_server, kafka_consumer
from app.domain import EVENT_FIELDS

LOG = logging.getLogger(__name__)
EVENTS_PROCESSED = Counter("events_processed_total", "Events applied to Cassandra", ["event_type"])
for event_type in EVENT_FIELDS:
    EVENTS_PROCESSED.labels(event_type)
DURATION = Histogram("event_processing_duration_seconds", "Duration of an event processing attempt through commit")
WRITE_ERRORS = Counter("cassandra_write_errors_total", "Failed Cassandra plan or batch writes")
READY = Gauge("warehouse_consumer_ready", "Whether the consumer and its dependencies are ready")


class Lag:
    def __init__(self):
        self.rows = ()

    def collect(self):
        metric = GaugeMetricFamily(
            "consumer_lag", "Kafka end offset minus the committed next offset",
            labels=["topic", "group", "partition"],
        )
        for partition, lag in self.rows:
            metric.add_metric([TOPIC, GROUP, str(partition)], lag)
        yield metric

    def refresh(self, stopping):
        client = kafka_consumer()
        try:
            while not stopping.is_set():
                try:
                    metadata = client.list_topics(TOPIC, timeout=2).topics[TOPIC]
                    if metadata.error is not None:
                        raise KafkaException(metadata.error)
                    partitions = [TopicPartition(TOPIC, partition) for partition in sorted(metadata.partitions)]
                    rows = []
                    for committed in client.committed(partitions, timeout=2):
                        if committed.error is not None:
                            raise KafkaException(committed.error)
                        low, high = client.get_watermark_offsets(committed, timeout=2, cached=False)
                        next_offset = low if committed.offset < 0 else committed.offset
                        rows.append((committed.partition, max(0, high - next_offset)))
                    self.rows = tuple(rows)
                except (KafkaException, KeyError) as exc:
                    LOG.warning("Lag sample unavailable: %s", exc)
                    self.rows = ()
                stopping.wait(2)
        finally:
            client.close()


def metrics_server(port, stopping, health=None):
    lag = Lag()
    registry = REGISTRY if health is not None else CollectorRegistry()
    registry.register(lag)
    Thread(target=lag.refresh, args=(stopping,), daemon=True).start()

    class MetricsHandler(Handler):
        def do_GET(self):
            if self.path == "/metrics":
                return self.reply(200, generate_latest(registry), CONTENT_TYPE_LATEST)
            if self.path == "/live" and health is not None:
                return self.reply(200, {"status": "alive"})
            if self.path == "/health" and health is not None:
                status = health()
                return self.reply(200 if all(status.values()) else 503, status)
            return self.reply(404, {"error": "Unknown endpoint"})

    return http_server(port, MetricsHandler)


if __name__ == "__main__":
    configure_logging()
    stopping = Event()
    with metrics_server(8003, stopping) as server:
        LOG.info("Independent lag exporter listening on :8003")
        server.serve_forever()
