import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from cassandra.cluster import NoHostAvailable
from cassandra.query import SimpleStatement
from cassandra import ConsistencyLevel, OperationTimedOut, RequestExecutionException
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import NewTopic

from app.common import ConnectionPending, DLQ_TOPIC, KEYSPACE, TOPIC, configure_logging, kafka_admin
from app.db import cassandra_cluster
from app.registry import register_schemas

LOG = logging.getLogger(__name__)
MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"


def ensure_topics():
    admin = kafka_admin()
    topics = [
        NewTopic(TOPIC, 1, 1, config={"retention.ms": "-1"}),
        NewTopic(DLQ_TOPIC, 1, 1, config={"retention.ms": "-1", "max.message.bytes": "8388608"}),
    ]
    for future in admin.create_topics(topics, request_timeout=10).values():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    metadata = admin.list_topics(TOPIC, timeout=5).topics[TOPIC]
    if metadata.error is not None:
        raise KafkaException(metadata.error)
    if set(metadata.partitions) != {0}:
        raise RuntimeError(f"{TOPIC} must have exactly one partition for warehouse-wide ordering")


def apply_migrations():
    with cassandra_cluster() as cluster:
        session = cluster.connect()
        migrations = sorted(MIGRATIONS.glob("*.cql"))
        for index, path in enumerate(migrations):
            select = SimpleStatement(
                f"SELECT version FROM {KEYSPACE}.schema_migrations WHERE version = %s",
                consistency_level=ConsistencyLevel.QUORUM,
            )
            # The baseline creates the migration table and is safe to run on every startup.
            if index and session.execute(select, (path.stem,)).one():
                continue
            for query in path.read_text().split(";"):
                if query.strip():
                    session.execute(query)
                    if not cluster.control_connection.wait_for_schema_agreement():
                        raise ConnectionPending("Cassandra nodes have not agreed on the schema")
            if not session.execute(select, (path.stem,)).one():
                session.execute(SimpleStatement(
                    f"INSERT INTO {KEYSPACE}.schema_migrations (version, applied_at) VALUES (%s, %s)",
                    consistency_level=ConsistencyLevel.QUORUM,
                ), (path.stem, datetime.now(timezone.utc)))
            LOG.info("Migration ready: %s", path.stem)


def main():
    for attempt in range(15):
        try:
            ensure_topics()
            apply_migrations()
            register_schemas()
            return
        except (ConnectionPending, KafkaException, NoHostAvailable, OperationTimedOut, RequestExecutionException) as exc:
            if attempt == 14:
                raise
            LOG.warning("Bootstrap retry: %s", exc)
            time.sleep(3)


if __name__ == "__main__":
    configure_logging()
    main()
