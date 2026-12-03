import json
import logging
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import KafkaException

from app.common import ConnectionPending, Handler, TOPIC, configure_logging, http_server, kafka_producer, send
from app.registry import EventCodec, VERSIONS

LOG = logging.getLogger(__name__)
MAX_REQUEST_BYTES = 65536
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def parse_event(body):
    if not isinstance(body, dict):
        raise ValueError("Request must be an event object")
    version = body.pop("schema_version", 2)
    if type(version) is not int or version not in VERSIONS:
        raise ValueError("schema_version must be 1 or 2")
    if "timestamp" in body:
        if "timestamp_us" in body:
            raise ValueError("Specify either timestamp or timestamp_us")
        timestamp = datetime.fromisoformat(body.pop("timestamp"))
        if timestamp.utcoffset() is None:
            raise ValueError("timestamp must include a time zone")
        delta = timestamp - EPOCH
        body["timestamp_us"] = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    body.setdefault("timestamp_us", time.time_ns() // 1000)
    body.setdefault("event_id", str(uuid4()))
    return body, version


def serve(codec, producer):
    class WmsHandler(Handler):
        def do_POST(self):
            if self.path != "/events":
                return self.reply(404, {"error": "POST /events"})
            try:
                length = int(self.headers.get("Content-Length", 0))
                if not 0 < length <= MAX_REQUEST_BYTES:
                    raise ValueError(f"Expected a body of 1 to {MAX_REQUEST_BYTES} bytes")
                event, version = parse_event(json.loads(self.rfile.read(length)))
                data = codec.encode(event, version)
            except (ValueError, TypeError, KeyError, OverflowError) as exc:
                return self.reply(400, {"error": str(exc)})
            try:
                result = send(producer, TOPIC, key=event["event_id"].encode(), value=data)
            except (KafkaException, ConnectionPending, BufferError) as exc:
                LOG.warning("Publish failed: %s", exc)
                return self.reply(503, {"error": "Kafka delivery not confirmed", "event_id": event["event_id"]})
            return self.reply(202, {
                "event_id": event["event_id"], "schema_version": version,
                "partition": result.partition(), "offset": result.offset(),
                "timestamp_us": event["timestamp_us"],
            })

    with http_server(8080, WmsHandler) as server:
        LOG.info("WMS listening on :8080")
        server.serve_forever()


if __name__ == "__main__":
    configure_logging()
    serve(EventCodec(), kafka_producer())
