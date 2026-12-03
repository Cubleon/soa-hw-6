import io
import json
import struct
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from fastavro import parse_schema, schemaless_reader, schemaless_writer

from app.common import ConnectionPending, EventError, REGISTRY_URL, TOPIC, json_bytes

SUBJECT = f"{TOPIC}-value"
SCHEMA_DIR = Path(__file__).resolve().parents[1] / "schemas"
VERSIONS = (1, 2)
AVRO_HEADER = struct.Struct(">BI")
MEDIA_TYPE = "application/vnd.schemaregistry.v1+json"


def registry_request(method, path, data=None):
    body = None if data is None else json_bytes(data)
    request = Request(
        REGISTRY_URL + path, data=body, method=method,
        headers={"Accept": MEDIA_TYPE, "Content-Type": MEDIA_TYPE},
    )
    try:
        with urlopen(request, timeout=5) as response:
            return json.load(response)
    except HTTPError as exc:
        if exc.code == 429 or exc.code >= 500:
            raise ConnectionPending(f"Schema Registry {path}: HTTP {exc.code}") from exc
        error = exc.read().decode(errors="replace")
        raise RuntimeError(f"Schema Registry {path}: HTTP {exc.code} {error}") from exc
    except (URLError, TimeoutError, ConnectionError) as exc:
        raise ConnectionPending(f"Schema Registry {path}: {exc}") from exc


def register_schemas():
    registry_request("PUT", f"/config/{SUBJECT}", {"compatibility": "BACKWARD"})
    registered = registry_request("GET", f"/subjects/{SUBJECT}/versions") if SUBJECT in registry_request("GET", "/subjects") else []
    for version in VERSIONS:
        body = {
            "schemaType": "AVRO",
            "schema": (SCHEMA_DIR / f"warehouse-event-v{version}.avsc").read_text(),
        }
        if version not in registered:
            if version != 1:
                result = registry_request("POST", f"/compatibility/subjects/{SUBJECT}/versions/{version - 1}", body)
                if not result["is_compatible"]:
                    raise RuntimeError(f"{SUBJECT} v{version} is incompatible")
            registry_request("POST", f"/subjects/{SUBJECT}/versions", body)
        actual = registry_request("GET", f"/subjects/{SUBJECT}/versions/{version}")
        if json.loads(actual["schema"]) != json.loads(body["schema"]):
            raise RuntimeError(f"Unexpected schema registered as {SUBJECT} v{version}")


class EventCodec:
    def __init__(self):
        self.writers = {}
        self.readers = {}
        for version in VERSIONS:
            entry = registry_request("GET", f"/subjects/{SUBJECT}/versions/{version}")
            schema_id = entry["id"]
            schema = parse_schema(json.loads(entry["schema"]))
            self.writers[version] = (schema_id, schema)
            self.readers[schema_id] = (version, schema)

    def encode(self, event, version):
        schema_id, schema = self.writers[version]
        payload = io.BytesIO()
        payload.write(AVRO_HEADER.pack(0, schema_id))
        schemaless_writer(payload, schema, event, strict_allow_default=True)
        return payload.getvalue()

    def decode(self, value):
        if value is None or len(value) < AVRO_HEADER.size:
            raise EventError("INVALID_AVRO", "Missing Avro data or schema header")
        magic, schema_id = AVRO_HEADER.unpack_from(value)
        if magic != 0:
            raise EventError("INVALID_AVRO", f"Unexpected Kafka framing byte {magic}")
        if schema_id not in self.readers:
            raise EventError("UNKNOWN_SCHEMA", f"Schema ID {schema_id} is not supported by this consumer")
        version, schema = self.readers[schema_id]
        stream = io.BytesIO(value[AVRO_HEADER.size:])
        try:
            event = schemaless_reader(stream, schema)
            if stream.read(1):
                raise ValueError("Trailing Avro bytes")
        except (EOFError, ValueError, TypeError, IndexError, OverflowError) as exc:
            raise EventError("INVALID_AVRO", f"Invalid Avro payload: {exc}") from exc
        return event, version
