import json
from functools import lru_cache
from io import BytesIO

import httpx
from fastavro import parse_schema, schemaless_reader, schemaless_writer

from .config import REGISTRY, ROOT, SUBJECT


SCHEMAS = {
    version: json.loads((ROOT / "schemas" / f"warehouse-event-v{version}.avsc").read_text())
    for version in (1, 2)
}
WRITERS = {version: parse_schema(schema) for version, schema in SCHEMAS.items()}


class InvalidWireEvent(Exception):
    pass


class RegistryUnavailable(Exception):
    pass


class SchemaRegistry:
    def __init__(self):
        self.client = httpx.Client(base_url=REGISTRY, timeout=4.0)

    def close(self):
        self.client.close()

    def request(self, method, path, **kwargs):
        try:
            response = self.client.request(method, path, **kwargs)
            response.raise_for_status()
        except httpx.RequestError as exc:
            raise RegistryUnavailable(str(exc)) from exc
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code in (408, 429) or exc.response.status_code >= 500:
                raise RegistryUnavailable(str(exc)) from exc
            raise
        return response.json()

    def provision(self):
        self.request("PUT", f"/config/{SUBJECT}", json={"compatibility": "BACKWARD"})
        for schema in SCHEMAS.values():
            self.request("POST", f"/subjects/{SUBJECT}/versions", json=self.payload(schema))

    def schema_ids(self):
        return {
            version: self.request("POST", f"/subjects/{SUBJECT}", json=self.payload(schema))["id"]
            for version, schema in SCHEMAS.items()
        }

    @staticmethod
    def payload(schema):
        return {"schemaType": "AVRO", "schema": json.dumps(schema)}

    @lru_cache(maxsize=32)
    def writer_schema(self, schema_id):
        try:
            registered = self.request("GET", f"/schemas/ids/{schema_id}")
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code != 404:
                raise RegistryUnavailable(str(exc)) from exc
            raise InvalidWireEvent(f"Unknown schema ID {schema_id}") from exc
        schema = json.loads(registered["schema"])
        for version, known_schema in SCHEMAS.items():
            if schema == known_schema:
                return version, WRITERS[version]
        raise InvalidWireEvent(f"Unsupported writer schema ID {schema_id}")

    def decode(self, value):
        if value is None or len(value) < 5 or value[0] != 0:
            raise InvalidWireEvent("Expected Confluent Avro framing")
        schema_id = int.from_bytes(value[1:5], "big")
        version, writer = self.writer_schema(schema_id)
        buffer = BytesIO(value[5:])
        try:
            event = schemaless_reader(buffer, writer)
        except (ValueError, EOFError, IndexError, OverflowError) as exc:
            raise InvalidWireEvent(f"Invalid Avro payload: {exc}") from exc
        if buffer.read(1):
            raise InvalidWireEvent("Unexpected bytes after the Avro record")
        return version, event


def encode(version, schema_id, event):
    defaults = {
        field["name"]: field["default"]
        for field in SCHEMAS[version]["fields"]
        if "default" in field
    }
    buffer = BytesIO(b"\x00" + schema_id.to_bytes(4, "big"))
    buffer.seek(5)
    schemaless_writer(buffer, WRITERS[version], defaults | event, strict=True)
    return buffer.getvalue()
