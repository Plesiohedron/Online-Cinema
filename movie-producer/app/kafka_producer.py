import json
import logging
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Dict

from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

log = logging.getLogger(__name__)


@dataclass
class ProducerConfig:
    bootstrap: str
    schema_registry_url: str
    topic: str
    avro_schema: str
    partition_key_field: str = "user_id"
    max_retries: int = 5
    base_backoff_sec: float = 0.2


class AvroEventProducer:
    def __init__(self, cfg: ProducerConfig):
        self._cfg = cfg
        self._topic = cfg.topic
        self._key_field = cfg.partition_key_field
        self._value_ser = self._build_value_serializer()
        self._key_ser: StringSerializer = StringSerializer("utf-8")
        self._prod = self._build_producer()

    def _build_value_serializer(self) -> AvroSerializer:
        sr = SchemaRegistryClient({"url": self._cfg.schema_registry_url})
        return AvroSerializer(
            sr,
            self._cfg.avro_schema,
            to_dict=_event_to_dict,
        )

    def _build_producer(self) -> SerializingProducer:
        return SerializingProducer(
            {
                "bootstrap.servers": self._cfg.bootstrap,
                "enable.idempotence": True,
                "acks": "all",
                "retries": 3,
                "linger.ms": 5,
                "key.serializer": self._key_ser,
                "value.serializer": self._value_ser,
            }
        )

    def close(self) -> None:
        try:
            self._prod.flush(10)
        except Exception:
            log.exception("Producer flush on close")

    def produce(
        self,
        event: Dict[str, Any],
        on_success: Callable[[str, str, int], None] | None = None,
    ) -> None:
        key_val = str(event.get(self._key_field, ""))
        last_err: Exception | None = None
        for attempt in range(self._cfg.max_retries):
            try:
                self._deliver(key_val, event, on_success)
                return
            except Exception as e:
                last_err = e
                delay = self._cfg.base_backoff_sec * (2**attempt)
                log.warning("Kafka publish failed (attempt %s): %s", attempt + 1, e)
                time.sleep(min(delay, 5.0))
        if last_err:
            raise last_err

    def _deliver(
        self,
        key: str,
        value: Dict[str, Any],
        on_success: Callable[[str, str, int], None] | None,
    ) -> None:
        err_holder: list = [None]

        def _cb(err, msg) -> None:
            err_holder[0] = err

        self._prod.produce(
            topic=self._topic,
            key=key,
            value=value,
            on_delivery=_cb,
        )
        self._prod.flush(30)
        if err_holder[0] is not None:
            raise RuntimeError(f"Kafka delivery failed: {err_holder[0]}")
        if on_success is not None:
            ts = int(value.get("timestamp", 0) or 0)
            on_success(
                str(value.get("event_id", "")),
                str(value.get("event_type", "")),
                ts,
            )


def _event_to_dict(event, ctx) -> dict:
    if isinstance(event, dict):
        return event
    raise TypeError("expected dict for Avro")


def new_event_id() -> str:
    return str(uuid.uuid4())
