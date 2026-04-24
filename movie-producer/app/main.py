import asyncio
import logging
import os
import random
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, model_validator

from .kafka_producer import AvroEventProducer, ProducerConfig, new_event_id
from .settings import load_settings

log = logging.getLogger("movie_producer")
logging.basicConfig(
    level=os.environ.get("PRODUCER_LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

_producer: AvroEventProducer | None = None
_settings = None
_gen_task: asyncio.Task | None = None


def _read_schema(path: str) -> str:
    with open(path, encoding="utf-8") as f:
        return f.read()


class EventType(str, Enum):
    VIEW_STARTED = "VIEW_STARTED"
    VIEW_FINISHED = "VIEW_FINISHED"
    VIEW_PAUSED = "VIEW_PAUSED"
    VIEW_RESUMED = "VIEW_RESUMED"
    LIKED = "LIKED"
    SEARCHED = "SEARCHED"


class DeviceType(str, Enum):
    MOBILE = "MOBILE"
    DESKTOP = "DESKTOP"
    TV = "TV"
    TABLET = "TABLET"


class EventInput(BaseModel):
    event_id: Optional[str] = None
    user_id: str
    movie_id: str
    event_type: EventType
    timestamp_ms: Optional[int] = None
    timestamp: Optional[datetime | int] = None
    device_type: DeviceType
    session_id: str
    progress_seconds: int = 0

    @model_validator(mode="after")
    def one_ts(self) -> "EventInput":
        if self.timestamp_ms is not None and self.timestamp is not None:
            raise ValueError("Укажите только одно: timestamp_ms или timestamp")
        if self.timestamp_ms is not None and self.timestamp_ms < 0:
            raise ValueError("timestamp_ms должен быть неотрицательным")
        if isinstance(self.timestamp, int) and self.timestamp < 0:
            raise ValueError("timestamp должен быть неотрицательным")
        return self


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _producer, _settings, _gen_task
    s = load_settings()
    _settings = s
    schema_str = _read_schema(s.schema_path)
    _producer = AvroEventProducer(
        ProducerConfig(
            bootstrap=s.kafka_bootstrap,
            schema_registry_url=s.schema_registry_url,
            topic=s.topic,
            avro_schema=schema_str,
            partition_key_field=s.partition_key,
        )
    )
    if s.generator_enabled:
        _gen_task = asyncio.create_task(_generator_loop(s))
    yield
    if _gen_task is not None:
        _gen_task.cancel()
        try:
            await _gen_task
        except asyncio.CancelledError:
            pass
    if _producer is not None:
        _producer.close()


app = FastAPI(
    title="Movie Event Producer",
    version="1.0.0",
    lifespan=lifespan,
)


def _to_avro(e: EventInput) -> Dict[str, Any]:
    ts: int
    if e.timestamp_ms is not None:
        ts = e.timestamp_ms
    elif isinstance(e.timestamp, int):
        ts = e.timestamp
    elif isinstance(e.timestamp, datetime):
        t = e.timestamp
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
        ts = int(t.timestamp() * 1000)
    else:
        ts = int(time.time() * 1000)
    eid = e.event_id or new_event_id()
    return {
        "event_id": eid,
        "user_id": e.user_id,
        "movie_id": e.movie_id,
        "event_type": e.event_type.value,
        "timestamp": ts,
        "device_type": e.device_type.value,
        "session_id": e.session_id,
        "progress_seconds": e.progress_seconds,
    }


def _on_pub_ok(eid: str, et: str, ts_ms: int) -> None:
    dt = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).isoformat()
    log.info("published event_id=%s event_type=%s ts=%s", eid, et, dt)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/events", status_code=201)
def post_event(body: EventInput) -> dict:
    if _producer is None:
        raise HTTPException(503, "producer not ready")
    ev = _to_avro(body)
    try:
        _producer.produce(ev, on_success=_on_pub_ok)
    except Exception as e:
        log.exception("Publish failed: %s", e)
        raise HTTPException(502, f"Kafka error: {e!s}") from e
    return {"event_id": ev["event_id"]}


async def _generator_loop(s) -> None:
    interval = s.generator_interval_sec
    while True:
        try:
            _one_realistic_session()
        except Exception:
            log.exception("Generator iteration failed")
        await asyncio.sleep(max(0.1, interval))


def _one_realistic_session() -> None:
    assert _producer is not None
    user = f"u_{random.randint(1, 200)}"
    movie = f"m_{random.randint(1, 30)}"
    session = f"s_{uuid.uuid4().hex[:12]}"
    dev = random.choice([d for d in DeviceType])
    now = int(time.time() * 1000)
    pr = 0
    order = [
        (EventType.VIEW_STARTED, 0),
        (EventType.VIEW_PAUSED, random.randint(60, 300)),
    ]
    if random.random() < 0.5:
        order.append(
            (EventType.VIEW_RESUMED, pr + random.randint(30, 120)),
        )
    pr = random.randint(800, 3600)
    order.append((EventType.VIEW_FINISHED, pr))
    t = now
    for i, (etype, p) in enumerate(order):
        t = now + i * random.randint(200, 2000)
        ev = {
            "event_id": new_event_id(),
            "user_id": user,
            "movie_id": movie,
            "event_type": etype.value,
            "timestamp": t,
            "device_type": dev.value,
            "session_id": session,
            "progress_seconds": p,
        }
        _producer.produce(ev, on_success=_on_pub_ok)
    if random.random() < 0.2:
        _producer.produce(
            {
                "event_id": new_event_id(),
                "user_id": user,
                "movie_id": movie,
                "event_type": EventType.LIKED.value,
                "timestamp": t + 1000,
                "device_type": dev.value,
                "session_id": session,
                "progress_seconds": pr,
            },
            on_success=_on_pub_ok,
        )
    if random.random() < 0.15:
        _producer.produce(
            {
                "event_id": new_event_id(),
                "user_id": user,
                "movie_id": f"m_{random.randint(1, 30)}",
                "event_type": EventType.SEARCHED.value,
                "timestamp": t + 2000,
                "device_type": dev.value,
                "session_id": session,
                "progress_seconds": 0,
            },
            on_success=_on_pub_ok,
        )
