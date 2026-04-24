import os
import time
import uuid

import httpx
import pytest

PRODUCER = os.environ.get("PRODUCER_URL", "http://127.0.0.1:8000")
CH = os.environ.get("CH_HOST", "http://127.0.0.1:8123")
CH_USER = os.environ.get("CH_USER", "default")
CH_PASS = os.environ.get("CH_PASS", "default")


def ch_query(q: str) -> str:
    query = q.strip()
    fmt_query = (
        query
        if query.upper().startswith("ALTER ")
        else f"{query} FORMAT TabSeparated"
    )
    with httpx.Client(
        base_url=CH, auth=(CH_USER, CH_PASS), timeout=60.0
    ) as c:
        r = c.get("/", params={"query": fmt_query})
    r.raise_for_status()
    return r.text


def test_producer_to_clickhouse() -> None:
    eid = str(uuid.uuid4())
    body = {
        "event_id": eid,
        "user_id": f"e2e_{eid[:8]}",
        "movie_id": "e2e_movie",
        "event_type": "VIEW_FINISHED",
        "timestamp": 1714147200000,
        "device_type": "DESKTOP",
        "session_id": "e2e_s",
        "progress_seconds": 120,
    }
    for _ in range(30):
        try:
            with httpx.Client(timeout=2.0) as c:
                h = c.get(f"{PRODUCER}/health")
            if h.status_code == 200:
                break
        except Exception:
            time.sleep(1.0)
    with httpx.Client(timeout=30.0) as c:
        p = c.post(f"{PRODUCER}/events", json=body)
    assert p.status_code in (201, 200), p.text
    data = p.json()
    assert data.get("event_id") == eid
    safe_eid = eid.replace("'", "''")
    for _ in range(40):
        time.sleep(0.5)
        try:
            s = ch_query(
                f"SELECT count() FROM movie_events WHERE event_id = '{safe_eid}'"
            )
        except Exception:
            continue
        if s.strip() and s.strip() != "0" and s.strip().split("\n", 1)[0] == "1":
            break
    else:
        pytest.fail("событие не появилось в movie_events за таймаут")
    try:
        ch_query(f"ALTER TABLE movie_events DELETE WHERE event_id = '{safe_eid}'")
    except Exception:
        pass
