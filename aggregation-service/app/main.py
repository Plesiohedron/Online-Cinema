import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger
from dateutil import parser
from fastapi import FastAPI, HTTPException, Query

from .pipeline import recompute
from .s3x import export_aggregates
from .settings import Settings, load_settings

log = logging.getLogger("aggregation")
logging.basicConfig(
    level=os.environ.get("AGG_LOG", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

_s: Settings | None = None
_job_lock = threading.Lock()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _s
    _s = load_settings()
    sched = BackgroundScheduler(
        daemon=True,
        timezone=timezone.utc,
        job_defaults={"coalesce": True, "max_instances": 1},
    )
    sec = int(_s.cron_interval_sec) if _s.cron_interval_sec and _s.cron_interval_sec > 0 else 60
    sched.add_job(
        _run_scheduled,
        trigger=IntervalTrigger(seconds=sec),
        id="recompute",
        name="recompute+export",
        next_run_time=datetime.now(timezone.utc),
    )
    sched.start()
    app.state.sched = sched
    yield
    sched.shutdown(wait=False)
    _s = None


app = FastAPI(
    title="Movie Analytics — aggregation & export", version="1.0.0", lifespan=lifespan
)


def _run_scheduled() -> None:
    if _s is None:
        return
    d = date.today() - timedelta(days=1)
    with _job_lock:
        t0 = time.time()
        log.info("scheduled cycle start (report date=%s)", d.isoformat())
        try:
            recompute(_s, target_date=d)
            if _s.export_cron:
                export_aggregates(
                    dsn=_s.postgres_dsn,
                    minio_endpoint=_s.minio_endpoint,
                    access_key=_s.minio_access_key,
                    secret_key=_s.minio_secret_key,
                    bucket=_s.minio_bucket,
                    prefix=_s.s3_daily_prefix,
                    day=d,
                    format_=_s.s3_format,
                    use_ssl=_s.s3_use_ssl,
                    max_retries=_s.s3_max_retries,
                )
        except Exception:
            log.exception("scheduled cycle failed")
        log.info("scheduled cycle end in %.2fs", time.time() - t0)


def _parse_date(s: str) -> date:
    try:
        return date.fromisoformat(s)
    except ValueError as e:
        try:
            return parser.parse(s).date()
        except Exception as e2:
            raise ValueError(f"expected YYYY-MM-DD, got: {e!r} / {e2!r}") from e2


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": "aggregation"}


@app.post("/recompute")
def trigger_recompute(
    report_date: str | None = Query(
        default=None, alias="date", description="YYYY-MM-DD, по умолчанию вчера"
    ),
) -> dict:
    if _s is None:
        raise HTTPException(503, "not ready")
    d = _parse_date(report_date) if report_date else date.today() - timedelta(days=1)
    try:
        return recompute(_s, target_date=d)
    except Exception as e:
        log.exception("recompute")
        raise HTTPException(500, str(e)) from e


@app.post("/export")
def trigger_export(
    report_date: str | None = Query(
        default=None, alias="date", description="YYYY-MM-DD, по умолчанию вчера"
    ),
) -> dict:
    if _s is None:
        raise HTTPException(503, "not ready")
    d = _parse_date(report_date) if report_date else date.today() - timedelta(days=1)
    try:
        key = export_aggregates(
            dsn=_s.postgres_dsn,
            minio_endpoint=_s.minio_endpoint,
            access_key=_s.minio_access_key,
            secret_key=_s.minio_secret_key,
            bucket=_s.minio_bucket,
            prefix=_s.s3_daily_prefix,
            day=d,
            format_=_s.s3_format,
            use_ssl=_s.s3_use_ssl,
            max_retries=_s.s3_max_retries,
        )
        return {"s3_key": key, "date": d.isoformat()}
    except Exception as e:
        log.exception("export")
        raise HTTPException(500, str(e)) from e
