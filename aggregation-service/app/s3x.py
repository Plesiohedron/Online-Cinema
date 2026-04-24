import csv
import io
import json
import logging
import time
from datetime import date
from typing import Any, Dict, List

import boto3
import botocore
import psycopg2
import psycopg2.extras

log = logging.getLogger("s3x")


def export_aggregates(
    dsn: str,
    minio_endpoint: str,
    access_key: str,
    secret_key: str,
    bucket: str,
    prefix: str,
    day: date,
    format_: str = "json",
    use_ssl: bool = False,
    max_retries: int = 4,
) -> str:
    scheme = "https" if use_ssl else "http"
    s3 = boto3.client(
        "s3",
        endpoint_url=f"{scheme}://{minio_endpoint}",
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=botocore.config.Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    d_str = day.isoformat()
    rows = _load_metrics(dsn, day)
    if format_.lower() == "json":
        body = _json_payload(d_str, rows)
        key = f"{prefix}/{d_str}/aggregates.json"
        content_type = "application/json; charset=utf-8"
    elif format_.lower() == "csv":
        body = _csv_payload(d_str, rows)
        key = f"{prefix}/{d_str}/aggregates.csv"
        content_type = "text/csv; charset=utf-8"
    else:
        raise ValueError("S3_FORMAT: json or csv")
    for attempt in range(1, max_retries + 1):
        try:
            s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=body.encode("utf-8"),
                ContentType=content_type,
            )
            with psycopg2.connect(dsn) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO s3_export_log (target_date, s3_path, exported_at)
                        VALUES (%s, %s, now())
                        ON CONFLICT (target_date, s3_path) DO UPDATE SET exported_at = now()
                        """,
                        (day, f"s3://{bucket}/{key}"),
                    )
                conn.commit()
            return key
        except Exception:
            log.exception("S3 export attempt %s failed for %s", attempt, d_str)
            time.sleep(0.4 * (2 ** (attempt - 1)))
    raise RuntimeError("S3: все попытки исчерпаны")


def _load_metrics(dsn: str, day: date) -> List[Dict[str, Any]]:
    with psycopg2.connect(
        dsn, cursor_factory=psycopg2.extras.RealDictCursor
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT metric_date, metric_name, dimension, value, extra, computed_at
                FROM daily_metrics
                WHERE metric_date = %s
                ORDER BY metric_name, dimension
                """,
                (day,),
            )
            return [dict(x) for x in cur.fetchall()]


def _json_payload(d_str: str, rows: List[Dict[str, Any]]) -> str:
    ct = None
    for r in rows:
        if r.get("computed_at"):
            ct = r["computed_at"]
            break
    o = {
        "metric_date": d_str,
        "computed_at": ct.isoformat() if ct and hasattr(ct, "isoformat") else str(ct),
        "rows": [
            {
                "metric": r["metric_name"],
                "dimension": r.get("dimension") or "",
                "value": float(r["value"]) if r["value"] is not None else None,
                "extra": r.get("extra"),
            }
            for r in rows
        ],
    }
    return json.dumps(o, ensure_ascii=False, indent=2, default=str)


def _csv_payload(d_str: str, rows: List[Dict[str, Any]]) -> str:
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(
        [
            "metric_date",
            "metric_name",
            "dimension",
            "value",
            "computed_at",
        ]
    )
    for r in rows:
        w.writerow(
            [
                d_str,
                r.get("metric_name", ""),
                r.get("dimension") or "",
                r.get("value"),
                r.get("computed_at", ""),
            ]
        )
    return out.getvalue()
