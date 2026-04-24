import logging
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

import psycopg2
import psycopg2.extras

from .ch_client import get_client
from .settings import Settings

log = logging.getLogger("aggregation")


def _d(d: date) -> str:
    return d.isoformat()


def recompute(
    s: Settings,
    target_date: Optional[date] = None,
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    if target_date is None:
        target_date = date.today() - timedelta(days=1)
    rday = target_date
    rstr = _d(rday)

    ch = get_client(s)
    computed = datetime.now(timezone.utc)
    ch_rows: List[Tuple[date, str, str, float, datetime]] = []

    dau = float(
        ch.query(
            f"""
        SELECT toFloat64(uniqExact(user_id))
        FROM movie_events
        WHERE toDate(event_time) = toDate('{rstr}')
        """
        ).result_rows[0][0]
    )
    ch_rows.append((rday, "dau", "", dau, computed))

    avg_v = ch.query(
        f"""
        SELECT toFloat64(avgIf(progress_seconds, event_type = 'VIEW_FINISHED'))
        FROM movie_events
        WHERE toDate(event_time) = toDate('{rstr}')
        """
    ).result_rows[0][0]
    ch_rows.append(
        (rday, "avg_watch_time_finished", "", float(avg_v or 0.0), computed)
    )

    cts = ch.query(
        f"""
        SELECT
            toFloat64(countIf(event_type = 'VIEW_FINISHED')),
            toFloat64(countIf(event_type = 'VIEW_STARTED'))
        FROM movie_events
        WHERE toDate(event_time) = toDate('{rstr}')
        """
    ).result_rows[0]
    fin, sta = cts[0] or 0, cts[1] or 0
    ch_rows.append(
        (rday, "view_conversion", "", (fin / sta) if sta else 0.0, computed)
    )

    r1 = _retention_ratio(ch, rday, rday - timedelta(days=1), rstr)
    r7 = _retention_ratio(ch, rday, rday - timedelta(days=7), rstr)
    ch_rows.append((rday, "retention_d1", "", r1, computed))
    ch_rows.append((rday, "retention_d7", "", r7, computed))

    top = ch.query(
        f"""
        SELECT movie_id, toFloat64(count()) AS c
        FROM movie_events
        WHERE toDate(event_time) = toDate('{rstr}') AND event_type = 'VIEW_FINISHED'
        GROUP BY movie_id
        ORDER BY c DESC
        LIMIT 5
        """
    ).result_rows
    for mid, c in top:
        ch_rows.append(
            (rday, "top_movie_count", str(mid), float(c), computed)
        )

    ch.insert(
        "analytics_metrics_daily",
        ch_rows,
        column_names=["metric_date", "metric_name", "dimension", "value", "computed_at"],
    )

    _insert_cohorts_ch(ch, computed)

    _pg_upsert(s.postgres_dsn, ch_rows, computed)

    n_raw = int(
        ch.query(
            f"SELECT count() FROM movie_events WHERE toDate(event_time) = toDate('{rstr}')"
        ).result_rows[0][0]
    )
    took = time.perf_counter() - t0
    log.info(
        "cycle done for %s, raw_events=%s, metric_rows=%s, time_sec=%.3f",
        rstr,
        n_raw,
        len(ch_rows),
        took,
    )
    return {"date": rstr, "raw_events": n_raw, "metrics": len(ch_rows), "sec": took}


def _retention_ratio(
    ch, report_day: date, cohort_base_day: date, rstr: str
) -> float:
    cstr = _d(cohort_base_day)
    res = ch.query(
        f"""
        WITH
        firsts AS (
            SELECT user_id, min(toDate(event_time)) AS first_d
            FROM movie_events
            WHERE event_type = 'VIEW_STARTED'
            GROUP BY user_id
        )
        SELECT
            if(
                uniqExact(f.user_id) = 0,
                0,
                toFloat64(uniqExactIf(f.user_id, a.f = 1)) / toFloat64(uniqExact(f.user_id))
            )
        FROM firsts f
        LEFT ANY JOIN (
            SELECT DISTINCT user_id, toUInt8(1) AS f
            FROM movie_events
            WHERE toDate(event_time) = toDate('{rstr}')
        ) AS a ON a.user_id = f.user_id
        WHERE f.first_d = toDate('{cstr}')
        """
    )
    v = res.result_rows[0][0]
    return float(v) if v is not None else 0.0


def _insert_cohorts_ch(ch, computed: datetime) -> None:
    urows = ch.query(
        """
        SELECT user_id, min(toDate(event_time)) AS cohort
        FROM movie_events
        WHERE event_type = 'VIEW_STARTED'
        GROUP BY user_id
        """
    ).result_rows
    arows = ch.query(
        """
        SELECT user_id, toDate(event_time) AS d
        FROM movie_events
        GROUP BY user_id, d
        """
    ).result_rows
    acts: Set[Tuple[str, date]] = set((str(a[0]), a[1]) for a in arows)
    by_cohort: Dict[date, List[str]] = defaultdict(list)
    for uid, c in urows:
        by_cohort[c].append(str(uid))
    coh_rows: List[Tuple[date, int, float, datetime]] = []
    for cohort_date, uids in by_cohort.items():
        m = max(len(uids), 1)
        for n in range(0, 8):
            back = 0
            for u in uids:
                if (u, cohort_date + timedelta(days=n)) in acts:
                    back += 1
            coh_rows.append(
                (cohort_date, n, float(back) / m, computed)
            )
    if not coh_rows:
        return
    ch.insert(
        "analytics_cohort_retention",
        coh_rows,
        column_names=["cohort_date", "day_offset", "rate", "computed_at"],
    )
    log.info("cohort: inserted %s rows (cohorts×8)", len(coh_rows))


def _pg_upsert(
    dsn: str, rows: List[Tuple[date, str, str, float, datetime]], computed: datetime
) -> None:
    for attempt in range(1, 5):
        try:
            with psycopg2.connect(
                dsn, cursor_factory=psycopg2.extras.DictCursor
            ) as conn:
                with conn.cursor() as cur:
                    for md, name, dim, val, _c in rows:
                        if name == "top_movie_count":
                            ex = psycopg2.extras.Json({"movie_id": dim})
                        else:
                            ex = psycopg2.extras.Json({})
                        cur.execute(
                            """
                            INSERT INTO daily_metrics
                                (metric_date, metric_name, dimension, value, extra, computed_at)
                            VALUES (%s, %s, %s, %s, %s, %s)
                            ON CONFLICT (metric_date, metric_name, dimension)
                            DO UPDATE SET
                                value = EXCLUDED.value,
                                extra = EXCLUDED.extra,
                                computed_at = EXCLUDED.computed_at
                            """,
                            (md, name, dim, val, ex, computed),
                        )
                conn.commit()
            return
        except Exception:
            log.exception("Postgres write attempt %s failed", attempt)
            time.sleep(0.3 * (2 ** (attempt - 1)))
    raise RuntimeError("Postgres: все попытки записи исчерпаны")
