"""SQLite storage and fast query layer for Spark-computed web log analytics."""

from __future__ import annotations

import gzip
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from backend.config import BACKEND_ASSETS_DIR, DB_PATH, LOCAL_DATA_DIR

_DB_LOCK = threading.RLock()
_SEEDED_PATHS: set[Path] = set()


def _connect(db_path: Path = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_db(db_path: Path = DB_PATH) -> None:
    """Create tables and analytical indexes if they do not yet exist."""
    with _DB_LOCK:
        with _connect(db_path) as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS datasets (
                    dataset_id TEXT PRIMARY KEY,
                    label TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    spark_version TEXT NOT NULL,
                    cores INTEGER NOT NULL,
                    elapsed_sec REAL NOT NULL,
                    total_lines INTEGER NOT NULL,
                    valid_requests INTEGER NOT NULL,
                    malformed_lines INTEGER NOT NULL,
                    distinct_urls INTEGER NOT NULL,
                    distinct_hosts INTEGER NOT NULL,
                    count_404 INTEGER NOT NULL,
                    error_rate_404 REAL NOT NULL,
                    total_bytes INTEGER NOT NULL,
                    malformed_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS url_stats (
                    dataset_id TEXT NOT NULL,
                    url TEXT NOT NULL,
                    hits INTEGER NOT NULL,
                    hits_2xx INTEGER NOT NULL,
                    hits_3xx INTEGER NOT NULL,
                    hits_404 INTEGER NOT NULL,
                    hits_other INTEGER NOT NULL,
                    total_bytes INTEGER NOT NULL,
                    category TEXT NOT NULL,
                    PRIMARY KEY (dataset_id, url)
                );

                CREATE INDEX IF NOT EXISTS idx_url_hits
                    ON url_stats (dataset_id, hits DESC, url ASC);
                CREATE INDEX IF NOT EXISTS idx_url_404
                    ON url_stats (dataset_id, hits_404 DESC, url ASC);
                CREATE INDEX IF NOT EXISTS idx_url_cat
                    ON url_stats (dataset_id, category, hits DESC);

                CREATE TABLE IF NOT EXISTS host_stats (
                    dataset_id TEXT NOT NULL,
                    host TEXT NOT NULL,
                    hits INTEGER NOT NULL,
                    hits_404 INTEGER NOT NULL,
                    total_bytes INTEGER NOT NULL,
                    PRIMARY KEY (dataset_id, host)
                );

                CREATE INDEX IF NOT EXISTS idx_host_hits
                    ON host_stats (dataset_id, hits DESC, host ASC);

                CREATE TABLE IF NOT EXISTS status_stats (
                    dataset_id TEXT NOT NULL,
                    status_code INTEGER NOT NULL,
                    hits INTEGER NOT NULL,
                    PRIMARY KEY (dataset_id, status_code)
                );

                CREATE TABLE IF NOT EXISTS method_stats (
                    dataset_id TEXT NOT NULL,
                    method TEXT NOT NULL,
                    hits INTEGER NOT NULL,
                    PRIMARY KEY (dataset_id, method)
                );

                CREATE TABLE IF NOT EXISTS daily_stats (
                    dataset_id TEXT NOT NULL,
                    day TEXT NOT NULL,
                    hits INTEGER NOT NULL,
                    count_404 INTEGER NOT NULL,
                    total_bytes INTEGER NOT NULL,
                    PRIMARY KEY (dataset_id, day)
                );

                CREATE TABLE IF NOT EXISTS hourly_stats (
                    dataset_id TEXT NOT NULL,
                    hour TEXT NOT NULL,
                    hits INTEGER NOT NULL,
                    count_404 INTEGER NOT NULL,
                    total_bytes INTEGER NOT NULL,
                    PRIMARY KEY (dataset_id, hour)
                );

                CREATE TABLE IF NOT EXISTS benchmarks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    dataset_id TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    top_k INTEGER NOT NULL,
                    spark_json TEXT NOT NULL,
                    baseline_json TEXT NOT NULL,
                    parity_json TEXT NOT NULL
                );
                """
            )
    seed_precomputed_datasets(db_path)


def seed_precomputed_datasets(db_path: Path = DB_PATH) -> None:
    """Seed SQLite from precomputed gzipped snapshots when datasets are missing."""
    resolved = db_path.resolve()
    if resolved in _SEEDED_PATHS:
        return
    with _DB_LOCK:
        if resolved in _SEEDED_PATHS:
            return
        _SEEDED_PATHS.add(resolved)
        with _connect(db_path) as conn:
            existing = {
                r["dataset_id"]
                for r in conn.execute("SELECT dataset_id FROM datasets").fetchall()
            }
        for ds_id in ("full", "sample"):
            if ds_id in existing:
                continue
            snap = next(
                (
                    d / f"precomputed_{ds_id}.json.gz"
                    for d in (BACKEND_ASSETS_DIR, LOCAL_DATA_DIR)
                    if (d / f"precomputed_{ds_id}.json.gz").exists()
                ),
                None,
            )
            if snap is None:
                continue
            with gzip.open(snap, "rt", encoding="utf-8") as fh:
                payload = json.load(fh)
            save_analytics(payload["dataset_id"], payload["label"], payload["analytics"], db_path=db_path)
            bench = payload.get("benchmark")
            if bench:
                save_benchmark(
                    payload["dataset_id"],
                    bench["top_k"],
                    bench["spark"],
                    bench["baseline"],
                    bench["parity"],
                    db_path=db_path,
                )


def save_analytics(
    dataset_id: str,
    label: str,
    analytics: dict[str, Any],
    db_path: Path = DB_PATH,
) -> None:
    """Persist PySpark-computed analytics snapshot for a dataset."""
    init_db(db_path)
    s = analytics["summary"]
    now = datetime.now(timezone.utc).isoformat()
    with _DB_LOCK:
        with _connect(db_path) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO datasets (
                    dataset_id, label, updated_at, spark_version, cores, elapsed_sec,
                    total_lines, valid_requests, malformed_lines, distinct_urls,
                    distinct_hosts, count_404, error_rate_404, total_bytes, malformed_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    dataset_id,
                    label,
                    now,
                    analytics["spark_version"],
                    analytics["cores"],
                    analytics["elapsed_sec"],
                    s["total_lines"],
                    s["valid_requests"],
                    s["malformed_lines"],
                    s["distinct_urls"],
                    s["distinct_hosts"],
                    s["count_404"],
                    s["error_rate_404"],
                    s["total_bytes"],
                    json.dumps(analytics["malformed_samples"]),
                ),
            )
            for tbl in (
                "url_stats",
                "host_stats",
                "status_stats",
                "method_stats",
                "daily_stats",
                "hourly_stats",
            ):
                conn.execute(f"DELETE FROM {tbl} WHERE dataset_id = ?", (dataset_id,))

            conn.executemany(
                """
                INSERT INTO url_stats (
                    dataset_id, url, hits, hits_2xx, hits_3xx, hits_404, hits_other, total_bytes, category
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [(dataset_id, *row) for row in analytics["url_rows"]],
            )
            conn.executemany(
                """
                INSERT INTO host_stats (dataset_id, host, hits, hits_404, total_bytes)
                VALUES (?, ?, ?, ?, ?)
                """,
                [(dataset_id, *row) for row in analytics["host_rows"]],
            )
            conn.executemany(
                "INSERT INTO status_stats (dataset_id, status_code, hits) VALUES (?, ?, ?)",
                [(dataset_id, code, hits) for code, hits in analytics["status_rows"]],
            )
            conn.executemany(
                "INSERT INTO method_stats (dataset_id, method, hits) VALUES (?, ?, ?)",
                [(dataset_id, method, hits) for method, hits in analytics["method_rows"]],
            )
            conn.executemany(
                "INSERT INTO daily_stats (dataset_id, day, hits, count_404, total_bytes) VALUES (?, ?, ?, ?, ?)",
                [(dataset_id, *row) for row in analytics["daily_rows"]],
            )
            conn.executemany(
                "INSERT INTO hourly_stats (dataset_id, hour, hits, count_404, total_bytes) VALUES (?, ?, ?, ?, ?)",
                [(dataset_id, *row) for row in analytics["hourly_rows"]],
            )
            conn.commit()


def save_benchmark(
    dataset_id: str,
    top_k: int,
    spark_res: dict[str, Any],
    baseline_res: dict[str, Any],
    parity: list[dict[str, Any]],
    db_path: Path = DB_PATH,
) -> dict[str, Any]:
    """Store benchmark comparison run between PySpark and single-machine Python."""
    init_db(db_path)
    now = datetime.now(timezone.utc).isoformat()
    with _DB_LOCK:
        with _connect(db_path) as conn:
            cur = conn.execute(
                """
                INSERT INTO benchmarks (dataset_id, created_at, top_k, spark_json, baseline_json, parity_json)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    dataset_id,
                    now,
                    top_k,
                    json.dumps(spark_res),
                    json.dumps(baseline_res),
                    json.dumps(parity),
                ),
            )
            conn.commit()
            bench_id = cur.lastrowid
    return {
        "id": bench_id,
        "dataset_id": dataset_id,
        "created_at": now,
        "top_k": top_k,
        "spark": spark_res,
        "baseline": baseline_res,
        "parity": parity,
    }


def list_indexed_datasets(db_path: Path = DB_PATH) -> list[dict[str, Any]]:
    init_db(db_path)
    with _DB_LOCK:
        with _connect(db_path) as conn:
            rows = conn.execute(
                """
                SELECT dataset_id, label, updated_at, spark_version, cores, elapsed_sec,
                       total_lines, valid_requests, malformed_lines, distinct_urls,
                       distinct_hosts, count_404, error_rate_404, total_bytes
                FROM datasets ORDER BY updated_at DESC
                """
            ).fetchall()
            return [dict(r) for r in rows]


def get_dataset_overview(dataset_id: str, db_path: Path = DB_PATH) -> dict[str, Any] | None:
    init_db(db_path)
    with _DB_LOCK:
        with _connect(db_path) as conn:
            meta = conn.execute("SELECT * FROM datasets WHERE dataset_id = ?", (dataset_id,)).fetchone()
            if meta is None:
                return None

            statuses = [
                dict(r)
                for r in conn.execute(
                    "SELECT status_code, hits FROM status_stats WHERE dataset_id = ? ORDER BY status_code",
                    (dataset_id,),
                ).fetchall()
            ]
            methods = [
                dict(r)
                for r in conn.execute(
                    "SELECT method, hits FROM method_stats WHERE dataset_id = ? ORDER BY hits DESC",
                    (dataset_id,),
                ).fetchall()
            ]
            daily = [
                dict(r)
                for r in conn.execute(
                    "SELECT day, hits, count_404, total_bytes FROM daily_stats WHERE dataset_id = ? ORDER BY day",
                    (dataset_id,),
                ).fetchall()
            ]
            hourly = [
                dict(r)
                for r in conn.execute(
                    "SELECT hour, hits, count_404, total_bytes FROM hourly_stats WHERE dataset_id = ? ORDER BY hour",
                    (dataset_id,),
                ).fetchall()
            ]
            categories = [
                dict(r)
                for r in conn.execute(
                    """
                    SELECT category, COUNT(*) AS distinct_urls, SUM(hits) AS total_hits, SUM(total_bytes) AS total_bytes
                    FROM url_stats WHERE dataset_id = ?
                    GROUP BY category ORDER BY total_hits DESC
                    """,
                    (dataset_id,),
                ).fetchall()
            ]
            meta_dict = dict(meta)
            malformed_samples = json.loads(meta_dict.pop("malformed_json"))
            return {
                "summary": meta_dict,
                "statuses": statuses,
                "methods": methods,
                "daily": daily,
                "hourly": hourly,
                "categories": categories,
                "malformed_samples": malformed_samples,
            }


def lookup_urls_indexed(dataset_id: str, urls: list[str], db_path: Path = DB_PATH) -> list[dict[str, Any]]:
    """Look up hit counts and metadata for given URLs, reporting 0 hits when absent."""
    init_db(db_path)
    with _DB_LOCK:
        with _connect(db_path) as conn:
            meta = conn.execute(
                "SELECT valid_requests FROM datasets WHERE dataset_id = ?", (dataset_id,)
            ).fetchone()
            total_valid = int(meta["valid_requests"]) if meta else 0

            results: list[dict[str, Any]] = []
            for url in urls:
                row = conn.execute(
                    """
                    SELECT url, hits, hits_2xx, hits_3xx, hits_404, hits_other, total_bytes, category
                    FROM url_stats WHERE dataset_id = ? AND url = ?
                    """,
                    (dataset_id, url),
                ).fetchone()
                if row is None:
                    results.append(
                        {
                            "url": url,
                            "hits": 0,
                            "present": False,
                            "status_label": "Absent (0 hits)",
                            "share_pct": 0.0,
                            "rank": None,
                            "hits_2xx": 0,
                            "hits_3xx": 0,
                            "hits_404": 0,
                            "hits_other": 0,
                            "total_bytes": 0,
                            "category": None,
                        }
                    )
                else:
                    hits = int(row["hits"])
                    rank_row = conn.execute(
                        """
                        SELECT COUNT(*) + 1 AS rnk FROM url_stats
                        WHERE dataset_id = ? AND (hits > ? OR (hits = ? AND url < ?))
                        """,
                        (dataset_id, hits, hits, url),
                    ).fetchone()
                    results.append(
                        {
                            "url": row["url"],
                            "hits": hits,
                            "present": True,
                            "status_label": "Present",
                            "share_pct": round((100.0 * hits / total_valid) if total_valid else 0.0, 4),
                            "rank": int(rank_row["rnk"]) if rank_row else None,
                            "hits_2xx": int(row["hits_2xx"]),
                            "hits_3xx": int(row["hits_3xx"]),
                            "hits_404": int(row["hits_404"]),
                            "hits_other": int(row["hits_other"]),
                            "total_bytes": int(row["total_bytes"]),
                            "category": row["category"],
                        }
                    )
            return results


def suggest_urls(dataset_id: str, query: str, limit: int = 12, db_path: Path = DB_PATH) -> list[dict[str, Any]]:
    """Suggest matching URLs ordered by hit count for fast interactive search."""
    init_db(db_path)
    q = query.strip()
    with _DB_LOCK:
        with _connect(db_path) as conn:
            if not q:
                rows = conn.execute(
                    "SELECT url, hits, category FROM url_stats WHERE dataset_id = ? ORDER BY hits DESC LIMIT ?",
                    (dataset_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT url, hits, category FROM url_stats
                    WHERE dataset_id = ? AND url LIKE ?
                    ORDER BY hits DESC LIMIT ?
                    """,
                    (dataset_id, f"%{q}%", limit),
                ).fetchall()
            return [dict(r) for r in rows]


def get_top_urls(
    dataset_id: str,
    limit: int = 10,
    category: str | None = None,
    search: str | None = None,
    db_path: Path = DB_PATH,
) -> list[dict[str, Any]]:
    init_db(db_path)
    clauses = ["dataset_id = ?"]
    params: list[Any] = [dataset_id]
    if category and category != "All":
        clauses.append("category = ?")
        params.append(category)
    if search and search.strip():
        clauses.append("url LIKE ?")
        params.append(f"%{search.strip()}%")
    where_sql = " AND ".join(clauses)
    params.append(limit)
    with _DB_LOCK:
        with _connect(db_path) as conn:
            rows = conn.execute(
                f"""
                SELECT url, hits, hits_2xx, hits_3xx, hits_404, hits_other, total_bytes, category
                FROM url_stats WHERE {where_sql}
                ORDER BY hits DESC, url ASC LIMIT ?
                """,
                params,
            ).fetchall()
            return [{"rank": idx + 1, **dict(r)} for idx, r in enumerate(rows)]


def get_top_hosts(
    dataset_id: str,
    limit: int = 10,
    search: str | None = None,
    db_path: Path = DB_PATH,
) -> list[dict[str, Any]]:
    init_db(db_path)
    clauses = ["dataset_id = ?"]
    params: list[Any] = [dataset_id]
    if search and search.strip():
        clauses.append("host LIKE ?")
        params.append(f"%{search.strip()}%")
    where_sql = " AND ".join(clauses)
    params.append(limit)
    with _DB_LOCK:
        with _connect(db_path) as conn:
            rows = conn.execute(
                f"""
                SELECT host, hits, hits_404, total_bytes
                FROM host_stats WHERE {where_sql}
                ORDER BY hits DESC, host ASC LIMIT ?
                """,
                params,
            ).fetchall()
            return [{"rank": idx + 1, **dict(r)} for idx, r in enumerate(rows)]


def get_top_404_urls(
    dataset_id: str,
    limit: int = 25,
    search: str | None = None,
    db_path: Path = DB_PATH,
) -> list[dict[str, Any]]:
    init_db(db_path)
    clauses = ["dataset_id = ?", "hits_404 > 0"]
    params: list[Any] = [dataset_id]
    if search and search.strip():
        clauses.append("url LIKE ?")
        params.append(f"%{search.strip()}%")
    where_sql = " AND ".join(clauses)
    params.append(limit)
    with _DB_LOCK:
        with _connect(db_path) as conn:
            rows = conn.execute(
                f"""
                SELECT url, hits_404, hits, category
                FROM url_stats WHERE {where_sql}
                ORDER BY hits_404 DESC, url ASC LIMIT ?
                """,
                params,
            ).fetchall()
            return [{"rank": idx + 1, **dict(r)} for idx, r in enumerate(rows)]


def get_latest_benchmark(dataset_id: str, db_path: Path = DB_PATH) -> dict[str, Any] | None:
    init_db(db_path)
    with _DB_LOCK:
        with _connect(db_path) as conn:
            row = conn.execute(
                """
                SELECT id, dataset_id, created_at, top_k, spark_json, baseline_json, parity_json
                FROM benchmarks WHERE dataset_id = ?
                ORDER BY id DESC LIMIT 1
                """,
                (dataset_id,),
            ).fetchone()
            if row is None:
                return None
            return {
                "id": row["id"],
                "dataset_id": row["dataset_id"],
                "created_at": row["created_at"],
                "top_k": row["top_k"],
                "spark": json.loads(row["spark_json"]),
                "baseline": json.loads(row["baseline_json"]),
                "parity": json.loads(row["parity_json"]),
            }
