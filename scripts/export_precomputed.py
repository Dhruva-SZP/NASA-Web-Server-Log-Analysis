"""Export compact gzipped JSON snapshots from artifacts/nasa_logs.db for serverless seeding."""

from __future__ import annotations

import gzip
import json
import sqlite3
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from backend.config import BACKEND_ASSETS_DIR, DB_PATH


def export_dataset(dataset_id: str, host_limit: int = 1000) -> Path | None:
    if not DB_PATH.exists():
        raise FileNotFoundError(f"Database not found: {DB_PATH}")

    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    try:
        meta = conn.execute("SELECT * FROM datasets WHERE dataset_id = ?", (dataset_id,)).fetchone()
        if meta is None:
            return None

        meta_dict = dict(meta)
        malformed_samples = json.loads(meta_dict.pop("malformed_json"))

        url_rows = [
            list(r)
            for r in conn.execute(
                """
                SELECT url, hits, hits_2xx, hits_3xx, hits_404, hits_other, total_bytes, category
                FROM url_stats WHERE dataset_id = ?
                ORDER BY hits DESC, url ASC
                """,
                (dataset_id,),
            )
        ]
        host_rows = [
            list(r)
            for r in conn.execute(
                """
                SELECT host, hits, hits_404, total_bytes
                FROM host_stats WHERE dataset_id = ?
                ORDER BY hits DESC, host ASC LIMIT ?
                """,
                (dataset_id, host_limit),
            )
        ]
        status_rows = [
            list(r)
            for r in conn.execute(
                "SELECT status_code, hits FROM status_stats WHERE dataset_id = ? ORDER BY status_code",
                (dataset_id,),
            )
        ]
        method_rows = [
            list(r)
            for r in conn.execute(
                "SELECT method, hits FROM method_stats WHERE dataset_id = ? ORDER BY hits DESC",
                (dataset_id,),
            )
        ]
        daily_rows = [
            list(r)
            for r in conn.execute(
                "SELECT day, hits, count_404, total_bytes FROM daily_stats WHERE dataset_id = ? ORDER BY day",
                (dataset_id,),
            )
        ]
        hourly_rows = [
            list(r)
            for r in conn.execute(
                "SELECT hour, hits, count_404, total_bytes FROM hourly_stats WHERE dataset_id = ? ORDER BY hour",
                (dataset_id,),
            )
        ]

        bench_row = conn.execute(
            """
            SELECT top_k, spark_json, baseline_json, parity_json
            FROM benchmarks WHERE dataset_id = ? ORDER BY id DESC LIMIT 1
            """,
            (dataset_id,),
        ).fetchone()
        benchmark = (
            {
                "top_k": bench_row["top_k"],
                "spark": json.loads(bench_row["spark_json"]),
                "baseline": json.loads(bench_row["baseline_json"]),
                "parity": json.loads(bench_row["parity_json"]),
            }
            if bench_row
            else None
        )

        payload = {
            "dataset_id": dataset_id,
            "label": meta_dict["label"],
            "analytics": {
                "spark_version": meta_dict["spark_version"],
                "cores": meta_dict["cores"],
                "elapsed_sec": meta_dict["elapsed_sec"],
                "summary": {
                    "total_lines": meta_dict["total_lines"],
                    "valid_requests": meta_dict["valid_requests"],
                    "malformed_lines": meta_dict["malformed_lines"],
                    "distinct_urls": meta_dict["distinct_urls"],
                    "distinct_hosts": meta_dict["distinct_hosts"],
                    "count_404": meta_dict["count_404"],
                    "error_rate_404": meta_dict["error_rate_404"],
                    "total_bytes": meta_dict["total_bytes"],
                },
                "url_rows": url_rows,
                "host_rows": host_rows,
                "status_rows": status_rows,
                "method_rows": method_rows,
                "daily_rows": daily_rows,
                "hourly_rows": hourly_rows,
                "malformed_samples": malformed_samples,
            },
            "benchmark": benchmark,
        }

        BACKEND_ASSETS_DIR.mkdir(parents=True, exist_ok=True)
        out_path = BACKEND_ASSETS_DIR / f"precomputed_{dataset_id}.json.gz"
        with gzip.open(out_path, "wt", encoding="utf-8") as fh:
            json.dump(payload, fh, separators=(",", ":"))
        return out_path
    finally:
        conn.close()


if __name__ == "__main__":
    for ds in ("full", "sample"):
        p = export_dataset(ds)
        if p:
            print(f"Exported {ds}: {p} ({p.stat().st_size / 1024:.1f} KB)")
