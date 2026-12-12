"""FastAPI REST API and static frontend host for NASA Web Server Log Analysis."""

import re
import sys
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal, Optional

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from fastapi import FastAPI, File, HTTPException, Query, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from backend.config import (
    DEFAULT_LOOKUP_URLS,
    IS_VERCEL,
    PROJECT_ROOT,
    PYSPARK_AVAILABLE,
    UPLOADS_DIR,
    get_available_datasets,
    resolve_dataset_paths,
)
from backend.jobs import job_manager
from backend.parser import inspect_line
from backend.spark_engine import spark_manager
from backend.storage import (
    get_dataset_overview,
    get_latest_benchmark,
    get_top_404_urls,
    get_top_hosts,
    get_top_urls,
    init_db,
    list_indexed_datasets,
    lookup_urls_indexed,
    suggest_urls,
)

FRONTEND_DIST = PROJECT_ROOT / "frontend" / "dist"
MAX_UPLOAD_BYTES = 50 * 1024 * 1024  # 50 MB safeguard for browser upload demos

@asynccontextmanager
async def _lifespan(_app: FastAPI):
    init_db()
    yield


app = FastAPI(
    title="NASA Web Server Log Analysis API",
    description="PySpark MapReduce & URL Hit Lookup Analytics over NASA KSC HTTP Logs",
    version="1.0.0",
    lifespan=_lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


class LookupRequest(BaseModel):
    dataset_id: str = Field(default="full")
    urls: list[str] = Field(min_length=1, max_length=200)
    mode: Literal["indexed", "pyspark_live"] = Field(default="indexed")


class InspectLineRequest(BaseModel):
    line: str = Field(min_length=1, max_length=4096)


class BenchmarkRequest(BaseModel):
    dataset_id: str = Field(default="sample")
    lookup_urls: Optional[list[str]] = None
    top_k: int = Field(default=10, ge=3, le=50)
    rebuild_index: bool = Field(default=False)


@app.get("/api/health")
def health() -> dict:
    init_db()
    indexed = list_indexed_datasets()
    return {
        "status": "ok",
        "pyspark_available": PYSPARK_AVAILABLE,
        "is_vercel": IS_VERCEL,
        "indexed_datasets": [d["dataset_id"] for d in indexed],
        "default_lookup_urls": DEFAULT_LOOKUP_URLS,
    }


@app.get("/api/datasets")
def datasets() -> dict:
    init_db()
    available = {d["id"]: d for d in get_available_datasets()}
    indexed = {d["dataset_id"]: d for d in list_indexed_datasets()}

    merged = []
    for ds_id, meta in available.items():
        idx_meta = indexed.get(ds_id)
        merged.append(
            {
                **meta,
                "indexed": idx_meta is not None,
                "valid_requests": idx_meta["valid_requests"] if idx_meta else None,
                "distinct_urls": idx_meta["distinct_urls"] if idx_meta else None,
                "updated_at": idx_meta["updated_at"] if idx_meta else None,
            }
        )
    # Include custom uploaded datasets that exist in SQLite
    for ds_id, idx_meta in indexed.items():
        if ds_id not in available:
            merged.append(
                {
                    "id": ds_id,
                    "label": idx_meta["label"],
                    "description": "Custom uploaded web server log",
                    "size_bytes": None,
                    "available": True,
                    "indexed": True,
                    "valid_requests": idx_meta["valid_requests"],
                    "distinct_urls": idx_meta["distinct_urls"],
                    "updated_at": idx_meta["updated_at"],
                    "custom": True,
                }
            )
    return {"datasets": merged, "default_lookup_urls": DEFAULT_LOOKUP_URLS}


@app.get("/api/overview")
def overview(dataset: str = Query(default="full")) -> dict:
    data = get_dataset_overview(dataset)
    if data is None:
        raise HTTPException(
            status_code=404,
            detail=f"Dataset '{dataset}' has not been indexed yet. Run the PySpark pipeline first.",
        )
    benchmark = get_latest_benchmark(dataset)
    return {**data, "benchmark": benchmark}


@app.post("/api/lookup")
def lookup_urls(payload: LookupRequest) -> dict:
    cleaned_urls = []
    seen = set()
    for raw_u in payload.urls:
        u = raw_u.strip()
        if u and u not in seen:
            seen.add(u)
            cleaned_urls.append(u)

    if not cleaned_urls:
        raise HTTPException(status_code=400, detail="Provide at least one non-empty URL.")

    if payload.mode == "indexed":
        overview_data = get_dataset_overview(payload.dataset_id)
        if overview_data is None:
            raise HTTPException(
                status_code=404,
                detail=f"Dataset '{payload.dataset_id}' is not indexed yet.",
            )
        rows = lookup_urls_indexed(payload.dataset_id, cleaned_urls)
        return {
            "dataset_id": payload.dataset_id,
            "mode": "indexed",
            "results": rows,
        }

    # Live PySpark RDD url_counts.lookup(url) execution
    if not PYSPARK_AVAILABLE:
        raise HTTPException(
            status_code=400,
            detail="Live PySpark JVM mode requires local Spark + Java 17. On serverless Vercel, use 'Indexed Spark (<5ms)' which queries the precomputed PySpark 4.2.1 index.",
        )

    try:
        paths = resolve_dataset_paths(payload.dataset_id)
    except (FileNotFoundError, ValueError) as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    live_res = spark_manager.live_url_lookup(payload.dataset_id, paths, cleaned_urls)
    # Enrich with indexed metadata (category, status breakdown, rank, share) if available
    indexed_map = {
        r["url"]: r for r in lookup_urls_indexed(payload.dataset_id, cleaned_urls)
    } if get_dataset_overview(payload.dataset_id) else {}

    enriched = []
    for item in live_res["results"]:
        extra = indexed_map.get(item["url"], {})
        enriched.append(
            {
                **item,
                "share_pct": extra.get("share_pct", 0.0),
                "rank": extra.get("rank"),
                "hits_2xx": extra.get("hits_2xx", 0),
                "hits_3xx": extra.get("hits_3xx", 0),
                "hits_404": extra.get("hits_404", 0),
                "hits_other": extra.get("hits_other", 0),
                "total_bytes": extra.get("total_bytes", 0),
                "category": extra.get("category"),
            }
        )
    live_res["results"] = enriched
    return live_res


@app.get("/api/urls/suggest")
def url_suggestions(
    dataset: str = Query(default="full"),
    q: str = Query(default=""),
    limit: int = Query(default=12, ge=1, le=50),
) -> dict:
    return {"suggestions": suggest_urls(dataset, q, limit=limit)}


@app.get("/api/top-urls")
def top_urls(
    dataset: str = Query(default="full"),
    limit: int = Query(default=10, ge=1, le=100),
    category: str = Query(default="All"),
    q: str = Query(default=""),
) -> dict:
    return {"items": get_top_urls(dataset, limit=limit, category=category, search=q)}


@app.get("/api/top-hosts")
def top_hosts(
    dataset: str = Query(default="full"),
    limit: int = Query(default=10, ge=1, le=100),
    q: str = Query(default=""),
) -> dict:
    return {"items": get_top_hosts(dataset, limit=limit, search=q)}


@app.get("/api/errors/404")
def errors_404(
    dataset: str = Query(default="full"),
    limit: int = Query(default=25, ge=1, le=200),
    q: str = Query(default=""),
) -> dict:
    return {"items": get_top_404_urls(dataset, limit=limit, search=q)}


@app.post("/api/inspect-line")
def inspect_log_line(payload: InspectLineRequest) -> dict:
    return inspect_line(payload.line)


@app.post("/api/benchmarks/run", status_code=202)
def run_benchmark(payload: BenchmarkRequest) -> dict:
    try:
        resolve_dataset_paths(payload.dataset_id)
    except (FileNotFoundError, ValueError) as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    job = job_manager.submit_benchmark_job(
        dataset_id=payload.dataset_id,
        lookup_urls=payload.lookup_urls,
        top_k=payload.top_k,
        rebuild_index=payload.rebuild_index,
    )
    return job


@app.get("/api/benchmarks/latest")
def latest_benchmark(dataset: str = Query(default="full")) -> dict:
    bench = get_latest_benchmark(dataset)
    if bench is None:
        raise HTTPException(status_code=404, detail=f"No benchmark recorded for '{dataset}'.")
    return bench


@app.get("/api/jobs")
def list_jobs() -> dict:
    return {"jobs": job_manager.list_jobs()}


@app.get("/api/jobs/{job_id}")
def get_job(job_id: str) -> dict:
    job = job_manager.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@app.post("/api/upload", status_code=202)
async def upload_log(file: UploadFile = File(...)) -> dict:
    if not file.filename:
        raise HTTPException(status_code=400, detail="Missing filename")

    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="Uploaded file is empty")
    if len(content) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=413, detail="Uploaded log exceeds 50 MB limit")

    safe_stem = re.sub(r"[^a-zA-Z0-9_-]", "_", Path(file.filename).stem)[:32] or "upload"
    suffix = ".gz" if file.filename.lower().endswith(".gz") else ".log"
    dataset_id = f"custom_{safe_stem}_{uuid.uuid4().hex[:6]}{suffix}"
    target = UPLOADS_DIR / dataset_id
    target.write_bytes(content)

    job = job_manager.submit_index_job(
        dataset_id=dataset_id,
        label=f"Uploaded: {file.filename}",
        log_paths=[target],
    )
    return {"dataset_id": dataset_id, "label": f"Uploaded: {file.filename}", "job": job}


if FRONTEND_DIST.exists():
    assets_dir = FRONTEND_DIST / "assets"
    if assets_dir.exists():
        app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="assets")

    @app.get("/{full_path:path}")
    def serve_spa(full_path: str):
        if full_path.startswith("api/"):
            raise HTTPException(status_code=404, detail="Not found")
        candidate = (FRONTEND_DIST / full_path).resolve()
        if full_path and candidate.is_file() and str(candidate).startswith(str(FRONTEND_DIST.resolve())):
            return FileResponse(candidate)
        return FileResponse(FRONTEND_DIST / "index.html")
