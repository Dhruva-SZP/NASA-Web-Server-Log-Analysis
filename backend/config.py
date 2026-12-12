"""Configuration and dataset path resolution (local PySpark + Vercel serverless)."""

from __future__ import annotations

import gzip
import importlib.util
import os
import shutil
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
BACKEND_ASSETS_DIR = Path(__file__).resolve().parent / "assets"
LOCAL_DATA_DIR = PROJECT_ROOT / "data"
PARENT_DATA_DIR = PROJECT_ROOT.parent / "data"
SAMPLE_LOG_PATH = (
    LOCAL_DATA_DIR / "sample_nasa.log"
    if (LOCAL_DATA_DIR / "sample_nasa.log").exists()
    else BACKEND_ASSETS_DIR / "sample_nasa.log"
)

IS_VERCEL = bool(os.environ.get("VERCEL") or os.environ.get("VERCEL_ENV"))
try:
    PYSPARK_AVAILABLE = importlib.util.find_spec("pyspark") is not None
except Exception:
    PYSPARK_AVAILABLE = False


def _resolve_runtime_dirs() -> tuple[Path, Path]:
    """Use project artifacts/ locally when writable, else OS temp dir (Vercel read-only fs)."""
    local_artifacts = PROJECT_ROOT / "artifacts"
    if not IS_VERCEL:
        try:
            local_artifacts.mkdir(parents=True, exist_ok=True)
            uploads = local_artifacts / "uploads"
            uploads.mkdir(parents=True, exist_ok=True)
            return local_artifacts, uploads
        except OSError:
            pass
    tmp_artifacts = Path(tempfile.gettempdir()) / "nasa_web_log_analysis"
    tmp_uploads = tmp_artifacts / "uploads"
    tmp_artifacts.mkdir(parents=True, exist_ok=True)
    tmp_uploads.mkdir(parents=True, exist_ok=True)
    return tmp_artifacts, tmp_uploads


ARTIFACTS_DIR, UPLOADS_DIR = _resolve_runtime_dirs()
DB_PATH = ARTIFACTS_DIR / "nasa_logs.db"

if not IS_VERCEL:
    LOCAL_DATA_DIR.mkdir(parents=True, exist_ok=True)

NASA_FILES = {
    "jul95": "NASA_access_log_Jul95",
    "aug95": "NASA_access_log_Aug95",
}

DEFAULT_LOOKUP_URLS = [
    "/images/NASA-logosmall.gif",
    "/shuttle/countdown/",
    "/ksc.html",
    "/history/apollo/apollo-13/apollo-13.html",
    "/shuttle/missions/sts-71/sts-71-patch-small.gif",
    "/images/this-page-does-not-exist.html",
]


def _has_raw_nasa_file(filename: str) -> bool:
    return any(
        (d / filename).exists() or (d / f"{filename}.gz").exists()
        for d in (LOCAL_DATA_DIR, PARENT_DATA_DIR)
    )


def _resolve_nasa_file(filename: str) -> Path | None:
    """Resolve an uncompressed NASA log file, decompressing .gz if needed."""
    for base_dir in (LOCAL_DATA_DIR, PARENT_DATA_DIR):
        plain = base_dir / filename
        if plain.exists() and plain.is_file():
            return plain
        gz = base_dir / f"{filename}.gz"
        if gz.exists() and gz.is_file():
            target = (ARTIFACTS_DIR if IS_VERCEL else LOCAL_DATA_DIR) / filename
            with gzip.open(gz, "rb") as fin, open(target, "wb") as fout:
                shutil.copyfileobj(fin, fout)
            return target
    return None


def resolve_dataset_paths(dataset_id: str) -> list[Path]:
    """Return concrete file paths for a dataset key ('full', 'jul95', 'aug95', 'sample')."""
    if dataset_id == "sample":
        if not SAMPLE_LOG_PATH.exists():
            raise FileNotFoundError(f"Sample dataset not found at {SAMPLE_LOG_PATH}")
        return [SAMPLE_LOG_PATH]

    if dataset_id == "jul95":
        p = _resolve_nasa_file(NASA_FILES["jul95"])
        if p is None:
            raise FileNotFoundError("NASA_access_log_Jul95 not found in data/ or ../data/")
        return [p]

    if dataset_id == "aug95":
        p = _resolve_nasa_file(NASA_FILES["aug95"])
        if p is None:
            raise FileNotFoundError("NASA_access_log_Aug95 not found in data/ or ../data/")
        return [p]

    if dataset_id == "full":
        jul = _resolve_nasa_file(NASA_FILES["jul95"])
        aug = _resolve_nasa_file(NASA_FILES["aug95"])
        if jul is None or aug is None:
            raise FileNotFoundError(
                "Raw NASA_access_log_Jul95 and NASA_access_log_Aug95 files are not on this host."
            )
        return [jul, aug]

    custom = UPLOADS_DIR / dataset_id
    if custom.exists() and custom.is_file():
        return [custom]

    raise ValueError(f"Unknown dataset_id: {dataset_id!r}")


def get_available_datasets() -> list[dict]:
    """Return metadata about datasets available on disk or via precomputed snapshots."""
    datasets = []
    has_jul = _has_raw_nasa_file(NASA_FILES["jul95"])
    has_aug = _has_raw_nasa_file(NASA_FILES["aug95"])
    has_precomputed_full = any(
        (d / "precomputed_full.json.gz").exists()
        for d in (BACKEND_ASSETS_DIR, LOCAL_DATA_DIR)
    )

    if (has_jul and has_aug) or has_precomputed_full:
        size_bytes = None
        if has_jul and has_aug:
            jul = _resolve_nasa_file(NASA_FILES["jul95"])
            aug = _resolve_nasa_file(NASA_FILES["aug95"])
            if jul and aug:
                size_bytes = jul.stat().st_size + aug.stat().st_size
        datasets.append({
            "id": "full",
            "label": "NASA Jul + Aug 1995 (Full)",
            "description": "Combined Kennedy Space Center HTTP logs (~3.46M requests, 373 MB)",
            "size_bytes": size_bytes,
            "available": True,
            "raw_available": bool(has_jul and has_aug),
        })

    if has_jul:
        jul = _resolve_nasa_file(NASA_FILES["jul95"])
        datasets.append({
            "id": "jul95",
            "label": "NASA July 1995",
            "description": "Kennedy Space Center July 1995 log (~1.89M requests)",
            "size_bytes": jul.stat().st_size if jul else None,
            "available": True,
            "raw_available": True,
        })

    if has_aug:
        aug = _resolve_nasa_file(NASA_FILES["aug95"])
        datasets.append({
            "id": "aug95",
            "label": "NASA August 1995",
            "description": "Kennedy Space Center August 1995 log (~1.57M requests)",
            "size_bytes": aug.stat().st_size if aug else None,
            "available": True,
            "raw_available": True,
        })

    if SAMPLE_LOG_PATH.exists():
        datasets.append({
            "id": "sample",
            "label": "Sample NASA Trace",
            "description": "Representative NASA log sample for instant experiments",
            "size_bytes": SAMPLE_LOG_PATH.stat().st_size,
            "available": True,
            "raw_available": True,
        })
    return datasets


def configure_spark_env() -> None:
    """Ensure PySpark worker Python matches the current interpreter and binds locally."""
    import sys

    os.environ["PYTHONHASHSEED"] = "0"
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    root_str = str(PROJECT_ROOT)
    existing = os.environ.get("PYTHONPATH", "")
    parts = [p for p in existing.split(os.pathsep) if p]
    if root_str not in parts:
        os.environ["PYTHONPATH"] = os.pathsep.join([root_str, *parts]) if parts else root_str
    if root_str not in sys.path:
        sys.path.insert(0, root_str)
