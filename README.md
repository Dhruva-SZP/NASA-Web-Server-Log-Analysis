# NASA Web Server Log Analysis — PySpark MapReduce & Interactive Telemetry UI

**Big Data Analytics Coursework | Python · Apache Spark (PySpark) · Jupyter · FastAPI · React**

End-to-end distributed web server log analytics platform built around the **NASA Kennedy Space Center HTTP Server Logs (July–August 1995, ~3.46 million requests)**. Combines a PySpark RDD MapReduce pipeline (`map()`, `reduceByKey()`, `takeOrdered()`, `filter()`, and `lookup()`), an executed Jupyter Notebook, a single-machine Python (`collections.Counter` + `heapq`) parity benchmark, and an interactive FastAPI + React telemetry UI focused on **URL Hit Lookup**.

---

## Core Capabilities

1. **URL Hit Lookup Console (Core Task)**
   - Single-URL search with live autocomplete across all distinct NASA URLs and batch multi-URL lookup.
   - Deterministically resolves absent URLs (e.g., `/images/this-page-does-not-exist.html`) to **0 hits**.
   - Dual execution modes:
     - **Indexed Spark Aggregate (`<5 ms`)**: Queries the Spark-computed SQLite index with per-URL HTTP status split (`2xx`/`3xx`/`404`), global rank, traffic share `%`, resource category, and bandwidth.
     - **Live PySpark RDD `lookup()`**: Runs directly against a cached `(url, hits)` Spark pair-RDD in `SparkSession`.
   - One-click CSV export and visual hit-count bar comparison.

2. **Traffic & Timeline Intelligence**
   - Chronological daily volume + HTTP 404 timeline across July–August 1995 (capturing STS-70/STS-71 Shuttle mission spikes).
   - Hourly traffic profile (`00–23` EDT), HTTP status distribution (`200`, `302`, `304`, `404`, `403`, `5xx`), and URL resource category breakdown.

3. **Top-K & HTTP 404 Explorer**
   - Interactive `takeOrdered(K)` Top-K Requested URLs and Top-K Busiest Hosts (`K = 5..50`) with category and text filters.
   - Dedicated **HTTP 404 Broken-Link Explorer** showing the most frequent missing URLs and per-URL 404 rates.

4. **PySpark vs Python Baseline Benchmark Lab & Custom Log Upload**
   - Live async runner comparing PySpark MapReduce (`map` + `reduceByKey` + `takeOrdered` + `lookup`) against single-machine Python `collections.Counter` + `heapq.nsmallest` with `time.perf_counter()`.
   - Automated **7-point mathematical parity verification** asserting exact equality across valid counts, distinct URLs, distinct hosts, 404 totals, Top-K lists, and URL lookups.
   - Upload any NCSA Common Log Format `.log`, `.txt`, or `.gz` file (up to 50 MB) for live PySpark indexing and exploration.

5. **CLF Regex & Data Quality Inspector**
   - Interactive Common Log Format (`re`) parser tester and malformed record explorer (inspecting truncated lines, binary payloads, and embedded-quote edge cases like `"GET /ksc.html" HTTP/1.0"`).

---

## Project Architecture

```text
nasa-web-log-analysis/
├── backend/
│   ├── config.py          # Dataset path resolution (local data/ or ../data/) & Spark env
│   ├── parser.py          # NCSA Common Log Format regex parser & diagnostics
│   ├── spark_engine.py    # PySpark RDD MapReduce pipeline & live RDD lookup manager
│   ├── baseline_engine.py # Single-machine Counter + heapq baseline & parity verification
│   ├── storage.py         # SQLite indexed analytics store (artifacts/nasa_logs.db)
│   ├── jobs.py            # Async background runner for benchmarks & log uploads
│   └── app.py             # FastAPI REST API + static React SPA host
├── frontend/              # React 19 + TypeScript + Vite + Recharts UI
├── notebooks/
│   └── web_server_log_analysis.ipynb  # Complete executed Jupyter coursework notebook
├── scripts/
│   └── build_analytics.py # CLI builder to run PySpark indexing & parity benchmarks
├── tests/                 # pytest unit, parity, and FastAPI integration tests
├── data/
│   └── sample_nasa.log    # 3,003-line representative sample fixture for instant runs/CI
└── start.ps1              # One-command launcher for Windows PowerShell
```

---

## Quick Start

### 1. Prerequisites
- Python 3.10+, Java 17 (OpenJDK) for PySpark, Node.js 20+ (if rebuilding frontend)
- NASA HTTP server logs (`NASA_access_log_Jul95` and `NASA_access_log_Aug95`, plain or `.gz`) placed in `data/` or `../data/`.

### 2. Install Python Dependencies
```bash
# Full local PySpark + Jupyter + Test stack:
pip install -r requirements-spark.txt

# Or lightweight API runtime only (used by Vercel serverless):
pip install -r requirements.txt
```

### 3. Build the PySpark Analytics Index
```bash
# Quick sample build (~15s):
python -u scripts/build_analytics.py --datasets sample

# Full July + August 1995 NASA logs (~3.46M requests):
python -u scripts/build_analytics.py --datasets full jul95 aug95 sample
```

### 4. Launch the Application (Backend API + Built React UI)
```powershell
.\start.ps1
```
Or manually:
```bash
cd frontend && npm install && npm run build && cd ..
uvicorn backend.app:app --host 127.0.0.1 --port 8000
```
Open **http://127.0.0.1:8000** in your browser.

### 5. Run the Jupyter Notebook
```bash
jupyter notebook notebooks/web_server_log_analysis.ipynb
```

### 6. Run Automated Tests
```bash
pytest -v
```
