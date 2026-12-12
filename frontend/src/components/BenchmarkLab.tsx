import { useEffect, useState } from "react";
import { CheckCircle2, Play, RefreshCw, Upload, XCircle, Zap } from "lucide-react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { fetchJob, startBenchmarkJob, uploadLogFile } from "../api";
import type { BenchmarkRecord, DatasetMeta, JobInfo } from "../types";

interface Props {
  datasetId: string;
  datasets: DatasetMeta[];
  latestBenchmark: BenchmarkRecord | null;
  pysparkAvailable: boolean;
  onDatasetReady: (newDatasetId: string) => void;
}

export function BenchmarkLab({
  datasetId,
  datasets,
  latestBenchmark,
  pysparkAvailable,
  onDatasetReady,
}: Props) {
  const [targetDataset, setTargetDataset] = useState(datasetId);
  const [topK, setTopK] = useState(10);
  const [activeJob, setActiveJob] = useState<JobInfo | null>(null);
  const [benchmark, setBenchmark] = useState<BenchmarkRecord | null>(latestBenchmark);
  const [error, setError] = useState<string | null>(null);
  const [uploading, setUploading] = useState(false);

  useEffect(() => {
    setTargetDataset(datasetId);
    setBenchmark(latestBenchmark);
  }, [datasetId, latestBenchmark]);

  useEffect(() => {
    if (!activeJob || activeJob.status === "completed" || activeJob.status === "failed") {
      return;
    }
    const timer = setInterval(async () => {
      try {
        const updated = await fetchJob(activeJob.job_id);
        setActiveJob(updated);
        if (updated.status === "completed") {
          if (activeJob.kind === "benchmark" && updated.result) {
            setBenchmark(updated.result as BenchmarkRecord);
          }
          onDatasetReady(updated.dataset_id);
        } else if (updated.status === "failed") {
          setError(updated.error ?? "Job failed");
        }
      } catch (err) {
        setError(err instanceof Error ? err.message : "Failed polling job");
      }
    }, 900);
    return () => clearInterval(timer);
  }, [activeJob, onDatasetReady]);

  const triggerBenchmark = async () => {
    setError(null);
    try {
      const job = await startBenchmarkJob({
        dataset_id: targetDataset,
        top_k: topK,
        rebuild_index: false,
      });
      setActiveJob(job);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Could not start benchmark");
    }
  };

  const handleFileUpload = async (file: File | undefined) => {
    if (!file) return;
    setUploading(true);
    setError(null);
    try {
      const res = await uploadLogFile(file);
      setActiveJob(res.job);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Upload failed");
    } finally {
      setUploading(false);
    }
  };

  const chartData = benchmark
    ? [
        {
          task: "Count URLs & Hosts",
          PySpark: benchmark.spark.timings.count_sec,
          "Python Counter/heapq": benchmark.baseline.timings.count_sec,
        },
        {
          task: `Top-${benchmark.top_k} Selection`,
          PySpark: benchmark.spark.timings.topk_sec,
          "Python Counter/heapq": benchmark.baseline.timings.topk_sec,
        },
        {
          task: "URL Hit Lookup",
          PySpark: benchmark.spark.timings.lookup_sec,
          "Python Counter/heapq": benchmark.baseline.timings.lookup_sec,
        },
      ]
    : [];

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
      <div className="grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">PySpark vs Single-Machine Benchmark Runner</h2>
              <p className="card-subtitle">
                Execute distributed Spark <code className="mono">map()</code> +{" "}
                <code className="mono">reduceByKey()</code> against Python{" "}
                <code className="mono">Counter</code> + <code className="mono">heapq</code>
              </p>
            </div>
            <Zap size={18} color="#1d4ed8" />
          </div>

          <div style={{ display: "grid", gridTemplateColumns: "1fr 110px", gap: 10, marginBottom: 12 }}>
            <div>
              <label
                htmlFor="bench-dataset"
                style={{ display: "block", fontSize: "0.78rem", fontWeight: 600, marginBottom: 4, color: "#475569" }}
              >
                Target Dataset
              </label>
              <select
                id="bench-dataset"
                className="select"
                value={targetDataset}
                onChange={(e) => setTargetDataset(e.target.value)}
              >
                {datasets.map((d) => (
                  <option key={d.id} value={d.id}>
                    {d.label}
                  </option>
                ))}
              </select>
            </div>
            <div>
              <label
                htmlFor="bench-topk"
                style={{ display: "block", fontSize: "0.78rem", fontWeight: 600, marginBottom: 4, color: "#475569" }}
              >
                Top-K
              </label>
              <input
                id="bench-topk"
                type="number"
                min={3}
                max={50}
                className="input"
                value={topK}
                onChange={(e) => setTopK(Number(e.target.value))}
              />
            </div>
          </div>

          <div style={{ display: "flex", gap: 10, alignItems: "center", flexWrap: "wrap" }}>
            <button
              type="button"
              className="btn btn-spark"
              disabled={
                activeJob?.status === "running" ||
                activeJob?.status === "queued" ||
                (!pysparkAvailable && targetDataset === "full")
              }
              onClick={triggerBenchmark}
            >
              {activeJob?.status === "running" ? (
                <>
                  <RefreshCw size={15} /> Running Job...
                </>
              ) : (
                <>
                  <Play size={15} /> {pysparkAvailable ? "Run Live Benchmark" : "Run Python Counter/heapq"}
                </>
              )}
            </button>
            <span style={{ fontSize: "0.78rem", color: "#64748b" }}>
              {pysparkAvailable
                ? "Tip: Sample runs in ~3s; Full 3.46M log runs in ~35–60s."
                : "Serverless mode displays precomputed PySpark 4.2.1 benchmarks for Full logs; live Python Counter/heapq runs on Sample & Uploads."}
            </span>
          </div>

          {activeJob && (
            <div
              style={{
                marginTop: 14,
                padding: 12,
                borderRadius: 10,
                background: "#f8fafc",
                border: "1px solid #dbe4f0",
              }}
            >
              <div style={{ display: "flex", justifyContent: "space-between", fontSize: "0.82rem", marginBottom: 6 }}>
                <strong>
                  Job #{activeJob.job_id} ({activeJob.dataset_id})
                </strong>
                <span className="badge badge-blue">{activeJob.status.toUpperCase()}</span>
              </div>
              <div style={{ fontSize: "0.8rem", color: "#475569", marginBottom: 8 }}>
                {activeJob.stage}
              </div>
              <div className="progress-track">
                <div className="progress-fill" style={{ width: `${activeJob.progress_pct}%` }} />
              </div>
            </div>
          )}

          {error && (
            <div className="badge badge-red" style={{ marginTop: 10, borderRadius: 8, padding: "8px 12px" }}>
              {error}
            </div>
          )}
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Upload Custom Web Server Log</h2>
              <p className="card-subtitle">
                Upload any NCSA Common Log Format <code className="mono">.log</code> or{" "}
                <code className="mono">.gz</code> file (up to 50 MB) to run PySpark indexing
              </p>
            </div>
            <Upload size={18} color="#0891b2" />
          </div>

          <label
            style={{
              border: "2px dashed #cbd5e1",
              borderRadius: 12,
              padding: "24px 16px",
              display: "flex",
              flexDirection: "column",
              alignItems: "center",
              justifyContent: "center",
              gap: 8,
              cursor: "pointer",
              background: "#f8fafc",
              textAlign: "center",
            }}
          >
            <Upload size={24} color="#1d4ed8" />
            <span style={{ fontWeight: 600, fontSize: "0.88rem" }}>
              {uploading ? "Uploading and launching PySpark..." : "Choose a .log, .txt, or .gz file"}
            </span>
            <span style={{ fontSize: "0.78rem", color: "#64748b" }}>
              Automatically parsed, indexed into SQLite, and benchmarked with PySpark + Python
            </span>
            <input
              type="file"
              accept=".log,.txt,.gz"
              style={{ display: "none" }}
              onChange={(e) => handleFileUpload(e.target.files?.[0])}
            />
          </label>
        </div>
      </div>

      {benchmark ? (
        <div className="grid-2">
          <div className="card">
            <div className="card-header">
              <div>
                <h3 className="card-title">Execution Time Comparison (seconds)</h3>
                <p className="card-subtitle">
                  Measured with <code className="mono">time.perf_counter()</code> on {benchmark.dataset_id}
                </p>
              </div>
              <span className="badge badge-slate">Lower is faster</span>
            </div>

            <div style={{ width: "100%", height: 260 }}>
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={chartData} margin={{ top: 8, right: 16, left: 4, bottom: 4 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
                  <XAxis dataKey="task" tick={{ fontSize: 11, fill: "#475569" }} />
                  <YAxis tick={{ fontSize: 11, fill: "#475569" }} />
                  <Tooltip formatter={(val: number) => `${val.toFixed(4)} s`} />
                  <Legend />
                  <Bar dataKey="PySpark" fill="#1d4ed8" radius={[5, 5, 0, 0]} />
                  <Bar dataKey="Python Counter/heapq" fill="#0d9488" radius={[5, 5, 0, 0]} />
                </BarChart>
              </ResponsiveContainer>
            </div>

            <p style={{ fontSize: "0.8rem", color: "#475569", margin: "10px 0 0", lineHeight: 1.5 }}>
              <strong>Why single-machine Counter is faster on ~373 MB:</strong> On one node where
              the dataset fits in RAM, PySpark pays JVM startup, task scheduling, and Python-JVM
              serialization overhead. PySpark&apos;s <code className="mono">map()</code> +{" "}
              <code className="mono">reduceByKey()</code> shines when logs scale across terabytes and
              cluster nodes beyond single-machine memory.
            </p>
          </div>

          <div className="card">
            <div className="card-header">
              <div>
                <h3 className="card-title">Mathematical Parity Verification</h3>
                <p className="card-subtitle">
                  Asserting 100% agreement between PySpark RDDs and Python Counter/heapq
                </p>
              </div>
              {benchmark.parity.every((p) => p.passed) ? (
                <span className="badge badge-green">ALL CHECKS PASS</span>
              ) : (
                <span className="badge badge-red">MISMATCH DETECTED</span>
              )}
            </div>

            <div className="table-wrap" style={{ marginBottom: 14 }}>
              <table>
                <thead>
                  <tr>
                    <th>Verification Check</th>
                    <th>PySpark == Python</th>
                  </tr>
                </thead>
                <tbody>
                  {benchmark.parity.map((item) => (
                    <tr key={item.check}>
                      <td>{item.check}</td>
                      <td>
                        {item.passed ? (
                          <span className="badge badge-green">
                            <CheckCircle2 size={12} /> Identical
                          </span>
                        ) : (
                          <span className="badge badge-red">
                            <XCircle size={12} /> Different
                          </span>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>

            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Task</th>
                    <th className="text-right">PySpark (s)</th>
                    <th className="text-right">Counter/heapq (s)</th>
                    <th className="text-right">Ratio</th>
                  </tr>
                </thead>
                <tbody>
                  {chartData.map((row) => {
                    const s = row.PySpark;
                    const p = row["Python Counter/heapq"];
                    const faster = s < p ? "PySpark" : "Counter";
                    const ratio = Math.max(s, p) / Math.max(Math.min(s, p), 1e-7);
                    return (
                      <tr key={row.task}>
                        <td>{row.task}</td>
                        <td className="text-right tabular">{s.toFixed(4)}</td>
                        <td className="text-right tabular">{p.toFixed(6)}</td>
                        <td className="text-right tabular">
                          {faster} ({ratio > 1000 ? ">1000x" : `${ratio.toFixed(2)}x`})
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      ) : (
        <div className="card">
          <p style={{ margin: 0, color: "#64748b" }}>
            No benchmark recorded for this dataset yet. Click <strong>Run Live Benchmark</strong> above.
          </p>
        </div>
      )}
    </div>
  );
}
