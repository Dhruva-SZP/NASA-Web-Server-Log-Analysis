import { useCallback, useEffect, useState, type ReactNode } from "react";
import {
  BarChart3,
  Cpu,
  FlaskConical,
  Rocket,
  Search,
  TrendingUp,
  Zap,
} from "lucide-react";
import { fetchDatasets, fetchHealth, fetchOverview, startBenchmarkJob, fetchJob } from "./api";
import { BenchmarkLab } from "./components/BenchmarkLab";
import { LogInspector } from "./components/LogInspector";
import { OverviewCards } from "./components/OverviewCards";
import { TimelineInsights } from "./components/TimelineInsights";
import { TrafficExplorer } from "./components/TrafficExplorer";
import { UrlLookupConsole } from "./components/UrlLookupConsole";
import type { DatasetMeta, OverviewResponse } from "./types";

type TabId = "lookup" | "timeline" | "topk" | "benchmark" | "quality";

export function App() {
  const [datasets, setDatasets] = useState<DatasetMeta[]>([]);
  const [defaultUrls, setDefaultUrls] = useState<string[]>([
    "/images/NASA-logosmall.gif",
    "/shuttle/countdown/",
    "/ksc.html",
    "/history/apollo/apollo-13/apollo-13.html",
    "/shuttle/missions/sts-71/sts-71-patch-small.gif",
    "/images/this-page-does-not-exist.html",
  ]);
  const [datasetId, setDatasetId] = useState<string>("full");
  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [activeTab, setActiveTab] = useState<TabId>("lookup");
  const [pysparkAvailable, setPysparkAvailable] = useState<boolean>(true);
  const [loading, setLoading] = useState(true);
  const [indexingMsg, setIndexingMsg] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const loadDatasets = useCallback(async (preferredId?: string) => {
    const res = await fetchDatasets();
    setDatasets(res.datasets);
    if (res.default_lookup_urls?.length) {
      setDefaultUrls(res.default_lookup_urls);
    }
    const target =
      preferredId ??
      res.datasets.find((d) => d.id === "full" && d.indexed)?.id ??
      res.datasets.find((d) => d.indexed)?.id ??
      res.datasets[0]?.id ??
      "sample";
    setDatasetId(target);
    return target;
  }, []);

  const loadOverview = useCallback(async (dsId: string) => {
    setLoading(true);
    setError(null);
    try {
      const data = await fetchOverview(dsId);
      setOverview(data);
    } catch (err) {
      setOverview(null);
      setError(err instanceof Error ? err.message : "Could not load overview");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    fetchHealth()
      .then((h) => setPysparkAvailable(h.pyspark_available))
      .catch(() => setPysparkAvailable(false));
    loadDatasets()
      .then((target) => loadOverview(target))
      .catch((err) => {
        setError(err instanceof Error ? err.message : "Backend unavailable");
        setLoading(false);
      });
  }, [loadDatasets, loadOverview]);

  const handleDatasetChange = (nextId: string) => {
    setDatasetId(nextId);
    loadOverview(nextId);
  };

  const handleDatasetReady = useCallback(
    async (readyId: string) => {
      await loadDatasets(readyId);
      await loadOverview(readyId);
    },
    [loadDatasets, loadOverview]
  );

  const buildSelectedIndex = async () => {
    setError(null);
    setIndexingMsg("Launching PySpark MapReduce indexer...");
    try {
      const job = await startBenchmarkJob({
        dataset_id: datasetId,
        top_k: 10,
        rebuild_index: true,
      });
      const poll = setInterval(async () => {
        try {
          const st = await fetchJob(job.job_id);
          setIndexingMsg(`${st.stage} (${st.progress_pct}%)`);
          if (st.status === "completed") {
            clearInterval(poll);
            setIndexingMsg(null);
            await handleDatasetReady(datasetId);
          } else if (st.status === "failed") {
            clearInterval(poll);
            setIndexingMsg(null);
            setError(st.error ?? "Spark indexing failed");
          }
        } catch {
          clearInterval(poll);
          setIndexingMsg(null);
        }
      }, 900);
    } catch (err) {
      setIndexingMsg(null);
      setError(err instanceof Error ? err.message : "Could not start indexing");
    }
  };

  const tabs: Array<{ id: TabId; label: string; icon: ReactNode }> = [
    { id: "lookup", label: "URL Lookup Studio", icon: <Search size={15} /> },
    { id: "timeline", label: "Traffic & Timeline", icon: <TrendingUp size={15} /> },
    { id: "topk", label: "Top-K & 404 Explorer", icon: <BarChart3 size={15} /> },
    { id: "benchmark", label: "PySpark vs Python Lab", icon: <Zap size={15} /> },
    { id: "quality", label: "CLF Regex & Quality", icon: <FlaskConical size={15} /> },
  ];

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="topbar-inner">
          <div className="brand">
            <div className="brand-badge">
              <Rocket size={20} color="#ffffff" />
            </div>
            <div>
              <h1 className="brand-title">NASA Web Server Log Analysis</h1>
              <p className="brand-sub">
                Big Data Analytics · Python, PySpark MapReduce &amp; Jupyter Telemetry UI
              </p>
            </div>
          </div>

          <div className="topbar-controls">
            <select
              className="select-pill"
              value={datasetId}
              onChange={(e) => handleDatasetChange(e.target.value)}
              aria-label="Select dataset"
            >
              {datasets.map((d) => (
                <option key={d.id} value={d.id}>
                  {d.label} {d.indexed ? "" : "(Unindexed)"}
                </option>
              ))}
            </select>

            {overview && (
              <span className="spark-pill">
                <Cpu size={13} />
                {pysparkAvailable
                  ? `PySpark ${overview.summary.spark_version} · ${overview.summary.cores} cores`
                  : `PySpark ${overview.summary.spark_version} Index · Serverless`}
              </span>
            )}
          </div>
        </div>
      </header>

      <nav className="nav-rail" aria-label="Analytics sections">
        <div className="nav-rail-inner">
          {tabs.map((tab) => (
            <button
              key={tab.id}
              type="button"
              className={`nav-tab ${activeTab === tab.id ? "active" : ""}`}
              onClick={() => setActiveTab(tab.id)}
            >
              {tab.icon}
              {tab.label}
            </button>
          ))}
        </div>
      </nav>

      <main className="main-container">
        {loading && !overview && (
          <div className="card">
            <p style={{ margin: 0, color: "#475569" }}>Loading telemetry for {datasetId}...</p>
          </div>
        )}

        {!loading && !overview && (
          <div className="card">
            <h2 className="card-title">Dataset Not Yet Indexed</h2>
            <p className="card-subtitle" style={{ marginBottom: 14 }}>
              {error ?? `Dataset '${datasetId}' has not been processed by PySpark yet.`}
            </p>
            <button
              type="button"
              className="btn btn-spark"
              disabled={Boolean(indexingMsg)}
              onClick={buildSelectedIndex}
            >
              {indexingMsg ?? "Build PySpark Index & Run Parity Benchmark"}
            </button>
          </div>
        )}

        {overview && (
          <>
            <OverviewCards summary={overview.summary} />

            <div style={{ display: activeTab === "lookup" ? "block" : "none" }}>
              <UrlLookupConsole
                datasetId={datasetId}
                defaultUrls={defaultUrls}
                pysparkAvailable={pysparkAvailable}
              />
            </div>
            {activeTab === "timeline" && <TimelineInsights overview={overview} />}
            {activeTab === "topk" && <TrafficExplorer datasetId={datasetId} />}
            {activeTab === "benchmark" && (
              <BenchmarkLab
                datasetId={datasetId}
                datasets={datasets}
                latestBenchmark={overview.benchmark}
                pysparkAvailable={pysparkAvailable}
                onDatasetReady={handleDatasetReady}
              />
            )}
            {activeTab === "quality" && <LogInspector overview={overview} />}
          </>
        )}
      </main>
    </div>
  );
}

export default App;
