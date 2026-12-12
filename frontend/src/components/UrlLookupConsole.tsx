import { useEffect, useMemo, useRef, useState } from "react";
import {
  CheckCircle2,
  Cpu,
  Download,
  Play,
  Plus,
  Search,
  Sparkles,
  Trash2,
  XCircle,
} from "lucide-react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { fetchUrlSuggestions, runUrlLookup } from "../api";
import type { LookupResponse, LookupResultRow, UrlSuggestion } from "../types";
import { formatBytes } from "./OverviewCards";

interface Props {
  datasetId: string;
  defaultUrls: string[];
  pysparkAvailable: boolean;
}

const PRESETS: Record<string, string[]> = {
  "Coursework Set (5 + Absent)": [
    "/images/NASA-logosmall.gif",
    "/shuttle/countdown/",
    "/ksc.html",
    "/history/apollo/apollo-13/apollo-13.html",
    "/shuttle/missions/sts-71/sts-71-patch-small.gif",
    "/images/this-page-does-not-exist.html",
  ],
  "Shuttle Missions": [
    "/shuttle/missions/sts-70/mission-sts-70.html",
    "/shuttle/missions/sts-71/mission-sts-71.html",
    "/shuttle/missions/sts-73/mission-sts-73.html",
    "/shuttle/countdown/liftoff.html",
    "/shuttle/missions/sts-999/not-a-mission.html",
  ],
  "Apollo & Facilities": [
    "/history/apollo/",
    "/history/apollo/apollo-11/apollo-11.html",
    "/history/apollo/apollo-13/apollo-13.html",
    "/facilities/lc39a.html",
    "/facilities/vab.html",
  ],
};

export function UrlLookupConsole({ datasetId, defaultUrls, pysparkAvailable }: Props) {
  const [singleQuery, setSingleQuery] = useState("/images/NASA-logosmall.gif");
  const [suggestions, setSuggestions] = useState<UrlSuggestion[]>([]);
  const [showSuggest, setShowSuggest] = useState(false);
  const [batchText, setBatchText] = useState(defaultUrls.join("\n"));
  const [mode, setMode] = useState<"indexed" | "pyspark_live">("indexed");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [response, setResponse] = useState<LookupResponse | null>(null);
  const [selectedRow, setSelectedRow] = useState<LookupResultRow | null>(null);
  const suggestRef = useRef<HTMLDivElement | null>(null);

  const parsedUrls = useMemo(() => {
    const out: string[] = [];
    const seen = new Set<string>();
    for (const part of batchText.split(/[\r\n,]+/)) {
      const trimmed = part.trim();
      if (trimmed && !seen.has(trimmed)) {
        seen.add(trimmed);
        out.push(trimmed);
      }
    }
    return out;
  }, [batchText]);

  const executeLookup = async (urlsToQuery: string[], execMode = mode) => {
    if (urlsToQuery.length === 0) {
      setError("Enter at least one URL to look up.");
      return;
    }
    setLoading(true);
    setError(null);
    try {
      const res = await runUrlLookup(datasetId, urlsToQuery, execMode);
      setResponse(res);
      setSelectedRow(res.results[0] ?? null);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Lookup failed");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    executeLookup(defaultUrls, "indexed");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [datasetId]);

  useEffect(() => {
    let active = true;
    const timer = setTimeout(async () => {
      try {
        const items = await fetchUrlSuggestions(datasetId, singleQuery, 10);
        if (active) setSuggestions(items);
      } catch {
        // ignore autocomplete fetch errors
      }
    }, 150);
    return () => {
      active = false;
      clearTimeout(timer);
    };
  }, [datasetId, singleQuery]);

  useEffect(() => {
    const onDocClick = (e: MouseEvent) => {
      if (suggestRef.current && !suggestRef.current.contains(e.target as Node)) {
        setShowSuggest(false);
      }
    };
    document.addEventListener("mousedown", onDocClick);
    return () => document.removeEventListener("mousedown", onDocClick);
  }, []);

  const addSingleToBatchAndRun = (urlValue: string) => {
    const trimmed = urlValue.trim();
    if (!trimmed) return;
    setShowSuggest(false);
    if (!parsedUrls.includes(trimmed)) {
      const updated = [trimmed, ...parsedUrls];
      setBatchText(updated.join("\n"));
      executeLookup(updated);
    } else {
      executeLookup(parsedUrls);
    }
  };

  const exportCsv = () => {
    if (!response) return;
    const header = [
      "URL",
      "Hits",
      "Present",
      "Share (%)",
      "Rank",
      "Category",
      "HTTP 2xx",
      "HTTP 3xx",
      "HTTP 404",
      "Bytes",
    ];
    const lines = [
      header.join(","),
      ...response.results.map((r) =>
        [
          `"${r.url.replace(/"/g, '""')}"`,
          r.hits,
          r.present ? "Yes" : "No (0 hits)",
          r.share_pct,
          r.rank ?? "",
          `"${r.category ?? ""}"`,
          r.hits_2xx,
          r.hits_3xx,
          r.hits_404,
          r.total_bytes,
        ].join(",")
      ),
    ];
    const blob = new Blob([lines.join("\n")], { type: "text/csv;charset=utf-8" });
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = `url_lookup_${datasetId}.csv`;
    a.click();
    URL.revokeObjectURL(a.href);
  };

  const chartData = useMemo(
    () =>
      (response?.results ?? []).map((r) => ({
        name: r.url.length > 25 ? `…${r.url.slice(-24)}` : r.url,
        fullUrl: r.url,
        hits: r.hits,
        present: r.present,
      })),
    [response]
  );

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
      <div className="callout-banner">
        <div>
          <strong style={{ fontSize: "0.92rem", color: "#0f172a" }}>
            PySpark URL Hit Lookup Console — Distributed RDD{" "}
            <code className="mono">map()</code> +{" "}
            <code className="mono">reduceByKey()</code> +{" "}
            <code className="mono">lookup()</code>
          </strong>
          <div style={{ fontSize: "0.82rem", color: "#334155", marginTop: 2 }}>
            Query single or batch URLs against the NASA HTTP logs. URLs absent from the logs
            deterministically resolve to <strong>0 hits</strong>.
          </div>
        </div>
        <div className="chip-row">
          {Object.entries(PRESETS).map(([label, urls]) => (
            <button
              key={label}
              type="button"
              className="chip"
              onClick={() => {
                setBatchText(urls.join("\n"));
                executeLookup(urls);
              }}
            >
              {label}
            </button>
          ))}
        </div>
      </div>

      <div className="grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Query URLs</h2>
              <p className="card-subtitle">
                Search with live autocomplete or paste multiple URLs (one per line)
              </p>
            </div>
            <div className="chip-row">
              <button
                type="button"
                className={`chip ${mode === "indexed" ? "active" : ""}`}
                onClick={() => setMode("indexed")}
                title="Query materialized PySpark aggregate index (<5ms)"
              >
                Indexed Spark (&lt;5ms)
              </button>
              <button
                type="button"
                className={`chip ${mode === "pyspark_live" ? "active" : ""}`}
                disabled={!pysparkAvailable}
                onClick={() => setMode("pyspark_live")}
                title={
                  pysparkAvailable
                    ? "Execute real PySpark RDD url_counts.lookup() in SparkSession"
                    : "Live PySpark JVM requires local/Docker Spark runtime; serverless uses Indexed Spark"
                }
              >
                {pysparkAvailable ? "Live PySpark RDD lookup()" : "Live Spark (Local/Docker only)"}
              </button>
            </div>
          </div>

          <div ref={suggestRef} style={{ position: "relative", marginBottom: 12 }}>
            <div style={{ display: "flex", gap: 8 }}>
              <div style={{ position: "relative", flex: 1 }}>
                <Search
                  size={15}
                  style={{
                    position: "absolute",
                    left: 11,
                    top: "50%",
                    transform: "translateY(-50%)",
                    color: "#64748b",
                  }}
                />
                <input
                  className="input mono"
                  style={{ paddingLeft: 34 }}
                  value={singleQuery}
                  onFocus={() => setShowSuggest(true)}
                  onChange={(e) => {
                    setSingleQuery(e.target.value);
                    setShowSuggest(true);
                  }}
                  onKeyDown={(e) => {
                    if (e.key === "Enter") {
                      e.preventDefault();
                      addSingleToBatchAndRun(singleQuery);
                    }
                  }}
                  placeholder="Type a URL path, e.g. /ksc.html or /missing.html"
                  aria-label="Single URL search"
                />
              </div>
              <button
                type="button"
                className="btn btn-secondary"
                onClick={() => addSingleToBatchAndRun(singleQuery)}
                title="Add to lookup batch and run"
              >
                <Plus size={15} /> Add &amp; Lookup
              </button>
            </div>

            {showSuggest && suggestions.length > 0 && (
              <div className="suggest-dropdown">
                {suggestions.map((item) => (
                  <button
                    key={item.url}
                    type="button"
                    className="suggest-item"
                    onClick={() => {
                      setSingleQuery(item.url);
                      addSingleToBatchAndRun(item.url);
                    }}
                  >
                    <span className="mono" style={{ overflow: "hidden", textOverflow: "ellipsis" }}>
                      {item.url}
                    </span>
                    <span className="badge badge-slate tabular">
                      {item.hits.toLocaleString()} hits
                    </span>
                  </button>
                ))}
              </div>
            )}
          </div>

          <label
            htmlFor="batch-urls"
            style={{ display: "block", fontSize: "0.78rem", fontWeight: 600, marginBottom: 6, color: "#475569" }}
          >
            Batch URL List ({parsedUrls.length} unique URLs)
          </label>
          <textarea
            id="batch-urls"
            className="textarea"
            rows={6}
            value={batchText}
            onChange={(e) => setBatchText(e.target.value)}
            placeholder="/images/NASA-logosmall.gif&#10;/ksc.html&#10;/images/this-page-does-not-exist.html"
          />

          <div
            style={{
              display: "flex",
              alignItems: "center",
              justifyContent: "space-between",
              gap: 10,
              marginTop: 12,
              flexWrap: "wrap",
            }}
          >
            <div style={{ display: "flex", gap: 8 }}>
              <button
                type="button"
                className={mode === "pyspark_live" ? "btn btn-spark" : "btn btn-primary"}
                disabled={loading}
                onClick={() => executeLookup(parsedUrls, mode)}
              >
                {mode === "pyspark_live" ? <Sparkles size={15} /> : <Play size={15} />}
                {loading
                  ? mode === "pyspark_live"
                    ? "Running PySpark RDD..."
                    : "Querying..."
                  : mode === "pyspark_live"
                  ? "Run Live PySpark lookup()"
                  : "Look Up Hit Counts"}
              </button>
              <button
                type="button"
                className="btn btn-secondary"
                onClick={() => setBatchText("")}
              >
                <Trash2 size={14} /> Clear
              </button>
            </div>

            {response && (
              <button type="button" className="btn btn-secondary" onClick={exportCsv}>
                <Download size={14} /> Export CSV
              </button>
            )}
          </div>

          {error && (
            <div className="badge badge-red" style={{ marginTop: 10, borderRadius: 8, padding: "8px 12px" }}>
              {error}
            </div>
          )}
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Lookup Hit Comparison</h2>
              <p className="card-subtitle">
                Visual comparison across queried URLs (0 hits rendered explicitly as absent)
              </p>
            </div>
            {response?.mode === "pyspark_rdd_lookup" && (
              <span className="badge badge-blue">
                <Cpu size={13} />
                Spark RDD: {response.lookup_only_ms?.toFixed(1)} ms
                {response.cold_rdd_build ? ` (+${((response.rdd_build_ms ?? 0) / 1000).toFixed(1)}s cold build)` : ""}
              </span>
            )}
          </div>

          <div style={{ width: "100%", height: 275 }}>
            <ResponsiveContainer width="100%" height="100%">
              <BarChart
                data={chartData}
                layout="vertical"
                margin={{ top: 4, right: 24, left: 16, bottom: 4 }}
              >
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" horizontal={false} />
                <XAxis type="number" tick={{ fontSize: 11, fill: "#475569" }} />
                <YAxis
                  type="category"
                  dataKey="name"
                  width={190}
                  tick={{ fontSize: 11, fill: "#0f172a", fontFamily: "JetBrains Mono, monospace" }}
                />
                <Tooltip
                  formatter={(value: number) => [value.toLocaleString(), "Hits"]}
                  labelFormatter={(_, payload) => payload?.[0]?.payload?.fullUrl ?? ""}
                />
                <Bar dataKey="hits" radius={[0, 6, 6, 0]}>
                  {chartData.map((entry, idx) => (
                    <Cell
                      key={`cell-${idx}`}
                      fill={entry.present ? "#1d4ed8" : "#d97706"}
                    />
                  ))}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>

          {selectedRow && (
            <div
              style={{
                marginTop: 10,
                padding: "10px 12px",
                background: "#f8fafc",
                border: "1px solid #e2e8f0",
                borderRadius: 10,
                fontSize: "0.82rem",
              }}
            >
              <div style={{ display: "flex", justifyContent: "space-between", gap: 8, flexWrap: "wrap" }}>
                <strong className="mono">{selectedRow.url}</strong>
                <span className={selectedRow.present ? "badge badge-green" : "badge badge-amber"}>
                  {selectedRow.present
                    ? `${selectedRow.hits.toLocaleString()} hits · Rank #${selectedRow.rank ?? "—"}`
                    : "Absent (0 hits)"}
                </span>
              </div>
              <div style={{ color: "#475569", marginTop: 6, display: "flex", gap: 14, flexWrap: "wrap" }}>
                <span>2xx: <strong>{selectedRow.hits_2xx.toLocaleString()}</strong></span>
                <span>3xx: <strong>{selectedRow.hits_3xx.toLocaleString()}</strong></span>
                <span>404: <strong>{selectedRow.hits_404.toLocaleString()}</strong></span>
                <span>Bandwidth: <strong>{formatBytes(selectedRow.total_bytes)}</strong></span>
                <span>Category: <strong>{selectedRow.category ?? "Not in dataset"}</strong></span>
              </div>
            </div>
          )}
        </div>
      </div>

      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Lookup Results Table</h2>
            <p className="card-subtitle">
              Click any row to inspect HTTP status breakdown and bandwidth telemetry
            </p>
          </div>
          {response && (
            <span className="badge badge-slate">
              {response.results.filter((r) => r.present).length} Present ·{" "}
              {response.results.filter((r) => !r.present).length} Absent (0 hits)
            </span>
          )}
        </div>

        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>URL Path</th>
                <th className="text-right">Hits</th>
                <th>Dataset Presence</th>
                <th className="text-right">Traffic Share</th>
                <th className="text-right">Rank</th>
                <th>Category</th>
                <th className="text-right">404 Errors</th>
                <th className="text-right">Bytes</th>
              </tr>
            </thead>
            <tbody>
              {(response?.results ?? []).map((row) => (
                <tr
                  key={row.url}
                  onClick={() => setSelectedRow(row)}
                  style={{
                    cursor: "pointer",
                    background: selectedRow?.url === row.url ? "#eff6ff" : undefined,
                  }}
                >
                  <td className="mono" style={{ fontWeight: 500 }}>{row.url}</td>
                  <td className="text-right tabular" style={{ fontWeight: 700 }}>
                    {row.hits.toLocaleString()}
                  </td>
                  <td>
                    {row.present ? (
                      <span className="badge badge-green">
                        <CheckCircle2 size={12} /> Present
                      </span>
                    ) : (
                      <span className="badge badge-amber">
                        <XCircle size={12} /> No (0 hits)
                      </span>
                    )}
                  </td>
                  <td className="text-right tabular">{row.share_pct.toFixed(2)}%</td>
                  <td className="text-right tabular">{row.rank ? `#${row.rank.toLocaleString()}` : "—"}</td>
                  <td>{row.category ?? "—"}</td>
                  <td className="text-right tabular">{row.hits_404.toLocaleString()}</td>
                  <td className="text-right tabular">{formatBytes(row.total_bytes)}</td>
                </tr>
              ))}
              {(!response || response.results.length === 0) && (
                <tr>
                  <td colSpan={8} style={{ textAlign: "center", color: "#64748b", padding: 24 }}>
                    Enter URLs above and click Look Up Hit Counts.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
