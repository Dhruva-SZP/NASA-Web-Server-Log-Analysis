import { useEffect, useState } from "react";
import { AlertTriangle, Filter, Search } from "lucide-react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { fetch404Urls, fetchTopHosts, fetchTopUrls } from "../api";
import type { Error404Item, TopHostItem, TopUrlItem } from "../types";
import { formatBytes } from "./OverviewCards";

interface Props {
  datasetId: string;
}

const CATEGORIES = [
  "All",
  "Images & Media",
  "HTML & Docs",
  "Directory / Index",
  "CGI / Scripts",
  "Other Assets",
];

export function TrafficExplorer({ datasetId }: Props) {
  const [topK, setTopK] = useState(10);
  const [category, setCategory] = useState("All");
  const [urlSearch, setUrlSearch] = useState("");
  const [hostSearch, setHostSearch] = useState("");
  const [errSearch, setErrSearch] = useState("");

  const [topUrls, setTopUrls] = useState<TopUrlItem[]>([]);
  const [topHosts, setTopHosts] = useState<TopHostItem[]>([]);
  const [err404, setErr404] = useState<Error404Item[]>([]);

  useEffect(() => {
    const t = setTimeout(async () => {
      try {
        const items = await fetchTopUrls(datasetId, topK, category, urlSearch);
        setTopUrls(items);
      } catch {
        setTopUrls([]);
      }
    }, 150);
    return () => clearTimeout(t);
  }, [datasetId, topK, category, urlSearch]);

  useEffect(() => {
    const t = setTimeout(async () => {
      try {
        const items = await fetchTopHosts(datasetId, topK, hostSearch);
        setTopHosts(items);
      } catch {
        setTopHosts([]);
      }
    }, 150);
    return () => clearTimeout(t);
  }, [datasetId, topK, hostSearch]);

  useEffect(() => {
    const t = setTimeout(async () => {
      try {
        const items = await fetch404Urls(datasetId, 20, errSearch);
        setErr404(items);
      } catch {
        setErr404([]);
      }
    }, 150);
    return () => clearTimeout(t);
  }, [datasetId, errSearch]);

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
      <div className="card">
        <div className="card-header" style={{ marginBottom: 8 }}>
          <div>
            <h2 className="card-title">
              Top-K Explorer (<code className="mono">takeOrdered(K)</code>)
            </h2>
            <p className="card-subtitle">
              Inspect most requested URLs and busiest visitor hosts with interactive Top-K &amp; category filtering
            </p>
          </div>
          <div style={{ display: "flex", alignItems: "center", gap: 10, flexWrap: "wrap" }}>
            <label htmlFor="topk-select" style={{ fontSize: "0.82rem", fontWeight: 600, color: "#475569" }}>
              Top K:
            </label>
            <select
              id="topk-select"
              className="select"
              style={{ width: 92 }}
              value={topK}
              onChange={(e) => setTopK(Number(e.target.value))}
            >
              {[5, 10, 15, 25, 50].map((k) => (
                <option key={k} value={k}>
                  Top {k}
                </option>
              ))}
            </select>
          </div>
        </div>

        <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
          <Filter size={14} color="#64748b" />
          <div className="chip-row">
            {CATEGORIES.map((cat) => (
              <button
                key={cat}
                type="button"
                className={`chip ${category === cat ? "active" : ""}`}
                onClick={() => setCategory(cat)}
              >
                {cat}
              </button>
            ))}
          </div>
        </div>
      </div>

      <div className="grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h3 className="card-title">Top {topK} Requested URLs</h3>
              <p className="card-subtitle">Sorted by descending hit count</p>
            </div>
            <div style={{ position: "relative", width: 210 }}>
              <Search
                size={14}
                style={{
                  position: "absolute",
                  left: 10,
                  top: "50%",
                  transform: "translateY(-50%)",
                  color: "#64748b",
                }}
              />
              <input
                className="input mono"
                style={{ paddingLeft: 30, fontSize: "0.8rem" }}
                value={urlSearch}
                onChange={(e) => setUrlSearch(e.target.value)}
                placeholder="Filter URL..."
              />
            </div>
          </div>

          <div style={{ width: "100%", height: 260, marginBottom: 14 }}>
            <ResponsiveContainer width="100%" height="100%">
              <BarChart
                data={topUrls.slice(0, 10).map((u) => ({
                  name: u.url.length > 24 ? `…${u.url.slice(-23)}` : u.url,
                  fullUrl: u.url,
                  hits: u.hits,
                }))}
                layout="vertical"
                margin={{ top: 2, right: 20, left: 14, bottom: 2 }}
              >
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" horizontal={false} />
                <XAxis type="number" tick={{ fontSize: 11, fill: "#475569" }} />
                <YAxis
                  type="category"
                  dataKey="name"
                  width={185}
                  tick={{ fontSize: 10.5, fill: "#0f172a", fontFamily: "JetBrains Mono, monospace" }}
                />
                <Tooltip
                  formatter={(v: number) => [v.toLocaleString(), "Hits"]}
                  labelFormatter={(_, payload) => payload?.[0]?.payload?.fullUrl ?? ""}
                />
                <Bar dataKey="hits" fill="#1d4ed8" radius={[0, 5, 5, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>

          <div className="table-wrap" style={{ maxHeight: 330 }}>
            <table>
              <thead>
                <tr>
                  <th>#</th>
                  <th>URL</th>
                  <th>Category</th>
                  <th className="text-right">Hits</th>
                  <th className="text-right">Bytes</th>
                </tr>
              </thead>
              <tbody>
                {topUrls.map((item) => (
                  <tr key={item.url}>
                    <td className="tabular">{item.rank}</td>
                    <td className="mono">{item.url}</td>
                    <td>
                      <span className="badge badge-slate">{item.category}</span>
                    </td>
                    <td className="text-right tabular" style={{ fontWeight: 700 }}>
                      {item.hits.toLocaleString()}
                    </td>
                    <td className="text-right tabular">{formatBytes(item.total_bytes)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h3 className="card-title">Top {topK} Busiest Hosts</h3>
              <p className="card-subtitle">Client hostnames &amp; institutional proxies</p>
            </div>
            <div style={{ position: "relative", width: 210 }}>
              <Search
                size={14}
                style={{
                  position: "absolute",
                  left: 10,
                  top: "50%",
                  transform: "translateY(-50%)",
                  color: "#64748b",
                }}
              />
              <input
                className="input mono"
                style={{ paddingLeft: 30, fontSize: "0.8rem" }}
                value={hostSearch}
                onChange={(e) => setHostSearch(e.target.value)}
                placeholder="Filter host..."
              />
            </div>
          </div>

          <div style={{ width: "100%", height: 260, marginBottom: 14 }}>
            <ResponsiveContainer width="100%" height="100%">
              <BarChart
                data={topHosts.slice(0, 10).map((h) => ({
                  name: h.host.length > 23 ? `${h.host.slice(0, 22)}…` : h.host,
                  fullHost: h.host,
                  hits: h.hits,
                }))}
                layout="vertical"
                margin={{ top: 2, right: 20, left: 14, bottom: 2 }}
              >
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" horizontal={false} />
                <XAxis type="number" tick={{ fontSize: 11, fill: "#475569" }} />
                <YAxis
                  type="category"
                  dataKey="name"
                  width={175}
                  tick={{ fontSize: 10.5, fill: "#0f172a", fontFamily: "JetBrains Mono, monospace" }}
                />
                <Tooltip
                  formatter={(v: number) => [v.toLocaleString(), "Requests"]}
                  labelFormatter={(_, payload) => payload?.[0]?.payload?.fullHost ?? ""}
                />
                <Bar dataKey="hits" fill="#0d9488" radius={[0, 5, 5, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>

          <div className="table-wrap" style={{ maxHeight: 330 }}>
            <table>
              <thead>
                <tr>
                  <th>#</th>
                  <th>Visitor Host</th>
                  <th className="text-right">Requests</th>
                  <th className="text-right">404s</th>
                  <th className="text-right">Bytes</th>
                </tr>
              </thead>
              <tbody>
                {topHosts.map((item) => (
                  <tr key={item.host}>
                    <td className="tabular">{item.rank}</td>
                    <td className="mono">{item.host}</td>
                    <td className="text-right tabular" style={{ fontWeight: 700 }}>
                      {item.hits.toLocaleString()}
                    </td>
                    <td className="text-right tabular">{item.hits_404.toLocaleString()}</td>
                    <td className="text-right tabular">{formatBytes(item.total_bytes)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>

      <div className="card">
        <div className="card-header">
          <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
            <AlertTriangle size={18} color="#dc2626" />
            <div>
              <h3 className="card-title">HTTP 404 Broken-Link Explorer</h3>
              <p className="card-subtitle">
                Most frequent missing URLs filtered by <code className="mono">status == 404</code>
              </p>
            </div>
          </div>
          <div style={{ position: "relative", width: 240 }}>
            <Search
              size={14}
              style={{
                position: "absolute",
                left: 10,
                top: "50%",
                transform: "translateY(-50%)",
                color: "#64748b",
              }}
            />
            <input
              className="input mono"
              style={{ paddingLeft: 30, fontSize: "0.8rem" }}
              value={errSearch}
              onChange={(e) => setErrSearch(e.target.value)}
              placeholder="Search 404 path..."
            />
          </div>
        </div>

        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>#</th>
                <th>Missing / Broken URL</th>
                <th>Category</th>
                <th className="text-right">404 Count</th>
                <th className="text-right">Total Hits</th>
                <th className="text-right">404 Rate</th>
              </tr>
            </thead>
            <tbody>
              {err404.map((item) => {
                const rate = item.hits ? (100 * item.hits_404) / item.hits : 0;
                return (
                  <tr key={item.url}>
                    <td className="tabular">{item.rank}</td>
                    <td className="mono">{item.url}</td>
                    <td>
                      <span className="badge badge-slate">{item.category}</span>
                    </td>
                    <td className="text-right tabular" style={{ fontWeight: 700, color: "#b91c1c" }}>
                      {item.hits_404.toLocaleString()}
                    </td>
                    <td className="text-right tabular">{item.hits.toLocaleString()}</td>
                    <td className="text-right tabular">{rate.toFixed(1)}%</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
