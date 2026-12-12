import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import type { OverviewResponse } from "../types";
import { formatBytes } from "./OverviewCards";

const STATUS_COLORS: Record<string, string> = {
  "200": "#059669",
  "304": "#0891b2",
  "302": "#2563eb",
  "404": "#dc2626",
  "403": "#d97706",
  "500": "#7c3aed",
};

export function TimelineInsights({ overview }: { overview: OverviewResponse }) {
  const totalValid = overview.summary.valid_requests || 1;
  const topStatuses = overview.statuses
    .slice()
    .sort((a, b) => b.hits - a.hits)
    .slice(0, 6);

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Daily Traffic &amp; 404 Error Volume</h2>
            <p className="card-subtitle">
              Chronological request volume aggregated via PySpark <code className="mono">reduceByKey()</code>
            </p>
          </div>
          <span className="badge badge-blue">
            {overview.daily.length} active log days
          </span>
        </div>

        <div style={{ width: "100%", height: 290 }}>
          <ResponsiveContainer width="100%" height="100%">
            <AreaChart data={overview.daily} margin={{ top: 8, right: 16, left: 6, bottom: 8 }}>
              <defs>
                <linearGradient id="hitsGrad" x1="0" y1="0" x2="0" y2="1">
                  <stop offset="5%" stopColor="#1d4ed8" stopOpacity={0.35} />
                  <stop offset="95%" stopColor="#1d4ed8" stopOpacity={0.02} />
                </linearGradient>
              </defs>
              <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
              <XAxis dataKey="day" tick={{ fontSize: 11, fill: "#475569" }} minTickGap={22} />
              <YAxis tick={{ fontSize: 11, fill: "#475569" }} />
              <Tooltip
                formatter={(val: number, name: string) => [
                  val.toLocaleString(),
                  name === "hits" ? "Requests" : "HTTP 404s",
                ]}
              />
              <Area
                type="monotone"
                dataKey="hits"
                stroke="#1d4ed8"
                strokeWidth={2}
                fill="url(#hitsGrad)"
              />
              <Area
                type="monotone"
                dataKey="count_404"
                stroke="#dc2626"
                strokeWidth={1.6}
                fill="none"
              />
            </AreaChart>
          </ResponsiveContainer>
        </div>
      </div>

      <div className="grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h3 className="card-title">Hourly Traffic Profile (EDT)</h3>
              <p className="card-subtitle">Request intensity across hours 00–23</p>
            </div>
          </div>

          <div style={{ width: "100%", height: 250 }}>
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={overview.hourly} margin={{ top: 4, right: 12, left: 4, bottom: 4 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
                <XAxis dataKey="hour" tick={{ fontSize: 11, fill: "#475569" }} />
                <YAxis tick={{ fontSize: 11, fill: "#475569" }} />
                <Tooltip formatter={(v: number) => [v.toLocaleString(), "Requests"]} />
                <Bar dataKey="hits" fill="#0891b2" radius={[4, 4, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h3 className="card-title">HTTP Status Code Distribution</h3>
              <p className="card-subtitle">Server response breakdown across valid requests</p>
            </div>
          </div>

          <div style={{ display: "grid", gridTemplateColumns: "180px 1fr", gap: 12, alignItems: "center" }}>
            <div style={{ width: "100%", height: 210 }}>
              <ResponsiveContainer width="100%" height="100%">
                <PieChart>
                  <Pie
                    data={topStatuses}
                    dataKey="hits"
                    nameKey="status_code"
                    innerRadius={48}
                    outerRadius={80}
                    paddingAngle={2}
                  >
                    {topStatuses.map((s) => (
                      <Cell
                        key={s.status_code}
                        fill={STATUS_COLORS[String(s.status_code)] ?? "#64748b"}
                      />
                    ))}
                  </Pie>
                  <Tooltip formatter={(v: number) => [v.toLocaleString(), "Hits"]} />
                </PieChart>
              </ResponsiveContainer>
            </div>

            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Status</th>
                    <th className="text-right">Requests</th>
                    <th className="text-right">Share</th>
                  </tr>
                </thead>
                <tbody>
                  {overview.statuses.map((s) => (
                    <tr key={s.status_code}>
                      <td>
                        <span
                          className="badge"
                          style={{
                            background: `${STATUS_COLORS[String(s.status_code)] ?? "#64748b"}18`,
                            color: STATUS_COLORS[String(s.status_code)] ?? "#334155",
                          }}
                        >
                          HTTP {s.status_code}
                        </span>
                      </td>
                      <td className="text-right tabular">{s.hits.toLocaleString()}</td>
                      <td className="text-right tabular">
                        {((100 * s.hits) / totalValid).toFixed(2)}%
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      </div>

      <div className="card">
        <div className="card-header">
          <div>
            <h3 className="card-title">Resource Category Breakdown</h3>
            <p className="card-subtitle">
              Image assets vs HTML documents vs directories (auto-loaded images inflate raw URL hit counts)
            </p>
          </div>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Category</th>
                <th className="text-right">Distinct URLs</th>
                <th className="text-right">Total Hits</th>
                <th className="text-right">Traffic Share</th>
                <th className="text-right">Payload Served</th>
              </tr>
            </thead>
            <tbody>
              {overview.categories.map((cat) => (
                <tr key={cat.category}>
                  <td style={{ fontWeight: 600 }}>{cat.category}</td>
                  <td className="text-right tabular">{cat.distinct_urls.toLocaleString()}</td>
                  <td className="text-right tabular">{cat.total_hits.toLocaleString()}</td>
                  <td className="text-right tabular">
                    {((100 * cat.total_hits) / totalValid).toFixed(2)}%
                  </td>
                  <td className="text-right tabular">{formatBytes(cat.total_bytes)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
