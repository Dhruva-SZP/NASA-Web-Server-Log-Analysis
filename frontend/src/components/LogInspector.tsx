import { useState } from "react";
import { CheckCircle2, FileWarning, FlaskConical, XCircle } from "lucide-react";
import { inspectLogLine } from "../api";
import type { MalformedSample, OverviewResponse } from "../types";

export function LogInspector({ overview }: { overview: OverviewResponse }) {
  const [lineInput, setLineInput] = useState(
    '199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245'
  );
  const [result, setResult] = useState<MalformedSample | null>(null);
  const [loading, setLoading] = useState(false);

  const testLine = async (rawLine: string) => {
    setLineInput(rawLine);
    setLoading(true);
    try {
      const res = await inspectLogLine(rawLine);
      setResult(res);
    } finally {
      setLoading(false);
    }
  };

  const s = overview.summary;
  const validPct = s.total_lines ? (100 * s.valid_requests) / s.total_lines : 0;

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
      <div className="grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Live Common Log Format (CLF) Regex Tester</h2>
              <p className="card-subtitle">
                Test any log record against the <code className="mono">re</code> parser used by PySpark
              </p>
            </div>
            <FlaskConical size={18} color="#1d4ed8" />
          </div>

          <textarea
            className="textarea"
            rows={3}
            value={lineInput}
            onChange={(e) => setLineInput(e.target.value)}
          />

          <div style={{ display: "flex", gap: 8, marginTop: 10, flexWrap: "wrap" }}>
            <button
              type="button"
              className="btn btn-primary"
              disabled={loading}
              onClick={() => testLine(lineInput)}
            >
              Parse Line
            </button>
            <button
              type="button"
              className="btn btn-secondary"
              onClick={() =>
                testLine(
                  'jhanley.doe.state.la.us - - [08/Aug/1995:11:24:31 -0400] "GET /ksc.html" HTTP/1.0" 404 -'
                )
              }
            >
              Test Stray-Quote Edge Case
            </button>
            <button
              type="button"
              className="btn btn-secondary"
              onClick={() =>
                testLine('jumbo.jet.uk - - [11/Jul/1995:08:06:29 -0400] "GET  HTTP/1.0" 302 -')
              }
            >
              Test Malformed Request
            </button>
          </div>

          {result && (
            <div
              style={{
                marginTop: 14,
                padding: 12,
                borderRadius: 10,
                background: "#f8fafc",
                border: "1px solid #dbe4f0",
              }}
            >
              <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", gap: 8 }}>
                {result.valid ? (
                  <span className="badge badge-green">
                    <CheckCircle2 size={13} /> Valid CLF Record
                  </span>
                ) : (
                  <span className="badge badge-red">
                    <XCircle size={13} /> Malformed (Skipped)
                  </span>
                )}
                <span style={{ fontSize: "0.8rem", color: "#475569" }}>{result.reason}</span>
              </div>

              {result.fields && (
                <div
                  style={{
                    marginTop: 10,
                    display: "grid",
                    gridTemplateColumns: "repeat(auto-fit, minmax(170px, 1fr))",
                    gap: 8,
                    fontSize: "0.81rem",
                  }}
                >
                  <div>
                    <div style={{ color: "#64748b", fontSize: "0.73rem" }}>Host</div>
                    <div className="mono">{result.fields.host}</div>
                  </div>
                  <div>
                    <div style={{ color: "#64748b", fontSize: "0.73rem" }}>Method &amp; Status</div>
                    <div className="mono">
                      {result.fields.method} · HTTP {result.fields.status}
                    </div>
                  </div>
                  <div>
                    <div style={{ color: "#64748b", fontSize: "0.73rem" }}>Extracted URL</div>
                    <div className="mono">{result.fields.url}</div>
                  </div>
                  <div>
                    <div style={{ color: "#64748b", fontSize: "0.73rem" }}>Timestamp / Bytes</div>
                    <div className="mono">
                      {result.fields.date} ({result.fields.raw_bytes} B)
                    </div>
                  </div>
                </div>
              )}
            </div>
          )}
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Log Parsing Quality &amp; Attrition</h2>
              <p className="card-subtitle">
                Separating valid requests from binary/truncated records before aggregation
              </p>
            </div>
            <FileWarning size={18} color="#d97706" />
          </div>

          <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
            <div>
              <div style={{ display: "flex", justifyContent: "space-between", fontSize: "0.84rem", marginBottom: 4 }}>
                <span>Valid CLF Requests</span>
                <strong className="tabular">
                  {s.valid_requests.toLocaleString()} ({validPct.toFixed(4)}%)
                </strong>
              </div>
              <div className="progress-track">
                <div className="progress-fill" style={{ width: `${validPct}%` }} />
              </div>
            </div>

            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Metric</th>
                    <th className="text-right">Count</th>
                  </tr>
                </thead>
                <tbody>
                  <tr>
                    <td>Raw lines read by Spark <code className="mono">sc.textFile()</code></td>
                    <td className="text-right tabular">{s.total_lines.toLocaleString()}</td>
                  </tr>
                  <tr>
                    <td>Valid parsed requests (denominator for 404 rate)</td>
                    <td className="text-right tabular">{s.valid_requests.toLocaleString()}</td>
                  </tr>
                  <tr>
                    <td>Malformed / truncated lines skipped</td>
                    <td className="text-right tabular">{s.malformed_lines.toLocaleString()}</td>
                  </tr>
                </tbody>
              </table>
            </div>
          </div>
        </div>
      </div>

      <div className="card">
        <div className="card-header">
          <div>
            <h3 className="card-title">Sample Malformed Lines Excluded by Regex</h3>
            <p className="card-subtitle">
              Click any sample line to load it into the CLF tester above
            </p>
          </div>
          <span className="badge badge-amber">{overview.malformed_samples.length} captured samples</span>
        </div>

        <div className="table-wrap" style={{ maxHeight: 340 }}>
          <table>
            <thead>
              <tr>
                <th>Raw Log Line</th>
                <th>Diagnostic Reason</th>
              </tr>
            </thead>
            <tbody>
              {overview.malformed_samples.map((m, idx) => (
                <tr
                  key={`${idx}-${m.raw.slice(0, 20)}`}
                  style={{ cursor: "pointer" }}
                  onClick={() => testLine(m.raw)}
                >
                  <td className="mono" style={{ maxWidth: 620, wordBreak: "break-all" }}>
                    {m.raw}
                  </td>
                  <td>
                    <span className="badge badge-amber">{m.reason}</span>
                  </td>
                </tr>
              ))}
              {overview.malformed_samples.length === 0 && (
                <tr>
                  <td colSpan={2} style={{ textAlign: "center", color: "#64748b", padding: 20 }}>
                    No malformed lines detected in this dataset.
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
