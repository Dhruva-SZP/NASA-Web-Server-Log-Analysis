import { Activity, AlertTriangle, Database, Globe, HardDrive } from "lucide-react";
import type { DatasetSummary } from "../types";

export function formatBytes(bytes: number): string {
  if (!bytes) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let val = bytes;
  let idx = 0;
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024;
    idx += 1;
  }
  return `${val.toFixed(val >= 100 || idx === 0 ? 0 : 2)} ${units[idx]}`;
}

export function OverviewCards({ summary }: { summary: DatasetSummary }) {
  const cards = [
    {
      label: "Valid Parsed Requests",
      value: summary.valid_requests.toLocaleString(),
      meta: `${summary.total_lines.toLocaleString()} raw lines (${summary.malformed_lines.toLocaleString()} malformed)`,
      icon: <Activity size={16} color="#1d4ed8" />,
    },
    {
      label: "Distinct URLs",
      value: summary.distinct_urls.toLocaleString(),
      meta: "Unique request targets reduced via map + reduceByKey",
      icon: <Database size={16} color="#0891b2" />,
    },
    {
      label: "Distinct Visitor Hosts",
      value: summary.distinct_hosts.toLocaleString(),
      meta: "Unique client hostnames & proxy IPs",
      icon: <Globe size={16} color="#0d9488" />,
    },
    {
      label: "HTTP 404 Not Found",
      value: summary.count_404.toLocaleString(),
      meta: `${summary.error_rate_404.toFixed(2)}% of valid requests`,
      icon: <AlertTriangle size={16} color="#dc2626" />,
    },
    {
      label: "Payload Served",
      value: formatBytes(summary.total_bytes),
      meta: `Spark ${summary.spark_version} · ${summary.cores} cores (${summary.elapsed_sec.toFixed(1)}s index)`,
      icon: <HardDrive size={16} color="#475569" />,
    },
  ];

  return (
    <section className="kpi-grid" aria-label="Dataset summary KPIs">
      {cards.map((c) => (
        <div key={c.label} className="kpi-card">
          <div className="kpi-label">
            <span>{c.label}</span>
            {c.icon}
          </div>
          <div className="kpi-value">{c.value}</div>
          <div className="kpi-meta">{c.meta}</div>
        </div>
      ))}
    </section>
  );
}
