export interface DatasetMeta {
  id: string;
  label: string;
  description: string;
  size_bytes: number | null;
  available: boolean;
  indexed: boolean;
  valid_requests: number | null;
  distinct_urls: number | null;
  updated_at: string | null;
  custom?: boolean;
}

export interface DatasetSummary {
  dataset_id: string;
  label: string;
  updated_at: string;
  spark_version: string;
  cores: number;
  elapsed_sec: number;
  total_lines: number;
  valid_requests: number;
  malformed_lines: number;
  distinct_urls: number;
  distinct_hosts: number;
  count_404: number;
  error_rate_404: number;
  total_bytes: number;
}

export interface StatusStat {
  status_code: number;
  hits: number;
}

export interface MethodStat {
  method: string;
  hits: number;
}

export interface DailyStat {
  day: string;
  hits: number;
  count_404: number;
  total_bytes: number;
}

export interface HourlyStat {
  hour: string;
  hits: number;
  count_404: number;
  total_bytes: number;
}

export interface CategoryStat {
  category: string;
  distinct_urls: number;
  total_hits: number;
  total_bytes: number;
}

export interface MalformedSample {
  raw: string;
  valid: boolean;
  reason: string;
  warning?: string | null;
  fields: null | {
    host: string;
    timestamp: string;
    date: string;
    hour: string;
    method: string;
    url: string;
    category: string;
    status: number;
    bytes: number;
    raw_bytes: string;
  };
}

export interface BenchmarkEngineResult {
  engine: string;
  total_lines: number;
  valid_requests: number;
  malformed_lines: number;
  distinct_urls: number;
  distinct_hosts: number;
  count_404: number;
  error_rate_404: number;
  top_urls: Array<{ url: string; hits: number }>;
  top_hosts: Array<{ host: string; hits: number }>;
  url_lookup: Record<string, number>;
  raw_check?: Record<string, number>;
  timings: {
    count_sec: number;
    topk_sec: number;
    lookup_sec: number;
    filter_404_sec?: number;
  };
}

export interface ParityCheck {
  check: string;
  passed: boolean;
}

export interface BenchmarkRecord {
  id: number;
  dataset_id: string;
  created_at: string;
  top_k: number;
  spark: BenchmarkEngineResult;
  baseline: BenchmarkEngineResult;
  parity: ParityCheck[];
}

export interface OverviewResponse {
  summary: DatasetSummary;
  statuses: StatusStat[];
  methods: MethodStat[];
  daily: DailyStat[];
  hourly: HourlyStat[];
  categories: CategoryStat[];
  malformed_samples: MalformedSample[];
  benchmark: BenchmarkRecord | null;
}

export interface LookupResultRow {
  url: string;
  hits: number;
  present: boolean;
  status_label: string;
  share_pct: number;
  rank: number | null;
  hits_2xx: number;
  hits_3xx: number;
  hits_404: number;
  hits_other: number;
  total_bytes: number;
  category: string | null;
  spark_lookup_ms?: number;
}

export interface LookupResponse {
  dataset_id: string;
  mode: "indexed" | "pyspark_live" | "pyspark_rdd_lookup";
  cold_rdd_build?: boolean;
  rdd_build_ms?: number;
  lookup_only_ms?: number;
  total_ms?: number;
  results: LookupResultRow[];
}

export interface UrlSuggestion {
  url: string;
  hits: number;
  category: string;
}

export interface TopUrlItem {
  rank: number;
  url: string;
  hits: number;
  hits_2xx: number;
  hits_3xx: number;
  hits_404: number;
  hits_other: number;
  total_bytes: number;
  category: string;
}

export interface TopHostItem {
  rank: number;
  host: string;
  hits: number;
  hits_404: number;
  total_bytes: number;
}

export interface Error404Item {
  rank: number;
  url: string;
  hits_404: number;
  hits: number;
  category: string;
}

export interface JobInfo {
  job_id: string;
  kind: string;
  dataset_id: string;
  status: "queued" | "running" | "completed" | "failed";
  stage: string;
  progress_pct: number;
  created_at: string;
  finished_at: string | null;
  error: string | null;
  result: BenchmarkRecord | Record<string, unknown> | null;
}
