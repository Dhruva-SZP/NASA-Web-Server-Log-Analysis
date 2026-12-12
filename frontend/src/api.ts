import type {
  DatasetMeta,
  Error404Item,
  JobInfo,
  LookupResponse,
  MalformedSample,
  OverviewResponse,
  TopHostItem,
  TopUrlItem,
  UrlSuggestion,
} from "./types";

const BASE = "/api";

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${BASE}${path}`, init);
  if (!res.ok) {
    let detail = `HTTP ${res.status}`;
    try {
      const err = await res.json();
      if (err?.detail) detail = err.detail;
    } catch {
      // ignore json parse failure
    }
    throw new Error(detail);
  }
  return res.json() as Promise<T>;
}

export async function fetchHealth(): Promise<{
  status: string;
  pyspark_available: boolean;
  is_vercel: boolean;
}> {
  return request("/health");
}

export async function fetchDatasets(): Promise<{
  datasets: DatasetMeta[];
  default_lookup_urls: string[];
}> {
  return request("/datasets");
}

export async function fetchOverview(datasetId: string): Promise<OverviewResponse> {
  return request(`/overview?dataset=${encodeURIComponent(datasetId)}`);
}

export async function runUrlLookup(
  datasetId: string,
  urls: string[],
  mode: "indexed" | "pyspark_live"
): Promise<LookupResponse> {
  return request("/lookup", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ dataset_id: datasetId, urls, mode }),
  });
}

export async function fetchUrlSuggestions(
  datasetId: string,
  query: string,
  limit = 10
): Promise<UrlSuggestion[]> {
  const res = await request<{ suggestions: UrlSuggestion[] }>(
    `/urls/suggest?dataset=${encodeURIComponent(datasetId)}&q=${encodeURIComponent(query)}&limit=${limit}`
  );
  return res.suggestions;
}

export async function fetchTopUrls(
  datasetId: string,
  limit: number,
  category: string,
  q: string
): Promise<TopUrlItem[]> {
  const res = await request<{ items: TopUrlItem[] }>(
    `/top-urls?dataset=${encodeURIComponent(datasetId)}&limit=${limit}&category=${encodeURIComponent(
      category
    )}&q=${encodeURIComponent(q)}`
  );
  return res.items;
}

export async function fetchTopHosts(
  datasetId: string,
  limit: number,
  q: string
): Promise<TopHostItem[]> {
  const res = await request<{ items: TopHostItem[] }>(
    `/top-hosts?dataset=${encodeURIComponent(datasetId)}&limit=${limit}&q=${encodeURIComponent(q)}`
  );
  return res.items;
}

export async function fetch404Urls(
  datasetId: string,
  limit: number,
  q: string
): Promise<Error404Item[]> {
  const res = await request<{ items: Error404Item[] }>(
    `/errors/404?dataset=${encodeURIComponent(datasetId)}&limit=${limit}&q=${encodeURIComponent(q)}`
  );
  return res.items;
}

export async function inspectLogLine(line: string): Promise<MalformedSample> {
  return request("/inspect-line", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ line }),
  });
}

export async function startBenchmarkJob(params: {
  dataset_id: string;
  lookup_urls?: string[];
  top_k: number;
  rebuild_index?: boolean;
}): Promise<JobInfo> {
  return request("/benchmarks/run", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(params),
  });
}

export async function fetchJob(jobId: string): Promise<JobInfo> {
  return request(`/jobs/${encodeURIComponent(jobId)}`);
}

export async function uploadLogFile(
  file: File
): Promise<{ dataset_id: string; label: string; job: JobInfo }> {
  const form = new FormData();
  form.append("file", file);
  return request("/upload", {
    method: "POST",
    body: form,
  });
}
