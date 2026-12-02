import {
  Activity,
  CheckCircle2,
  Clock,
  Cpu,
  ExternalLink,
  Gauge,
  HardDrive,
  RefreshCw,
  Server,
  ShieldAlert,
  Zap,
} from "lucide-react";
import type { TelemetrySummary } from "../types";

interface ObservabilityViewProps {
  telemetry: TelemetrySummary | null;
  onRefresh: () => void;
}

const EXTERNAL_PORTALS = [
  {
    name: "Grafana (Metrics & ES Logs)",
    url: "http://localhost:3000",
    desc: "Dashboards Hệ thống, Job, Serving & Explore Elasticsearch logs-docker-*",
    badge: ":3000",
    color: "from-amber-500/20 to-orange-500/10 border-amber-500/30",
  },
  {
    name: "OpenMetadata Catalog",
    url: "http://localhost:8585",
    desc: "Metadata, lineage nguồn → bronze → silver → gold & serving-catalog-bot",
    badge: ":8585",
    color: "from-cyan-500/20 to-sky-500/10 border-cyan-500/30",
  },
  {
    name: "Prometheus Metrics",
    url: "http://localhost:9090",
    desc: "PromQL explorer & scrape targets (bao gồm serving-gateway:8000)",
    badge: ":9090",
    color: "from-rose-500/20 to-pink-500/10 border-rose-500/30",
  },
  {
    name: "Superset BI",
    url: "http://localhost:8088",
    desc: "Approved Gold datasets, charts & dashboards (user serving_user Gamma)",
    badge: ":8088",
    color: "from-indigo-500/20 to-blue-500/10 border-indigo-500/30",
  },
  {
    name: "Airflow Orchestration",
    url: "http://localhost:8081",
    desc: "DAG runs, tasks & Asset triggers (user serving_ops Viewer)",
    badge: ":8081",
    color: "from-emerald-500/20 to-teal-500/10 border-emerald-500/30",
  },
  {
    name: "FastAPI OpenAPI Docs",
    url: "http://localhost:8502/docs",
    desc: "Multi-Agent Chat, Gold Sync & OpenAI-compatible /v1/chat/completions",
    badge: ":8502",
    color: "from-violet-500/20 to-purple-500/10 border-violet-500/30",
  },
];

const CUSTOM_METRICS_DOC = [
  { metric: "pixelrag_llm_requests_total", type: "Counter", desc: "Requests partitioned by model, rag_mode & status" },
  { metric: "serving_agent_calls_total", type: "Counter", desc: "Multi-agent tool calls by agent, tool & status" },
  { metric: "serving_guardrail_blocks_total", type: "Counter", desc: "Blocked requests/SQL queries by role & reason" },
  { metric: "pixelrag_llm_ttft_seconds", type: "Histogram", desc: "Time-to-First-Token streaming latency distribution" },
  { metric: "pixelrag_llm_request_duration_seconds", type: "Histogram", desc: "End-to-end Agent + RAG + VLM serving duration" },
  { metric: "pixelrag_llm_tokens_total", type: "Counter", desc: "Prompt and completion tokens processed" },
  { metric: "pixelrag_retrieval_duration_seconds", type: "Histogram", desc: "pgvector dual-vector search duration" },
  { metric: "pixelrag_cache_events_total", type: "Counter", desc: "Redis semantic response cache hits vs misses" },
  { metric: "pixelrag_corpus_patches", type: "Gauge", desc: "Active indexed patches/chunks in PostgreSQL pgvector" },
];

const STACK_SERVICES = [
  "serving",
  "postgres",
  "redis",
  "trino",
  "openmetadata",
  "prometheus",
  "elasticsearch",
  "airflow",
  "superset",
];

export function ObservabilityView({ telemetry, onRefresh }: ObservabilityViewProps) {
  const services = telemetry?.services || {};

  return (
    <div className="flex-1 overflow-y-auto bg-zinc-950 p-6">
      <div className="mx-auto max-w-6xl space-y-6">
        <div className="flex flex-wrap items-center justify-between gap-4 border-b border-zinc-800/80 pb-4">
          <div>
            <h1 className="text-xl font-semibold tracking-tight text-zinc-50">
              Observability & Serving Operations
            </h1>
            <p className="mt-1 text-sm text-zinc-400">
              Prometheus custom metrics, BigHouse infrastructure health, multi-agent tool calls & guardrail telemetry.
            </p>
          </div>
          <button
            onClick={onRefresh}
            className="inline-flex items-center gap-2 rounded-lg border border-zinc-800 bg-zinc-900 px-3.5 py-2 text-xs font-medium text-zinc-200 transition hover:border-zinc-700 hover:bg-zinc-800"
          >
            <RefreshCw className="h-3.5 w-3.5" /> Refresh Telemetry
          </button>
        </div>

        <div className="grid grid-cols-2 gap-4 md:grid-cols-5">
          <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/50 p-4">
            <div className="flex items-center justify-between text-xs text-zinc-400">
              <span>Serving Calls</span>
              <Activity className="h-4 w-4 text-indigo-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-semibold text-zinc-100">
              {telemetry?.llm_requests ?? 0}
            </div>
            <div className="mt-1 text-[11px] text-zinc-500">
              Errors: {telemetry?.llm_errors ?? 0} | Streams: {telemetry?.active_streams ?? 0}
            </div>
          </div>

          <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/50 p-4">
            <div className="flex items-center justify-between text-xs text-zinc-400">
              <span>Agent Tool Calls</span>
              <ShieldAlert className="h-4 w-4 text-cyan-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-semibold text-zinc-100">
              {telemetry?.agent_calls ?? 0}
            </div>
            <div className="mt-1 text-[11px] text-zinc-500">
              Guardrail blocks: {telemetry?.guardrail_blocks ?? 0}
            </div>
          </div>

          <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/50 p-4">
            <div className="flex items-center justify-between text-xs text-zinc-400">
              <span>Avg TTFT</span>
              <Clock className="h-4 w-4 text-emerald-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-semibold text-zinc-100">
              {telemetry?.avg_ttft_ms ?? 0} <span className="text-sm font-normal text-zinc-400">ms</span>
            </div>
            <div className="mt-1 text-[11px] text-zinc-500">
              E2E avg: {telemetry?.avg_latency_ms ?? 0} ms
            </div>
          </div>

          <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/50 p-4">
            <div className="flex items-center justify-between text-xs text-zinc-400">
              <span>Redis Cache Hit</span>
              <Zap className="h-4 w-4 text-amber-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-semibold text-zinc-100">
              {telemetry?.cache_hit_rate ?? 0}%
            </div>
            <div className="mt-1 text-[11px] text-zinc-500">
              Hits: {telemetry?.cache_hits ?? 0} | Misses: {telemetry?.cache_misses ?? 0}
            </div>
          </div>

          <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/50 p-4">
            <div className="flex items-center justify-between text-xs text-zinc-400">
              <span>pgvector Corpus</span>
              <HardDrive className="h-4 w-4 text-violet-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-semibold text-zinc-100">
              {telemetry?.corpus_patches ?? 0}{" "}
              <span className="text-sm font-normal text-zinc-400">chunks</span>
            </div>
            <div className="mt-1 text-[11px] text-zinc-500">
              Across {telemetry?.corpus_documents ?? 0} assets
            </div>
          </div>
        </div>

        <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/40 p-5">
          <div className="mb-3 flex items-center gap-2 text-sm font-medium text-zinc-200">
            <Server className="h-4 w-4 text-zinc-400" />
            <span>BigHouse Shared Infrastructure Connectivity</span>
          </div>
          <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-5">
            {STACK_SERVICES.map((svc) => {
              const up = services[svc];
              return (
                <div
                  key={svc}
                  className="flex items-center justify-between rounded-lg border border-zinc-800 bg-zinc-950/70 px-3.5 py-2.5"
                >
                  <span className="text-xs font-medium capitalize text-zinc-200">{svc}</span>
                  <span
                    className={`inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[10px] font-medium ${
                      up
                        ? "bg-emerald-500/15 text-emerald-300 ring-1 ring-emerald-500/30"
                        : "bg-zinc-800 text-zinc-400 ring-1 ring-zinc-700"
                    }`}
                  >
                    <CheckCircle2 className="h-2.5 w-2.5" />
                    {up ? "Healthy" : "Offline"}
                  </span>
                </div>
              );
            })}
          </div>
        </div>

        <div>
          <h2 className="mb-3 text-sm font-medium text-zinc-300">BigHouse Portals (via SSH Tunnel)</h2>
          <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
            {EXTERNAL_PORTALS.map((portal) => (
              <a
                key={portal.name}
                href={portal.url}
                target="_blank"
                rel="noreferrer"
                className={`group rounded-xl border bg-gradient-to-br p-4 transition hover:brightness-110 ${portal.color}`}
              >
                <div className="flex items-center justify-between">
                  <span className="text-sm font-semibold text-zinc-100">{portal.name}</span>
                  <span className="inline-flex items-center gap-1 rounded-md bg-zinc-950/70 px-2 py-0.5 font-mono text-[11px] text-zinc-300">
                    {portal.badge} <ExternalLink className="h-3 w-3" />
                  </span>
                </div>
                <p className="mt-2 text-xs text-zinc-400">{portal.desc}</p>
              </a>
            ))}
          </div>
        </div>

        <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/40 p-5">
          <div className="mb-3 flex items-center justify-between">
            <div className="flex items-center gap-2 text-sm font-medium text-zinc-200">
              <Gauge className="h-4 w-4 text-indigo-400" />
              <span>Exported Prometheus Metrics (`/metrics`)</span>
            </div>
            <div className="flex items-center gap-2 text-xs text-zinc-500">
              <Cpu className="h-3.5 w-3.5" />
              <span>Tokens: {telemetry?.prompt_tokens ?? 0} in / {telemetry?.completion_tokens ?? 0} out</span>
            </div>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead>
                <tr className="border-b border-zinc-800 text-zinc-500">
                  <th className="py-2 pr-4 font-medium">Metric Name</th>
                  <th className="py-2 pr-4 font-medium">Type</th>
                  <th className="py-2 font-medium">Purpose</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-zinc-800/60">
                {CUSTOM_METRICS_DOC.map((m) => (
                  <tr key={m.metric}>
                    <td className="py-2.5 pr-4 font-mono text-indigo-300">{m.metric}</td>
                    <td className="py-2.5 pr-4">
                      <span className="rounded bg-zinc-800 px-2 py-0.5 text-[11px] text-zinc-300">
                        {m.type}
                      </span>
                    </td>
                    <td className="py-2.5 text-zinc-400">{m.desc}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </div>
  );
}

