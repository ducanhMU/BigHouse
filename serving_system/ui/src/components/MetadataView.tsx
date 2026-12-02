import { useEffect, useState } from "react";
import { ArrowRight, Database, GitBranch, RefreshCw, Search, ShieldCheck, Tag } from "lucide-react";
import type { InferenceAudit, LineageEdge, MetadataEntity } from "../types";

interface OmSearchTable {
  fqn?: string;
  name?: string;
  displayName?: string;
  description?: string;
  databaseSchema?: string;
  tags?: string[];
  columns?: string[];
}

export function MetadataView() {
  const [entities, setEntities] = useState<MetadataEntity[]>([]);
  const [edges, setEdges] = useState<LineageEdge[]>([]);
  const [audits, setAudits] = useState<InferenceAudit[]>([]);
  const [filterType, setFilterType] = useState<string>("");
  const [search, setSearch] = useState("");
  const [omQuery, setOmQuery] = useState("*");
  const [omTables, setOmTables] = useState<OmSearchTable[]>([]);
  const [omMessage, setOmMessage] = useState<string | null>(null);

  const loadAll = async () => {
    const [linRes, audRes, omRes] = await Promise.all([
      fetch("/api/metadata/lineage"),
      fetch("/api/metadata/audits?limit=25"),
      fetch(`/api/metadata/openmetadata/search?q=${encodeURIComponent(omQuery || "*")}&limit=12`),
    ]);
    const linData = await linRes.json();
    const audData = await audRes.json();
    setEntities(linData.nodes || []);
    setEdges(linData.edges || []);
    setAudits(audData.audits || []);
    if (omRes.ok) {
      const omData = await omRes.json();
      setOmTables(omData.tables || []);
      setOmMessage(omData.warning || omData.error || null);
    }
  };

  useEffect(() => {
    loadAll();
  }, []);

  const handleOmSearch = async (e: React.FormEvent) => {
    e.preventDefault();
    const res = await fetch(`/api/metadata/openmetadata/search?q=${encodeURIComponent(omQuery || "*")}&limit=15`);
    const data = await res.json();
    setOmTables(data.tables || []);
    setOmMessage(data.warning || data.error || null);
  };

  const filtered = entities.filter((e) => {
    if (filterType && e.entityType !== filterType) return false;
    if (search) {
      const q = search.toLowerCase();
      return (
        e.fqn.toLowerCase().includes(q) ||
        e.displayName.toLowerCase().includes(q) ||
        e.description.toLowerCase().includes(q)
      );
    }
    return true;
  });

  const docNodes = entities.filter((e) => e.entityType === "document");

  return (
    <div className="flex-1 overflow-y-auto bg-zinc-950 p-6">
      <div className="mx-auto max-w-6xl space-y-6">
        <div className="flex flex-wrap items-center justify-between gap-4 border-b border-zinc-800/80 pb-4">
          <div>
            <h1 className="text-xl font-semibold tracking-tight text-zinc-50">
              OpenMetadata Catalog, Lineage & Audit
            </h1>
            <p className="mt-1 text-sm text-zinc-400">
              Live Data Consumer lookup against OpenMetadata 2.1 + Serving pgvector lineage & role-based inference audit trail.
            </p>
          </div>
          <button
            onClick={loadAll}
            className="inline-flex items-center gap-2 rounded-lg border border-zinc-800 bg-zinc-900 px-3.5 py-2 text-xs font-medium text-zinc-200 transition hover:bg-zinc-800"
          >
            <RefreshCw className="h-3.5 w-3.5" /> Refresh
          </button>
        </div>

        {/* Serving Topology */}
        <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/40 p-5">
          <div className="mb-4 flex items-center justify-between">
            <div className="flex items-center gap-2 text-sm font-medium text-zinc-200">
              <GitBranch className="h-4 w-4 text-indigo-400" />
              <span>BigHouse Serving Lineage Topology ({edges.length} edges)</span>
            </div>
            <span className="rounded-full bg-zinc-900 px-2.5 py-0.5 font-mono text-[11px] text-zinc-400 ring-1 ring-zinc-800">
              {docNodes.length} indexed assets
            </span>
          </div>

          <div className="flex flex-wrap items-center gap-2 overflow-x-auto pb-2">
            {[
              { title: "Lakehouse Gold", fqn: "lakehouse.trino.gold", sub: "Trino + Lakekeeper", badge: "table" },
              { title: "OpenMetadata", fqn: "openmetadata.catalog", sub: "Data Consumer bot", badge: "catalog" },
              { title: "pgvector Store", fqn: "pgvector.serving.pixel_rag_patches", sub: "768d + 24d (postgres/serving)", badge: "table" },
              { title: "Multi-Agent GW", fqn: "mlmodel.gemini-3.5-flash-lite", sub: "Catalog / Ops / Data / RAG", badge: "mlmodel" },
            ].map((stage, idx, arr) => (
              <div key={stage.fqn} className="flex items-center gap-2">
                <div className="min-w-[175px] rounded-lg border border-zinc-800 bg-zinc-950 p-3">
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-xs font-semibold text-zinc-100">{stage.title}</span>
                    <span className="rounded bg-indigo-500/15 px-1.5 py-0.5 font-mono text-[9px] text-indigo-300">
                      {stage.badge}
                    </span>
                  </div>
                  <div className="mt-1 truncate font-mono text-[10px] text-zinc-500" title={stage.fqn}>
                    {stage.fqn}
                  </div>
                  <div className="mt-1.5 text-[11px] text-zinc-400">{stage.sub}</div>
                </div>
                {idx < arr.length - 1 && <ArrowRight className="h-4 w-4 shrink-0 text-zinc-600" />}
              </div>
            ))}
          </div>
        </div>

        {/* Live OpenMetadata Table Search */}
        <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/40 p-5">
          <div className="mb-3 flex flex-wrap items-center justify-between gap-3">
            <div className="flex items-center gap-2 text-sm font-medium text-zinc-200">
              <Database className="h-4 w-4 text-cyan-400" />
              <span>Live OpenMetadata Tables (Data Consumer)</span>
            </div>
            <form onSubmit={handleOmSearch} className="flex gap-2">
              <input
                value={omQuery}
                onChange={(e) => setOmQuery(e.target.value)}
                placeholder="Search OpenMetadata tables..."
                className="rounded-lg border border-zinc-800 bg-zinc-950 px-3 py-1.5 text-xs text-zinc-200 focus:border-indigo-500 focus:outline-none"
              />
              <button
                type="submit"
                className="rounded-lg border border-zinc-700 bg-zinc-800 px-3 py-1.5 text-xs text-zinc-200 hover:bg-zinc-700"
              >
                Query OM
              </button>
            </form>
          </div>
          {omMessage && (
            <div className="mb-3 rounded-lg border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-xs text-amber-200">
              {omMessage}
            </div>
          )}
          {omTables.length > 0 ? (
            <div className="grid grid-cols-1 gap-2.5 md:grid-cols-2">
              {omTables.map((t) => (
                <div key={t.fqn || t.name} className="rounded-lg border border-zinc-800 bg-zinc-950/70 p-3 text-xs">
                  <div className="font-mono text-[11px] text-indigo-300">{t.fqn}</div>
                  {t.description && <p className="mt-1 text-zinc-400 line-clamp-2">{t.description}</p>}
                  {t.columns && t.columns.length > 0 && (
                    <div className="mt-1.5 font-mono text-[10px] text-zinc-500">
                      Cols: {t.columns.join(", ")}
                    </div>
                  )}
                </div>
              ))}
            </div>
          ) : (
            !omMessage && <p className="text-xs text-zinc-500">No tables matched.</p>
          )}
        </div>

        {/* Serving Entity Registry */}
        <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/40 p-5">
          <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
            <div className="flex items-center gap-2 text-sm font-medium text-zinc-200">
              <Database className="h-4 w-4 text-emerald-400" />
              <span>Serving Metadata Registry ({filtered.length})</span>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <div className="relative">
                <Search className="pointer-events-none absolute top-2 left-2.5 h-3.5 w-3.5 text-zinc-500" />
                <input
                  value={search}
                  onChange={(e) => setSearch(e.target.value)}
                  placeholder="Filter by FQN..."
                  className="rounded-lg border border-zinc-800 bg-zinc-950 py-1.5 pr-3 pl-8 text-xs text-zinc-200 focus:border-indigo-500 focus:outline-none"
                />
              </div>
              <select
                value={filterType}
                onChange={(e) => setFilterType(e.target.value)}
                className="rounded-lg border border-zinc-800 bg-zinc-950 px-2.5 py-1.5 text-xs text-zinc-200 focus:outline-none"
              >
                <option value="">All Types</option>
                <option value="pipeline">pipeline</option>
                <option value="table">table</option>
                <option value="mlmodel">mlmodel</option>
                <option value="document">document</option>
              </select>
            </div>
          </div>

          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead>
                <tr className="border-b border-zinc-800 text-zinc-500">
                  <th className="py-2 pr-4 font-medium">FQN</th>
                  <th className="py-2 pr-4 font-medium">Type</th>
                  <th className="py-2 pr-4 font-medium">Tags</th>
                  <th className="py-2 font-medium">Description</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-zinc-800/60">
                {filtered.map((ent) => (
                  <tr key={ent.id} className="hover:bg-zinc-900/60">
                    <td className="py-2.5 pr-4">
                      <div className="font-medium text-zinc-100">{ent.displayName}</div>
                      <div className="font-mono text-[11px] text-indigo-300/90">{ent.fqn}</div>
                    </td>
                    <td className="py-2.5 pr-4">
                      <span className="rounded bg-zinc-800 px-2 py-0.5 font-mono text-[10px] text-zinc-300">
                        {ent.entityType}
                      </span>
                    </td>
                    <td className="py-2.5 pr-4">
                      <div className="flex flex-wrap gap-1">
                        {ent.tags.slice(0, 3).map((t) => (
                          <span
                            key={t.tagFQN}
                            className="inline-flex items-center gap-1 rounded-full bg-zinc-900 px-2 py-0.5 text-[10px] text-zinc-400 ring-1 ring-zinc-800"
                          >
                            <Tag className="h-2.5 w-2.5" />
                            {t.tagFQN}
                          </span>
                        ))}
                      </div>
                    </td>
                    <td className="max-w-sm py-2.5 text-zinc-400">{ent.description}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        {/* Inference Audit Trail */}
        <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/40 p-5">
          <div className="mb-3 flex items-center gap-2 text-sm font-medium text-zinc-200">
            <ShieldCheck className="h-4 w-4 text-amber-400" />
            <span>Recent Multi-Agent & Inference Audits</span>
          </div>
          {audits.length === 0 ? (
            <p className="text-xs text-zinc-500">No chat inferences logged yet.</p>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead>
                  <tr className="border-b border-zinc-800 text-zinc-500">
                    <th className="py-2 pr-3 font-medium">Trace ID</th>
                    <th className="py-2 pr-3 font-medium">Role / Agent</th>
                    <th className="py-2 pr-3 font-medium">Model</th>
                    <th className="py-2 pr-3 font-medium">Status</th>
                    <th className="py-2 pr-3 font-medium">TTFT / Total</th>
                    <th className="py-2 font-medium">Tokens</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-zinc-800/60">
                  {audits.map((a) => (
                    <tr key={a.id}>
                      <td className="py-2 pr-3 font-mono text-[11px] text-zinc-300">{a.trace_id}</td>
                      <td className="py-2 pr-3 font-mono text-[11px] text-cyan-300">
                        {a.user_role || "user"} / {a.agent_used || "auto"}
                      </td>
                      <td className="py-2 pr-3 font-mono text-[11px] text-indigo-300">{a.model_fqn}</td>
                      <td className="py-2 pr-3">
                        <span
                          className={`rounded px-1.5 py-0.5 text-[10px] ${
                            a.status === "blocked"
                              ? "bg-rose-500/20 text-rose-300"
                              : "bg-zinc-800 text-zinc-300"
                          }`}
                        >
                          {a.status} {a.cache_hit ? "(cache)" : ""}
                        </span>
                      </td>
                      <td className="py-2 pr-3 font-mono text-[11px] text-zinc-300">
                        {a.ttft_ms}ms / {a.total_ms}ms
                      </td>
                      <td className="py-2 font-mono text-[11px] text-zinc-400">
                        {a.prompt_tokens} / {a.completion_tokens}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

