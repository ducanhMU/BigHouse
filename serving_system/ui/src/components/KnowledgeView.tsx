import { useCallback, useEffect, useState } from "react";
import {
  Database,
  FileText,
  Layers,
  Loader2,
  RefreshCw,
  Search,
  Trash2,
  UploadCloud,
} from "lucide-react";
import type { Citation, RagDocument } from "../types";

interface KnowledgeViewProps {
  onCorpusChanged: () => void;
}

interface LakehouseStatus {
  lakekeeper_connected: boolean;
  trino_connected: boolean;
  lakekeeper_catalog_uri: string;
  warehouse: string;
  namespaces: string[];
  gold_tables: string[];
}

export function KnowledgeView({ onCorpusChanged }: KnowledgeViewProps) {
  const [docs, setDocs] = useState<RagDocument[]>([]);
  const [loading, setLoading] = useState(true);
  const [uploading, setUploading] = useState(false);
  const [uploadMsg, setUploadMsg] = useState<string | null>(null);
  const [searchQuery, setSearchQuery] = useState("");
  const [searching, setSearching] = useState(false);
  const [searchResults, setSearchResults] = useState<Citation[] | null>(null);
  const [selectedDoc, setSelectedDoc] = useState<RagDocument | null>(null);
  const [lakehouse, setLakehouse] = useState<LakehouseStatus | null>(null);
  const [syncingGold, setSyncingGold] = useState(false);

  const loadDocs = useCallback(async () => {
    setLoading(true);
    try {
      const [docRes, lhRes] = await Promise.all([
        fetch("/api/rag/documents"),
        fetch("/api/lakehouse/status"),
      ]);
      const data = await docRes.json();
      setDocs(data.documents || []);
      if (lhRes.ok) setLakehouse(await lhRes.json());
    } finally {
      setLoading(false);
    }
  }, []);

  const handleSyncGold = async () => {
    setSyncingGold(true);
    try {
      const res = await fetch("/api/lakehouse/sync", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ trigger_source: "ui_manual", limit_rows: 100 }),
      });
      if (!res.ok) {
        throw new Error(await res.text());
      }
      const info = await res.json();
      setUploadMsg(
        `Lakehouse Gold Sync complete -> ${info.total_records_indexed} records indexed into pgvector (${info.duration_ms} ms)`
      );
      await loadDocs();
      onCorpusChanged();
    } catch (e) {
      setUploadMsg(`Gold sync error: ${String(e)}`);
    } finally {
      setSyncingGold(false);
    }
  };

  useEffect(() => {
    loadDocs();
  }, [loadDocs]);

  const handleUploadFiles = async (files: FileList | null) => {
    if (!files || files.length === 0) return;
    setUploading(true);
    setUploadMsg(null);
    try {
      for (const file of Array.from(files)) {
        const form = new FormData();
        form.append("file", file);
        const res = await fetch("/api/rag/ingest", { method: "POST", body: form });
        if (!res.ok) {
          throw new Error(await res.text());
        }
        const info = await res.json();
        setUploadMsg(
          `Indexed "${info.filename}" -> ${info.chunks_indexed} chunks in pgvector (${info.duration_ms} ms)`
        );
      }
      await loadDocs();
      onCorpusChanged();
    } catch (e) {
      setUploadMsg(`Ingestion failed: ${String(e)}`);
    } finally {
      setUploading(false);
    }
  };

  const handleDelete = async (docId: string) => {
    await fetch(`/api/rag/documents/${docId}`, { method: "DELETE" });
    if (selectedDoc?.doc_id === docId) setSelectedDoc(null);
    await loadDocs();
    onCorpusChanged();
  };

  const handleSearch = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!searchQuery.trim()) {
      setSearchResults(null);
      return;
    }
    setSearching(true);
    try {
      const res = await fetch("/api/rag/search", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ query: searchQuery, top_k: 6 }),
      });
      const data = await res.json();
      setSearchResults(data.results || []);
    } finally {
      setSearching(false);
    }
  };

  return (
    <div className="flex-1 overflow-y-auto bg-zinc-950 p-6">
      <div className="mx-auto max-w-6xl space-y-6">
        <div className="flex flex-wrap items-center justify-between gap-4 border-b border-zinc-800/80 pb-4">
          <div>
            <h1 className="text-xl font-semibold tracking-tight text-zinc-50">
              Gold Sync & pgvector Hybrid Corpus
            </h1>
            <p className="mt-1 text-sm text-zinc-400">
              Sync `iceberg.gold` tables via Trino (`serving_user`) or upload docs/PDFs indexed with `halfvec` EM + `tsvector` + `pg_trgm` RRF.
            </p>
          </div>
          <label className="inline-flex cursor-pointer items-center gap-2 rounded-lg bg-indigo-600 px-4 py-2 text-xs font-medium text-white shadow-sm transition hover:bg-indigo-500">
            {uploading ? <Loader2 className="h-4 w-4 animate-spin" /> : <UploadCloud className="h-4 w-4" />}
            <span>{uploading ? "Indexing..." : "Upload Docs"}</span>
            <input
              type="file"
              multiple
              accept=".pdf,.txt,.md,.csv,.json"
              className="hidden"
              onChange={(e) => handleUploadFiles(e.target.files)}
            />
          </label>
        </div>

        {uploadMsg && (
          <div className="rounded-lg border border-indigo-500/30 bg-indigo-500/10 px-4 py-2.5 text-xs text-indigo-200">
            {uploadMsg}
          </div>
        )}

        <div className="rounded-xl border border-zinc-800/80 bg-zinc-900/40 p-4">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div>
              <div className="flex items-center gap-2 text-xs font-semibold text-zinc-100">
                <Database className="h-4 w-4 text-emerald-400" />
                <span>BigHouse Lakehouse Gold (Lakekeeper + Trino `serving_user`)</span>
                <span
                  className={`rounded-full px-2 py-0.5 font-mono text-[10px] ${
                    lakehouse?.trino_connected
                      ? "bg-emerald-500/15 text-emerald-300"
                      : "bg-amber-500/15 text-amber-300"
                  }`}
                >
                  {lakehouse?.trino_connected ? "Trino Ready" : "Trino Offline"}
                </span>
              </div>
              <p className="mt-1 font-mono text-[11px] text-zinc-400">
                Warehouse: {lakehouse?.warehouse || "lakehouse"} · Namespaces:{" "}
                {(lakehouse?.namespaces || []).join(", ") || "n/a"} · Gold tables:{" "}
                {lakehouse?.gold_tables?.length ?? 0}
              </p>
            </div>
            <button
              type="button"
              disabled={syncingGold}
              onClick={handleSyncGold}
              className="inline-flex items-center gap-1.5 rounded-lg border border-emerald-500/40 bg-emerald-500/15 px-3 py-1.5 text-xs font-medium text-emerald-200 transition hover:bg-emerald-500/25 disabled:opacity-50"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${syncingGold ? "animate-spin" : ""}`} />
              {syncingGold ? "Syncing..." : "Sync Gold -> pgvector"}
            </button>
          </div>
          {lakehouse && lakehouse.gold_tables.length > 0 && (
            <div className="mt-2.5 flex flex-wrap gap-1.5">
              {lakehouse.gold_tables.map((tbl) => (
                <span
                  key={tbl}
                  className="rounded-md border border-zinc-800 bg-zinc-950 px-2 py-0.5 font-mono text-[10px] text-zinc-300"
                >
                  {tbl}
                </span>
              ))}
            </div>
          )}
        </div>

        <form onSubmit={handleSearch} className="flex gap-2">
          <div className="relative flex-1">
            <Search className="pointer-events-none absolute top-2.5 left-3 h-4 w-4 text-zinc-500" />
            <input
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              placeholder="Test Hybrid Search (pgvector EM + fuzzy lexical -> RRF)..."
              className="w-full rounded-lg border border-zinc-800 bg-zinc-900/70 py-2 pr-3 pl-9 text-sm text-zinc-100 placeholder-zinc-500 focus:border-indigo-500 focus:outline-none"
            />
          </div>
          <button
            type="submit"
            disabled={searching}
            className="rounded-lg border border-zinc-700 bg-zinc-800 px-4 py-2 text-xs font-medium text-zinc-100 transition hover:bg-zinc-700"
          >
            {searching ? "Searching..." : "Search"}
          </button>
          {searchResults !== null && (
            <button
              type="button"
              onClick={() => {
                setSearchQuery("");
                setSearchResults(null);
              }}
              className="rounded-lg border border-zinc-800 px-3 py-2 text-xs text-zinc-400 hover:text-zinc-200"
            >
              Clear
            </button>
          )}
        </form>

        {searchResults !== null && (
          <div className="space-y-3 rounded-xl border border-zinc-800 bg-zinc-900/40 p-4">
            <div className="text-xs font-medium text-zinc-300">RRF Hybrid Matches ({searchResults.length})</div>
            {searchResults.length === 0 ? (
              <p className="text-xs text-zinc-500">No matching chunks found.</p>
            ) : (
              <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
                {searchResults.map((hit) => (
                  <div key={hit.id} className="rounded-lg border border-zinc-800 bg-zinc-950/90 p-3 space-y-1.5">
                    <div className="flex items-center justify-between gap-2">
                      <span className="truncate text-xs font-medium text-zinc-100">{hit.filename}</span>
                      <span className="rounded bg-indigo-500/20 px-1.5 py-0.5 font-mono text-[10px] text-indigo-300">
                        RRF {hit.score.toFixed(4)}
                      </span>
                    </div>
                    <div className="flex gap-3 font-mono text-[10px] text-zinc-500">
                      <span>{hit.chunk_label}</span>
                      <span>sem:{hit.semantic_score.toFixed(3)}</span>
                      <span>lex:{hit.lexical_score.toFixed(3)}</span>
                    </div>
                    <p className="line-clamp-3 text-xs text-zinc-400">{hit.content}</p>
                  </div>
                ))}
              </div>
            )}
          </div>
        )}

        {loading ? (
          <div className="flex items-center justify-center py-16 text-sm text-zinc-500">
            <Loader2 className="mr-2 h-4 w-4 animate-spin" /> Loading corpus...
          </div>
        ) : docs.length === 0 ? (
          <div className="flex flex-col items-center justify-center rounded-xl border border-dashed border-zinc-800 bg-zinc-900/20 py-16 text-center">
            <FileText className="mb-3 h-8 w-8 text-zinc-600" />
            <div className="text-sm font-medium text-zinc-300">Corpus is empty</div>
            <p className="mt-1 max-w-md text-xs text-zinc-500">
              Sync `iceberg.gold` tables or upload documents/PDFs to index into PostgreSQL pgvector.
            </p>
          </div>
        ) : (
          <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
            {docs.map((doc) => (
              <div
                key={doc.doc_id}
                className="flex flex-col justify-between rounded-xl border border-zinc-800/90 bg-zinc-900/50 p-4 transition hover:border-zinc-700"
              >
                <div>
                  <div className="flex items-start justify-between gap-2">
                    <div className="min-w-0">
                      <h3 className="truncate text-sm font-medium text-zinc-100" title={doc.filename}>
                        {doc.filename}
                      </h3>
                      <div className="mt-1 flex items-center gap-2 font-mono text-[10px] text-zinc-500">
                        <span className="rounded bg-zinc-800 px-1.5 py-0.5 uppercase text-zinc-300">
                          {doc.media_type}
                        </span>
                        <span className="text-indigo-300">{doc.chunks_count} chunks</span>
                      </div>
                    </div>
                    <button
                      onClick={() => handleDelete(doc.doc_id)}
                      className="rounded p-1 text-zinc-500 transition hover:bg-zinc-800 hover:text-rose-400"
                      title="Delete from pgvector & metadata"
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </button>
                  </div>
                  <p className="mt-3 line-clamp-3 text-xs text-zinc-400">{doc.preview}</p>
                </div>

                <div className="mt-3 flex items-center justify-between border-t border-zinc-800/70 pt-3">
                  <span className="truncate font-mono text-[10px] text-zinc-500">{doc.doc_fqn}</span>
                  <button
                    onClick={() => setSelectedDoc(doc)}
                    className="inline-flex shrink-0 items-center gap-1 text-[11px] font-medium text-indigo-400 hover:text-indigo-300"
                  >
                    <Layers className="h-3 w-3" /> Chunks
                  </button>
                </div>
              </div>
            ))}
          </div>
        )}

        {selectedDoc && (
          <div
            onClick={() => setSelectedDoc(null)}
            className="fixed inset-0 z-50 flex items-center justify-center bg-black/75 p-4 backdrop-blur-sm"
          >
            <div
              onClick={(e) => e.stopPropagation()}
              className="max-h-[90vh] w-full max-w-3xl overflow-y-auto rounded-2xl border border-zinc-800 bg-zinc-950 p-6 shadow-2xl"
            >
              <div className="flex items-center justify-between border-b border-zinc-800 pb-3">
                <div>
                  <h2 className="text-base font-semibold text-zinc-100">{selectedDoc.filename}</h2>
                  <p className="font-mono text-xs text-zinc-500">{selectedDoc.doc_fqn}</p>
                </div>
                <button
                  onClick={() => setSelectedDoc(null)}
                  className="rounded-lg border border-zinc-800 px-3 py-1 text-xs text-zinc-300 hover:bg-zinc-900"
                >
                  Close
                </button>
              </div>
              <div className="mt-4 space-y-2.5">
                {selectedDoc.chunks.map((ch) => (
                  <div key={ch.id} className="rounded-lg border border-zinc-800 bg-zinc-900/40 p-3">
                    <div className="mb-1 flex items-center justify-between font-mono text-[11px] text-indigo-300">
                      <span>{ch.chunk_label}</span>
                      <span className="text-zinc-500">#{ch.chunk_index}</span>
                    </div>
                    <p className="text-xs whitespace-pre-wrap text-zinc-300">{ch.preview}</p>
                  </div>
                ))}
              </div>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
