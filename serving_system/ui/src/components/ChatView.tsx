import { useEffect, useRef, useState } from "react";
import ReactMarkdown from "react-markdown";
import remarkGfm from "remark-gfm";
import {
  Activity,
  Bot,
  Check,
  Copy,
  Database,
  ImagePlus,
  Layers,
  Loader2,
  Paperclip,
  Send,
  Shield,
  Sparkles,
  User,
  Wrench,
  X,
} from "lucide-react";
import type { AgentMode, ChatAttachment, Citation, Conversation, UIMessage, UserRole } from "../types";

interface ChatViewProps {
  conversation: Conversation;
  onUpdateConversation: (conv: Conversation) => void;
  onAfterChat: () => void;
}

const MODELS = [
  { id: "gemini-3.5-flash-lite", label: "Gemini 3.5 Flash-Lite" },
  { id: "gemini-4-hydrogen", label: "Gemini 4 Hydrogen" },
  { id: "gemini-3.8-flash", label: "Gemini 3.8 Flash" },
  { id: "gemini-3.5-flash", label: "Gemini 3.5 Flash" },
];

const ROLES: { id: UserRole; label: string }[] = [
  { id: "user", label: "User (Data / BI)" },
  { id: "catalog", label: "BA/DA/DS (Catalog)" },
  { id: "ops", label: "Admin (Ops)" },
];

const AGENTS: { id: AgentMode; label: string }[] = [
  { id: "auto", label: "Auto Router" },
  { id: "data", label: "Data Agent (Superset/Gold)" },
  { id: "catalog", label: "Catalog Agent (OpenMetadata)" },
  { id: "ops", label: "Ops Agent (Prom/ES/Airflow)" },
  { id: "pixel_rag", label: "PixelRAG Only" },
];

export function ChatView({ conversation, onUpdateConversation, onAfterChat }: ChatViewProps) {
  const [input, setInput] = useState("");
  const [model, setModel] = useState("gemini-3.5-flash-lite");
  const [userRole, setUserRole] = useState<UserRole>("user");
  const [agentMode, setAgentMode] = useState<AgentMode>("auto");
  const [ragEnabled, setRagEnabled] = useState(true);
  const [topK, setTopK] = useState(4);
  const [useCache, setUseCache] = useState(true);
  const [streaming, setStreaming] = useState(false);
  const [inspectorOpen, setInspectorOpen] = useState(true);
  const [attachments, setAttachments] = useState<ChatAttachment[]>([]);
  const [copiedId, setCopiedId] = useState<string | null>(null);
  const [lightboxCitation, setLightboxCitation] = useState<Citation | null>(null);
  const [ingestingFile, setIngestingFile] = useState(false);

  const messagesEndRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    messagesEndRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [conversation.messages.length, streaming]);

  const latestAssistant = [...conversation.messages]
    .reverse()
    .find((m) => m.role === "assistant");

  const handleAttachImage = async (files: FileList | null) => {
    if (!files) return;
    for (const file of Array.from(files)) {
      if (!file.type.startsWith("image/")) continue;
      const reader = new FileReader();
      reader.onload = () => {
        const result = String(reader.result || "");
        setAttachments((prev) => [
          ...prev,
          {
            name: file.name,
            mime_type: file.type || "image/png",
            data_base64: result,
            preview_url: result,
          },
        ]);
      };
      reader.readAsDataURL(file);
    }
  };

  const handleQuickIngest = async (files: FileList | null) => {
    if (!files || files.length === 0) return;
    setIngestingFile(true);
    try {
      for (const f of Array.from(files)) {
        const form = new FormData();
        form.append("file", f);
        await fetch("/api/rag/ingest", { method: "POST", body: form });
      }
      onAfterChat();
    } finally {
      setIngestingFile(false);
    }
  };

  const handleSend = async (customText?: string) => {
    const text = (customText ?? input).trim();
    if (!text || streaming) return;

    const userMsg: UIMessage = {
      id: crypto.randomUUID(),
      role: "user",
      content: text,
      attachments: attachments.length > 0 ? [...attachments] : undefined,
      createdAt: new Date().toISOString(),
    };

    const assistantId = crypto.randomUUID();
    const assistantMsg: UIMessage = {
      id: assistantId,
      role: "assistant",
      content: "",
      createdAt: new Date().toISOString(),
      streaming: true,
    };

    const nextTitle =
      conversation.messages.length === 0
        ? text.slice(0, 36) + (text.length > 36 ? "..." : "")
        : conversation.title;

    let workingMessages = [...conversation.messages, userMsg, assistantMsg];
    onUpdateConversation({
      ...conversation,
      title: nextTitle,
      messages: workingMessages,
      updatedAt: new Date().toISOString(),
    });

    const sentAttachments = [...attachments];
    setInput("");
    setAttachments([]);
    setStreaming(true);

    try {
      const historyPayload = conversation.messages.map((m) => ({
        role: m.role,
        content: m.content,
      }));

      const res = await fetch("/api/chat/stream", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          conversation_id: conversation.id,
          message: text,
          history: historyPayload,
          model,
          user_role: userRole,
          agent_mode: agentMode,
          rag_enabled: ragEnabled,
          top_k: topK,
          use_cache: useCache,
          attachments: sentAttachments.map((a) => ({
            name: a.name,
            mime_type: a.mime_type,
            data_base64: a.data_base64,
          })),
        }),
      });

      if (!res.body) throw new Error("No response stream");

      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";

      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        const frames = buffer.split("\n\n");
        buffer = frames.pop() || "";

        for (const frame of frames) {
          let evtName = "message";
          let dataLine = "";
          for (const line of frame.split("\n")) {
            if (line.startsWith("event:")) evtName = line.slice(6).trim();
            if (line.startsWith("data:")) dataLine += line.slice(5).trim();
          }
          if (!dataLine) continue;
          const payload = JSON.parse(dataLine);

          workingMessages = workingMessages.map((m) => {
            if (m.id !== assistantId) return m;
            if (evtName === "meta") {
              return {
                ...m,
                citations: payload.citations || [],
                toolTraces: payload.tool_traces || [],
                meta: {
                  trace_id: payload.trace_id,
                  cache_hit: payload.cache_hit,
                  rag_mode: payload.rag_mode,
                  user_role: payload.user_role,
                  agent_used: payload.agent_used,
                },
              };
            }
            if (evtName === "token") {
              return { ...m, content: m.content + (payload.text || "") };
            }
            if (evtName === "error") {
              return { ...m, content: m.content + `\n\n**Error:** ${payload.error}`, streaming: false };
            }
            if (evtName === "done") {
              return {
                ...m,
                streaming: false,
                meta: {
                  ...(m.meta || { trace_id: payload.trace_id, cache_hit: false, rag_mode: "auto" }),
                  ttft_ms: payload.ttft_ms,
                  total_ms: payload.total_ms,
                  prompt_tokens: payload.prompt_tokens,
                  completion_tokens: payload.completion_tokens,
                },
              };
            }
            return m;
          });

          onUpdateConversation({
            ...conversation,
            title: nextTitle,
            messages: workingMessages,
            updatedAt: new Date().toISOString(),
          });
        }
      }
    } catch (err) {
      workingMessages = workingMessages.map((m) =>
        m.id === assistantId
          ? { ...m, content: `Request failed: ${String(err)}`, streaming: false }
          : m
      );
      onUpdateConversation({
        ...conversation,
        title: nextTitle,
        messages: workingMessages,
        updatedAt: new Date().toISOString(),
      });
    } finally {
      setStreaming(false);
      onAfterChat();
    }
  };

  const copyMessage = (id: string, content: string) => {
    navigator.clipboard.writeText(content);
    setCopiedId(id);
    setTimeout(() => setCopiedId(null), 1500);
  };

  return (
    <div className="flex flex-1 overflow-hidden">
      <div className="flex flex-1 flex-col overflow-hidden bg-zinc-950">
        <header className="flex flex-wrap items-center justify-between gap-2.5 border-b border-zinc-800/80 bg-zinc-950/90 px-4 py-3">
          <div className="flex flex-wrap items-center gap-2">
            <label className="flex items-center gap-1.5 rounded-lg border border-cyan-500/30 bg-cyan-500/10 px-2.5 py-1.5 text-xs text-cyan-200">
              <Shield className="h-3.5 w-3.5" />
              <select
                value={userRole}
                onChange={(e) => setUserRole(e.target.value as UserRole)}
                className="bg-transparent font-medium focus:outline-none"
              >
                {ROLES.map((r) => (
                  <option key={r.id} value={r.id} className="bg-zinc-900">
                    {r.label}
                  </option>
                ))}
              </select>
            </label>

            <select
              value={agentMode}
              onChange={(e) => setAgentMode(e.target.value as AgentMode)}
              className="rounded-lg border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 text-xs font-medium text-zinc-100 focus:border-indigo-500 focus:outline-none"
            >
              {AGENTS.map((a) => (
                <option key={a.id} value={a.id}>
                  {a.label}
                </option>
              ))}
            </select>

            <select
              value={model}
              onChange={(e) => setModel(e.target.value)}
              className="rounded-lg border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 text-xs font-medium text-zinc-100 focus:border-indigo-500 focus:outline-none"
            >
              {MODELS.map((m) => (
                <option key={m.id} value={m.id}>
                  {m.label}
                </option>
              ))}
            </select>

            <button
              onClick={() => setRagEnabled((v) => !v)}
              className={`inline-flex items-center gap-1.5 rounded-lg border px-2.5 py-1.5 text-xs font-medium transition ${
                ragEnabled
                  ? "border-indigo-500/40 bg-indigo-500/15 text-indigo-200"
                  : "border-zinc-800 bg-zinc-900 text-zinc-400 hover:text-zinc-200"
              }`}
            >
              <Sparkles className="h-3.5 w-3.5" />
              PixelRAG: {ragEnabled ? "ON" : "OFF"}
            </button>

            {ragEnabled && (
              <label className="flex items-center gap-1.5 rounded-lg border border-zinc-800 bg-zinc-900 px-2 py-1 text-xs text-zinc-400">
                <span>K</span>
                <select
                  value={topK}
                  onChange={(e) => setTopK(Number(e.target.value))}
                  className="bg-transparent font-mono text-zinc-100 focus:outline-none"
                >
                  {[2, 4, 6, 8].map((k) => (
                    <option key={k} value={k} className="bg-zinc-900">
                      {k}
                    </option>
                  ))}
                </select>
              </label>
            )}

            <button
              onClick={() => setUseCache((v) => !v)}
              className={`rounded-lg border px-2.5 py-1.5 text-xs transition ${
                useCache
                  ? "border-emerald-500/30 bg-emerald-500/10 text-emerald-300"
                  : "border-zinc-800 bg-zinc-900 text-zinc-500"
              }`}
            >
              Cache: {useCache ? "ON" : "OFF"}
            </button>
          </div>

          <div className="flex items-center gap-2">
            <label className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-zinc-800 bg-zinc-900 px-3 py-1.5 text-xs font-medium text-zinc-300 transition hover:border-zinc-700 hover:text-white">
              {ingestingFile ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <ImagePlus className="h-3.5 w-3.5" />}
              <span>Index Asset</span>
              <input
                type="file"
                multiple
                accept="image/*,.pdf,.txt,.md"
                className="hidden"
                onChange={(e) => handleQuickIngest(e.target.files)}
              />
            </label>

            <button
              onClick={() => setInspectorOpen((v) => !v)}
              className={`inline-flex items-center gap-1.5 rounded-lg border px-3 py-1.5 text-xs font-medium transition ${
                inspectorOpen
                  ? "border-zinc-700 bg-zinc-800 text-zinc-100"
                  : "border-zinc-800 bg-zinc-900 text-zinc-400 hover:text-zinc-200"
              }`}
            >
              <Activity className="h-3.5 w-3.5" />
              Trace
            </button>
          </div>
        </header>

        <div className="flex-1 overflow-y-auto px-4 py-6">
          <div className="mx-auto max-w-3xl space-y-6">
            {conversation.messages.length === 0 ? (
              <div className="flex flex-col items-center justify-center py-14 text-center">
                <div className="mb-4 flex h-12 w-12 items-center justify-center rounded-2xl border border-zinc-800 bg-zinc-900 shadow-lg">
                  <Sparkles className="h-6 w-6 text-indigo-400" />
                </div>
                <h2 className="text-lg font-semibold text-zinc-100">
                  BigHouse Multi-Agent & PixelRAG Studio
                </h2>
                <p className="mt-1.5 max-w-lg text-sm text-zinc-400">
                  Phân quyền theo vai trò (Data / Catalog / Ops), kết nối Trino, Superset, OpenMetadata, Prometheus, Elasticsearch, Airflow & pgvector PixelRAG.
                </p>
                <div className="mt-6 grid w-full max-w-xl grid-cols-1 gap-2.5 sm:grid-cols-2">
                  {[
                    "Có những bảng nào trong tầng gold của Lakehouse?",
                    "Kiểm tra các bảng và lineage trên OpenMetadata.",
                    "Hôm nay Airflow có DAG run nào bị lỗi hoặc đang chạy chậm không?",
                    "Kiểm tra trạng thái các Prometheus targets và log ERROR gần nhất.",
                  ].map((prompt) => (
                    <button
                      key={prompt}
                      onClick={() => handleSend(prompt)}
                      className="rounded-xl border border-zinc-800/90 bg-zinc-900/50 p-3 text-left text-xs text-zinc-300 transition hover:border-zinc-700 hover:bg-zinc-900"
                    >
                      {prompt}
                    </button>
                  ))}
                </div>
              </div>
            ) : (
              conversation.messages.map((msg) => (
                <div key={msg.id} className="flex gap-3.5">
                  <div
                    className={`mt-0.5 flex h-7 w-7 shrink-0 items-center justify-center rounded-lg border ${
                      msg.role === "user"
                        ? "border-zinc-700 bg-zinc-800 text-zinc-200"
                        : "border-indigo-500/30 bg-indigo-500/15 text-indigo-300"
                    }`}
                  >
                    {msg.role === "user" ? <User className="h-3.5 w-3.5" /> : <Bot className="h-3.5 w-3.5" />}
                  </div>

                  <div className="min-w-0 flex-1 space-y-2.5">
                    {msg.attachments && msg.attachments.length > 0 && (
                      <div className="flex flex-wrap gap-2">
                        {msg.attachments.map((att, idx) => (
                          <img
                            key={idx}
                            src={att.preview_url}
                            alt={att.name}
                            className="h-24 rounded-lg border border-zinc-800 object-cover"
                          />
                        ))}
                      </div>
                    )}

                    {msg.toolTraces && msg.toolTraces.length > 0 && (
                      <div className="flex flex-wrap gap-1.5">
                        {msg.toolTraces.map((tr, idx) => (
                          <span
                            key={idx}
                            className="inline-flex items-center gap-1 rounded-md border border-cyan-500/30 bg-cyan-500/10 px-2 py-0.5 font-mono text-[10px] text-cyan-200"
                          >
                            <Wrench className="h-2.5 w-2.5" />
                            {tr.tool}
                          </span>
                        ))}
                      </div>
                    )}

                    <div
                      className={`rounded-xl px-4 py-3 text-sm ${
                        msg.role === "user"
                          ? "border border-zinc-800 bg-zinc-900/90 text-zinc-100"
                          : "border border-zinc-800/70 bg-zinc-900/40 text-zinc-200"
                      }`}
                    >
                      {msg.role === "assistant" ? (
                        <div className="chat-markdown">
                          {msg.content ? (
                            <ReactMarkdown remarkPlugins={[remarkGfm]}>{msg.content}</ReactMarkdown>
                          ) : (
                            <span className="inline-flex items-center gap-2 text-xs text-zinc-400">
                              <Loader2 className="h-3.5 w-3.5 animate-spin" /> Calling Lakehouse agents & streaming...
                            </span>
                          )}
                        </div>
                      ) : (
                        <div className="whitespace-pre-wrap leading-relaxed">{msg.content}</div>
                      )}
                    </div>

                    {msg.citations && msg.citations.length > 0 && (
                      <div className="space-y-1.5">
                        <div className="text-[11px] font-medium text-zinc-500">
                          Retrieved pgvector Sources ({msg.citations.length})
                        </div>
                        <div className="flex gap-2 overflow-x-auto pb-1">
                          {msg.citations.map((cit, i) => (
                            <button
                              key={cit.id}
                              onClick={() => setLightboxCitation(cit)}
                              className="group flex w-44 shrink-0 flex-col overflow-hidden rounded-lg border border-zinc-800 bg-zinc-900/70 text-left transition hover:border-indigo-500/50"
                            >
                              {cit.full_image_url && (
                                <div className="relative h-20 w-full bg-zinc-950">
                                  <img
                                    src={cit.full_image_url}
                                    alt={cit.filename}
                                    className="h-full w-full object-contain"
                                  />
                                  <div
                                    className="pointer-events-none absolute border-2 border-indigo-400 bg-indigo-500/20"
                                    style={{
                                      left: `${cit.bbox[0] * 100}%`,
                                      top: `${cit.bbox[1] * 100}%`,
                                      width: `${(cit.bbox[2] - cit.bbox[0]) * 100}%`,
                                      height: `${(cit.bbox[3] - cit.bbox[1]) * 100}%`,
                                    }}
                                  />
                                  <span className="absolute top-1 left-1 rounded bg-zinc-950/85 px-1.5 py-0.5 font-mono text-[9px] text-zinc-200">
                                    #{i + 1}
                                  </span>
                                  <span className="absolute top-1 right-1 rounded bg-indigo-600/90 px-1.5 py-0.5 font-mono text-[9px] text-white">
                                    {cit.score.toFixed(2)}
                                  </span>
                                </div>
                              )}
                              <div className="p-2">
                                <div className="truncate text-[11px] font-medium text-zinc-200">
                                  {cit.filename}
                                </div>
                                <div className="font-mono text-[10px] text-zinc-500">
                                  p{cit.page_num} · {cit.patch_label}
                                </div>
                              </div>
                            </button>
                          ))}
                        </div>
                      </div>
                    )}

                    {msg.role === "assistant" && !msg.streaming && msg.content && (
                      <div className="flex flex-wrap items-center gap-3 text-[11px] text-zinc-500">
                        <button
                          onClick={() => copyMessage(msg.id, msg.content)}
                          className="inline-flex items-center gap-1 hover:text-zinc-300"
                        >
                          {copiedId === msg.id ? <Check className="h-3 w-3 text-emerald-400" /> : <Copy className="h-3 w-3" />}
                          {copiedId === msg.id ? "Copied" : "Copy"}
                        </button>
                        {msg.meta && (
                          <>
                            <span className="font-mono text-cyan-400/90">
                              {msg.meta.user_role}:{msg.meta.agent_used}
                            </span>
                            <span className="font-mono">trace:{msg.meta.trace_id}</span>
                            {msg.meta.ttft_ms !== undefined && <span>TTFT: {msg.meta.ttft_ms}ms</span>}
                            {msg.meta.total_ms !== undefined && <span>Total: {msg.meta.total_ms}ms</span>}
                            {msg.meta.cache_hit && (
                              <span className="rounded bg-emerald-500/15 px-1.5 py-0.5 text-[10px] text-emerald-300">
                                Cache Hit
                              </span>
                            )}
                          </>
                        )}
                      </div>
                    )}
                  </div>
                </div>
              ))
            )}
            <div ref={messagesEndRef} />
          </div>
        </div>

        <div className="border-t border-zinc-800/80 bg-zinc-950/90 px-4 py-3.5">
          <div className="mx-auto max-w-3xl">
            {attachments.length > 0 && (
              <div className="mb-2 flex flex-wrap gap-2">
                {attachments.map((att, idx) => (
                  <div key={idx} className="relative">
                    <img
                      src={att.preview_url}
                      alt={att.name}
                      className="h-14 w-14 rounded-lg border border-zinc-700 object-cover"
                    />
                    <button
                      onClick={() => setAttachments((prev) => prev.filter((_, i) => i !== idx))}
                      className="absolute -top-1.5 -right-1.5 rounded-full bg-zinc-800 p-0.5 text-zinc-200 ring-1 ring-zinc-700 hover:bg-rose-600"
                    >
                      <X className="h-3 w-3" />
                    </button>
                  </div>
                ))}
              </div>
            )}

            <div className="flex items-end gap-2 rounded-2xl border border-zinc-800 bg-zinc-900/70 p-2 focus-within:border-indigo-500/60">
              <label
                className="cursor-pointer rounded-xl p-2 text-zinc-400 transition hover:bg-zinc-800 hover:text-zinc-100"
                title="Attach query image for visual PixelRAG search"
              >
                <Paperclip className="h-4 w-4" />
                <input
                  type="file"
                  accept="image/*"
                  multiple
                  className="hidden"
                  onChange={(e) => handleAttachImage(e.target.files)}
                />
              </label>

              <textarea
                rows={1}
                value={input}
                onChange={(e) => setInput(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter" && !e.shiftKey) {
                    e.preventDefault();
                    handleSend();
                  }
                }}
                placeholder="Hỏi về dữ liệu Gold, OpenMetadata catalog, Airflow/Prometheus/ES logs, hoặc tài liệu PixelRAG..."
                className="max-h-40 flex-1 resize-none bg-transparent py-2 text-sm text-zinc-100 placeholder-zinc-500 focus:outline-none"
              />

              <button
                onClick={() => handleSend()}
                disabled={streaming || !input.trim()}
                className="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl bg-indigo-600 text-white transition hover:bg-indigo-500 disabled:cursor-not-allowed disabled:opacity-40"
              >
                {streaming ? <Loader2 className="h-4 w-4 animate-spin" /> : <Send className="h-4 w-4" />}
              </button>
            </div>
          </div>
        </div>
      </div>

      {inspectorOpen && (
        <aside className="hidden w-80 shrink-0 flex-col overflow-y-auto border-l border-zinc-800/80 bg-zinc-950/95 p-4 lg:flex">
          <div className="mb-3 flex items-center justify-between border-b border-zinc-800/80 pb-2.5">
            <span className="text-xs font-semibold uppercase tracking-wider text-zinc-400">
              Agent & Trace Inspector
            </span>
            <span className="rounded bg-zinc-900 px-2 py-0.5 font-mono text-[10px] text-zinc-400 ring-1 ring-zinc-800">
              {latestAssistant?.meta?.agent_used || agentMode}
            </span>
          </div>

          {latestAssistant?.meta ? (
            <div className="space-y-4 text-xs">
              <div className="space-y-2 rounded-lg border border-zinc-800 bg-zinc-900/50 p-3">
                <div className="flex justify-between">
                  <span className="text-zinc-500">Role / Agent</span>
                  <span className="font-mono text-cyan-300">
                    {latestAssistant.meta.user_role} / {latestAssistant.meta.agent_used}
                  </span>
                </div>
                <div className="flex justify-between">
                  <span className="text-zinc-500">Trace ID</span>
                  <span className="font-mono text-indigo-300">{latestAssistant.meta.trace_id}</span>
                </div>
                <div className="flex justify-between">
                  <span className="text-zinc-500">TTFT / Total</span>
                  <span className="font-mono text-zinc-200">
                    {latestAssistant.meta.ttft_ms ?? "-"} / {latestAssistant.meta.total_ms ?? "-"} ms
                  </span>
                </div>
                <div className="flex justify-between">
                  <span className="text-zinc-500">Tokens (in/out)</span>
                  <span className="font-mono text-zinc-200">
                    {latestAssistant.meta.prompt_tokens ?? 0} / {latestAssistant.meta.completion_tokens ?? 0}
                  </span>
                </div>
                <div className="flex justify-between">
                  <span className="text-zinc-500">Redis Cache</span>
                  <span className="font-mono text-zinc-200">
                    {latestAssistant.meta.cache_hit ? "HIT" : "MISS"}
                  </span>
                </div>
              </div>

              {latestAssistant.toolTraces && latestAssistant.toolTraces.length > 0 && (
                <div>
                  <div className="mb-2 flex items-center gap-1.5 font-medium text-zinc-300">
                    <Wrench className="h-3.5 w-3.5 text-cyan-400" />
                    <span>Executed Agent Tools ({latestAssistant.toolTraces.length})</span>
                  </div>
                  <div className="space-y-2">
                    {latestAssistant.toolTraces.map((tr, i) => (
                      <div key={i} className="rounded-lg border border-zinc-800 bg-zinc-900/40 p-2.5">
                        <div className="font-mono text-[11px] font-medium text-cyan-300">{tr.tool}</div>
                        <pre className="mt-1 max-h-28 overflow-auto font-mono text-[10px] text-zinc-400">
                          {JSON.stringify(tr.result, null, 2).slice(0, 600)}
                        </pre>
                      </div>
                    ))}
                  </div>
                </div>
              )}

              <div>
                <div className="mb-2 flex items-center gap-1.5 font-medium text-zinc-300">
                  <Layers className="h-3.5 w-3.5 text-indigo-400" />
                  <span>pgvector Grounding</span>
                </div>
                {latestAssistant.citations && latestAssistant.citations.length > 0 ? (
                  <div className="space-y-2">
                    {latestAssistant.citations.map((c) => (
                      <div key={c.id} className="rounded-lg border border-zinc-800 bg-zinc-900/40 p-2.5">
                        <div className="flex items-center justify-between">
                          <span className="truncate font-medium text-zinc-200">{c.filename}</span>
                          <span className="font-mono text-[10px] text-indigo-300">{c.score.toFixed(3)}</span>
                        </div>
                        <div className="mt-0.5 truncate font-mono text-[10px] text-zinc-500">{c.doc_fqn}</div>
                        <div className="mt-1 flex gap-2 font-mono text-[10px] text-zinc-400">
                          <span>sem:{c.semantic_score.toFixed(2)}</span>
                          <span>vis:{c.visual_score.toFixed(2)}</span>
                          <span>{c.patch_label}</span>
                        </div>
                      </div>
                    ))}
                  </div>
                ) : (
                  <p className="text-zinc-500">No RAG patches attached to this turn.</p>
                )}
              </div>
            </div>
          ) : (
            <div className="flex flex-1 flex-col items-center justify-center text-center text-xs text-zinc-500">
              <Database className="mb-2 h-6 w-6 text-zinc-700" />
              <p>Send a message to inspect live agent tool calls, TTFT, tokens & pgvector sources.</p>
            </div>
          )}
        </aside>
      )}

      {lightboxCitation && (
        <div
          onClick={() => setLightboxCitation(null)}
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/80 p-4 backdrop-blur-sm"
        >
          <div
            onClick={(e) => e.stopPropagation()}
            className="w-full max-w-3xl rounded-2xl border border-zinc-800 bg-zinc-950 p-5 shadow-2xl"
          >
            <div className="flex items-center justify-between border-b border-zinc-800 pb-3">
              <div>
                <h3 className="text-sm font-semibold text-zinc-100">
                  {lightboxCitation.filename} (Page {lightboxCitation.page_num} · {lightboxCitation.patch_label})
                </h3>
                <p className="font-mono text-[11px] text-zinc-500">{lightboxCitation.doc_fqn}</p>
              </div>
              <button
                onClick={() => setLightboxCitation(null)}
                className="rounded-lg border border-zinc-800 px-2.5 py-1 text-xs text-zinc-300 hover:bg-zinc-900"
              >
                Close
              </button>
            </div>

            {lightboxCitation.full_image_url && (
              <div className="relative mt-4 flex max-h-[55vh] justify-center overflow-hidden rounded-xl border border-zinc-800 bg-zinc-900">
                <div className="relative inline-block">
                  <img
                    src={lightboxCitation.full_image_url}
                    alt={lightboxCitation.filename}
                    className="max-h-[55vh] object-contain"
                  />
                  <div
                    className="pointer-events-none absolute border-2 border-indigo-400 bg-indigo-500/20"
                    style={{
                      left: `${lightboxCitation.bbox[0] * 100}%`,
                      top: `${lightboxCitation.bbox[1] * 100}%`,
                      width: `${(lightboxCitation.bbox[2] - lightboxCitation.bbox[0]) * 100}%`,
                      height: `${(lightboxCitation.bbox[3] - lightboxCitation.bbox[1]) * 100}%`,
                    }}
                  />
                </div>
              </div>
            )}

            <div className="mt-4 space-y-2 text-xs text-zinc-300">
              <div>
                <span className="font-semibold text-zinc-400">Caption: </span>
                {lightboxCitation.caption}
              </div>
              {lightboxCitation.ocr_text && (
                <div className="max-h-32 overflow-y-auto rounded-lg border border-zinc-800 bg-zinc-900 p-2.5 font-mono text-[11px] text-zinc-400">
                  {lightboxCitation.ocr_text}
                </div>
              )}
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

