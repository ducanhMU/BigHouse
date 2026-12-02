import {
  Activity,
  Database,
  ExternalLink,
  Image as ImageIcon,
  Layers,
  MessageSquare,
  PanelLeftClose,
  PanelLeftOpen,
  Plus,
  Sparkles,
  Trash2,
} from "lucide-react";
import type { Conversation, TabId, TelemetrySummary } from "../types";

interface SidebarProps {
  activeTab: TabId;
  onSelectTab: (tab: TabId) => void;
  conversations: Conversation[];
  activeConversationId: string;
  onSelectConversation: (id: string) => void;
  onNewConversation: () => void;
  onDeleteConversation: (id: string) => void;
  collapsed: boolean;
  onToggleCollapse: () => void;
  telemetry: TelemetrySummary | null;
}

const NAV_ITEMS: { id: TabId; label: string; icon: typeof MessageSquare }[] = [
  { id: "chat", label: "Multi-Agent Chat", icon: MessageSquare },
  { id: "knowledge", label: "Gold & PixelRAG Corpus", icon: ImageIcon },
  { id: "metadata", label: "Catalog & Audit", icon: Layers },
  { id: "observability", label: "Observability Hub", icon: Activity },
];

export function Sidebar({
  activeTab,
  onSelectTab,
  conversations,
  activeConversationId,
  onSelectConversation,
  onNewConversation,
  onDeleteConversation,
  collapsed,
  onToggleCollapse,
  telemetry,
}: SidebarProps) {
  const coreHealthy = Boolean(telemetry?.services?.serving && telemetry?.services?.postgres);

  if (collapsed) {
    return (
      <aside className="flex w-14 shrink-0 flex-col items-center border-r border-zinc-800/80 bg-zinc-950 py-3">
        <button
          onClick={onToggleCollapse}
          className="mb-4 rounded-lg p-2 text-zinc-400 transition hover:bg-zinc-900 hover:text-zinc-100"
          title="Expand sidebar"
        >
          <PanelLeftOpen className="h-4 w-4" />
        </button>
        <div className="flex flex-col gap-1.5">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            const active = activeTab === item.id;
            return (
              <button
                key={item.id}
                onClick={() => onSelectTab(item.id)}
                title={item.label}
                className={`rounded-lg p-2.5 transition ${
                  active
                    ? "bg-zinc-800 text-zinc-50 shadow-sm"
                    : "text-zinc-400 hover:bg-zinc-900 hover:text-zinc-200"
                }`}
              >
                <Icon className="h-4 w-4" />
              </button>
            );
          })}
        </div>
      </aside>
    );
  }

  return (
    <aside className="flex w-68 shrink-0 flex-col border-r border-zinc-800/80 bg-zinc-950/95">
      <div className="flex items-center justify-between border-b border-zinc-800/80 px-4 py-3.5">
        <div className="flex items-center gap-2.5">
          <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-gradient-to-br from-indigo-500 to-violet-600 shadow-lg shadow-indigo-500/20">
            <Sparkles className="h-4 w-4 text-white" />
          </div>
          <div>
            <div className="text-sm font-semibold tracking-tight text-zinc-100">BigHouse Serving</div>
            <div className="flex items-center gap-1.5 text-[11px] text-zinc-400">
              <span
                className={`inline-block h-1.5 w-1.5 rounded-full ${
                  coreHealthy ? "bg-emerald-400" : "bg-amber-400"
                }`}
              />
              <span>Multi-Agent + PixelRAG</span>
            </div>
          </div>
        </div>
        <button
          onClick={onToggleCollapse}
          className="rounded-md p-1.5 text-zinc-400 transition hover:bg-zinc-900 hover:text-zinc-100"
          title="Collapse sidebar"
        >
          <PanelLeftClose className="h-4 w-4" />
        </button>
      </div>

      <div className="space-y-1 p-2.5">
        {NAV_ITEMS.map((item) => {
          const Icon = item.icon;
          const active = activeTab === item.id;
          return (
            <button
              key={item.id}
              onClick={() => onSelectTab(item.id)}
              className={`flex w-full items-center justify-between rounded-lg px-3 py-2 text-left text-[13px] font-medium transition ${
                active
                  ? "bg-zinc-800/90 text-zinc-50 ring-1 ring-zinc-700/80"
                  : "text-zinc-400 hover:bg-zinc-900 hover:text-zinc-200"
              }`}
            >
              <span className="flex items-center gap-2.5">
                <Icon className="h-4 w-4" />
                {item.label}
              </span>
              {item.id === "knowledge" && telemetry && (
                <span className="rounded-full bg-zinc-900 px-2 py-0.5 font-mono text-[10px] text-zinc-400 ring-1 ring-zinc-800">
                  {telemetry.corpus_documents}
                </span>
              )}
            </button>
          );
        })}
      </div>

      <div className="flex items-center justify-between px-4 pt-3 pb-1.5">
        <span className="text-[11px] font-medium uppercase tracking-wider text-zinc-500">
          Sessions
        </span>
        <button
          onClick={onNewConversation}
          className="flex items-center gap-1 rounded-md border border-zinc-800 bg-zinc-900 px-2 py-1 text-[11px] font-medium text-zinc-200 transition hover:border-zinc-700 hover:bg-zinc-800"
        >
          <Plus className="h-3 w-3" /> New
        </button>
      </div>

      <div className="flex-1 space-y-1 overflow-y-auto px-2.5 py-1">
        {conversations.map((conv) => {
          const isCurrent = conv.id === activeConversationId;
          return (
            <div
              key={conv.id}
              onClick={() => {
                onSelectConversation(conv.id);
                onSelectTab("chat");
              }}
              className={`group flex cursor-pointer items-center justify-between rounded-lg px-2.5 py-2 text-xs transition ${
                isCurrent
                  ? "bg-zinc-900 text-zinc-100 ring-1 ring-zinc-800"
                  : "text-zinc-400 hover:bg-zinc-900/60 hover:text-zinc-200"
              }`}
            >
              <span className="truncate pr-2">{conv.title}</span>
              {conversations.length > 1 && (
                <button
                  onClick={(e) => {
                    e.stopPropagation();
                    onDeleteConversation(conv.id);
                  }}
                  className="hidden rounded p-1 text-zinc-500 hover:bg-zinc-800 hover:text-rose-400 group-hover:block"
                  title="Delete conversation"
                >
                  <Trash2 className="h-3 w-3" />
                </button>
              )}
            </div>
          );
        })}
      </div>

      <div className="border-t border-zinc-800/80 p-3">
        <div className="mb-2 flex items-center gap-1.5 text-[11px] font-medium text-zinc-500">
          <Database className="h-3.5 w-3.5" />
          <span>BigHouse UI (SSH Tunnel)</span>
        </div>
        <div className="grid grid-cols-2 gap-1.5 text-[11px]">
          <a
            href="http://localhost:3000"
            target="_blank"
            rel="noreferrer"
            className="flex items-center justify-between rounded-md border border-zinc-800/80 bg-zinc-900/70 px-2.5 py-1.5 text-zinc-300 transition hover:border-zinc-700 hover:text-white"
          >
            Grafana <ExternalLink className="h-3 w-3 text-zinc-500" />
          </a>
          <a
            href="http://localhost:9090"
            target="_blank"
            rel="noreferrer"
            className="flex items-center justify-between rounded-md border border-zinc-800/80 bg-zinc-900/70 px-2.5 py-1.5 text-zinc-300 transition hover:border-zinc-700 hover:text-white"
          >
            Prometheus <ExternalLink className="h-3 w-3 text-zinc-500" />
          </a>
          <a
            href="http://localhost:8585"
            target="_blank"
            rel="noreferrer"
            className="flex items-center justify-between rounded-md border border-zinc-800/80 bg-zinc-900/70 px-2.5 py-1.5 text-zinc-300 transition hover:border-zinc-700 hover:text-white"
          >
            OpenMeta <ExternalLink className="h-3 w-3 text-zinc-500" />
          </a>
          <a
            href="/api/docs"
            onClick={(e) => {
              e.preventDefault();
              window.open("http://localhost:8502/docs", "_blank");
            }}
            className="flex items-center justify-between rounded-md border border-zinc-800/80 bg-zinc-900/70 px-2.5 py-1.5 text-zinc-300 transition hover:border-zinc-700 hover:text-white"
          >
            API Docs <ExternalLink className="h-3 w-3 text-zinc-500" />
          </a>
        </div>
      </div>
    </aside>
  );
}

