import { useCallback, useEffect, useState } from "react";
import { ChatView } from "./components/ChatView";
import { KnowledgeView } from "./components/KnowledgeView";
import { MetadataView } from "./components/MetadataView";
import { ObservabilityView } from "./components/ObservabilityView";
import { Sidebar } from "./components/Sidebar";
import type { Conversation, TabId, TelemetrySummary } from "./types";

function createEmptyConversation(): Conversation {
  return {
    id: crypto.randomUUID().slice(0, 12),
    title: "New Lakehouse Session",
    messages: [],
    updatedAt: new Date().toISOString(),
  };
}

export default function App() {
  const [activeTab, setActiveTab] = useState<TabId>("chat");
  const [sidebarCollapsed, setSidebarCollapsed] = useState(false);
  const [conversations, setConversations] = useState<Conversation[]>(() => {
    try {
      const saved = localStorage.getItem("bighouse_serving_conversations_v1");
      if (saved) {
        const parsed = JSON.parse(saved);
        if (Array.isArray(parsed) && parsed.length > 0) return parsed;
      }
    } catch {
      // ignore invalid storage
    }
    return [createEmptyConversation()];
  });
  const [activeConversationId, setActiveConversationId] = useState<string>(
    () => conversations[0].id
  );
  const [telemetry, setTelemetry] = useState<TelemetrySummary | null>(null);

  useEffect(() => {
    try {
      localStorage.setItem("bighouse_serving_conversations_v1", JSON.stringify(conversations));
    } catch {
      // ignore storage quota errors
    }
  }, [conversations]);

  const fetchTelemetry = useCallback(async () => {
    try {
      const res = await fetch("/api/telemetry/summary");
      if (res.ok) {
        setTelemetry(await res.json());
      }
    } catch {
      // ignore transient network errors
    }
  }, []);

  useEffect(() => {
    fetchTelemetry();
    const timer = setInterval(fetchTelemetry, 10000);
    return () => clearInterval(timer);
  }, [fetchTelemetry]);

  const activeConversation =
    conversations.find((c) => c.id === activeConversationId) || conversations[0];

  const handleUpdateConversation = (updated: Conversation) => {
    setConversations((prev) => prev.map((c) => (c.id === updated.id ? updated : c)));
  };

  const handleNewConversation = () => {
    const fresh = createEmptyConversation();
    setConversations((prev) => [fresh, ...prev]);
    setActiveConversationId(fresh.id);
    setActiveTab("chat");
  };

  const handleDeleteConversation = (id: string) => {
    setConversations((prev) => {
      const next = prev.filter((c) => c.id !== id);
      if (next.length === 0) {
        const fresh = createEmptyConversation();
        setActiveConversationId(fresh.id);
        return [fresh];
      }
      if (activeConversationId === id) {
        setActiveConversationId(next[0].id);
      }
      return next;
    });
  };

  return (
    <div className="flex h-screen w-screen overflow-hidden bg-zinc-950 text-zinc-100">
      <Sidebar
        activeTab={activeTab}
        onSelectTab={setActiveTab}
        conversations={conversations}
        activeConversationId={activeConversation.id}
        onSelectConversation={setActiveConversationId}
        onNewConversation={handleNewConversation}
        onDeleteConversation={handleDeleteConversation}
        collapsed={sidebarCollapsed}
        onToggleCollapse={() => setSidebarCollapsed((v) => !v)}
        telemetry={telemetry}
      />

      {activeTab === "chat" && (
        <ChatView
          conversation={activeConversation}
          onUpdateConversation={handleUpdateConversation}
          onAfterChat={fetchTelemetry}
        />
      )}
      {activeTab === "knowledge" && <KnowledgeView onCorpusChanged={fetchTelemetry} />}
      {activeTab === "metadata" && <MetadataView />}
      {activeTab === "observability" && (
        <ObservabilityView telemetry={telemetry} onRefresh={fetchTelemetry} />
      )}
    </div>
  );
}

