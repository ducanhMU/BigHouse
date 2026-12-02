export type TabId = "chat" | "knowledge" | "metadata" | "observability";
export type UserRole = "user" | "catalog" | "ops";
export type AgentMode = "auto" | "data" | "catalog" | "ops" | "rag";

export interface Citation {
  id: string;
  doc_id: string;
  doc_fqn?: string;
  filename: string;
  media_type: string;
  chunk_index: number;
  chunk_label: string;
  title: string;
  content: string;
  score: number;
  semantic_score: number;
  lexical_score: number;
}

export interface ToolTrace {
  tool: string;
  args: Record<string, unknown>;
  result: Record<string, unknown>;
}

export interface ChatAttachment {
  name: string;
  mime_type: string;
  data_base64: string;
  preview_url: string;
}

export interface TraceMeta {
  trace_id: string;
  cache_hit: boolean;
  rag_mode: string;
  user_role?: UserRole;
  agent_used?: string;
  ttft_ms?: number;
  total_ms?: number;
  prompt_tokens?: number;
  completion_tokens?: number;
}

export interface UIMessage {
  id: string;
  role: "user" | "assistant";
  content: string;
  attachments?: ChatAttachment[];
  citations?: Citation[];
  toolTraces?: ToolTrace[];
  meta?: TraceMeta;
  createdAt: string;
  streaming?: boolean;
}

export interface Conversation {
  id: string;
  title: string;
  messages: UIMessage[];
  updatedAt: string;
}

export interface RagChunkItem {
  id: string;
  chunk_index: number;
  chunk_label: string;
  preview: string;
}

export interface RagDocument {
  doc_id: string;
  doc_fqn?: string;
  filename: string;
  media_type: string;
  chunks_count: number;
  preview: string;
  indexed_at: number;
  chunks: RagChunkItem[];
}

export interface MetadataEntity {
  id: string;
  fqn: string;
  entityType: string;
  name: string;
  displayName: string;
  description: string;
  owner: { name: string; type: string };
  tags: { tagFQN: string }[];
  properties: Record<string, unknown>;
  updatedAt?: string;
}

export interface LineageEdge {
  id: string;
  from_fqn: string;
  to_fqn: string;
  pipeline_fqn: string;
  edge_type: string;
}

export interface InferenceAudit {
  id: string;
  trace_id: string;
  conversation_id: string;
  model_fqn: string;
  rag_mode: string;
  user_role?: string;
  agent_used?: string;
  retrieved_fqns: string[];
  ttft_ms: number;
  total_ms: number;
  prompt_tokens: number;
  completion_tokens: number;
  cache_hit: boolean;
  status: string;
  created_at: string;
}

export interface TelemetrySummary {
  llm_requests: number;
  llm_errors: number;
  cache_hits: number;
  cache_misses: number;
  cache_hit_rate: number;
  ingestions: number;
  prompt_tokens: number;
  completion_tokens: number;
  active_streams: number;
  corpus_documents: number;
  corpus_chunks: number;
  agent_calls: number;
  guardrail_blocks: number;
  avg_latency_ms: number;
  avg_ttft_ms: number;
  services: Record<string, boolean>;
}
