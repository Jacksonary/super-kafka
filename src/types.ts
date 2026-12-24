// ── 集群连接 ──────────────────────────────────────────────

export type SaslMechanism =
  | "PLAIN"
  | "SCRAM-SHA-256"
  | "SCRAM-SHA-512"
  | "GSSAPI"   // Kerberos
  | "OAUTHBEARER";

export type SecurityProtocol =
  | "PLAINTEXT"
  | "SSL"
  | "SASL_PLAINTEXT"
  | "SASL_SSL";

/** 存在 YAML 中的集群配置（密码不在此，存放在本机加密存储中） */
export interface ClusterConfig {
  id: string;                       // uuid v4
  name: string;
  bootstrap_servers: string;        // "host1:9092,host2:9092"
  security_protocol: SecurityProtocol;
  sasl_mechanism: SaslMechanism | null;
  sasl_username: string | null;
  // 密码通过本机加密存储保存（macOS 加密文件 / Windows、Linux 系统凭据存储），key = cluster id
  ssl_ca_cert_path: string | null;
  ssl_client_cert_path: string | null;
  ssl_client_key_path: string | null;
  request_timeout_ms: number;       // default 30000
  created_at: number;               // unix timestamp ms
  sort_order: number;               // 0 = unset, use created_at fallback
}

/** 前端展示用（含连接状态） */
export interface ClusterSummary {
  id: string;
  name: string;
  bootstrap_servers: string;
  status: "connected" | "disconnected" | "connecting" | "error";
  broker_count: number | null;
  online_broker_count: number | null;
  kafka_version: string | null;
  error_message: string | null;
}

// ── Broker ────────────────────────────────────────────────

export interface BrokerInfo {
  id: number;
  host: string;
  port: number;
  is_online: boolean;
}

// ── Topic ─────────────────────────────────────────────────

export interface TopicSummary {
  name: string;
  partition_count: number;
  replication_factor: number;
  is_internal: boolean;
}

export interface PartitionInfo {
  partition_id: number;
  leader: number;                   // broker id
  replicas: number[];
  isr: number[];                    // in-sync replicas
  log_start_offset: number;
  log_end_offset: number;
  message_count: number;            // end - start
}

export interface TopicDetail {
  name: string;
  partitions: PartitionInfo[];
  configs: TopicConfig[];
}

export interface TopicConfig {
  name: string;
  value: string | null;
  is_default: boolean;
  is_read_only: boolean;
}

export interface CreateTopicRequest {
  name: string;
  partition_count: number;
  replication_factor: number;
  configs: Record<string, string>;  // e.g. {"retention.ms": "604800000"}
}

// ── 消息 ──────────────────────────────────────────────────

export type MessageEncoding = "json" | "text" | "binary" | "avro" | "protobuf";

export interface KafkaMessage {
  partition: number;
  offset: number;
  timestamp: number | null;         // unix ms
  timestamp_type: "create_time" | "log_append_time" | null;
  key_raw: number[] | null;         // raw bytes as u8 array
  key_text: string | null;          // UTF-8 decode attempt of key
  value_raw: number[];              // raw bytes
  value_text: string | null;        // UTF-8 decode attempt
  value_encoding: MessageEncoding;  // 后端检测结果
  headers: MessageHeader[];
}

export interface MessageHeader {
  key: string;
  value: string | null;
}

export interface FetchMessagesRequest {
  cluster_id: string;
  topic: string;
  partition: number | null;         // null = 所有分区
  fetch_mode: FetchMode;
  limit: number;                    // max messages to return, default 100
}

export type FetchMode =
  | { type: "earliest" }
  | { type: "latest" }
  | { type: "from_offset"; offset: number }
  | { type: "time_range"; start_ms: number; end_ms: number };

export interface FetchMessagesResponse {
  messages: KafkaMessage[];
  total_fetched: number;
  has_more: boolean;
}

// ── 导出 ──────────────────────────────────────────────────

/** 一列：CSV 列名 + JSON 属性路径（path 为空时后端默认用 name） */
export interface ExportColumn {
  name: string;
  path: string;
}

export interface ExportRequest {
  cluster_id: string;
  topic: string;
  partition: number | null;
  fetch_mode: FetchMode;
  max_records: number | null;   // null = 拉到 EOF
  columns: ExportColumn[];
  out_path: string;             // 原生保存框选定的路径
}

export interface ExportProgress {
  written: number;
  done: boolean;
  cancelled: boolean;
  error: string | null;
}

/** 全量检索结束时 backend 通过 done channel 发送一次的扫描摘要。 */
export interface SearchSummary {
  hits: number;
  scanned: number;
  /** hit_cap = 命中达到 5000 条上限被强制停止。 */
  reason: "stopped_by_user" | "eof" | "limit" | "first_match" | "hit_cap" | "error";
  error: string | null;
  /** 整段扫描耗时(毫秒)。 */
  elapsed_ms: number;
}

/** 扫描进行中的周期进度(每 ~200ms 一帧)。total 为预先算出的扫描总量。 */
export interface SearchProgress {
  scanned: number;
  total: number;
  hits: number;
  elapsed_ms: number;
}

export type CompressionCodec = "none" | "gzip" | "snappy" | "lz4" | "zstd";

export interface ProduceMessageRequest {
  cluster_id: string;
  topic: string;
  partition: number | null;         // null = let Kafka choose
  key: string | null;
  value: string;                    // JSON string or plain text
  headers: MessageHeader[];
  compression: CompressionCodec;
}

// ── Consumer Group ────────────────────────────────────────

export type ConsumerGroupState =
  | "Stable"
  | "Empty"
  | "Dead"
  | "PreparingRebalance"
  | "CompletingRebalance"
  | "Unknown";

export interface ConsumerGroupSummary {
  group_id: string;
  state: ConsumerGroupState;
  member_count: number;
}

export interface ConsumerGroupDetail {
  group_id: string;
  state: ConsumerGroupState;
  members: GroupMember[];
}

export interface GroupMember {
  member_id: string;
  client_id: string;
  client_host: string;
  assigned_partitions: AssignedPartition[];
}

export interface AssignedPartition {
  topic: string;
  partition: number;
}

export interface PartitionLag {
  partition: number;
  start_offset: number;
  current_offset: number;
  log_end_offset: number;
  lag: number;
}

// Topic-centric view: a consumer group that consumes a given topic.
export interface TopicConsumerGroup {
  group_id: string;
  state: ConsumerGroupState;
  total_lag: number;
}

export type ResetOffsetStrategy =
  | { type: "earliest" }
  | { type: "latest" }
  // Partition targeting lives in ResetOffsetRequest.partition, not here — a
  // specific offset is only meaningful for a single partition.
  | { type: "to_offset"; offset: number }
  | { type: "to_timestamp"; timestamp_ms: number };

export interface ResetOffsetRequest {
  cluster_id: string;
  group_id: string;
  topic: string;
  // null/undefined = all partitions; a number = only that partition.
  partition?: number | null;
  strategy: ResetOffsetStrategy;
}

// ── 通用 ─────────────────────────────────────────────────

export interface TestConnectionResult {
  success: boolean;
  broker_count: number | null;
  kafka_version: string | null;
  error_message: string | null;
  latency_ms: number | null;
}

export interface AppConfig {
  theme: "light" | "dark" | "system";
  language: "zh" | "en";
  fetch_limit_default: number;
  max_message_display_bytes: number;
  allow_multiple_instances: boolean;
  check_updates_on_startup: boolean;
}
