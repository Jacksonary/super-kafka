import { useEffect, useMemo, useRef, useState, type CSSProperties, type ReactNode } from "react";
import {
  App as AntdApp,
  Button,
  Descriptions,
  Drawer,
  Empty,
  Input,
  Segmented,
  Space,
  Tag,
  Tooltip,
  Typography,
  theme,
} from "antd";
import {
  CaretDownOutlined,
  CaretRightOutlined,
  CopyOutlined,
  DownOutlined,
  SearchOutlined,
  SendOutlined,
  UpOutlined,
} from "@ant-design/icons";
import type { InputRef } from "antd";
import type { KafkaMessage } from "../../types";
import { useAppTheme } from "../../theme/ThemeMeta";
import { formatTimestamp } from "../../utils/format";

const { Text } = Typography;

interface Props {
  open: boolean;
  message: KafkaMessage | null;
  onClose: () => void;
  onReplay?: (msg: KafkaMessage, topic: string | null) => void;
  topic?: string | null;
}

const MONO_FONT = "ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace";

/** 结构化树的节点数/深度上限，超过后自动回退到 Raw 文本视图。 */
const MAX_TREE_NODES = 5000;
// 递归建树/渲染会在数千层时触发调用栈溢出；200 层已远超正常业务数据。
const MAX_TREE_DEPTH = 200;
const TREE_OVERFLOW = Symbol("tree-overflow");

function tryFormatJson(text: string | null): string | null {
  if (!text) return null;
  try {
    return JSON.stringify(JSON.parse(text), null, 2);
  } catch {
    return text;
  }
}

function isStructuredJsonText(text: string): boolean {
  try {
    const value: unknown = JSON.parse(text);
    return value !== null && typeof value === "object";
  } catch {
    return false;
  }
}

// ── JSON 树模型 ──────────────────────────────────────────

type JsonKind = "object" | "array" | "string" | "number" | "boolean" | "null";

interface JsonNode {
  /** JSON Pointer 风格路径，用作折叠状态的稳定 key */
  path: string;
  /** 对象属性名；数组元素为下标字符串；根节点为 null */
  keyLabel: string | null;
  keyIsIndex: boolean;
  kind: JsonKind;
  value: unknown;
  depth: number;
  children: JsonNode[];
}

function jsonKindOf(value: unknown): JsonKind {
  if (value === null) return "null";
  if (Array.isArray(value)) return "array";
  switch (typeof value) {
    case "object":
      return "object";
    case "string":
      return "string";
    case "number":
      return "number";
    case "boolean":
      return "boolean";
    default:
      return "null";
  }
}

function escapePointerSegment(segment: string): string {
  return segment.replace(/~/g, "~0").replace(/\//g, "~1");
}

function buildJsonTree(value: unknown): {
  root: JsonNode | null;
  tooLarge: boolean;
} {
  let count = 0;

  function build(
    current: unknown,
    path: string,
    keyLabel: string | null,
    keyIsIndex: boolean,
    depth: number
  ): JsonNode {
    count += 1;
    if (count > MAX_TREE_NODES || depth > MAX_TREE_DEPTH) throw TREE_OVERFLOW;

    const kind = jsonKindOf(current);
    const node: JsonNode = {
      path,
      keyLabel,
      keyIsIndex,
      kind,
      value: current,
      depth,
      children: [],
    };

    if (kind === "object") {
      for (const [key, child] of Object.entries(current as Record<string, unknown>)) {
        node.children.push(
          build(child, `${path}/${escapePointerSegment(key)}`, key, false, depth + 1)
        );
      }
    } else if (kind === "array") {
      (current as unknown[]).forEach((child, index) => {
        node.children.push(build(child, `${path}/${index}`, String(index), true, depth + 1));
      });
    }

    return node;
  }

  try {
    const root = build(value, "$", null, false, 0);
    return { root, tooLarge: false };
  } catch (error) {
    if (error === TREE_OVERFLOW) return { root: null, tooLarge: true };
    throw error;
  }
}

/** 默认展开前两层：根节点与第一层容器节点。 */
function initialExpandedPaths(root: JsonNode): Set<string> {
  const paths = new Set<string>();
  const walk = (node: JsonNode) => {
    if ((node.kind === "object" || node.kind === "array") && node.depth <= 1) {
      paths.add(node.path);
    }
    if (node.depth < 1) node.children.forEach(walk);
  };
  walk(root);
  return paths;
}

interface TreeMatches {
  matches: JsonNode[];
  /** 所有命中节点的祖先路径，用于搜索时自动展开 */
  ancestors: Set<string>;
}

function collectTreeMatches(root: JsonNode, query: string): TreeMatches {
  const matches: JsonNode[] = [];
  const ancestors = new Set<string>();
  const ql = query.toLowerCase();
  if (!ql) return { matches, ancestors };

  // 用共享栈记录祖先路径，避免每个子节点都拷贝一份 parentPaths（O(深度²)）
  const parentStack: string[] = [];

  const walk = (node: JsonNode): boolean => {
    const keyHit =
      node.keyLabel !== null &&
      !node.keyIsIndex &&
      node.keyLabel.toLowerCase().includes(ql);
    const valueHit =
      node.kind !== "object" &&
      node.kind !== "array" &&
      String(node.value).toLowerCase().includes(ql);
    const hit = keyHit || valueHit;

    if (hit) {
      matches.push(node);
      for (const parent of parentStack) ancestors.add(parent);
    }

    parentStack.push(node.path);
    let childHit = false;
    for (const child of node.children) {
      if (walk(child)) childHit = true;
    }
    parentStack.pop();

    if (childHit) ancestors.add(node.path);

    return hit || childHit;
  };

  walk(root);
  return { matches, ancestors };
}

// ── 通用样式 ─────────────────────────────────────────────

function usePreStyle(): CSSProperties {
  const { token } = theme.useToken();
  return {
    background: token.colorFillQuaternary,
    border: `1px solid ${token.colorBorderSecondary}`,
    borderRadius: 4,
    padding: 12,
    margin: 0,
    whiteSpace: "pre-wrap",
    wordBreak: "break-all",
    fontSize: 12,
    maxHeight: 360,
    overflow: "auto",
    color: token.colorText,
  };
}

function CodeBlock({ children }: { children: string }) {
  return <pre style={usePreStyle()}>{children}</pre>;
}

// ── Value 查看器 ─────────────────────────────────────────

interface ValueViewerProps {
  text: string | null;
  placeholder: string;
  copyLabel?: string;
  searchLabel?: string;
}

/**
 * Value 展示区：默认对 object/array 渲染可折叠 JSON 树，可切回 Raw 文本；
 * 支持复制、文本搜索高亮、上一个/下一个定位。
 * 搜索大小写不敏感；Tree 模式下命中节点自动展开祖先路径。
 */
function ValueViewer({
  text,
  placeholder,
  copyLabel = "Copy value",
  searchLabel = "Search in value",
}: ValueViewerProps) {
  const preStyle = usePreStyle();
  const { token } = theme.useToken();
  const { palette } = useAppTheme();
  const { syntax } = palette;
  const { message } = AntdApp.useApp();
  const source = text ?? placeholder;

  // 解析原始文本：结构化数据同时保留 pretty 文本供 Raw 视图使用
  const parsed = useMemo(() => {
    try {
      const value: unknown = JSON.parse(source);
      const pretty = JSON.stringify(value, null, 2) ?? source;
      return {
        pretty,
        structured: value !== null && typeof value === "object",
        value,
      };
    } catch {
      return { pretty: source, structured: false, value: undefined as unknown };
    }
  }, [source]);

  const tree = useMemo(
    () => (parsed.structured ? buildJsonTree(parsed.value) : null),
    [parsed]
  );
  const treeAvailable = !!tree?.root && !tree.tooLarge;

  const [mode, setMode] = useState<"tree" | "raw">("tree");
  const [expanded, setExpanded] = useState<Set<string>>(() =>
    tree?.root ? initialExpandedPaths(tree.root) : new Set<string>()
  );
  // 搜索期间用户手动折叠的节点，优先于 ancestors 自动展开
  const [manuallyCollapsed, setManuallyCollapsed] = useState<Set<string>>(new Set());
  const [searchOpen, setSearchOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [activeIdx, setActiveIdx] = useState(0);
  const searchRef = useRef<InputRef>(null);
  const activeMarkRef = useRef<HTMLElement | null>(null);
  const activeRowRef = useRef<HTMLDivElement | null>(null);

  const treeMode = treeAvailable && mode === "tree";
  // 复制内容与当前视图一致：Tree 复制原始值，Raw 复制格式化后的文本
  const copyText = treeMode ? source : parsed.pretty;

  // Raw 视图：计算所有匹配区间，并据此把文本切成 高亮/非高亮 片段
  const { segments, matchCount: rawMatchCount } = useMemo(() => {
    const q = query;
    if (!q) return { segments: [{ text: parsed.pretty, match: false }], matchCount: 0 };
    const lower = parsed.pretty.toLowerCase();
    const ql = q.toLowerCase();
    const segs: { text: string; match: boolean }[] = [];
    let from = 0;
    let count = 0;
    for (;;) {
      const at = lower.indexOf(ql, from);
      if (at === -1) {
        segs.push({ text: parsed.pretty.slice(from), match: false });
        break;
      }
      if (at > from) segs.push({ text: parsed.pretty.slice(from, at), match: false });
      segs.push({ text: parsed.pretty.slice(at, at + ql.length), match: true });
      count += 1;
      from = at + ql.length;
    }
    return { segments: segs, matchCount: count };
  }, [parsed.pretty, query]);

  // Tree 视图：key 与叶子值匹配，并记录需要自动展开的祖先路径
  const treeMatches = useMemo(() => {
    if (!tree?.root || !query) return { matches: [], ancestors: new Set<string>() };
    return collectTreeMatches(tree.root, query);
  }, [tree, query]);

  const matchCount = treeMode ? treeMatches.matches.length : rawMatchCount;
  const activeMatchPath = treeMode ? treeMatches.matches[activeIdx]?.path ?? null : null;

  // query 变化时重置当前命中索引和手动折叠状态
  useEffect(() => {
    setActiveIdx(0);
    setManuallyCollapsed(new Set());
  }, [query, mode]);

  // 当前命中滚动到可视区域（Tree 高亮整行，Raw 高亮文本片段）
  useEffect(() => {
    if (treeMode) {
      activeRowRef.current?.scrollIntoView({ block: "nearest" });
    } else {
      activeMarkRef.current?.scrollIntoView({ block: "nearest", inline: "nearest" });
    }
  }, [activeIdx, query, mode, treeMode]);

  function goNext() {
    if (matchCount > 0) setActiveIdx((i) => (i + 1) % matchCount);
  }
  function goPrev() {
    if (matchCount > 0) setActiveIdx((i) => (i - 1 + matchCount) % matchCount);
  }

  function toggleNode(path: string, isOpen: boolean) {
    if (isOpen) {
      setExpanded((prev) => {
        const next = new Set(prev);
        next.delete(path);
        return next;
      });
      setManuallyCollapsed((prev) => new Set(prev).add(path));
    } else {
      setExpanded((prev) => new Set(prev).add(path));
      setManuallyCollapsed((prev) => {
        const next = new Set(prev);
        next.delete(path);
        return next;
      });
    }
  }

  // 行内高亮匹配片段（Tree 模式）
  const highlight = (value: string, active: boolean): ReactNode => {
    if (!query) return value;
    const lower = value.toLowerCase();
    const ql = query.toLowerCase();
    if (!lower.includes(ql)) return value;

    const parts: ReactNode[] = [];
    let from = 0;
    let key = 0;
    for (;;) {
      const at = lower.indexOf(ql, from);
      if (at === -1) {
        parts.push(value.slice(from));
        break;
      }
      if (at > from) parts.push(value.slice(from, at));
      parts.push(
        <mark
          key={key++}
          style={{
            background: active ? syntax.activeMatchBg : syntax.matchBg,
            color: active ? syntax.activeMatchText : syntax.matchText,
            borderRadius: 2,
            padding: "0 1px",
          }}
        >
          {value.slice(at, at + ql.length)}
        </mark>
      );
      from = at + ql.length;
    }
    return <>{parts}</>;
  };

  const renderTreeNode = (node: JsonNode): ReactNode => {
    const isContainer = node.kind === "object" || node.kind === "array";
    const canToggle = isContainer && node.children.length > 0;
    const isActive = activeMatchPath === node.path;
    const open =
      canToggle &&
      !manuallyCollapsed.has(node.path) &&
      (expanded.has(node.path) || (!!query && treeMatches.ancestors.has(node.path)));

    const rowStyle: CSSProperties = {
      display: "flex",
      alignItems: "flex-start",
      padding: "0 6px",
      borderRadius: 3,
      lineHeight: "20px",
      fontFamily: MONO_FONT,
      fontSize: 12,
      whiteSpace: "pre-wrap",
      wordBreak: "break-all",
      background: isActive ? token.colorWarningBg : undefined,
    };

    const toggleEl = canToggle ? (
      <span
        onClick={() => toggleNode(node.path, open)}
        style={{
          flex: "0 0 14px",
          display: "inline-flex",
          alignItems: "center",
          height: 20,
          cursor: "pointer",
          userSelect: "none",
          color: token.colorTextTertiary,
        }}
      >
        {open ? (
          <CaretDownOutlined style={{ fontSize: 10 }} />
        ) : (
          <CaretRightOutlined style={{ fontSize: 10 }} />
        )}
      </span>
    ) : (
      <span style={{ flex: "0 0 14px", height: 20 }} />
    );

    // key 整体作为一个 flex item，避免引号/冒号被拆成独立列
    const keyEl = (
      <span style={{ flex: "0 0 auto", whiteSpace: "pre", color: syntax.key }}>
        {node.keyLabel !== null &&
          (node.keyIsIndex ? (
            <span style={{ color: syntax.punctuation }}>{node.keyLabel}</span>
          ) : (
            <>
              <span style={{ color: syntax.punctuation }}>"</span>
              {highlight(node.keyLabel, isActive)}
              <span style={{ color: syntax.punctuation }}>"</span>
            </>
          ))}
        {node.keyLabel !== null && (
          <span style={{ color: syntax.punctuation }}>:&nbsp;</span>
        )}
      </span>
    );

    if (isContainer) {
      if (open) {
        return (
          <div key={node.path}>
            <div style={rowStyle} ref={isActive ? activeRowRef : undefined}>
              {toggleEl}
              {keyEl}
              <span style={{ flex: "1 1 auto", minWidth: 0, color: syntax.punctuation }}>
                {node.kind === "object" ? "{" : "["}
              </span>
            </div>
            <div
              style={{
                marginLeft: 14,
                paddingLeft: 8,
                borderLeft: `1px solid ${token.colorBorderSecondary}`,
              }}
            >
              {node.children.map(renderTreeNode)}
              <div
                style={{
                  paddingLeft: 6,
                  lineHeight: "20px",
                  fontFamily: MONO_FONT,
                  fontSize: 12,
                  color: syntax.punctuation,
                }}
              >
                {node.kind === "object" ? "}" : "]"}
              </div>
            </div>
          </div>
        );
      }

      const summary =
        node.kind === "object"
          ? `${node.children.length} keys`
          : `${node.children.length} items`;
      return (
        <div key={node.path} style={rowStyle} ref={isActive ? activeRowRef : undefined}>
          {toggleEl}
          {keyEl}
          <span
            onClick={canToggle ? () => toggleNode(node.path, false) : undefined}
            style={{
              flex: "1 1 auto",
              minWidth: 0,
              cursor: canToggle ? "pointer" : undefined,
              color: syntax.punctuation,
            }}
          >
            {canToggle
              ? node.kind === "object"
                ? "{…}"
                : "[…]"
              : node.kind === "object"
                ? "{}"
                : "[]"}
            {canToggle && (
              <span style={{ color: token.colorTextTertiary, marginLeft: 6 }}>{summary}</span>
            )}
          </span>
        </div>
      );
    }

    const leafColor =
      node.kind === "string"
        ? syntax.string
        : node.kind === "number"
          ? syntax.number
          : node.kind === "boolean"
            ? syntax.boolean
            : syntax.nullValue;

    const leafContent =
      node.kind === "string" ? (
        <>
          <span style={{ color: syntax.punctuation }}>"</span>
          <span style={{ color: leafColor }}>{highlight(String(node.value), isActive)}</span>
          <span style={{ color: syntax.punctuation }}>"</span>
        </>
      ) : (
        <span
          style={{
            color: leafColor,
            fontStyle: node.kind === "null" ? "italic" : undefined,
          }}
        >
          {highlight(node.kind === "null" ? "null" : String(node.value), isActive)}
        </span>
      );

    return (
      <div key={node.path} style={rowStyle} ref={isActive ? activeRowRef : undefined}>
        {toggleEl}
        {keyEl}
        {/* value 整体作为一个 flex item，引号和内容一起换行 */}
        <span style={{ flex: "1 1 auto", minWidth: 0 }}>{leafContent}</span>
      </div>
    );
  };

  // Raw 视图：渲染片段，高亮匹配项；给第 activeIdx 个匹配挂 ref 以便滚动
  let matchSeen = -1;
  const rendered = segments.map((seg, i) => {
    if (!seg.match) return seg.text;
    matchSeen += 1;
    const isActive = matchSeen === activeIdx;
    return (
      <mark
        key={i}
        ref={isActive ? activeMarkRef : undefined}
        style={{
          background: isActive ? syntax.activeMatchBg : syntax.matchBg,
          color: isActive ? syntax.activeMatchText : syntax.matchText,
          borderRadius: 2,
          padding: "0 1px",
        }}
      >
        {seg.text}
      </mark>
    );
  });

  const treeBoxStyle: CSSProperties = {
    background: token.colorFillQuaternary,
    border: `1px solid ${token.colorBorderSecondary}`,
    borderRadius: 4,
    padding: "8px 4px",
    maxHeight: 360,
    overflow: "auto",
    color: token.colorText,
  };

  return (
    <div>
      <div
        style={{
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          gap: 8,
          marginBottom: 6,
          minHeight: 24,
        }}
      >
        <div>
          {treeAvailable && (
            <Segmented
              size="small"
              value={mode}
              onChange={(value) => setMode(value as "tree" | "raw")}
              options={[
                { label: "Tree", value: "tree" },
                { label: "Raw", value: "raw" },
              ]}
            />
          )}
        </div>
        <Space size={2}>
          <Tooltip title={searchLabel}>
            <Button
              size="small"
              type="text"
              icon={<SearchOutlined />}
              onClick={() => {
                setSearchOpen((v) => !v);
                window.setTimeout(() => searchRef.current?.focus(), 0);
              }}
            />
          </Tooltip>
          <Tooltip title={copyLabel}>
            <Button
              size="small"
              type="text"
              icon={<CopyOutlined />}
              onClick={() => {
                navigator.clipboard.writeText(copyText).then(() => {
                  void message.success("Copied");
                });
              }}
            />
          </Tooltip>
        </Space>
      </div>

      {searchOpen && (
        <div style={{ display: "flex", justifyContent: "flex-end", marginBottom: 6 }}>
          <Space.Compact>
            <Input
              ref={searchRef}
              size="small"
              allowClear
              placeholder="Find"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") {
                  // 中文输入法组词中按 Enter 只是确认候选词，不应触发跳转
                  if (e.nativeEvent.isComposing) return;
                  e.preventDefault();
                  if (e.shiftKey) goPrev();
                  else goNext();
                } else if (e.key === "Escape") {
                  setSearchOpen(false);
                }
              }}
              style={{ width: 160 }}
              suffix={
                <Text type="secondary" style={{ fontSize: 12 }}>
                  {matchCount > 0 ? `${activeIdx + 1}/${matchCount}` : query ? "0/0" : ""}
                </Text>
              }
            />
            <Tooltip title="Previous (Shift+Enter)">
              <Button size="small" icon={<UpOutlined />} disabled={matchCount === 0} onClick={goPrev} />
            </Tooltip>
            <Tooltip title="Next (Enter)">
              <Button size="small" icon={<DownOutlined />} disabled={matchCount === 0} onClick={goNext} />
            </Tooltip>
          </Space.Compact>
        </div>
      )}

      {tree?.tooLarge && (
        <Text type="secondary" style={{ display: "block", fontSize: 12, marginBottom: 6 }}>
          Structured payload is too large or too deeply nested to collapse — showing raw text.
        </Text>
      )}

      {treeMode && tree?.root ? (
        <div style={treeBoxStyle}>{renderTreeNode(tree.root)}</div>
      ) : (
        <pre style={preStyle}>{rendered}</pre>
      )}
    </div>
  );
}

export default function MessageDetailDrawer({ open, message, onClose, onReplay, topic }: Props) {
  return (
    <Drawer
      title="Message Detail"
      placement="right"
      width={640}
      open={open}
      onClose={onClose}
      destroyOnClose
    >
      {!message ? (
        <Empty description="No message selected" />
      ) : (
        <Space direction="vertical" size={16} style={{ width: "100%" }}>
          <Descriptions column={2} size="small" bordered>
            <Descriptions.Item label="Partition">{message.partition}</Descriptions.Item>
            <Descriptions.Item label="Offset">{message.offset}</Descriptions.Item>
            <Descriptions.Item label="Timestamp" span={2}>
              {formatTimestamp(message.timestamp)}{" "}
              {message.timestamp_type && (
                <Tag style={{ marginLeft: 6 }}>{message.timestamp_type}</Tag>
              )}
            </Descriptions.Item>
            <Descriptions.Item label="Encoding">
              <Tag color="blue">{message.value_encoding}</Tag>
            </Descriptions.Item>
          </Descriptions>

          <div>
            <Text strong>Key</Text>
            {message.key_text ? (
              isStructuredJsonText(message.key_text) ? (
                <ValueViewer
                  key={`${message.partition}-${message.offset}-key`}
                  text={message.key_text}
                  placeholder="(null)"
                  copyLabel="Copy key"
                  searchLabel="Search in key"
                />
              ) : (
                <CodeBlock>{tryFormatJson(message.key_text) ?? message.key_text}</CodeBlock>
              )
            ) : (
              <Text type="secondary"> (null)</Text>
            )}
          </div>

          <div>
            <Text strong>Value</Text>
            <ValueViewer
              key={`${message.partition}-${message.offset}-value`}
              text={message.value_text}
              placeholder="(binary)"
            />
          </div>

          <div>
            <Text strong>Headers</Text>
            {message.headers.length === 0 ? (
              <div>
                <Text type="secondary"> (none)</Text>
              </div>
            ) : (
              <Descriptions
                column={1}
                size="small"
                bordered
                style={{ marginTop: 8 }}
              >
                {message.headers.map((h, idx) => (
                  <Descriptions.Item key={idx} label={h.key}>
                    <Text code>{h.value ?? "(null)"}</Text>
                  </Descriptions.Item>
                ))}
              </Descriptions>
            )}
          </div>
          {onReplay && (
            <Button
              icon={<SendOutlined />}
              disabled={message.value_text === null}
              onClick={() => onReplay(message, topic ?? null)}
            >
              Replay in Producer
            </Button>
          )}
        </Space>
      )}
    </Drawer>
  );
}
