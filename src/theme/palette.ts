/**
 * 全站唯一颜色来源（深/浅两套）。
 *
 * 维护约定：
 * - AppThemeProvider 把这里的所有槽位注入为 `--sk-*` CSS 变量；
 * - antdTheme.ts 用同一份 palette 构造 antd token / component token；
 * - index.html 只保留首帧最小兜底（bgLayout / text），其余样式都走变量；
 * - 任何新颜色先加到这里，再在 ThemeMeta.tsx 里导出对应 CSS 变量，避免散落硬编码。
 */

export type EffectiveTheme = "dark" | "light";

/** JSON Tree 语法着色契约：字段名被 MessageDetailDrawer 直接消费，不能改名。 */
export interface SyntaxPalette {
  key: string;
  string: string;
  number: string;
  boolean: string;
  nullValue: string;
  punctuation: string;
  matchBg: string;
  matchText: string;
  activeMatchBg: string;
  activeMatchText: string;
}

export interface ThemePalette {
  // ── 表面层级 ──
  bgBase: string;
  bgLayout: string;
  bgContainer: string;
  bgElevated: string;
  bgSider: string;
  /** 通用悬停表面（表格行悬停、轻量 hover 等） */
  bgHover: string;
  /** 通用选中表面（表格选中行、分页激活项等） */
  bgSelected: string;
  /** 表格表头 / Descriptions bordered label 背景 */
  tableHeaderBg: string;
  /** 代码块 & JSON Tree 背景，同时写入 antd colorFillQuaternary */
  codeBg: string;

  // ── 边框 ──
  /** 交互控件边框（Input / Button / Checkbox 等），与容器背景 ≥ 3:1 */
  border: string;
  /** 装饰性分隔线（Card / 分割线 / 表格内线），不喧宾夺主 */
  borderSecondary: string;
  /** 表头分隔等需要更强可见性的分隔线 */
  borderStrong: string;

  // ── 文字层级 ──
  text: string;
  textHeading: string;
  textSecondary: string;
  textTertiary: string;
  /** 输入框 placeholder，与容器背景 ≥ 4.5:1 */
  textPlaceholder: string;
  /** 装饰性图标 / 弱辅助文字，仍保持 ≥ 3:1 */
  textQuaternary: string;
  /** disabled 文字：可见且明显弱于可用态 */
  textDisabled: string;

  // ── 品牌色 ──
  /**
   * 主色采用「填充 / 文字」双轨：
   * - primary：antd 实际派生的填充色，用于 Primary 按钮 / Checkbox / Switch 等，
   *   白色文字/勾/handle 在其上 ≥ 4.5:1（深色 #236bcf 5.15:1；浅色 #1768dc 5.19:1）；
   * - primaryText：链接、选中文字等「彩色文字」用色，在对应页面背景上 ≥ 4.5:1
   *   （深色 #6699dc 在 container 上 6.11:1；浅色 #1768dc 在白色上 5.19:1）。
   *
   * 深色下同一 hex 无法同时满足「白字 on 填充 ≥ 4.5」与「彩色文字 on container ≥ 4.5」
   * （前者要求相对亮度 ≤ 0.183，后者要求 ≥ ~0.20），因此拆成同一色系的两个层级；
   * 浅色下两者恰好可以合一（#1768dc 同时满足两者）。
   */
  primary: string;
  primaryHover: string;
  primaryActive: string;
  primaryText: string;
  primaryTextHover: string;
  primaryTextActive: string;
  onPrimary: string;

  // ── 状态色 ──
  success: string;
  successBg: string;
  successBorder: string;
  warning: string;
  warningBg: string;
  warningBorder: string;
  error: string;
  errorBg: string;
  errorBorder: string;
  info: string;
  infoBg: string;
  infoBorder: string;

  // ── 滚动条 ──
  scrollbarThumb: string;
  scrollbarThumbHover: string;

  // ── Segmented 控件（选中 pill 与轨道需明显区分） ──
  segmentedTrackBg: string;
  segmentedSelectedBg: string;
  segmentedHoverBg: string;
  segmentedActiveBg: string;

  // ── 语法高亮 ──
  /**
   * 所有语法前景色均在 codeBg 上验证 ≥ 4.5:1：
   * dark  (bg #121212)：key / string / number / boolean /
   *   nullValue 9.00 / punctuation 9.72；
   * light (bg #f6f8fa)：key 7.13 / string 6.94 / number 6.94 / boolean 6.90 /
   *   nullValue 6.18 / punctuation 7.10。
   * 命中高亮：matchText on matchBg 10.53:1(dark) / 10.29:1(light)；
   *   activeMatchText on activeMatchBg 8.54:1(dark) / 5.02:1(light)。
   * active 与普通命中背景对比：dark 7.09:1 / light 4.43:1，视觉上明确区分当前项。
   */
  syntax: SyntaxPalette;

  /**
   * antd 5.29.3 的 darkAlgorithm 会重新映射 seed token；这里保存经
   * `theme.getDesignToken` 实测能派生出色板中实际颜色的 seed 输入。
   * 浅色 defaultAlgorithm 不做映射，seed 与实际色一致。
   */
  antdSeeds: {
    primary: string;
    link: string;
    success: string;
    warning: string;
    error: string;
    info: string;
  };
}

export const PALETTES: Record<EffectiveTheme, ThemePalette> = {
  dark: {
    bgBase: "#141414",
    bgLayout: "#141414",
    bgContainer: "#171717",
    bgElevated: "#1f1f21",
    bgSider: "#18191b",
    bgHover: "#1f2022",
    bgSelected: "#1a293f",
    tableHeaderBg: "#1b1c1f",
    codeBg: "#121212",

    border: "#32353a",
    borderSecondary: "#202225",
    borderStrong: "#2c2f33",

    text: "#dcdfe3",
    textHeading: "#dcdfe3",
    textSecondary: "#b0b5bc",
    textTertiary: "#8b9199",
    textPlaceholder: "#7d858e",
    textQuaternary: "#6d737b",
    textDisabled: "#5f656d",

    primary: "#236bcf",
    primaryHover: "#2674de",
    primaryActive: "#1758b5",
    primaryText: "#6699dc",
    primaryTextHover: "#7fb0eb",
    primaryTextActive: "#4d82c4",
    onPrimary: "#ffffff",

    success: "#65b537",
    successBg: "#1a2515",
    successBorder: "#314d20",
    warning: "#d89614",
    warningBg: "#2b2111",
    warningBorder: "#594214",
    error: "#dc7876",
    errorBg: "#2c1d1d",
    errorBorder: "#5b3737",
    info: "#5c99dc",
    infoBg: "#19212c",
    infoBorder: "#2e435b",

    scrollbarThumb: "#282a2d",
    scrollbarThumbHover: "#4a4d52",

    segmentedTrackBg: "#101113",
    segmentedSelectedBg: "#236bcf",
    segmentedHoverBg: "#222326",
    segmentedActiveBg: "#2a2c30",

    syntax: {
      key: "#79c0ff",
      string: "#7ee787",
      number: "#ffa657",
      boolean: "#d2a8ff",
      nullValue: "#ff9492",
      punctuation: "#b1bac4",
      matchBg: "#3b2f12",
      matchText: "#ffe58f",
      activeMatchBg: "#e7b84b",
      activeMatchText: "#1f2328",
    },

    antdSeeds: {
      primary: "#267af0", // -> colorPrimary #236bcf
      link: "#75b0ff", // -> colorLink #6699dc
      success: "#73d13d", // -> colorSuccess #65b537
      warning: "#faad14", // -> colorWarning #d89614
      error: "#ff8a87", // -> colorError #dc7876
      info: "#69b1ff", // -> colorInfo #5c99dc
    },
  },

  light: {
    bgBase: "#ffffff",
    bgLayout: "#f5f7fa",
    bgContainer: "#ffffff",
    bgElevated: "#ffffff",
    bgSider: "#ffffff",
    bgHover: "#e8eef4",
    bgSelected: "#eaf2fd",
    tableHeaderBg: "#e2eaf1",
    codeBg: "#f6f8fa",

    border: "#858c96",
    borderSecondary: "#cfd6de",
    borderStrong: "#6b7280",

    text: "#1f2328",
    textHeading: "#1f2328",
    textSecondary: "#4b5563",
    textTertiary: "#57606a",
    textPlaceholder: "#667085",
    textQuaternary: "#7d8590",
    textDisabled: "#8b949e",

    primary: "#1768dc",
    primaryHover: "#1a6fe0",
    primaryActive: "#125bc7",
    primaryText: "#1768dc",
    primaryTextHover: "#1a6fe0",
    primaryTextActive: "#125bc7",
    onPrimary: "#ffffff",

    success: "#1d7a46",
    successBg: "#eef7f1",
    successBorder: "#a8cfb6",
    warning: "#b45309",
    warningBg: "#fff7e6",
    warningBorder: "#edc98c",
    error: "#cf1322",
    errorBg: "#fff1f0",
    errorBorder: "#ffa39e",
    info: "#0958d9",
    infoBg: "#e6f4ff",
    infoBorder: "#91caff",

    scrollbarThumb: "#c1c8d1",
    scrollbarThumbHover: "#9aa3ad",

    segmentedTrackBg: "#c4cfda",
    segmentedSelectedBg: "#1768dc",
    segmentedHoverBg: "#e3eaf0",
    segmentedActiveBg: "#d6dfe8",

    syntax: {
      key: "#0550ae",
      string: "#116329",
      number: "#953800",
      boolean: "#6639ba",
      nullValue: "#b42318",
      punctuation: "#4b5563",
      matchBg: "#fff1b8",
      matchText: "#4a3500",
      activeMatchBg: "#b45309",
      activeMatchText: "#ffffff",
    },

    antdSeeds: {
      primary: "#1768dc",
      link: "#1768dc",
      success: "#1d7a46",
      warning: "#b45309",
      error: "#cf1322",
      info: "#0958d9",
    },
  },
};

/** "#rrggbb" / "#rgb" -> RGB 分量，供 Tauri setBackgroundColor 等原生 API 使用。 */
export function hexToRgb(hex: string): { r: number; g: number; b: number } {
  const normalized = hex.trim().replace(/^#/, "");
  const full =
    normalized.length === 3
      ? normalized
          .split("")
          .map((c) => c + c)
          .join("")
      : normalized;
  const value = Number.parseInt(full, 16);
  return {
    r: (value >> 16) & 255,
    g: (value >> 8) & 255,
    b: value & 255,
  };
}

/** 把 palette 中的实色转成带透明度的 rgba，用于 Menu 选中/悬停底色等派生场景。 */
export function hexToRgba(hex: string, alpha: number): string {
  const { r, g, b } = hexToRgb(hex);
  return `rgba(${r}, ${g}, ${b}, ${alpha})`;
}
