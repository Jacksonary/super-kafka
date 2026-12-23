import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App";
import { installWebviewGuards } from "./utils/webviewGuards";
import { readStoredThemePreference, resolveEffectiveTheme } from "./theme/systemTheme";
import "antd/dist/reset.css";
import "./index.css";

// 在 React mount 之前同步给 <html> 设 data-theme，让 index.css 的主题背景规则
// 立即生效，避免启动瞬间的 "白底 → dark → 用户实际主题" 闪屏。
// 支持 light/dark/system（system 按 prefers-color-scheme 解析）；真实主题由 settingsStore
// 与后端配置加载后校正（仅在后端与 localStorage 不一致时才切一次）。
try {
  document.documentElement.dataset.theme = resolveEffectiveTheme(readStoredThemePreference());
} catch {
  document.documentElement.dataset.theme = "dark";
}

installWebviewGuards();

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>
);
