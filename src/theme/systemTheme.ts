import { useEffect, useState } from "react";
import type { AppConfig } from "../types";
import type { EffectiveTheme } from "./palette";

/**
 * 主题偏好（localStorage / 后端配置均使用这个三值联合）：
 * - "light" / "dark"：显式指定；
 * - "system"：跟随操作系统 prefers-color-scheme。
 */
export type ThemePreference = AppConfig["theme"];

export const THEME_LS_KEY = "super-kafka:theme";
const DARK_MEDIA_QUERY = "(prefers-color-scheme: dark)";

/**
 * 读取本地缓存的主题偏好。
 * 缺失或非法值与旧版本保持一致：默认 dark（index.html 内联启动脚本同此策略，避免 FOUC）。
 */
export function readStoredThemePreference(): ThemePreference {
  try {
    const saved = localStorage.getItem(THEME_LS_KEY);
    if (saved === "light" || saved === "dark" || saved === "system") {
      return saved;
    }
  } catch {
    /* localStorage 不可用时走默认值 */
  }
  return "dark";
}

function getSystemDark(): boolean {
  if (typeof window === "undefined" || typeof window.matchMedia !== "function") {
    // 无 matchMedia 的环境按旧行为当深色，避免出现意外白底。
    return true;
  }
  return window.matchMedia(DARK_MEDIA_QUERY).matches;
}

/** 把偏好解析为实际生效的 light/dark。 */
export function resolveEffectiveTheme(preference: ThemePreference): EffectiveTheme {
  if (preference === "light") return "light";
  if (preference === "dark") return "dark";
  return getSystemDark() ? "dark" : "light";
}

/**
 * React hook：解析 effectiveTheme，并在偏好为 system 时监听系统配色变化。
 * 组件卸载或偏好切走时移除 listener。
 */
export function useEffectiveTheme(preference: ThemePreference): EffectiveTheme {
  const [, setVersion] = useState(0);

  useEffect(() => {
    if (preference !== "system") return;
    if (typeof window === "undefined" || typeof window.matchMedia !== "function") return;

    const mql = window.matchMedia(DARK_MEDIA_QUERY);
    const onChange = () => setVersion((v) => v + 1);

    if (typeof mql.addEventListener === "function") {
      mql.addEventListener("change", onChange);
      return () => mql.removeEventListener("change", onChange);
    }
    // 兼容旧 WebView
    mql.addListener(onChange);
    return () => mql.removeListener(onChange);
  }, [preference]);

  // 每次渲染都同步读取 matchMedia，避免偏好从 dark/light 切到 system 时先渲染一帧旧值。
  return resolveEffectiveTheme(preference);
}
