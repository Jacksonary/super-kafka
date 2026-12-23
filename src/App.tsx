import { useLayoutEffect, useMemo, useRef } from "react";
import { ConfigProvider, App as AntdApp } from "antd";
import { BrowserRouter, Routes, Route } from "react-router-dom";
import { getCurrentWindow } from "@tauri-apps/api/window";
import MainLayout from "./components/Layout/MainLayout";
import { ClusterStoreProvider } from "./store/clusterStore";
import { SettingsStoreProvider, useSettings } from "./store/settingsStore";
import { buildAntdTheme } from "./theme/antdTheme";
import { PALETTES, hexToRgb } from "./theme/palette";
import { AppThemeProvider } from "./theme/ThemeMeta";
import { useEffectiveTheme } from "./theme/systemTheme";

function ThemedApp() {
  const { config } = useSettings();
  const effectiveTheme = useEffectiveTheme(config.theme);
  const firstRender = useRef(true);

  const antTheme = useMemo(() => buildAntdTheme(effectiveTheme), [effectiveTheme]);

  // 同步 html data-theme，让 index.css 能按属性切换全局样式。
  // 主题切换瞬间给 <html> 加 .theme-switching class，全站禁用 transition/animation
  // 一帧。这样可避开 cssinjs 注入新 hash class 与旧 token 残留并存的瞬间，
  // 否则 antd Radio.Button 的 ::before 等会先用"新 colorPrimary 套到旧选中态"
  // 渲染一帧，肉眼看到为蓝粗框闪现。
  useLayoutEffect(() => {
    document.documentElement.dataset.theme = effectiveTheme;
    const win = getCurrentWindow();
    void win.setTheme(effectiveTheme);
    const bgLayout = hexToRgb(PALETTES[effectiveTheme].bgLayout);
    void win.setBackgroundColor({
      red: bgLayout.r,
      green: bgLayout.g,
      blue: bgLayout.b,
      alpha: 255,
    });
    if (firstRender.current) {
      firstRender.current = false;
      return;
    }
    const root = document.documentElement;
    root.classList.add("theme-switching");
    // antd cssinjs 异步注入新 token hash 的 <style>，加上 antd 默认 motionDurationMid=200ms
    // 的过渡，单纯 RAF 不够。用 250ms 兜底覆盖整个切换窗口。
    const timer = window.setTimeout(() => {
      root.classList.remove("theme-switching");
    }, 250);
    return () => {
      window.clearTimeout(timer);
      root.classList.remove("theme-switching");
    };
  }, [effectiveTheme]);

  return (
    <AppThemeProvider effectiveTheme={effectiveTheme}>
      <ConfigProvider theme={antTheme}>
        <AntdApp>
          <ClusterStoreProvider>
            <BrowserRouter>
              <Routes>
                <Route path="/*" element={<MainLayout />} />
              </Routes>
            </BrowserRouter>
          </ClusterStoreProvider>
        </AntdApp>
      </ConfigProvider>
    </AppThemeProvider>
  );
}

export default function App() {
  return (
    <SettingsStoreProvider>
      <ThemedApp />
    </SettingsStoreProvider>
  );
}
