import React, { createContext, useContext, useLayoutEffect, useMemo } from "react";
import { PALETTES, type EffectiveTheme, type ThemePalette } from "./palette";

export interface AppThemeContextValue {
  effectiveTheme: EffectiveTheme;
  palette: ThemePalette;
}

const AppThemeContext = createContext<AppThemeContextValue | null>(null);

/**
 * 需要暴露给 index.css / 自定义内联样式的 CSS 变量。
 * 全部从 palette 派生，避免在 CSS 里重复维护颜色。
 */
function buildCssVariables(palette: ThemePalette): Record<string, string> {
  return {
    "--sk-bg-base": palette.bgBase,
    "--sk-bg-layout": palette.bgLayout,
    "--sk-bg-container": palette.bgContainer,
    "--sk-bg-elevated": palette.bgElevated,
    "--sk-bg-sider": palette.bgSider,
    "--sk-bg-hover": palette.bgHover,
    "--sk-bg-selected": palette.bgSelected,
    "--sk-table-header-bg": palette.tableHeaderBg,
    "--sk-code-bg": palette.codeBg,

    "--sk-border": palette.border,
    "--sk-border-secondary": palette.borderSecondary,
    "--sk-border-strong": palette.borderStrong,

    "--sk-text": palette.text,
    "--sk-text-heading": palette.textHeading,
    "--sk-text-secondary": palette.textSecondary,
    "--sk-text-tertiary": palette.textTertiary,
    "--sk-text-placeholder": palette.textPlaceholder,
    "--sk-text-quaternary": palette.textQuaternary,
    "--sk-text-disabled": palette.textDisabled,

    "--sk-primary": palette.primary,
    "--sk-primary-hover": palette.primaryHover,
    "--sk-primary-active": palette.primaryActive,
    "--sk-primary-text": palette.primaryText,
    "--sk-primary-text-hover": palette.primaryTextHover,
    "--sk-primary-text-active": palette.primaryTextActive,
    "--sk-on-primary": palette.onPrimary,

    "--sk-success": palette.success,
    "--sk-success-bg": palette.successBg,
    "--sk-success-border": palette.successBorder,
    "--sk-warning": palette.warning,
    "--sk-warning-bg": palette.warningBg,
    "--sk-warning-border": palette.warningBorder,
    "--sk-error": palette.error,
    "--sk-error-bg": palette.errorBg,
    "--sk-error-border": palette.errorBorder,
    "--sk-info": palette.info,
    "--sk-info-bg": palette.infoBg,
    "--sk-info-border": palette.infoBorder,

    "--sk-scrollbar-thumb": palette.scrollbarThumb,
    "--sk-scrollbar-thumb-hover": palette.scrollbarThumbHover,

    "--sk-syntax-key": palette.syntax.key,
    "--sk-syntax-string": palette.syntax.string,
    "--sk-syntax-number": palette.syntax.number,
    "--sk-syntax-boolean": palette.syntax.boolean,
    "--sk-syntax-null": palette.syntax.nullValue,
    "--sk-syntax-punctuation": palette.syntax.punctuation,
    "--sk-syntax-match-bg": palette.syntax.matchBg,
    "--sk-syntax-match-text": palette.syntax.matchText,
    "--sk-syntax-active-match-bg": palette.syntax.activeMatchBg,
    "--sk-syntax-active-match-text": palette.syntax.activeMatchText,
  };
}

/**
 * 全局主题 Provider：
 * - 通过 context 向组件暴露 effectiveTheme / palette；
 * - 用 useLayoutEffect 在绘制前把 palette 写入 html 的 --sk-* 变量；
 * - 卸载时清理，回落到 index.html 的首帧兜底变量。
 */
export function AppThemeProvider(props: {
  effectiveTheme: EffectiveTheme;
  children: React.ReactNode;
}): JSX.Element {
  const { effectiveTheme, children } = props;
  const palette = PALETTES[effectiveTheme];

  useLayoutEffect(() => {
    const root = document.documentElement;
    const vars = buildCssVariables(palette);
    for (const [name, value] of Object.entries(vars)) {
      root.style.setProperty(name, value);
    }
    return () => {
      for (const name of Object.keys(vars)) {
        root.style.removeProperty(name);
      }
    };
  }, [palette]);

  const value = useMemo<AppThemeContextValue>(
    () => ({ effectiveTheme, palette }),
    [effectiveTheme, palette],
  );

  return <AppThemeContext.Provider value={value}>{children}</AppThemeContext.Provider>;
}

export function useAppTheme(): { effectiveTheme: EffectiveTheme; palette: ThemePalette } {
  const ctx = useContext(AppThemeContext);
  if (!ctx) {
    throw new Error("useAppTheme must be used inside AppThemeProvider");
  }
  return ctx;
}
