import { theme, type ThemeConfig } from "antd";
import {
  PALETTES,
  hexToRgba,
  type EffectiveTheme,
} from "./palette";

const FONT_FAMILY =
  '-apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif';

/**
 * 由 palette 构造 antd ThemeConfig。
 *
 * - seed token 用 palette.antdSeeds（深色 darkAlgorithm 会映射 seed，见 palette 注释）；
 * - 其余 alias token / component token 直接使用 palette 中的最终颜色；
 * - Menu 的选中/悬停底色由 palette.primary 经 hexToRgba 派生，不再写死 rgba(0,212,255,...)。
 */
export function buildAntdTheme(effectiveTheme: EffectiveTheme): ThemeConfig {
  const palette = PALETTES[effectiveTheme];
  const isDark = effectiveTheme === "dark";

  // Menu 选中/悬停 tint：深色底上需要更高 alpha 才能看出选中态，
  // 浅色底上 0.12 已足够且仍能保证选中文字与底色的 ≥4.5:1 对比。
  const menuSelectedBg = hexToRgba(palette.primary, isDark ? 0.24 : 0.08);
  const menuHoverBg = hexToRgba(palette.primary, isDark ? 0.12 : 0.04);

  return {
    algorithm: isDark ? theme.darkAlgorithm : theme.defaultAlgorithm,
    token: {
      // 品牌色：填充用 primary；链接/选中文字用 primaryText（深色下二者不同层级）。
      colorPrimary: palette.antdSeeds.primary,
      colorPrimaryHover: palette.primaryHover,
      colorPrimaryActive: palette.primaryActive,
      colorPrimaryText: palette.primaryText,
      colorPrimaryTextHover: palette.primaryTextHover,
      colorPrimaryTextActive: palette.primaryTextActive,
      colorLink: palette.antdSeeds.link,
      colorLinkHover: palette.primaryTextHover,
      colorLinkActive: palette.primaryTextActive,

      // 状态色（显式指定背景/边框/文字，避免 darkAlgorithm 对自定义 seed 生成异常底色）
      colorSuccess: palette.antdSeeds.success,
      colorSuccessText: palette.success,
      colorSuccessBg: palette.successBg,
      colorSuccessBorder: palette.successBorder,
      colorWarning: palette.antdSeeds.warning,
      colorWarningText: palette.warning,
      colorWarningBg: palette.warningBg,
      colorWarningBorder: palette.warningBorder,
      colorError: palette.antdSeeds.error,
      colorErrorText: palette.error,
      colorErrorBg: palette.errorBg,
      colorErrorBorder: palette.errorBorder,
      colorInfo: palette.antdSeeds.info,
      colorInfoText: palette.info,
      colorInfoBg: palette.infoBg,
      colorInfoBorder: palette.infoBorder,

      // 表面层级
      colorBgBase: palette.bgBase,
      colorBgLayout: palette.bgLayout,
      colorBgContainer: palette.bgContainer,
      colorBgElevated: palette.bgElevated,

      // 边框 / 分隔
      colorBorder: palette.border,
      colorBorderSecondary: palette.borderSecondary,
      colorSplit: palette.borderSecondary,

      // 代码块 / JSON Tree 背景（MessageDetailDrawer 读取 colorFillQuaternary）
      colorFillQuaternary: palette.codeBg,

      // 文字层级
      colorText: palette.text,
      colorTextHeading: palette.textHeading,
      colorTextSecondary: palette.textSecondary,
      colorTextTertiary: palette.textTertiary,
      colorTextQuaternary: palette.textQuaternary,
      colorTextPlaceholder: palette.textPlaceholder,
      colorTextDisabled: palette.textDisabled,
      colorTextLightSolid: palette.onPrimary,
      colorIcon: palette.textTertiary,
      colorIconHover: palette.text,

      borderRadius: 6,
      fontFamily: FONT_FAMILY,
    },
    components: {
      Layout: {
        siderBg: palette.bgSider,
        headerBg: palette.bgBase,
        bodyBg: palette.bgLayout,
      },

      Menu: {
        // light scheme 的 Menu 也用于 Dropdown 弹出菜单（深色主题下背景是 bgElevated）。
        itemBg: palette.bgElevated,
        subMenuItemBg: palette.bgElevated,
        popupBg: palette.bgElevated,
        itemColor: palette.textSecondary,
        itemHoverColor: palette.text,
        itemHoverBg: menuHoverBg,
        itemSelectedBg: menuSelectedBg,
        itemSelectedColor: palette.primaryText,
        groupTitleColor: palette.textTertiary,
        itemDisabledColor: palette.textDisabled,
        // Sider 里的 Menu 传 theme="dark"，暗色菜单单独对齐 bgSider。
        ...(isDark
          ? {
              darkItemBg: palette.bgSider,
              darkSubMenuItemBg: palette.bgSider,
              darkPopupBg: palette.bgElevated,
              darkItemColor: palette.textSecondary,
              darkItemHoverColor: palette.text,
              darkItemHoverBg: menuHoverBg,
              darkItemSelectedBg: menuSelectedBg,
              darkItemSelectedColor: palette.primaryText,
              darkGroupTitleColor: palette.textTertiary,
              darkItemDisabledColor: palette.textDisabled,
            }
          : {}),
      },

      Button: {
        primaryColor: palette.onPrimary,
        defaultColor: palette.text,
        defaultBg: palette.bgContainer,
        defaultBorderColor: palette.border,
        defaultHoverColor: palette.primaryText,
        defaultHoverBg: palette.bgContainer,
        defaultHoverBorderColor: palette.primary,
        defaultActiveColor: palette.primaryTextActive,
        defaultActiveBg: palette.bgContainer,
        defaultActiveBorderColor: palette.primaryTextActive,
      },

      Switch: {
        // 白色 handle 在 checked 轨道（colorPrimary）上 ≥ 4.5:1。
        handleBg: palette.onPrimary,
      },

      Segmented: {
        trackBg: palette.segmentedTrackBg,
        itemHoverBg: palette.segmentedHoverBg,
        itemActiveBg: palette.segmentedActiveBg,
        itemSelectedBg: palette.segmentedSelectedBg,
        itemColor: palette.textSecondary,
        itemHoverColor: palette.text,
        // 选中 pill 使用主色填充 + onPrimary 前景：pill 与轨道对比 ≥3:1，文字 ≥4.5:1。
        itemSelectedColor: palette.onPrimary,
      },

      Table: {
        headerBg: palette.tableHeaderBg,
        headerColor: palette.textSecondary,
        rowHoverBg: palette.bgHover,
        rowSelectedBg: palette.bgSelected,
        headerSplitColor: palette.borderStrong,
        borderColor: palette.borderSecondary,
        footerBg: palette.bgContainer,
        footerColor: palette.textSecondary,
      },

      Descriptions: {
        labelBg: palette.tableHeaderBg,
        labelColor: palette.textSecondary,
        contentColor: palette.text,
        titleColor: palette.text,
        extraColor: palette.textSecondary,
      },

      Tabs: {
        itemColor: palette.textSecondary,
        itemHoverColor: palette.primaryText,
        itemActiveColor: palette.primaryText,
        itemSelectedColor: palette.primaryText,
        inkBarColor: palette.primaryText,
        cardBg: palette.bgContainer,
      },

      Tag: {
        defaultBg: palette.codeBg,
        defaultColor: palette.textSecondary,
        colorBorder: palette.borderSecondary,
      },

      Pagination: {
        itemBg: palette.bgContainer,
        itemLinkBg: palette.bgContainer,
        itemActiveBg: palette.bgSelected,
        itemActiveColor: palette.primaryText,
        itemActiveColorHover: palette.primaryTextHover,
        itemActiveBgDisabled: palette.bgHover,
        itemActiveColorDisabled: palette.textDisabled,
      },

      Modal: {
        contentBg: palette.bgElevated,
        headerBg: palette.bgElevated,
        footerBg: palette.bgElevated,
        titleColor: palette.text,
      },
    },
  };
}
