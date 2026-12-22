// 内嵌的线条图标（REQ-AMB-UI-CONSOLE-V17-SELF-CONTAINED：不请求外部图标）。图标只作装饰，
// 含义由所在按钮的 aria-label 给出。

import type { ComponentChildren } from "preact";

// 一套线条图标：16 的网格、1.5 的线、圆头圆角，一律按 16 像素显示、不缩放（设计规范第 7 节）。
// 确需小号的另按 12 的网格单独画（Icon12），线宽同样是 1.5。
function Icon16({ children }: { children: ComponentChildren }) {
  return (
    <svg
      class="icon"
      aria-hidden="true"
      width="16"
      height="16"
      viewBox="0 0 16 16"
      fill="none"
      stroke="currentColor"
      stroke-width="1.5"
      stroke-linecap="round"
      stroke-linejoin="round"
    >
      {children}
    </svg>
  );
}

function Icon12({ children }: { children: ComponentChildren }) {
  return (
    <svg
      class="icon"
      aria-hidden="true"
      width="12"
      height="12"
      viewBox="0 0 12 12"
      fill="none"
      stroke="currentColor"
      stroke-width="1.5"
      stroke-linecap="round"
      stroke-linejoin="round"
    >
      {children}
    </svg>
  );
}

export const SystemIcon = () => (
  <Icon16>
    <rect x="2" y="3" width="12" height="8" rx="1.5" />
    <path d="M6 14h4M8 11v3" />
  </Icon16>
);

export const LightIcon = () => (
  <Icon16>
    <circle cx="8" cy="8" r="2.6" />
    <path d="M8 1.8v1.4M8 12.8v1.4M1.8 8h1.4M12.8 8h1.4M3.6 3.6l1 1M11.4 11.4l1 1M3.6 12.4l1-1M11.4 4.6l1-1" />
  </Icon16>
);

export const DarkIcon = () => (
  <Icon16>
    <path d="M13.2 9.6A5.6 5.6 0 0 1 6.4 2.8a5.6 5.6 0 1 0 6.8 6.8z" />
  </Icon16>
);

export const HelpIcon = () => (
  <Icon16>
    <circle cx="8" cy="8" r="6" />
    <path d="M6.2 6.3a1.9 1.9 0 1 1 2.7 1.7c-.6.3-.9.7-.9 1.3M8 11.4h.01" />
  </Icon16>
);

export const KeyIcon = () => (
  <Icon16>
    <circle cx="5" cy="11" r="2.6" />
    <path d="M7 9l6-6M10.4 5.6l1.8 1.8" />
  </Icon16>
);

/** 放大镜：检索某个对象的记录。 */
export const SearchIcon = () => (
  <Icon16>
    <circle cx="7" cy="7" r="4.2" />
    <path d="M10.2 10.2l3.3 3.3" />
  </Icon16>
);

/** 尖角：可以点开的行，点开后由样式转成向下。 */
export const ChevronIcon = () => (
  <Icon16>
    <path d="M6 3.5 10.5 8 6 12.5" />
  </Icon16>
);

/** 向右的箭头：进入下一层。 */
export const ArrowIcon = () => (
  <Icon16>
    <path d="M3 8h10M9 4l4 4-4 4" />
  </Icon16>
);

/** 日历：自定义时间范围。 */
export const CalendarIcon = () => (
  <Icon16>
    <rect x="2.5" y="3.5" width="11" height="10" rx="1.5" />
    <path d="M2.5 6.5h11M5.5 2v3M10.5 2v3" />
  </Icon16>
);

/** 向下的小箭头：排序的方向（升序时由样式倒过来）。 */
export const SortIcon = () => (
  <Icon16>
    <path d="M8 3.5v9M4.8 9.3 8 12.5l3.2-3.2" />
  </Icon16>
);

/** 需留意的标记：一个菱形（结论行、汇总与段里强调样式的一部分，REQ-AMB-UI-GOVERNANCE-V12-EMPHASIS）。 */
export const AttnMark = () => (
  <svg class="attn__mark" aria-hidden="true" width="9" height="9" viewBox="0 0 10 10">
    <path d="M5 0 10 5 5 10 0 5z" fill="currentColor" />
  </svg>
);

/** 表格的列：把一个字段加为结果表的一列，或移出。 */
export const ColumnsIcon = () => (
  <Icon16>
    <rect x="2.5" y="3" width="11" height="10" rx="1.5" />
    <path d="M6.2 3v10M9.8 3v10" />
  </Icon16>
);

/** 两张叠着的纸：复制一个值（REQ-AMB-UI-SEARCH-V15-DETAIL-COPY）。 */
export const CopyIcon = () => (
  <Icon16>
    <rect x="5.5" y="5.5" width="8" height="8" rx="1.5" />
    <path d="M10.5 3.2V3a1.5 1.5 0 0 0-1.5-1.5H4A1.5 1.5 0 0 0 2.5 3v5A1.5 1.5 0 0 0 4 9.5h.3" />
  </Icon16>
);

/** 对勾：下拉候选里的当前项。 */
export const CheckIcon = () => (
  <Icon16>
    <path d="M3.5 8.5l3 3 6-7" />
  </Icon16>
);

/** 叉：关闭、删除。 */
export const CloseIcon = () => (
  <Icon16>
    <path d="M4 4l8 8M12 4l-8 8" />
  </Icon16>
);

/** 小叉（12 网格）：条件胶囊与列头里的删除。 */
export const RemoveIcon = () => (
  <Icon12>
    <path d="M3 3l6 6M9 3 3 9" />
  </Icon12>
);

/** 等号：加入「字段 = 值」的条件。 */
export const EqualIcon = () => (
  <Icon16>
    <path d="M3.5 6h9M3.5 10h9" />
  </Icon16>
);

/** 不等号：加入「字段 ≠ 值」的条件。 */
export const NotEqualIcon = () => (
  <Icon16>
    <path d="M3.5 6h9M3.5 10h9M10 3 6 13" />
  </Icon16>
);

/** 回转的箭头：回到上一个时间范围。 */
export const UndoIcon = () => (
  <Icon16>
    <path d="M5.5 3 2.8 5.7l2.7 2.7" />
    <path d="M3 5.7h6.2a3.6 3.6 0 0 1 0 7.2H6" />
  </Icon16>
);

/** 圆圈里的 i：这次请求的耗时与扫描量。 */
export const InfoIcon = () => (
  <Icon16>
    <circle cx="8" cy="8" r="5.8" />
    <path d="M8 7.3v3.5M8 5.1v.2" />
  </Icon16>
);

/** 两头的尖角：看这条记录前后的记录。 */
export const ContextIcon = () => (
  <Icon16>
    <path d="M4.5 6 8 2.5 11.5 6M4.5 10 8 13.5 11.5 10" />
  </Icon16>
);

/** 逆时针的钟：查询历史。 */
export const HistoryIcon = () => (
  <Icon16>
    <path d="M2.5 8a5.5 5.5 0 1 0 1.6-3.9" />
    <path d="M2.3 2.5v2.6h2.6M8 5v3.2l2.1 1.3" />
  </Icon16>
);

/** 钟：时刻（字段栏里 `_timestamp` 的类型标记）。 */
export const ClockIcon = () => (
  <Icon16>
    <circle cx="8" cy="8" r="5.8" />
    <path d="M8 4.8V8l2.2 1.4" />
  </Icon16>
);

// 品牌标志「行叠成的 A」：长短不一的横线像日志行，叠成字母 A，越往下越实。
// 五行的颜色取 --mark-1～--mark-5（style.css），随外观切换：浅色由浅到深，深色由暗到亮。
export const BrandMark = ({ size = 24 }: { size?: number }) => (
  <svg class="brand__mark" aria-hidden="true" width={size} height={size} viewBox="0 0 64 64" fill="none" stroke-width="6" stroke-linecap="round">
    <path d="M29 12h6" stroke="var(--mark-1)" />
    <path d="M23 23h18" stroke="var(--mark-2)" />
    <path d="M17 34h30" stroke="var(--mark-3)" />
    <path d="M11 45h14M39 45h14" stroke="var(--mark-4)" />
    <path d="M6 56h12M46 56h12" stroke="var(--mark-5)" />
  </svg>
);
