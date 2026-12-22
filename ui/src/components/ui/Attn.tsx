// 强调样式（REQ-AMB-UI-GOVERNANCE-V12-EMPHASIS、REQ-AMB-UI-CONSOLE-V17-REDLINE-COLOR）：加重的字重与琥珀文字色，不只靠颜色。
// 台账屏的结论行、对账屏的汇总与段里，时间窗数、判定文字与差另带一个前置的菱形（`mark` 缺省为真）；表格里（台账屏的
// 表格、逐日表与逐分钟明细）不带（`mark={false}`）。本身就是文字的两处（「N 个数据集需要留意」「N 段需要留意」、已停用的
// 标签）也不带：意思由文字传达。样式在 style.css 的 `.attn`。

import type { ComponentChildren } from "preact";
import { AttnMark } from "./icons.tsx";

export function Attn({ children, class: extra, mark = true }: { children: ComponentChildren; class?: string; mark?: boolean }) {
  return (
    <span class={extra === undefined ? "attn" : "attn " + extra}>
      {mark && <AttnMark />}
      {children}
    </span>
  );
}
