// 台账屏与对账屏时间范围控件的纯逻辑（REQ-AMB-UI-GOVERNANCE-V12-RANGE-CUSTOM、PROVENANCE，REQ-AMB-UI-CONSOLE-V17-TIME-INPUT、
// TIME-RANGE-KEPT、TIME-SUMMARY）。所选时区一律作参数传入，可由 node --test 直接测。

import { DAY_US, HOUR_US, MINUTE_US, SECOND_US, formatLocal, parseTimeInput } from "../lib/time.ts";

/** 「自定义」弹层的草稿：打开时的起止（UTC 微秒）与用户编辑过的文字（没编辑过的框为 null，按起止与所选时区显示）。 */
export interface CustomDraft {
  start: bigint | null;
  end: bigint | null;
  startText: string | null;
  endText: string | null;
}

/**
 * 起止框里的写法：微秒为 0 时写到秒，秒也为 0 时写到分；有小数秒时写全 6 位（只去掉一部分尾零会像被截断了，如 `10.96`）。
 * 都是 TIME-INPUT 接受的写法。
 */
export function inputText(us: bigint, tz: string): string {
  const full = formatLocal(us, tz);
  if (!full.endsWith(".000000")) return full;
  return full.endsWith(":00.000000") ? full.slice(0, 16) : full.slice(0, 19);
}

/** 草稿中某一框显示的文字。 */
export function draftText(d: CustomDraft, which: "start" | "end", tz: string): string {
  const text = which === "start" ? d.startText : d.endText;
  const us = d[which];
  return text ?? (us === null ? "" : inputText(us, tz));
}

/**
 * 点「应用」时草稿换算成的起止；有一框为空或写法不合、或起点不早于止点时为 null（TIME-INPUT-INVALID），`bad` 指出该标出哪一框。
 * 没编辑过的框保留原来的 UTC 时刻，不按显示的写法重新换算（TIME-RANGE-KEPT）。
 */
export function draftRange(d: CustomDraft, tz: string): { range: [bigint, bigint] } | { range: null; bad: "start" | "end" } {
  const start = d.startText === null ? d.start : parseTimeInput(d.startText, tz);
  const end = d.endText === null ? d.end : parseTimeInput(d.endText, tz);
  if (start === null) return { range: null, bad: "start" };
  if (end === null || start >= end) return { range: null, bad: "end" };
  return { range: [start, end] };
}

/** 时间范围的长短写成「3 小时 20 分」（各段为 0 的不写；不足 1 秒写「0 秒」）。 */
export function durationText(us: bigint): string {
  const parts: string[] = [];
  let rest = us;
  for (const [unit, name] of [[DAY_US, "天"], [HOUR_US, "小时"], [MINUTE_US, "分"], [SECOND_US, "秒"]] as const) {
    const n = rest / unit;
    rest -= n * unit;
    if (n > 0n) parts.push(n + " " + name);
  }
  return parts.length > 0 ? parts.join(" ") : "0 秒";
}

/** 出处里起止的时刻摘要：完整写法中到分钟的一段（`2026-10-16 08:00`）。 */
export const summaryTime = (us: bigint, tz: string): string => formatLocal(us, tz).slice(0, 16);

/** 出处里取得结果的时刻摘要：完整写法中时分秒的一段（`12:24:07`）。 */
export const fetchedTime = (us: bigint, tz: string): string => formatLocal(us, tz).slice(11, 19);
