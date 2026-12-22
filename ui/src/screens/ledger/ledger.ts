// 台账屏的纯逻辑（REQ-AMB-UI-GOVERNANCE-V12 的 ATTENTION、LEDGER-SORT、LEDGER-TOTALS、LEDGER-LEAD、LEDGER-TAGS）：需留意的判定、
// 缺省排序与列头排序、合计、结论行、数据集名旁的标签。只把 `_ledger` 的行归到一起，不自己判定。

import { intOf, type Hit } from "../../lib/json.ts";
import { streamOf } from "../../shell/datasets.ts";

/** 六种判定的时间窗数：`_ledger` 的列与列名，按台账屏的先后（需留意的三种在前）。 */
export const VERDICTS = [
  { key: "windows_missing", label: "缺失", attention: true },
  { key: "windows_duplicate", label: "重复", attention: true },
  { key: "windows_silent", label: "上报中断", attention: true },
  { key: "windows_consistent", label: "一致", attention: false },
  { key: "windows_pending", label: "待定", attention: false },
  { key: "windows_undeterminable", label: "不可判定", attention: false },
] as const;

export type VerdictKey = (typeof VERDICTS)[number]["key"];

/** 整数列的值，NULL 按 0 计。 */
const count = (h: Hit, key: string): bigint => intOf(h.get(key)) ?? 0n;

/** 一行的需留意的时间窗数：缺失、重复、上报中断三列之和（NULL 按 0 计）。 */
export function attentionWindows(h: Hit): bigint {
  return VERDICTS.reduce((sum, v) => (v.attention ? sum + count(h, v.key) : sum), 0n);
}

/** 一行需留意（ATTENTION）：需留意的时间窗数大于 0，或 `status` 不是 `active`。待定与不可判定不算。 */
export function needsAttention(h: Hit): boolean {
  return attentionWindows(h) > 0n || h.get("status") !== "active";
}

/** 行的数据集显示的名字（stream 名）；`dataset` 不是字符串时为 null。 */
export function streamName(h: Hit): string | null {
  const d = h.get("dataset");
  return typeof d === "string" ? streamOf(d) : null;
}

/** 可排序的列：数据集、六种判定的时间窗数、条数、存储、最早与最新。 */
export type SortKey = "dataset" | VerdictKey | "record_count" | "size_bytes" | "time_min" | "time_max";

export interface Sort {
  key: SortKey;
  descending: boolean;
}

/** 点列头：点一次按该列升序，再点一次降序（此后来回切换）。 */
export function nextSort(current: Sort | null, key: SortKey): Sort {
  return { key, descending: current !== null && current.key === key && !current.descending };
}

/**
 * 各行的先后（LEDGER-SORT）。`sort` 为 null 时是缺省的：需留意的行在前，其间按需留意的时间窗数从多到少，其余按 `hits` 的先后。
 * 否则按该列升序或降序，NULL 排在最后，相等的保持 `hits` 的先后。
 */
export function sortRows(hits: readonly Hit[], sort: Sort | null): Hit[] {
  const rows = hits.map((h, i) => ({ h, i }));
  if (sort === null) {
    const rank = (h: Hit): bigint => (needsAttention(h) ? attentionWindows(h) : -1n);
    rows.sort((a, b) => {
      const x = rank(a.h);
      const y = rank(b.h);
      return x === y ? a.i - b.i : x > y ? -1 : 1;
    });
  } else {
    const value = (h: Hit): string | bigint | null => (sort.key === "dataset" ? streamName(h) : intOf(h.get(sort.key)));
    rows.sort((a, b) => {
      const x = value(a.h);
      const y = value(b.h);
      if (x === null || y === null) return x === y ? a.i - b.i : x === null ? 1 : -1;
      if (x === y) return a.i - b.i;
      return (x < y ? -1 : 1) * (sort.descending ? -1 : 1);
    });
  }
  return rows.map((r) => r.h);
}

export interface Totals {
  /** 数据集的个数。 */
  datasets: number;
  /** 六种判定各自的时间窗数之和（NULL 按 0 计）。 */
  windows: Record<VerdictKey, bigint>;
  /** 所选时间范围内的时间窗数：六种之和。 */
  windowsTotal: bigint;
  records: bigint;
  bytes: bigint;
  /** 各行 `time_min` 的最小值与 `time_max` 的最大值；都为 NULL 时为 null。 */
  timeMin: bigint | null;
  timeMax: bigint | null;
  /** 对账状态为 `three_way`、`two_way`、`unknown` 的行数（合计条的小字）。 */
  threeWay: number;
  twoWay: number;
  unknown: number;
}

/** 合计（LEDGER-TOTALS）。 */
export function totals(hits: readonly Hit[]): Totals {
  const windows = Object.fromEntries(VERDICTS.map((v) => [v.key, hits.reduce((sum, h) => sum + count(h, v.key), 0n)])) as Record<VerdictKey, bigint>;
  const edge = (key: string, later: boolean): bigint | null =>
    hits.reduce<bigint | null>((best, h) => {
      const t = intOf(h.get(key));
      return t === null || (best !== null && (later ? t <= best : t >= best)) ? best : t;
    }, null);
  const mode = (m: string): number => hits.filter((h) => h.get("reconciliation") === m).length;
  return {
    datasets: hits.length,
    windows,
    windowsTotal: VERDICTS.reduce((sum, v) => sum + windows[v.key], 0n),
    records: hits.reduce((sum, h) => sum + count(h, "record_count"), 0n),
    bytes: hits.reduce((sum, h) => sum + count(h, "size_bytes"), 0n),
    timeMin: edge("time_min", false),
    timeMax: edge("time_max", true),
    threeWay: mode("three_way"),
    twoWay: mode("two_way"),
    unknown: mode("unknown"),
  };
}

const DISABLED: Record<string, string> = {
  disabled_format_version: "已停用 · 格式版本不兼容",
  disabled_manifest_unreadable: "已停用 · 清单不可读",
};

/** 停用标签（LEDGER-TAGS）；没有停用时为 null。 */
export function disabledTag(h: Hit): string | null {
  const s = h.get("status");
  return typeof s === "string" ? (DISABLED[s] ?? null) : null;
}

/** 对账状态的标签（LEDGER-TAGS）：两方（悬停可见说明：没有来源上报发出的条数，只能对两方）、计数不可读；三方不带标签。 */
export function reconTag(h: Hit): { label: string; title?: string } | null {
  const r = h.get("reconciliation");
  if (r === "two_way") return { label: "两方", title: "这段时间没有来源上报发出的条数，只能对平台接收与写入确认两方；来源发出了、平台没收到的部分查不出来。" };
  // 「两方」的说明由说明提示给出（REQ-AMB-UI-GOVERNANCE-V12-LEDGER-TAGS），title 是它的文字
  return r === "unknown" ? { label: "计数不可读" } : null;
}

export interface LeadItem {
  /** `dataset` 原样（跳转用）与显示的 stream 名。 */
  dataset: string;
  stream: string;
  /** 不为 0 的缺失、重复、上报中断的时间窗数。 */
  counts: { label: string; n: bigint }[];
  /** 停用标签；没有停用时为 null。 */
  tag: string | null;
}

/** 结论行至多点名的数据集数。 */
export const LEAD_LIMIT = 5;

/**
 * 结论行（LEDGER-LEAD）：需留意的行数，按需留意的时间窗数从多到少点名其中至多 5 行，多出的只给行数。没有需留意的行时为 null，
 * 结论行不出现（NO-ALL-CLEAR）。
 */
export function lead(hits: readonly Hit[]): { count: number; items: LeadItem[]; rest: number } | null {
  const rows = sortRows(hits, null).filter(needsAttention);
  if (rows.length === 0) return null;
  const items = rows.slice(0, LEAD_LIMIT).map((h): LeadItem => {
    const d = h.get("dataset");
    return {
      dataset: typeof d === "string" ? d : "",
      stream: streamName(h) ?? "—",
      counts: VERDICTS.filter((v) => v.attention && count(h, v.key) !== 0n).map((v) => ({ label: v.label, n: count(h, v.key) })),
      tag: disabledTag(h),
    };
  });
  return { count: rows.length, items, rest: rows.length - items.length };
}
