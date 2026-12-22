// 对账屏的纯函数（REQ-AMB-UI-GOVERNANCE-V12 的 C 节）：各请求的 SQL、汇总请求间隔的选取、各判定的时间窗数、
// 时间带各分桶的位置、段的归并、按所选时区的日期归并逐日、点开一天的明细请求的时间范围、差的写法。
// 界面只把系统表的行归到一起，不改算判定。所选时区一律作参数传入，本文件不读界面状态，可由 node --test 直接测。

import { intOf, type Hit, type Json } from "../../lib/json.ts";
import { DAY_US, HOUR_US, MINUTE_US, formatLocal, localToUtcEarliest, wallOf, wallToUs } from "../../lib/time.ts";
import { datasetOf } from "../../shell/datasets.ts";
import { groupInt } from "../ledger/format.ts";

/** 汇总请求、需留意请求与明细请求的 `size`。 */
export const SIZE = 10000;

export type VerdictKey = "consistent" | "missing" | "duplicate" | "silent" | "pending" | "undeterminable";

export interface VerdictInfo {
  key: VerdictKey;
  /** 判定的文字（VERDICT-LABELS）。 */
  label: string;
  /** 需留意的判定（ATTENTION）：缺失、重复、上报中断。 */
  attention: boolean;
}

const info = (key: VerdictKey, label: string, attention = false): VerdictInfo => ({ key, label, attention });

/** 六种判定，按汇总的先后（RECON-SUMMARY）：一致、缺失、重复、上报中断、待定、不可判定。 */
export const VERDICTS: readonly VerdictInfo[] = [
  info("consistent", "一致"),
  info("missing", "缺失", true),
  info("duplicate", "重复", true),
  info("silent", "上报中断", true),
  info("pending", "待定"),
  info("undeterminable", "不可判定"),
];

/** 六种判定，按逐日表各列的先后（RECON-DAILY，同台账屏）：缺失、重复、上报中断、一致、待定、不可判定。 */
export const DAILY_VERDICTS: readonly VerdictInfo[] = (["missing", "duplicate", "silent", "consistent", "pending", "undeterminable"] as const).map(
  (k) => VERDICTS.find((v) => v.key === k) as VerdictInfo,
);

const BY_KEY = new Map<string, VerdictInfo>(VERDICTS.map((v) => [v.key, v]));

/** `verdict` 的取值是不是需留意的判定。 */
export const isAttention = (v: Json | undefined): boolean => typeof v === "string" && BY_KEY.get(v)?.attention === true;

/** 判定的文字；六种之外的取值为 null（由调用方按原始 JSON 文本显示）。 */
export const verdictLabel = (v: Json | undefined): string | null => (typeof v === "string" ? (BY_KEY.get(v)?.label ?? null) : null);

// ---- 请求 ----

export interface Interval {
  name: "5m" | "1h" | "1d";
  us: bigint;
}

/** 汇总请求的间隔（RECON-QUERY）：时间范围不超过 36 小时为 `5m`，超过 36 小时而不超过 60 天为 `1h`，更长为 `1d`。 */
export function intervalOf(length: bigint): Interval {
  if (length <= 36n * HOUR_US) return { name: "5m", us: 5n * MINUTE_US };
  if (length <= 60n * DAY_US) return { name: "1h", us: HOUR_US };
  return { name: "1d", us: DAY_US };
}

/** SQL 中的 `'<数据集>'`（RECON-DATASET-SQL）：不含 `/` 时补 `default/`，`'` 写作 `''`。 */
const quoted = (dataset: string): string => "'" + datasetOf(dataset).replace(/'/g, "''") + "'";

/** 汇总请求的 SQL（RECON-QUERY）。 */
export function summarySql(dataset: string, interval: Interval["name"]): string {
  return (
    "SELECT histogram(window_start, '" + interval + "') AS t, verdict, count(*) AS n, sum(ts_sent) AS should, sum(ts_durable) AS have" +
    " FROM _reconciliation WHERE dataset = " + quoted(dataset) + " GROUP BY t, verdict ORDER BY t"
  );
}

/** 需留意请求的 SQL（RECON-QUERY）；「只看需留意」时点开一天的明细请求也用它（RECON-DAY-DETAIL）。 */
export function attentionSql(dataset: string): string {
  return "SELECT * FROM _reconciliation WHERE dataset = " + quoted(dataset) + " AND verdict IN ('missing', 'duplicate', 'silent')";
}

/** 存在请求的 SQL（RECON-MISSING）：台账里有没有这个数据集。 */
export function existsSql(dataset: string): string {
  return "SELECT dataset FROM _ledger WHERE dataset = " + quoted(dataset);
}

/** 点开一天的明细请求的 SQL（RECON-DAY-DETAIL）。 */
export function detailSql(dataset: string, onlyAttention: boolean): string {
  return onlyAttention ? attentionSql(dataset) : "SELECT * FROM _reconciliation WHERE dataset = " + quoted(dataset) + " AND verdict != 'consistent'";
}

// ---- 各判定的时间窗数 ----

export type Counts = Record<VerdictKey, bigint>;

export const zeroCounts = (): Counts => ({ consistent: 0n, missing: 0n, duplicate: 0n, silent: 0n, pending: 0n, undeterminable: 0n });

/** 需留意的时间窗数：缺失、重复、上报中断之和。 */
export const attentionOf = (c: Counts): bigint => c.missing + c.duplicate + c.silent;

const add = (c: Counts, verdict: Json | undefined, n: bigint): void => {
  if (typeof verdict === "string" && BY_KEY.has(verdict)) c[verdict as VerdictKey] += n;
};

export interface Tally {
  /** 时间窗的总数：各 hit 的 `n` 之和（含六种之外的判定）。 */
  total: bigint;
  counts: Counts;
}

/** 汇总（RECON-SUMMARY）：汇总请求各 hit 的 `n` 按判定相加，没有该判定的 hit 时为 0。 */
export function tally(hits: readonly Hit[]): Tally {
  const counts = zeroCounts();
  let total = 0n;
  for (const h of hits) {
    const n = intOf(h.get("n")) ?? 0n;
    total += n;
    add(counts, h.get("verdict"), n);
  }
  return { total, counts };
}

// ---- 时间带 ----

export interface Bucket {
  /** 分桶的起点（`t`，UTC 微秒）。 */
  t: bigint;
  /** 在时间带上的位置与宽度，占整条的比例（0～1）。 */
  x: number;
  w: number;
  counts: Counts;
  /** 该分桶的时间窗数。 */
  total: bigint;
  /** 其中需留意的时间窗数。 */
  attention: bigint;
}

const ratio = (a: bigint, b: bigint): number => Number(a) / Number(b);

/**
 * 时间带的各分桶（RECON-BAND）：`t` 相同的各 hit 合成一个，自时间范围的起点 `start` 至止点 `end` 从左到右，
 * 各占与 `[t, t + interval)` 落在时间范围内的部分相应的位置。按 `t` 从早到晚。
 */
export function band(hits: readonly Hit[], start: bigint, end: bigint, interval: bigint): Bucket[] {
  const by = new Map<bigint, { counts: Counts; total: bigint }>();
  for (const h of hits) {
    const t = intOf(h.get("t"));
    if (t === null) continue;
    let b = by.get(t);
    if (b === undefined) by.set(t, (b = { counts: zeroCounts(), total: 0n }));
    const n = intOf(h.get("n")) ?? 0n;
    b.total += n;
    add(b.counts, h.get("verdict"), n);
  }
  const span = end - start;
  const out: Bucket[] = [];
  if (span <= 0n) return out;
  for (const t of [...by.keys()].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))) {
    const b = by.get(t) as { counts: Counts; total: bigint };
    const from = t < start ? start : t;
    const to = t + interval > end ? end : t + interval;
    if (to <= from) continue;
    out.push({ t, x: ratio(from - start, span), w: ratio(to - from, span), counts: b.counts, total: b.total, attention: attentionOf(b.counts) });
  }
  return out;
}

// ---- 段 ----

export interface Segment {
  /** `verdict` 的取值。 */
  verdict: string;
  /** 首个 hit 的 `window_start` 与末个 hit 的 `window_end`。 */
  start: bigint;
  end: bigint;
  /** 所含各 hit，从早到晚。 */
  hits: Hit[];
  /** 应有：各 hit `ts_sent` 之和，都为 NULL 时为 null。 */
  should: bigint | null;
  /** 实有：各 hit `ts_durable` 之和，都为 NULL 时为 null。 */
  have: bigint | null;
}

/** 各 hit 的列 `key` 之和（NULL 不计）；都为 NULL 时为 null。 */
export function sumOf(hits: readonly Hit[], key: string): bigint | null {
  let sum: bigint | null = null;
  for (const h of hits) {
    const v = intOf(h.get(key));
    if (v !== null) sum = (sum ?? 0n) + v;
  }
  return sum;
}

/**
 * 段（RECON-SEGMENTS）：需留意请求的 hits 按 `window_start` 排列后，判定相同、且相邻两个的 `window_start` 之差恰等于
 * 前一个的时间窗长度（`window_end` − `window_start`）的极大的一组。返回从新到旧；`window_start` 或 `window_end`
 * 不是整数的 hit 不入段。
 */
export function segments(hits: readonly Hit[]): Segment[] {
  const rows: { h: Hit; ws: bigint; we: bigint; v: string }[] = [];
  for (const h of hits) {
    const ws = intOf(h.get("window_start"));
    const we = intOf(h.get("window_end"));
    const v = h.get("verdict");
    if (ws !== null && we !== null && typeof v === "string") rows.push({ h, ws, we, v });
  }
  rows.sort((a, b) => (a.ws < b.ws ? -1 : a.ws > b.ws ? 1 : 0));
  const groups: (typeof rows)[] = [];
  for (const r of rows) {
    const cur = groups[groups.length - 1];
    const last = cur?.[cur.length - 1];
    if (cur !== undefined && last !== undefined && last.v === r.v && r.ws - last.ws === last.we - last.ws) cur.push(r);
    else groups.push([r]);
  }
  return groups
    .map((g) => {
      const hs = g.map((r) => r.h);
      const first = g[0] as (typeof rows)[number];
      const last = g[g.length - 1] as (typeof rows)[number];
      return { verdict: first.v, start: first.ws, end: last.we, hits: hs, should: sumOf(hs, "ts_sent"), have: sumOf(hs, "ts_durable") };
    })
    .reverse();
}

/** 按 Unicode 码点比较两个字符串（不按 UTF-16 码元）。 */
export function byCodePoint(a: string, b: string): number {
  const x = Array.from(a, (c) => c.codePointAt(0) as number);
  const y = Array.from(b, (c) => c.codePointAt(0) as number);
  for (let i = 0; i < Math.min(x.length, y.length); i++) if (x[i] !== y[i]) return (x[i] as number) - (y[i] as number);
  return x.length - y.length;
}

/**
 * 停报的来源（RECON-SEGMENTS、RECON-MINUTES）：各 hit 的 `silent_source_names`（以 `,` 连接的来源名，REQ-AMB-GOV-RECONCILIATION-V5）
 * 所列来源的并集，按 Unicode 码点升序；各 hit 的这一列都为 NULL（或没有这一列）时为 null。界面只照抄系统表，不自己判定。
 */
export function silentSources(hits: readonly Hit[]): string[] | null {
  let any = false;
  const names = new Set<string>();
  for (const h of hits) {
    const v = h.get("silent_source_names");
    if (typeof v !== "string") continue;
    any = true;
    for (const n of v.split(",")) if (n !== "") names.add(n);
  }
  return any ? [...names].sort(byCodePoint) : null;
}

/** 时间带上 `[t, t + interval)` 一个分桶所对的段（RECON-BAND）：与它在时间上相交的段中最新的一段；没有时为 null。 */
export function segmentAt(segs: readonly Segment[], t: bigint, interval: bigint): Segment | null {
  // segs 从新到旧：第一个相交的就是最新的
  return segs.find((s) => s.start < t + interval && s.end > t) ?? null;
}

// ---- 逐日 ----

export interface Day {
  /** 所选时区中的日期，`YYYY-MM-DD`。 */
  date: string;
  counts: Counts;
  /** 应有、实有：该日判定是一致、缺失或重复的各 hit 的 `should`、`have` 之和（NULL 按 0 计）。 */
  should: bigint;
  have: bigint;
}

const JUDGED = new Set(["consistent", "missing", "duplicate"]);

/**
 * 逐日表的各行（RECON-DAILY）：汇总请求的各 hit 按 `t` 在时区 `tz` 中的日期归并，从新到旧。应有与实有只计已判定的
 * 时间窗（一致、缺失、重复）：待定的还没落定，上报中断与不可判定的没有应有的数。
 */
export function daily(hits: readonly Hit[], tz: string): Day[] {
  const by = new Map<string, Day>();
  for (const h of hits) {
    const t = intOf(h.get("t"));
    if (t === null) continue;
    const date = formatLocal(t, tz).slice(0, 10);
    let d = by.get(date);
    if (d === undefined) by.set(date, (d = { date, counts: zeroCounts(), should: 0n, have: 0n }));
    const v = h.get("verdict");
    add(d.counts, v, intOf(h.get("n")) ?? 0n);
    if (typeof v === "string" && JUDGED.has(v)) {
      d.should += intOf(h.get("should")) ?? 0n;
      d.have += intOf(h.get("have")) ?? 0n;
    }
  }
  return [...by.values()].sort((a, b) => (a.date < b.date ? 1 : a.date > b.date ? -1 : 0));
}

/** 逐日表的合计行：各列之和。 */
export function dailyTotals(days: readonly Day[]): Omit<Day, "date"> {
  const t = { counts: zeroCounts(), should: 0n, have: 0n };
  for (const d of days) {
    for (const v of VERDICTS) t.counts[v.key] += d.counts[v.key];
    t.should += d.should;
    t.have += d.have;
  }
  return t;
}

/**
 * 日期 `date`（`YYYY-MM-DD`）在时区 `tz` 中的起止与 `[start, end)` 的交（RECON-DAY-DETAIL、RECON-JUMPS）；
 * 日期写法不合或没有交时为 null。
 */
export function dayBounds(date: string, tz: string, start: bigint, end: bigint): [bigint, bigint] | null {
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(date);
  if (m === null) return null;
  const [y, mo, d] = [Number(m[1]), Number(m[2]), Number(m[3])];
  const midnight = (day: number): bigint => localToUtcEarliest(wallToUs({ y, mo, d: day, h: 0, mi: 0, s: 0, us: 0 }), tz);
  const from = midnight(d) < start ? start : midnight(d);
  const to = midnight(d + 1) > end ? end : midnight(d + 1);
  return from < to ? [from, to] : null;
}

/** 日期 `YYYY-MM-DD` 是星期几（「日一二三四五六」中的一个字）。 */
export function weekday(date: string): string {
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(date);
  if (m === null) return "";
  return "日一二三四五六"[new Date(Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]))).getUTCDay()] ?? "";
}

// ---- 逐分钟明细 ----

/** 点开一天的明细各行的先后（RECON-DAY-DETAIL）：需留意的在前，其余按 `hits` 的先后（两部分内部的先后都不变）。 */
export function attentionFirst(hits: readonly Hit[]): Hit[] {
  return [...hits.filter((h) => isAttention(h.get("verdict"))), ...hits.filter((h) => !isAttention(h.get("verdict")))];
}

/** 差（实有 − 应有）：有一个不是数时为 null。 */
export const diffOf = (should: bigint | null, have: bigint | null): bigint | null => (should === null || have === null ? null : have - should);

/** 差的写法（NUMBER-FORMAT）：千分位；不为 0 时带正负号，正为 `+`、负为 `−`（U+2212）。 */
export function diffText(d: bigint): string {
  if (d === 0n) return "0";
  return (d > 0n ? "+" : "−") + groupInt(d < 0n ? -d : d);
}

/** 时间带下面的刻度：自起点至止点等分的各时刻（含两端）。范围不超过 36 小时取 4 段，不超过 8 天取每天一段，更长取 6 段。 */
export function ticks(start: bigint, end: bigint): bigint[] {
  const span = end - start;
  if (span <= 0n) return [];
  const days = Number(span / DAY_US);
  const n = span <= 36n * HOUR_US ? 4n : days <= 8 ? BigInt(Math.max(2, Math.round(Number(span) / Number(DAY_US)))) : 6n;
  const out: bigint[] = [];
  for (let i = 0n; i <= n; i++) out.push(start + (span * i) / n);
  return out;
}

/**
 * 时间带下面实际画出的刻度与它的横坐标（0～1，按时刻在起止之间的比例定位）。范围不超过 36 小时取 `ticks` 的等分点（含两端）；
 * 更长时取所选时区中落在范围内的各日零点，标签只写日期，日数多时隔几天取一个（至多 8 个）。
 */
export function bandTicks(start: bigint, end: bigint, tz: string): { t: bigint; at: number; day: boolean }[] {
  const span = end - start;
  if (span <= 0n) return [];
  const at = (t: bigint): number => Number(t - start) / Number(span);
  if (span <= 36n * HOUR_US) return ticks(start, end).map((t) => ({ t, at: at(t), day: false }));
  const w = wallOf(start, tz);
  let local = wallToUs({ ...w, h: 0, mi: 0, s: 0, us: 0 });
  const days: bigint[] = [];
  for (let i = 0; i < 4000; i++, local += DAY_US) {
    const t = localToUtcEarliest(local, tz);
    if (t > end) break;
    if (t >= start) days.push(t);
  }
  const step = Math.max(1, Math.ceil(days.length / 8));
  return days.filter((_, i) => i % step === 0).map((t) => ({ t, at: at(t), day: true }));
}
