import assert from "node:assert/strict";
import { test } from "node:test";
import { parseJson, type Hit, type Json } from "../../lib/json.ts";
import { DAY_US, HOUR_US, MINUTE_US } from "../../lib/time.ts";
import {
  attentionFirst, attentionSql, band, bandTicks, daily, dailyTotals, dayBounds, detailSql, diffOf, diffText, existsSql, intervalOf, segmentAt, segments,
  silentSources, summarySql, tally,
  ticks, weekday,
} from "./recon.ts";

const hits = (json: string): Hit[] => parseJson(json) as Hit[];

/** 2026-10-16T08:00:00Z。 */
const T = 1_792_137_600_000_000n;
const M = MINUTE_US;

test("汇总请求的间隔按时间范围的长短取三档", () => {
  assert.equal(intervalOf(24n * HOUR_US).name, "5m");
  assert.equal(intervalOf(36n * HOUR_US).name, "5m");
  assert.equal(intervalOf(36n * HOUR_US + 1n).name, "1h");
  assert.equal(intervalOf(7n * DAY_US).name, "1h");
  assert.equal(intervalOf(60n * DAY_US).name, "1h");
  assert.deepEqual(intervalOf(60n * DAY_US + 1n), { name: "1d", us: DAY_US });
});

test("各请求的 SQL：数据集补 default/，单引号写作两个", () => {
  assert.equal(
    summarySql("app", "1h"),
    "SELECT histogram(window_start, '1h') AS t, verdict, count(*) AS n, sum(ts_sent) AS should, sum(ts_durable) AS have FROM _reconciliation WHERE dataset = 'default/app' GROUP BY t, verdict ORDER BY t",
  );
  assert.equal(attentionSql("default/o'x"), "SELECT * FROM _reconciliation WHERE dataset = 'default/o''x' AND verdict IN ('missing', 'duplicate', 'silent')");
  assert.equal(detailSql("org2/app", false), "SELECT * FROM _reconciliation WHERE dataset = 'org2/app' AND verdict != 'consistent'");
  assert.equal(detailSql("app", true), attentionSql("app"));
});

test("汇总：各判定的时间窗数，没有的判定为 0", () => {
  const t = tally(hits('[{"t":1,"verdict":"consistent","n":5},{"t":1,"verdict":"missing","n":1},{"t":2,"verdict":"consistent","n":7},{"t":2,"verdict":"odd","n":2}]'));
  assert.equal(t.total, 15n);
  assert.deepEqual(t.counts, { consistent: 12n, missing: 1n, duplicate: 0n, silent: 0n, pending: 0n, undeterminable: 0n });
});

test("时间带：分桶按时间占位，超出范围的部分截掉", () => {
  const start = T + 2n * M;
  const end = T + 22n * M;
  const b = band(
    hits(`[{"t":${T},"verdict":"consistent","n":3},{"t":${T + 10n * M},"verdict":"missing","n":1},{"t":${T + 10n * M},"verdict":"consistent","n":4},{"t":${T + 20n * M},"verdict":"pending","n":2}]`),
    start,
    end,
    5n * M,
  );
  assert.deepEqual(
    b.map((x) => [x.t - T, x.x, x.w, x.total, x.attention]),
    [
      [0n, 0, 0.15, 3n, 0n], // 桶从范围起点之前 2 分钟开始，只剩 3 分钟在范围内
      [10n * M, 0.4, 0.25, 5n, 1n],
      [20n * M, 0.9, 0.1, 2n, 0n], // 桶的后 3 分钟在范围之外
    ],
  );
  assert.equal(b[1]?.counts.missing, 1n);
  assert.deepEqual(band([], start, start, 5n * M), []);
});

const win = (k: bigint, verdict: string, sent: number | null, durable: number | null, len = M): string =>
  `{"window_start":${T + k * M},"window_end":${T + k * M + len},"verdict":"${verdict}","ts_sent":${sent},"ts_durable":${durable}}`;

test("段：连续、判定相同的时间窗合成一段，从新到旧", () => {
  // 乱序给出：W0 重复；W5、W6、W7 缺失；W8 重复（紧接着但判定不同）；W10 缺失（隔了一分钟）
  const segs = segments(hits("[" + [win(6n, "missing", 10, 6), win(0n, "duplicate", 5, 6), win(10n, "missing", 3, 1), win(5n, "missing", 10, 6), win(8n, "duplicate", 1, 2), win(7n, "missing", 10, 6)].join(",") + "]"));
  assert.deepEqual(
    segs.map((s) => [s.verdict, s.start - T, s.end - T, s.hits.length, s.should, s.have]),
    [
      ["missing", 10n * M, 11n * M, 1, 3n, 1n],
      ["duplicate", 8n * M, 9n * M, 1, 1n, 2n],
      ["missing", 5n * M, 8n * M, 3, 30n, 18n],
      ["duplicate", 0n, M, 1, 5n, 6n],
    ],
  );
  // 段里的 hit 从早到晚
  assert.deepEqual(segs[2]?.hits.map((h) => (h.get("window_start") as { text: string }).text), [5n, 6n, 7n].map((k) => String(T + k * M)));
  assert.equal(diffText(diffOf(segs[2]?.should ?? null, segs[2]?.have ?? null) as bigint), "−12");
});

test("段：时间窗长度不是一分钟时按前一个的长度判相邻；应有都为 NULL 时为 null", () => {
  const five = 5n * M;
  const segs = segments(hits("[" + [win(0n, "silent", null, 4, five), win(5n, "silent", null, 6, five), win(11n, "silent", null, null, five)].join(",") + "]"));
  assert.deepEqual(
    segs.map((s) => [s.start - T, s.end - T, s.should, s.have]),
    [
      [11n * M, 16n * M, null, null],
      [0n, 10n * M, null, 10n],
    ],
  );
  assert.equal(diffOf(null, 10n), null);
});

test("时间带的分桶对到与它相交的段中最新的一段", () => {
  const segs = segments(hits("[" + [win(1n, "missing", 1, 0), win(3n, "duplicate", 1, 2), win(20n, "missing", 1, 0)].join(",") + "]"));
  assert.equal(segmentAt(segs, T, 5n * M)?.start, T + 3n * M);
  assert.equal(segmentAt(segs, T + 20n * M, 5n * M)?.start, T + 20n * M);
  assert.equal(segmentAt(segs, T + 5n * M, 5n * M), null);
});

test("逐日：按所选时区的日期归并，应有与实有只计一致、缺失、重复", () => {
  // 2026-10-16T15:00Z 与 16:00Z：在 Asia/Shanghai 是 16 日 23 点与 17 日 0 点，在 UTC 同是 16 日
  const a = T + 7n * HOUR_US;
  const b = T + 8n * HOUR_US;
  const rows = hits(
    `[{"t":${a},"verdict":"missing","n":1,"should":10,"have":6},{"t":${a},"verdict":"pending","n":2,"should":9,"have":1},` +
      `{"t":${b},"verdict":"consistent","n":1,"should":5,"have":5},{"t":${b},"verdict":"silent","n":3,"should":null,"have":7},{"t":${b},"verdict":"duplicate","n":1,"should":null,"have":2}]`,
  );
  const sh = daily(rows, "Asia/Shanghai");
  assert.deepEqual(
    sh.map((d) => [d.date, d.counts.missing, d.counts.consistent, d.counts.pending, d.counts.silent, d.should, d.have]),
    [
      ["2026-10-17", 0n, 1n, 0n, 3n, 5n, 7n],
      ["2026-10-16", 1n, 0n, 2n, 0n, 10n, 6n],
    ],
  );
  const t = dailyTotals(sh);
  assert.deepEqual([t.counts.missing, t.counts.consistent, t.counts.duplicate, t.should, t.have], [1n, 1n, 1n, 15n, 13n]);
  assert.deepEqual(daily(rows, "UTC").map((d) => d.date), ["2026-10-16"]);
});

test("一天的起止与时间范围的交", () => {
  // 本地 2026-10-16 23:00 至 2026-10-17 01:00（Asia/Shanghai）
  const start = 1_792_162_800_000_000n;
  const end = start + 2n * HOUR_US;
  assert.deepEqual(dayBounds("2026-10-16", "Asia/Shanghai", start, end), [start, start + HOUR_US]);
  assert.deepEqual(dayBounds("2026-10-17", "Asia/Shanghai", start, end), [start + HOUR_US, end]);
  assert.equal(dayBounds("2026-10-18", "Asia/Shanghai", start, end), null);
  // 整天都在范围内：夏令时开始那天只有 23 小时（America/New_York 2026-03-08）
  const ny = dayBounds("2026-03-08", "America/New_York", 0n, 4_000_000_000_000_000n) as [bigint, bigint];
  assert.equal(ny[1] - ny[0], 23n * HOUR_US);
  assert.equal(dayBounds("10-16", "UTC", start, end), null);
  assert.equal(weekday("2026-12-14"), "一");
});

test("点开一天的明细：需留意的在前，其余按原来的先后", () => {
  const rows = hits('[{"k":1,"verdict":"pending"},{"k":2,"verdict":"missing"},{"k":3,"verdict":"undeterminable"},{"k":4,"verdict":"silent"}]');
  assert.deepEqual(attentionFirst(rows).map((h) => (h.get("k") as { text: string }).text), ["2", "4", "1", "3"]);
});

test("差的写法：千分位，正负号", () => {
  assert.equal(diffText(0n), "0");
  assert.equal(diffText(1234n), "+1,234");
  assert.equal(diffText(-12n), "−12");
});

test("时间带的刻度：两端与等分点", () => {
  assert.equal(ticks(T, T + 24n * HOUR_US).length, 5);
  assert.equal(ticks(T, T + 7n * DAY_US).length, 8);
  assert.equal(ticks(T, T + 30n * DAY_US).length, 7);
  assert.deepEqual(ticks(T, T + 2n * HOUR_US), [0n, 30n, 60n, 90n, 120n].map((m) => T + m * M));
  assert.deepEqual(ticks(T, T), []);
});

test("时间带刻度按时刻定位：长范围在所选时区各日的零点", () => {
  // 起点 2026-10-10 14:48（UTC），7 天：刻度在 10-11 起各日的 00:00，比例按时刻
  const start = Date.UTC(2026, 9, 10, 14, 48) * 1000;
  const s = BigInt(start);
  const e = s + 7n * DAY_US;
  const ks = bandTicks(s, e, "UTC");
  assert.equal(ks.length, 7);
  assert.equal(ks[0]!.t, BigInt(Date.UTC(2026, 9, 11) * 1000));
  assert.ok(Math.abs(ks[0]!.at - (9 * 60 + 12) / (7 * 24 * 60)) < 1e-9);
  // 所选时区是 +08:00 时零点早 8 小时
  const k8 = bandTicks(s, e, "Asia/Shanghai");
  assert.equal(k8[0]!.t, BigInt(Date.UTC(2026, 9, 10, 16) * 1000));
  // 短范围沿用等分点
  assert.deepEqual(bandTicks(s, s + 2n * HOUR_US, "UTC").map((k) => k.at), [0, 0.25, 0.5, 0.75, 1]);
});

test("停报的来源：各时间窗的并集，按码点升序；都为 NULL 时为 null（RECON-SEGMENTS、RECON-MINUTES）", () => {
  const h = (v: string | null): Hit => new Map<string, Json>(v === null ? [["verdict", "silent"]] : [["verdict", "silent"], ["silent_source_names", v]]);
  assert.deepEqual(silentSources([h("c-b"), h("c-a,c-b"), h(null)]), ["c-a", "c-b"]);
  assert.equal(silentSources([h(null), h(null)]), null);
  assert.deepEqual(silentSources([h("z,a,😀,￿")]), ["a", "z", "￿", "😀"]);
});

test("存在请求的 SQL（RECON-MISSING）", () => {
  assert.equal(existsSql("we"), "SELECT dataset FROM _ledger WHERE dataset = 'default/we'");
  assert.equal(existsSql("default/o'x"), "SELECT dataset FROM _ledger WHERE dataset = 'default/o''x'");
});
