import { strict as assert } from "node:assert";
import { test } from "node:test";
import { draftRange, draftText, durationText, fetchedTime, inputText, summaryTime } from "./range-control.ts";

// 2026-10-16T08:00:00Z
const T = 1_792_137_600_000_000n;
const TZ = "Asia/Shanghai";

test("起止框的写法去掉尾零，仍能按 TIME-INPUT 读回同一时刻", () => {
  assert.equal(inputText(T, TZ), "2026-10-16 16:00");
  assert.equal(inputText(T + 7_000_000n, TZ), "2026-10-16 16:00:07");
  assert.equal(inputText(T + 7_120_000n, TZ), "2026-10-16 16:00:07.120000");
  assert.equal(inputText(T + 1n, TZ), "2026-10-16 16:00:00.000001");
  assert.equal(inputText(T, "UTC"), "2026-10-16 08:00");
});

test("没编辑过的框保留原来的时刻，编辑过的按所选时区换算", () => {
  const d = { start: T + 1n, end: T + 3_600_000_000n, startText: null, endText: null };
  assert.equal(draftText(d, "start", TZ), "2026-10-16 16:00:00.000001");
  assert.deepEqual(draftRange(d, TZ), { range: [T + 1n, T + 3_600_000_000n] });
  // 改了时区：没编辑过的框只是重显，时刻不变
  assert.equal(draftText(d, "end", "UTC"), "2026-10-16 09:00");
  assert.deepEqual(draftRange(d, "UTC"), { range: [T + 1n, T + 3_600_000_000n] });
  const edited = { ...d, startText: "2026-10-16 16:30", endText: "2026-10-16T09:00:00Z" };
  assert.deepEqual(draftRange(edited, TZ), { range: [T + 1_800_000_000n, T + 3_600_000_000n] });
});

test("写法不合、留空或起点不早于止点时没有范围，并指出该标出的框", () => {
  const d = { start: T, end: T + 3_600_000_000n, startText: null, endText: null };
  assert.deepEqual(draftRange({ ...d, startText: "2026-10-16 9点" }, TZ), { range: null, bad: "start" });
  assert.deepEqual(draftRange({ ...d, startText: "" }, TZ), { range: null, bad: "start" });
  assert.deepEqual(draftRange({ ...d, endText: "2026-02-30 10:00" }, TZ), { range: null, bad: "end" });
  assert.deepEqual(draftRange({ ...d, endText: "2026-10-16 16:00" }, TZ), { range: null, bad: "end" });
  assert.deepEqual(draftRange({ ...d, endText: "2026-10-16 15:00" }, TZ), { range: null, bad: "end" });
  assert.deepEqual(draftRange({ start: null, end: null, startText: null, endText: null }, TZ), { range: null, bad: "start" });
});

test("时间范围的长短", () => {
  assert.equal(durationText(7n * 86_400_000_000n), "7 天");
  assert.equal(durationText(12_000_000_000n), "3 小时 20 分");
  assert.equal(durationText(86_400_000_000n + 45_000_000n), "1 天 45 秒");
  assert.equal(durationText(999n), "0 秒");
});

test("出处里的时刻摘要是完整写法中连续的一段", () => {
  assert.equal(summaryTime(T, TZ), "2026-10-16 16:00");
  assert.equal(fetchedTime(T + 7_000_000n, TZ), "16:00:07");
});
