import assert from "node:assert/strict";
import { test } from "node:test";
import { Num, type Json } from "../../lib/json.ts";
import { clipped, dropZeroFraction, infoItems, intervalLabel, sqlExplain } from "./explain.ts";

test("「每柱」的间隔写成中文单位（HIST-DRAW）", () => {
  assert.equal(intervalLabel("1s"), "1 秒");
  assert.equal(intervalLabel("30m"), "30 分钟");
  assert.equal(intervalLabel("6h"), "6 小时");
  assert.equal(intervalLabel("1d"), "1 天");
  assert.equal(intervalLabel("x"), "x");
});

test("写法有误按 reason 说明（SQL-ERROR）", () => {
  assert.deepEqual(sqlExplain("invalid_sql", "sql"), { what: "SQL 写法有误", fix: "检查拼写、括号与引号：字符串用单引号，字段名可用双引号" });
  assert.equal(sqlExplain("unknown_column", "cond").what, "有不存在的字段");
  assert.equal(sqlExplain("stream_not_found", "sql").what, "SQL 里的数据集不存在");
  assert.deepEqual(sqlExplain("other", "sql"), { what: "查询写法有误", fix: null });
});

test("耗时与扫描量加千分位，字节带单位，原文可见（INFO）", () => {
  const body = new Map<string, Json>([
    ["took", new Num("1234")],
    ["scan_files", new Num("3")],
    ["scan_bytes", new Num("1258291")],
    ["scan_records", new Num("1234567")],
  ]);
  assert.deepEqual(
    infoItems(body).map((i) => [i.text, i.raw]),
    [
      ["1,234 毫秒", "1234"],
      ["3 个", "3"],
      ["1.2 MiB", "1258291"],
      ["1,234,567 条", "1234567"],
    ],
  );
});

test("长于 500 个码点的值收起（DETAIL-LONG）", () => {
  assert.equal(clipped("x".repeat(500)), null);
  assert.equal(clipped("x".repeat(501)), "x".repeat(500));
  // 按码点计：一个表情是一个码点
  assert.equal(clipped("😀".repeat(500)), null);
  assert.equal(clipped("😀".repeat(501)), "😀".repeat(500));
});

test("略去全为 0 的小数秒（HIST-TOOLTIP）", () => {
  assert.equal(dropZeroFraction("2026-10-30 16:15:00.000000"), "2026-10-30 16:15:00");
  assert.equal(dropZeroFraction("2026-10-30 16:15:00.000100"), "2026-10-30 16:15:00.000100");
});
