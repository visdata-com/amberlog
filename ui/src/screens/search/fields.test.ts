import { test } from "node:test";
import assert from "node:assert/strict";
import { byCodePoint, fieldBeforeOp, isStreamName } from "./fields.ts";

test("按码点排序，不按 UTF-16 码元", () => {
  // U+FF5E（一个码元）小于 U+1F600（两个码元，首码元 0xD83D）按码元会反过来
  assert.ok(byCodePoint("\u{FF5E}", "\u{1F600}") < 0);
  assert.ok(byCodePoint("a", "ab") < 0);
});

test("stream 名的合规写法", () => {
  for (const s of ["app", "a_1", "0"]) assert.ok(isStreamName(s), s);
  for (const s of ["", "_a", "App", "a-b", "a".repeat(65)]) assert.ok(!isStreamName(s), s);
});

test("输入提示：识别「字段名 运算」", () => {
  const names = ["level", "level.x", "n"];
  assert.equal(fieldBeforeOp("level = ", names), "level");
  assert.equal(fieldBeforeOp("level=", names), "level");
  assert.equal(fieldBeforeOp("  level != ", names), "level");
  assert.equal(fieldBeforeOp("level like ", names), "level");
  assert.equal(fieldBeforeOp("level.x >= ", names), "level.x");
  assert.equal(fieldBeforeOp("level = e", names), null);
  assert.equal(fieldBeforeOp("level", names), null);
  assert.equal(fieldBeforeOp("levelLIKE ", names), null);
});
