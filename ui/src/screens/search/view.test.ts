import assert from "node:assert/strict";
import { test } from "node:test";
import type { Condition } from "./sql.ts";
import { decodeConditions, encodeConditions, readView, writeView } from "./view.ts";

const conds: Condition[] = [
  { kind: "field", field: "status", op: ">=", value: "500" },
  { kind: "text", text: "timeout" },
  { kind: "field", field: "a.b", op: "IS NOT NULL", value: "" },
  { kind: "field", field: "m", op: "=", value: "\"x y\"" },
];

test("条件写成 c 再读回", () => {
  const text = encodeConditions(conds);
  assert.equal(text, '[["status",">=","500"],["timeout"],["a.b","IS NOT NULL"],["m","=","\\"x y\\""]]');
  assert.deepEqual(decodeConditions(text), conds);
});

test("c 写法不对时整个忽略", () => {
  for (const bad of ["oops", "{}", "[1]", '[["a"],["b","??","1"]]', '[["a","="]]', '[["a","=",""]]', '[[]]', '[["a","IS NULL","x"]]', '[[""]]']) {
    assert.equal(decodeConditions(bad), null, bad);
  }
  assert.deepEqual(decodeConditions("[]"), []);
  assert.equal(decodeConditions(null), null);
});

test("视图写进查询串：缺省值不写，带 sql 时不带 c", () => {
  const p = new URLSearchParams();
  writeView(p, { dataset: "", sql: null, conds: [] });
  assert.equal(p.toString(), "");
  writeView(p, { dataset: "app", sql: null, conds: conds.slice(0, 2) });
  assert.deepEqual([...p.keys()], ["ds", "c"]);
  assert.equal(p.get("c"), '[["status",">=","500"],["timeout"]]');
  const q = new URLSearchParams();
  writeView(q, { dataset: "app", sql: 'SELECT * FROM "app"', conds });
  assert.deepEqual([...q.keys()], ["ds", "sql"]);
});

test("查询串读成视图", () => {
  assert.deepEqual(readView(new URLSearchParams("ds=app&c=oops&x=1")), { dataset: "app", sql: null, conds: [] });
  assert.deepEqual(readView(new URLSearchParams('ds=app&c=[["timeout"]]')), { dataset: "app", sql: null, conds: [{ kind: "text", text: "timeout" }] });
  assert.deepEqual(readView(new URLSearchParams('sql=SELECT 1&c=[["timeout"]]')), { dataset: "", sql: "SELECT 1", conds: [] });
});
