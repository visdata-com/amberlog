import { strict as assert } from "node:assert";
import { test } from "node:test";
import { titleOf } from "./title.ts";

const q = (s: string): URLSearchParams => new URLSearchParams(s);

test("标题写屏名、数据集与时间范围；没选数据集时省去数据集", () => {
  assert.equal(titleOf("search", q("")), "检索 · 1 小时 · Amberlog");
  assert.equal(titleOf("search", q("ds=app&range=24h")), "检索 · app · 24 小时 · Amberlog");
  assert.equal(titleOf("recon", q("ds=billing&only=attention")), "对账 · billing · 7 天 · Amberlog");
  assert.equal(titleOf("recon", q("range=30d")), "对账 · 30 天 · Amberlog");
  assert.equal(titleOf("ledger", q("range=24h&ds=x")), "台账 · 24 小时 · Amberlog");
});

test("起止时刻写「自定义」；写法不对的参数取该屏的缺省项", () => {
  assert.equal(titleOf("search", q("ds=app&from=1&to=2")), "检索 · app · 自定义 · Amberlog");
  assert.equal(titleOf("ledger", q("range=15m")), "台账 · 7 天 · Amberlog");
  assert.equal(titleOf("search", q("from=2&to=1&range=7d")), "检索 · 7 天 · Amberlog");
  assert.equal(titleOf("search", q("ds=%20%20")), "检索 · 1 小时 · Amberlog");
});
