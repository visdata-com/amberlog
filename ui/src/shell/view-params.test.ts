import { strict as assert } from "node:assert";
import { test } from "node:test";
import { DAY_US, HOUR_US } from "../lib/time.ts";
import { readRangeParams, writeRangeParams } from "./view-params.ts";

const SEARCH = [15n * 60_000_000n, HOUR_US, 6n * HOUR_US, 24n * HOUR_US, 7n * DAY_US, 30n * DAY_US];
const RECON = [24n * HOUR_US, 7n * DAY_US, 30n * DAY_US];
const q = (s: string): URLSearchParams => new URLSearchParams(s);
const written = (m: { quick: bigint | null; start: bigint | null; end: bigint | null }, def: bigint): string => {
  const p = new URLSearchParams();
  writeRangeParams(p, m, def);
  return p.toString();
};

test("缺省快捷项不写，别的快捷项写 range，起止时刻写 from 与 to", () => {
  assert.equal(written({ quick: HOUR_US, start: null, end: null }, HOUR_US), "");
  assert.equal(written({ quick: 24n * HOUR_US, start: null, end: null }, HOUR_US), "range=24h");
  assert.equal(written({ quick: 30n * DAY_US, start: null, end: null }, 7n * DAY_US), "range=30d");
  assert.equal(written({ quick: null, start: 1n, end: 2n }, HOUR_US), "from=1&to=2");
});

test("读回写出的时间范围", () => {
  assert.deepEqual(readRangeParams(q("range=6h"), SEARCH, HOUR_US), { quick: 6n * HOUR_US });
  assert.deepEqual(readRangeParams(q("from=1792108800000000&to=1792112400000000"), SEARCH, HOUR_US), {
    start: 1_792_108_800_000_000n,
    end: 1_792_112_400_000_000n,
  });
  // 同时带 range 与合写法的 from、to 时取后者
  assert.deepEqual(readRangeParams(q("range=24h&from=1&to=2"), SEARCH, HOUR_US), { start: 1n, end: 2n });
});

test("写法不对或不是这一屏所列的快捷项时取缺省值", () => {
  for (const s of ["", "range=2h", "range=1H", "from=abc&to=2", "from=1", "to=2", "from=2&to=1", "from=1&to=1", "from=01&to=2", "from=-1&to=2"]) {
    assert.deepEqual(readRangeParams(q(s), SEARCH, HOUR_US), { quick: HOUR_US }, s);
  }
  // 对账屏不列「1 小时」
  assert.deepEqual(readRangeParams(q("range=1h"), RECON, 7n * DAY_US), { quick: 7n * DAY_US });
});
