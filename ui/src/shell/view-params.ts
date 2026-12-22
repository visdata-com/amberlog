// 页面地址里时间范围的参数（REQ-AMB-UI-CONSOLE-V17-VIEW-PARAMS、VIEW-RESTORE），三屏共有：选了快捷项时为 `range`
// （`15m`、`1h`、`6h`、`24h`、`7d`、`30d` 中该屏所列的一个，缺省项不写），起止时刻为 `from` 与 `to`（UTC 微秒数）。
// 读的时候写法不对的一律忽略、取该屏的缺省快捷项。纯函数。

import { DAY_US, HOUR_US, MINUTE_US } from "../lib/time.ts";

const RANGE_NAMES: readonly (readonly [string, bigint])[] = [
  ["15m", 15n * MINUTE_US],
  ["1h", HOUR_US],
  ["6h", 6n * HOUR_US],
  ["24h", 24n * HOUR_US],
  ["7d", 7n * DAY_US],
  ["30d", 30n * DAY_US],
];

/** 读到的时间范围：快捷项，或起止时刻。 */
export type RangeParam = { quick: bigint } | { start: bigint; end: bigint };

/** 把时间范围写进查询串；快捷项是该屏的缺省项时不写。 */
export function writeRangeParams(p: URLSearchParams, m: { quick: bigint | null; start: bigint | null; end: bigint | null }, defaultUs: bigint): void {
  if (m.quick !== null) {
    const name = RANGE_NAMES.find((x) => x[1] === m.quick)?.[0];
    if (name !== undefined && m.quick !== defaultUs) p.set("range", name);
  } else if (m.start !== null && m.end !== null) {
    p.set("from", m.start.toString());
    p.set("to", m.end.toString());
  }
}

const MICROS = /^(0|[1-9]\d{0,18})$/;

/**
 * 查询串里的时间范围：`from` 与 `to` 都合写法且起点早于止点时取它们；否则 `range` 是这一屏所列的快捷项（`choices`）时
 * 取它；其余一律为这一屏的缺省快捷项。
 */
export function readRangeParams(p: URLSearchParams, choices: readonly bigint[], defaultUs: bigint): RangeParam {
  const from = p.get("from"),
    to = p.get("to");
  if (from !== null && to !== null && MICROS.test(from) && MICROS.test(to) && BigInt(from) < BigInt(to)) {
    return { start: BigInt(from), end: BigInt(to) };
  }
  const us = RANGE_NAMES.find((x) => x[0] === p.get("range"))?.[1];
  return { quick: us !== undefined && choices.includes(us) ? us : defaultUs };
}
