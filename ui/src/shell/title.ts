// 标签页标题写当前的视图（标签页一多也认得出）：「<屏名> · <数据集> · <时间范围> · Amberlog」。视图就是页面地址的查询串
// （REQ-AMB-UI-CONSOLE-V17-VIEW-PARAMS），所以标题从地址算：数据集取 `ds`（台账屏没有；没选数据集时省去这一段），时间范围
// 取快捷项的名字，起止时刻写「自定义」；写法不对的参数按 VIEW-RESTORE 的读法取该屏的缺省项。标题本身属自由范围。纯函数。

import { DAY_US, HOUR_US, MINUTE_US } from "../lib/time.ts";
import type { Screen } from "./settings.ts";
import { readRangeParams } from "./view-params.ts";

const NAMES: Record<Screen, string> = { search: "检索", ledger: "台账", recon: "对账" };

const LABELS: readonly (readonly [bigint, string])[] = [
  [15n * MINUTE_US, "15 分钟"],
  [HOUR_US, "1 小时"],
  [6n * HOUR_US, "6 小时"],
  [24n * HOUR_US, "24 小时"],
  [7n * DAY_US, "7 天"],
  [30n * DAY_US, "30 天"],
];

/** 各屏所列的快捷项与缺省项（REQ-AMB-UI-SEARCH-V15-RANGE、REQ-AMB-UI-GOVERNANCE-V12-LEDGER-RANGE、RECON-INPUTS）。 */
const RANGES: Record<Screen, { choices: readonly bigint[]; initial: bigint }> = {
  search: { choices: LABELS.map((x) => x[0]), initial: HOUR_US },
  ledger: { choices: [24n * HOUR_US, 7n * DAY_US, 30n * DAY_US], initial: 7n * DAY_US },
  recon: { choices: [24n * HOUR_US, 7n * DAY_US, 30n * DAY_US], initial: 7n * DAY_US },
};

export function titleOf(screen: Screen, query: URLSearchParams): string {
  const { choices, initial } = RANGES[screen];
  const r = readRangeParams(query, choices, initial);
  const range = "quick" in r ? (LABELS.find((x) => x[0] === r.quick)?.[1] ?? "自定义") : "自定义";
  const ds = screen === "ledger" ? "" : (query.get("ds") ?? "").trim();
  return [NAMES[screen], ds, range, "Amberlog"].filter((x) => x !== "").join(" · ");
}
