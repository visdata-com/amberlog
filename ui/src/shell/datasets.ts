// 数据集列表（REQ-AMB-UI-SEARCH-V15-DATASET-QUERY、DATASET-FROM-LEDGER）：各 `dataset` 原样（带 `default/`）。
// 检索屏的候选查询与台账屏的查询写入；各屏显示 stream 名，对账查询使用完整名称。

import { intOf, type Hit } from "../lib/json.ts";
import { createStore } from "../lib/store.ts";

/** `list` 为各 `dataset`；`timeMax` 为各自最新数据的时刻（`time_max`，UTC 微秒；NULL 或没有这一列时没有它）。 */
export const datasets = createStore({ list: [] as string[], timeMax: new Map<string, bigint>() as ReadonlyMap<string, bigint> });

/** 以 `hits` 中各 `dataset` 为数据集列表，并记下各自的 `time_max`（REQ-AMB-UI-SEARCH-V15-DATASET-QUERY、EMPTY）。 */
export function setDatasets(hits: readonly Hit[]): void {
  const list: string[] = [];
  const timeMax = new Map<string, bigint>();
  for (const h of hits) {
    const d = h.get("dataset");
    if (typeof d !== "string") continue;
    list.push(d);
    const t = intOf(h.get("time_max"));
    if (t !== null) timeMax.set(d, t);
  }
  datasets.set({ list, timeMax });
}

/** `dataset` 去掉 `default/` 前缀所得的 stream 名。 */
export function streamOf(dataset: string): string {
  return dataset.startsWith("default/") ? dataset.slice("default/".length) : dataset;
}

/** 对账查询将界面中的 stream 名还原为完整数据集名。 */
export function datasetOf(stream: string): string {
  return stream.includes("/") ? stream : `default/${stream}`;
}
