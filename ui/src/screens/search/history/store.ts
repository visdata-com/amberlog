// 查询历史存在浏览器本地存储的一个键里（REQ-AMB-UI-SEARCH-V15-LOCAL-STORAGE）；存储不可用时照常工作，只是不记。

import { createStore } from "../../../lib/store.ts";
import { type HistoryItem, decode, encode, record } from "./history.ts";

const KEY = "amberlog.search.history";

function load(): HistoryItem[] {
  try {
    return decode(localStorage.getItem(KEY));
  } catch {
    return [];
  }
}

function save(items: readonly HistoryItem[]): void {
  try {
    if (items.length === 0) localStorage.removeItem(KEY);
    else localStorage.setItem(KEY, encode(items));
  } catch {
    // 存储不可用时照常工作，只是不记
  }
}

/** 从新到旧。 */
export const history = createStore({ items: load() });

/** 记入一次发起的检索（HISTORY-SAVE）。 */
export function addHistory(item: HistoryItem): void {
  const items = record(history.get().items, item);
  save(items);
  history.set({ items });
}

/** 「清空查询历史」（HISTORY-CLEAR）。 */
export function clearHistory(): void {
  save([]);
  history.set({ items: [] });
}

/** 撤销清空：查询历史恢复为 `items`（先后照旧），并写回本地存储（REQ-AMB-UI-SEARCH-V15-UNDO）。 */
export function restoreHistory(items: readonly HistoryItem[]): void {
  save(items);
  history.set({ items: [...items] });
}
