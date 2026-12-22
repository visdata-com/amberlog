// 检索屏使用指引的开关（REQ-AMB-UI-SEARCH-V15-GUIDE）：入口在顶栏「帮助」菜单里，指引本身由检索屏显示，
// 两处经这个状态联系。只在内存里，不写浏览器本地存储（LOCAL-STORAGE）。

import { createStore } from "../lib/store.ts";

export const guide = createStore({ open: false });

export const openGuide = (): void => guide.set({ open: true });
export const closeGuide = (): void => guide.set({ open: false });
