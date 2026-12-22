// 视图与页面地址（REQ-AMB-UI-CONSOLE-V17-VIEW-PARAMS、VIEW-RESTORE、SWITCH、HISTORY-NAV）：各屏把自己的视图写成查询串、
// 也能按查询串设定视图；这里管页面地址与浏览历史。视图因用户的操作改变时（`viewChanged`）地址改为新视图的参数并新增一个
// 历史条目；页面加载与后退、前进时按地址设定路径所指那一屏的视图（`restoreView`），这时不改地址、不新增条目。
// 访问口令不进地址。

import { useEffect } from "preact/hooks";
import { SCREEN_PATHS, screenFromPath } from "./routes.ts";
import { settings, type Screen } from "./settings.ts";
import type { TimeRange } from "./TimeRange.tsx";
import { readRangeParams, writeRangeParams, type RangeParam } from "./view-params.ts";

export interface ViewPort {
  /** 这一屏此刻的视图写成的查询串（不带 `?`；取缺省值的各项不写，缺省视图为空串）。 */
  query(): string;
  /** 按查询串设定这一屏的视图；视图因此改变、或这一屏还没有结果时由它自己发出结果请求。 */
  restore(params: URLSearchParams): void;
  /**
   * 后退或前进到另一个浏览历史条目时先问这一屏：返回真表示它已按条目的 `state` 处理完（如检索屏的上下文结果，
   * REQ-AMB-UI-SEARCH-V15-CONTEXT-HISTORY），不再按地址设定视图。
   */
  pop?(state: unknown): boolean;
}

const ports: Partial<Record<Screen, ViewPort>> = {};
let navigate: ((url: string, replace?: boolean) => void) | null = null;
let restoring = false;

/** 由外壳给出改地址并新增历史条目的办法（不重新加载页面）。 */
export function setNavigator(f: (url: string, replace?: boolean) => void): void {
  navigate = f;
}

/** 某屏的屏地址后接它视图的查询串。 */
export function urlOf(screen: Screen): string {
  const q = ports[screen]?.query() ?? "";
  return "/ui" + SCREEN_PATHS[screen] + (q === "" ? "" : "?" + q);
}

/** 页面地址此刻的查询串，按与各屏 `query()` 相同的写法重写一遍（只为比较）。 */
const locationQuery = (): string => new URLSearchParams(location.search).toString();

/** 某屏的视图因用户的操作变了：它正在显示、而地址还不是这个视图时，改地址并新增一个历史条目。 */
export function viewChanged(screen: Screen): void {
  if (restoring || navigate === null || screenFromPath(location.pathname) !== screen) return;
  const port = ports[screen];
  if (port === undefined || port.query() === locationQuery()) return;
  navigate(urlOf(screen));
}

/**
 * 某屏的视图由界面在页面加载时设定（检索屏恢复上次的数据集与时间范围，REQ-AMB-UI-SEARCH-V15-LAST-VIEW）：它正在显示时，
 * 地址改为这个视图，改写当前的浏览历史条目，不新增条目。
 */
export function replaceView(screen: Screen): void {
  if (navigate === null || screenFromPath(location.pathname) !== screen) return;
  const port = ports[screen];
  if (port === undefined || port.query() === locationQuery()) return;
  navigate(urlOf(screen), true);
}

/** 按页面地址设定路径所指那一屏的视图（页面加载、后退与前进；`fromPop` 为真时是后退或前进）。 */
export function restoreView(fromPop = false): void {
  const screen = screenFromPath(location.pathname);
  restoring = true;
  try {
    if (fromPop && ports[screen]?.pop?.(history.state) === true) return;
    ports[screen]?.restore(new URLSearchParams(location.search));
  } finally {
    restoring = false;
  }
}

/**
 * 屏挂载时登记它的视图；页面地址指的就是这一屏时，当场按地址设定它的视图（在这一屏自己的别的 effect 之前调，
 * 使进屏自动发的请求用的已是地址里的视图）。
 */
export function useViewPort(screen: Screen, port: ViewPort): void {
  ports[screen] = port;
  useEffect(() => {
    if (screenFromPath(location.pathname) === screen) restoreView();
    return () => {
      delete ports[screen];
    };
  }, []);
}

/** 当前显示的屏（供不在组件里的代码用）。 */
export const shownScreen = (): Screen => settings.get().screen;

// ---- 时间范围的参数（三屏共有；写法在 view-params.ts）----

/** 把某屏的时间范围写进查询串：快捷项为 `range`（缺省项不写），起止时刻为 `from` 与 `to`。 */
export function writeRange(p: URLSearchParams, range: TimeRange, defaultUs: bigint): void {
  writeRangeParams(p, range.model, defaultUs);
}

/** 查询串里的时间范围（不合写法的取这一屏的缺省快捷项）。 */
export function readRange(p: URLSearchParams, range: TimeRange, defaultUs: bigint): RangeParam {
  return readRangeParams(p, range.choices.map((c) => c.us), defaultUs);
}

/** 把读到的时间范围写进某屏的时间范围。 */
export function applyRange(range: TimeRange, r: RangeParam): void {
  if ("quick" in r) range.setQuick(r.quick);
  else range.setRange(r.start, r.end);
}
