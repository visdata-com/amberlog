// 界面外壳（REQ-AMB-UI-CONSOLE-V17）：顶栏与三屏，`/ui` 显示台账屏（SCREENS）。顶栏分三簇——导航（三屏切换）、工具（外观、帮助菜单）、身份（口令、登录）；
// 帮助类入口集中在顶栏的「帮助」菜单里（检索屏的使用指引只在检索屏显示时列出），时区选择在各屏的时间范围弹层里（它修饰的是时刻）。控件不带前置标签，靠分簇与控件自身的值说明用途。口令的说明只在口令框获得焦点期间显示在框下（TOKEN-INPUT）。三屏始终挂载、只显示当前屏，
// 所以切换不发请求、各屏已填的内容与结果都保留（SWITCH）。

import { useEffect, useLayoutEffect, useState } from "preact/hooks";
import { useLocation } from "preact-iso";
import { BrandMark, KeyIcon } from "./components/ui/icons.tsx";
import { Input } from "./components/ui/Input.tsx";
import { useStore } from "./lib/store.ts";
import { screenFromPath } from "./shell/routes.ts";
import { titleOf } from "./shell/title.ts";
import { restoreView, setNavigator, urlOf } from "./shell/views.ts";
import { LedgerScreen } from "./screens/ledger/LedgerScreen.tsx";
import { ReconScreen } from "./screens/recon/ReconScreen.tsx";
import { SearchScreen } from "./screens/search/SearchScreen.tsx";
import { HelpMenu } from "./shell/HelpMenu.tsx";
import { ThemeSwitch } from "./shell/ThemeSwitch.tsx";
import { TOKEN_INVALID, gateShown, gates } from "./shell/TokenGate.tsx";
import { clickLogin, login } from "./shell/login.ts";
import {
  confirmToken,
  setScreen,
  setToken,
  settings,
  type Screen,
  type Theme,
  type TokenHint,
} from "./shell/settings.ts";

// 导航的顺序：台账（落地页）、对账、检索
const SCREENS: { id: Screen; label: string }[] = [
  { id: "ledger", label: "台账" },
  { id: "recon", label: "对账" },
  { id: "search", label: "检索" },
];

// 口令框旁的提示（TOKEN-401 标出口令框，TOKEN-403 不标出）
const TOKEN_HINTS: Record<TokenHint, string> = {
  invalid: TOKEN_INVALID,
  forbidden: "当前身份没有这项操作的权限",
  loginStopped: "登录得到的身份未通过服务端认证，已停止自动登录",
};

/** 外观：`<html data-theme>` 为 light 或 dark 时照它，没有时按 prefers-color-scheme（style.css）。 */
export function applyTheme(theme: Theme): void {
  if (theme === "system") delete document.documentElement.dataset["theme"];
  else document.documentElement.dataset["theme"] = theme;
}

function TopBar({ screen }: { screen: Screen }) {
  const s = useStore(settings);
  const l = useStore(login);
  const { prefixes } = useStore(gates);
  const [tokenFocused, setTokenFocused] = useState(false);
  // 正在显示的那一屏结果区有口令入口时，「口令无效或未填写」写在入口旁，这里只标出口令框（TOKEN-401）
  const hint = s.tokenHint === "invalid" && gateShown(prefixes, screen) ? null : s.tokenHint;
  return (
    <header className="topbar">
      <span className="brand">
        <BrandMark />
        Amberlog
      </span>
      <nav aria-label="屏">
        {SCREENS.map((x) => (
          <button key={x.id} type="button" data-screen={x.id} aria-current={screen === x.id ? "page" : undefined} onClick={() => setScreen(x.id)}>
            {x.label}
          </button>
        ))}
      </nav>
      <span className="spacer" />
      <div className="topbar__tools">
        <ThemeSwitch theme={s.theme} />
        <HelpMenu screen={screen} />
      </div>
      <div className="topbar__identity">
        <span className="token-box">
          <KeyIcon />
          <Input
            id="token"
            type="password"
            autoComplete="off"
            aria-label="访问口令"
            placeholder="访问口令"
            className={s.tokenHint === "invalid" ? "invalid" : undefined}
            aria-invalid={s.tokenHint === "invalid"}
            aria-describedby={[tokenFocused ? "token-note" : "", hint !== null ? "token-hint" : ""].filter(Boolean).join(" ") || undefined}
            value={s.token}
            onInput={(e) => setToken(e.currentTarget.value)}
            onFocus={() => setTokenFocused(true)}
            onBlur={() => {
              setTokenFocused(false);
              confirmToken();
            }}
            onKeyDown={(e) => {
              if (e.key === "Enter") confirmToken();
              // 口令说明与其他弹层同一关法：Esc 收起（焦点本来就在口令框里）
              else if (e.key === "Escape") setTokenFocused(false);
            }}
          />
          {tokenFocused && (
            <span className="pop token-note" id="token-note" role="note">
              只保存在本标签页，关闭即清除
            </span>
          )}
        </span>
        {l.config !== null && (
          <button type="button" id="login" onClick={clickLogin}>
            登录
          </button>
        )}
        {hint !== null && (
          <span className="hint" id="token-hint">
            {TOKEN_HINTS[hint]}
          </span>
        )}
      </div>
    </header>
  );
}

export function App() {
  const { path, url, route } = useLocation();
  const screen = screenFromPath(path);
  // URL 驱动可见屏幕；现有跨屏入口仍通过 setScreen 触发导航。
  // 三屏实例始终保留，路由切换只改变 hidden，不触发查询或重置草稿与结果。
  useLayoutEffect(() => {
    if (settings.get().screen !== screen) settings.set({ screen });
    return settings.subscribe(() => {
      const next = settings.get().screen;
      // 切屏：地址改为那一屏的屏地址后接它的视图，新增一个浏览历史条目（REQ-AMB-UI-CONSOLE-V17-SWITCH）
      if (next !== screen) route(urlOf(next));
    });
  }, [screen, route]);
  // 视图进地址（VIEW-PARAMS）与后退、前进时按地址还原（HISTORY-NAV、VIEW-RESTORE）；页面加载时的还原由各屏挂载时做
  // （`route` 随地址变成新的函数：改地址的办法每次渲染都换上最新的，后退、前进的监听只挂一次）
  setNavigator(route);
  useLayoutEffect(() => {
    const onPop = (): void => restoreView(true);
    addEventListener("popstate", onPop);
    return () => removeEventListener("popstate", onPop);
  }, []);
  // 标签页标题写当前的视图：屏名、数据集、时间范围（shell/title.ts，从地址的查询串算）
  useEffect(() => {
    document.title = titleOf(screen, new URLSearchParams(location.search));
  }, [screen, url]);
  return (
    <div className="app-shell app-shell--fill">
      <TopBar screen={screen} />
      <main>
        <SearchScreen hidden={screen !== "search"} />
        <LedgerScreen hidden={screen !== "ledger"} />
        <ReconScreen hidden={screen !== "recon"} />
      </main>
    </div>
  );
}
