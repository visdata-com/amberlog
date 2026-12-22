// 口令入口（REQ-AMB-UI-CONSOLE-V17-TOKEN-GATE）：某屏的结果请求得到 401 时显示在该屏结果区。它与顶栏的口令输入框是同一个值的
// 另一处呈现：说明同样只在获得焦点期间显示（TOKEN-INPUT），口令同样只存会话存储（TOKEN-STORAGE）。在其中回车或点「进入」
// 而内容与此前不同时按口令被修改处理，正在显示的那一屏随即重查（TOKEN-RETRY，见 requests.ts 的 useTokenRetry）。
// 正在显示的那一屏有口令入口时，「口令无效或未填写」只写在口令入口的输入框旁，顶栏的口令框只标出（TOKEN-401）：
// 各屏的口令入口挂载时登记在 `gates` 里，顶栏据此决定那句话写不写在自己旁边。

import { useLayoutEffect, useState } from "preact/hooks";
import { Button } from "../components/ui/Button.tsx";
import { Input } from "../components/ui/Input.tsx";
import { createStore, useStore } from "../lib/store.ts";
import { focusAfterVanish, resultStackOf } from "./focus.ts";
import { confirmToken, setToken, settings, type Screen } from "./settings.ts";

/** 「口令无效或未填写」（TOKEN-401）。 */
export const TOKEN_INVALID = "口令无效或未填写";

/** 此刻显示着口令入口的各屏（按屏的 id 前缀：`s` 检索、`l` 台账、`r` 对账）。 */
export const gates = createStore({ prefixes: [] as readonly string[] });

const PREFIX: Record<Screen, string> = { search: "s", ledger: "l", recon: "r" };

/** 屏 `screen` 的结果区此刻显示着口令入口。 */
export const gateShown = (prefixes: readonly string[], screen: Screen): boolean => prefixes.includes(PREFIX[screen]);

export function TokenGate({ prefix }: { prefix: string }) {
  const { token, tokenHint } = useStore(settings);
  const [focused, setFocused] = useState(false);
  const id = prefix + "-gate";
  // 布局副作用：入口一画出来就登记，顶栏在同一次更新里就不再写那句话（普通副作用要等画完，中间有一帧两处都写）
  useLayoutEffect(() => {
    gates.set((g) => ({ prefixes: [...g.prefixes, prefix] }));
    return () => gates.set((g) => ({ prefixes: g.prefixes.filter((p) => p !== prefix) }));
  }, [prefix]);
  const invalid = tokenHint === "invalid";
  return (
    <form
      class="gate"
      id={id}
      onSubmit={(e) => {
        e.preventDefault();
        // 口令改了，入口随即让位给重查：焦点落在结果区（设计规范第 4.13 节）；没改时入口留着，焦点不动
        focusAfterVanish(e.currentTarget, resultStackOf(e.currentTarget));
        confirmToken();
      }}
    >
      <h2 id={id + "-title"}>输入访问口令</h2>
      <div class="gate__row">
        <Input
          id={id + "-token"}
          type="password"
          autoComplete="off"
          aria-labelledby={id + "-title"}
          aria-invalid={invalid}
          aria-describedby={[focused ? id + "-note" : "", invalid ? id + "-hint" : ""].filter(Boolean).join(" ") || undefined}
          value={token}
          onInput={(e) => setToken(e.currentTarget.value)}
          onFocus={() => setFocused(true)}
          onBlur={() => setFocused(false)}
        />
        {/* 入口里唯一的操作，位置已说明它是要按的：普通按钮（设计规范第 3.1 节） */}
        <Button type="submit" id={id + "-enter"}>
          进入
        </Button>
      </div>
      {/* 说明的位置常在，文字只在口令框获得焦点期间显示：出现与消失不推动版面；口令无效的提示写在同一位置之前 */}
      <p class="gate__note">
        {invalid && (
          <span class="gate__hint" id={id + "-hint"} role="alert">
            {TOKEN_INVALID}
          </span>
        )}
        {focused && <span id={id + "-note"}>只保存在本标签页，关闭即清除</span>}
      </p>
    </form>
  );
}
