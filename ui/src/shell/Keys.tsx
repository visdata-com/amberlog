// 「快捷键」面板（REQ-AMB-UI-CONSOLE-V17-KEYS-LIST）：从顶栏的「帮助」菜单打开，与「关于」在同一处。列出各快捷键与作用；
// 打开与关闭不发请求、不改各屏的内容；按 Esc 或点之外关闭（Popover.tsx），关闭后焦点回到问号。

import type { RefObject } from "preact";
import { useLayoutEffect, useRef } from "preact/hooks";
import { PopClose, usePopover } from "./Popover.tsx";

/** macOS 上写 ⌘，其余写 Ctrl。 */
const MOD = typeof navigator !== "undefined" && /Mac|iPhone|iPad/.test(navigator.platform) ? "⌘" : "Ctrl";

/** 各快捷键与作用（REQ-AMB-UI-SEARCH-V15-KEYS、UNDO；Esc 关闭详情与弹层）。 */
export const KEYS: readonly { keys: string; what: string }[] = [
  { keys: "/", what: "到条件框（检索屏，焦点不在输入框中时）" },
  { keys: "回车", what: "条件框里有草稿时加入条件，不查询" },
  { keys: "回车", what: "条件框里没有文字时同点「查询」；在结果表的一行上打开它的详情" },
  { keys: MOD + "+Enter", what: "在 SQL 文本里同点「查询」" },
  { keys: "Backspace", what: "条件框里没有文字时删除最后一个条件" },
  { keys: MOD + "+Z", what: "条件框里没有文字时撤销刚才的删除、清空或恢复" },
  { keys: "↓", what: "输入提示关着时从条件框到结果表的第一行；在结果表里到下一行" },
  { keys: "↑", what: "在结果表里到上一行；在第一行回到条件框" },
  { keys: "↓ ↑ 回车", what: "输入提示开着时在提示项间移动、选定" },
  { keys: "Esc", what: "关闭输入提示、详情与弹层" },
];

export function Keys({ trigger, onClose }: { trigger: RefObject<HTMLElement | null>; onClose: () => void }) {
  const panel = useRef<HTMLDivElement>(null);
  usePopover({ open: true, onClose, trigger, panel });
  useLayoutEffect(() => {
    panel.current?.querySelector<HTMLElement>(".pop__close")?.focus({ preventScroll: true });
  }, []);
  return (
    <div ref={panel} class="pop about keys" id="keys" role="dialog" aria-label="快捷键">
      <div class="about__heading">
        <span class="keys__title">快捷键</span>
        <PopClose
          id="keys-close"
          label="关闭快捷键"
          onClick={() => {
            onClose();
            trigger.current?.focus({ preventScroll: true });
          }}
        />
      </div>
      <dl class="keys__list" id="keys-list">
        {KEYS.map((k) => (
          <div class="keys__item">
            <dt>
              <kbd>{k.keys}</kbd>
            </dt>
            <dd>{k.what}</dd>
          </div>
        ))}
      </dl>
    </div>
  );
}
