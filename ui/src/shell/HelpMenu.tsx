// 顶栏「帮助」菜单：一个问号图标，点开列出帮助类入口：检索屏的「使用指引」（REQ-AMB-UI-SEARCH-V15-GUIDE，只在检索屏
// 显示时出现）与「关于」（REQ-AMB-UI-CONSOLE-V17-ABOUT-ENTRY，三屏都有）。菜单的开合不发请求；版本请求只在点「关于」时发。

import { useLayoutEffect, useRef, useState } from "preact/hooks";
import { HelpIcon } from "../components/ui/icons.tsx";
import { About } from "./About.tsx";
import { openGuide } from "./guide.ts";
import { Keys } from "./Keys.tsx";
import { usePopover } from "./Popover.tsx";
import type { Screen } from "./settings.ts";

interface Item {
  id: string;
  className?: string;
  label: string;
  select: () => void;
}

export function HelpMenu({ screen }: { screen: Screen }) {
  // 记下菜单在哪一屏打开：切到别的屏即视为收起。不用切屏后的副作用去收起——副作用延后执行，会把切屏后
  // 马上打开的菜单又关掉。
  const [openOn, setOpenOn] = useState<Screen | null>(null);
  const open = openOn === screen;
  const setOpen = (v: boolean): void => setOpenOn(v ? screen : null);
  const [about, setAbout] = useState(false);
  const [keys, setKeys] = useState(false);
  const root = useRef<HTMLSpanElement>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const list = useRef<HTMLDivElement>(null);

  const items: Item[] = [];
  if (screen === "search") items.push({ id: "help-guide", className: "guide-entry", label: "使用指引", select: openGuide });
  items.push({ id: "help-keys", label: "快捷键", select: () => setKeys(true) });
  items.push({ id: "help-about", label: "关于", select: () => setAbout(true) });

  const close = (refocus: boolean): void => {
    setOpen(false);
    if (refocus) trigger.current?.focus({ preventScroll: true });
  };

  // 关法同其他弹层（Popover.tsx）：Esc、点之外、再点问号
  usePopover({ open, onClose: () => setOpenOn(null), trigger, panel: list });

  // 打开时焦点落到第一项（布局副作用：赶在可能紧跟着的 Esc 之前，免得关上之后才去聚焦已不在的项）
  useLayoutEffect(() => {
    if (open) root.current?.querySelector<HTMLElement>("[role=menuitem]")?.focus({ preventScroll: true });
  }, [open]);

  const onKey = (e: KeyboardEvent): void => {
    const step = e.key === "ArrowDown" ? 1 : e.key === "ArrowUp" ? -1 : 0;
    if (step === 0) return;
    e.preventDefault();
    const all = [...(root.current?.querySelectorAll<HTMLElement>("[role=menuitem]") ?? [])];
    const at = all.indexOf(document.activeElement as HTMLElement);
    all[(at + step + all.length) % all.length]?.focus();
  };

  return (
    <span class="help-menu" ref={root} onKeyDown={onKey}>
      <button
        ref={trigger}
        type="button"
        id="help"
        class="icon-button help-menu__trigger"
        aria-label="帮助"
        data-tip="帮助"
        aria-haspopup="menu"
        aria-expanded={open || about || keys}
        aria-controls={open ? "help-menu" : undefined}
        onClick={() => {
          // 「关于」「快捷键」开着时再点问号：关掉它
          if (about) setAbout(false);
          else if (keys) setKeys(false);
          else setOpen(!open);
        }}
      >
        <HelpIcon />
      </button>
      {open && (
        <div ref={list} class="pop help-menu__list" id="help-menu" role="menu" aria-label="帮助">
          {items.map((it) => (
            <button
              key={it.id}
              type="button"
              role="menuitem"
              id={it.id}
              class={it.className}
              tabIndex={-1}
              onClick={() => {
                // 先把焦点还给菜单按钮，指引关闭时焦点回到这里
                close(true);
                it.select();
              }}
            >
              {it.label}
            </button>
          ))}
        </div>
      )}
      {about && (
        <About trigger={trigger} onClose={() => setAbout(false)} />
      )}
      {keys && <Keys trigger={trigger} onClose={() => setKeys(false)} />}
    </span>
  );
}
