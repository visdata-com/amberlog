// 弹层的公共做法（设计规范第 3.3 节）：耗时与扫描量、查询历史、帮助菜单、「关于」、时间范围弹层、口令说明都用它。
// 关法只有一种：按 Esc、点弹层与触发处之外、再点一次触发处，都关闭；Esc 关闭后焦点回到触发处，点在空白处关闭时也回到触发处
// （点在别的可聚焦控件上时焦点随它去）。样子只有一种：样式类 `pop`（同一阴影、同一圆角），关闭按钮只有 × 图标（PopClose）。
// 弹层开着时，触发处的悬停提示不再显示（style.css：带 `aria-expanded="true"` 的 `[data-tip]`）。

import type { RefObject } from "preact";
import { useLayoutEffect, useRef } from "preact/hooks";
import { CloseIcon } from "../components/ui/icons.tsx";

export interface PopoverOptions {
  open: boolean;
  /** 关闭弹层（只改状态；焦点由这里处理）。 */
  onClose: () => void;
  /** 触发处：点它由调用处自己切换开合，这里不当作「之外」。关闭后焦点回到这里。 */
  trigger: RefObject<HTMLElement | null>;
  /** 弹层本身。 */
  panel: RefObject<HTMLElement | null>;
  /** 为真时这一次 Esc 留给弹层里的控件（如时区下拉开着时先收起下拉）。 */
  holdEscape?: () => boolean;
}

/** 正开着的弹层，后开的在后：Esc 只关最上面的一个。 */
const stack: symbol[] = [];

export function usePopover({ open, onClose, trigger, panel, holdEscape }: PopoverOptions): void {
  const latest = useRef({ onClose, holdEscape });
  latest.current = { onClose, holdEscape };
  // 布局副作用：弹层一画出来就挂上关法（普通副作用要等下一帧，这期间按的 Esc 会漏掉）
  useLayoutEffect(() => {
    if (!open) return undefined;
    const me = Symbol("popover");
    stack.push(me);
    const refocus = (): void => trigger.current?.focus({ preventScroll: true });
    const outside = (e: PointerEvent): void => {
      const t = e.target;
      if (!(t instanceof Node) || panel.current?.contains(t) === true || trigger.current?.contains(t) === true) return;
      // 别处的触发处（带 aria-controls 指向这个弹层，如出处里的时区名）也不算「之外」：由它自己切换开合
      const pid = panel.current?.id;
      if (pid && t instanceof Element && t.closest('[aria-controls="' + pid + '"]') !== null) return;
      latest.current.onClose();
      requestAnimationFrame(() => {
        const a = document.activeElement;
        if (a === null || a === document.body) refocus();
      });
    };
    const escape = (e: KeyboardEvent): void => {
      if (e.key !== "Escape" || e.isComposing || stack[stack.length - 1] !== me) return;
      if (latest.current.holdEscape?.() === true) return;
      e.preventDefault();
      e.stopImmediatePropagation();
      latest.current.onClose();
      refocus();
    };
    document.addEventListener("pointerdown", outside, true);
    document.addEventListener("keydown", escape, true);
    return () => {
      const i = stack.indexOf(me);
      if (i >= 0) stack.splice(i, 1);
      document.removeEventListener("pointerdown", outside, true);
      document.removeEventListener("keydown", escape, true);
    };
  }, [open]);
}

/** 弹层的关闭按钮：只有 × 图标，名字写明关的是什么。 */
export function PopClose({ id, label, onClick }: { id?: string; label: string; onClick: () => void }) {
  return (
    <button type="button" class="ib pop__close" id={id} aria-label={label} data-tip="关闭" onClick={onClick}>
      <CloseIcon />
    </button>
  );
}
