// 说明提示（REQ-AMB-UI-CONSOLE-V17-EXPLAIN）：附在一个词、标签或列头上的一段说明。元素可获得键盘焦点；鼠标悬停、或以键盘把焦点
// 移到它上时显示说明，移开即消失（不常显，平时不占位置）；说明同时是该元素的可访问描述（`aria-describedby`），读屏可读到。
// 说明画在固定定位的浮层里，不被表格等滚动区域裁掉；放不下时画在元素上方。

import type { ComponentChildren } from "preact";
import { useMemo, useRef, useState } from "preact/hooks";

let seq = 0;

export interface ExplainProps {
  /** 说明的文字。 */
  text: string;
  children: ComponentChildren;
  /** 元素另带的样式类。 */
  class?: string;
  id?: string;
  /** 另加在元素上的数据属性（测试与样式用）。 */
  data?: Record<string, string>;
}

/** 浮层与元素的间距、浮层的最大宽度（像素）。 */
const GAP = 6;
const WIDTH = 320;

export function Explain({ text, children, class: cls, id, data = {} }: ExplainProps) {
  const ref = useRef<HTMLSpanElement>(null);
  const tipId = useMemo(() => "explain-" + ++seq, []);
  const [at, setAt] = useState<{ left: number; top: number; above: boolean } | null>(null);
  const show = (): void => {
    const r = ref.current?.getBoundingClientRect();
    if (r === undefined) return;
    const above = r.bottom + GAP + 64 > innerHeight;
    setAt({ left: Math.max(GAP, Math.min(r.left, innerWidth - WIDTH - GAP)), top: above ? r.top - GAP : r.bottom + GAP, above });
  };
  const hide = (): void => setAt(null);
  const dataAttrs = Object.fromEntries(Object.entries(data).map(([k, v]) => ["data-" + k, v]));
  return (
    <span
      ref={ref}
      id={id}
      class={cls === undefined ? "explain" : "explain " + cls}
      tabIndex={0}
      aria-describedby={tipId}
      data-explain=""
      {...dataAttrs}
      onMouseEnter={show}
      onMouseLeave={() => {
        if (document.activeElement !== ref.current) hide();
      }}
      onFocus={show}
      onBlur={hide}
      onKeyDown={(e) => {
        if (e.key === "Escape" && at !== null) {
          e.stopPropagation();
          hide();
        }
      }}
    >
      {children}
      <span
        id={tipId}
        role="tooltip"
        class={at?.above === true ? "explain__tip above" : "explain__tip"}
        hidden={at === null}
        style={at === null ? undefined : { left: at.left + "px", top: at.top + "px" }}
      >
        {text}
      </span>
    </span>
  );
}
