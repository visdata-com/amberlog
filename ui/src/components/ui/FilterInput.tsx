// 筛选框：按文字收窄一张列表的输入框，只改显示，不发请求。框里有文字时，框内右端给「清空筛选」按钮，
// 点后清空文字、焦点回到框里；按钮不在 Tab 顺序里（键盘照常在框里删文字）。
// 用在字段栏（REQ-AMB-UI-SEARCH-V15-FIELDS-FILTER）与详情字段页（REQ-AMB-UI-SEARCH-V15-DETAIL-GROUPS）；
// 清空按钮是块未规定的控件（REQ-AMB-UI-CONSOLE-V17-FREEDOM）。

import { useRef } from "preact/hooks";
import { RemoveIcon } from "./icons.tsx";
import "./filter-input.css";

export type FilterInputProps = {
  id: string;
  inputClass?: string;
  label: string;
  placeholder: string;
  value: string;
  spellcheck?: boolean;
  onValue: (value: string) => void;
};

export function FilterInput(p: FilterInputProps) {
  const ref = useRef<HTMLInputElement>(null);
  const hasValue = p.value !== "";
  return (
    <span className={hasValue ? "filter-input has-value" : "filter-input"}>
      <input
        ref={ref}
        id={p.id}
        className={p.inputClass}
        autocomplete="off"
        spellcheck={p.spellcheck}
        aria-label={p.label}
        placeholder={p.placeholder}
        value={p.value}
        onInput={(e) => p.onValue(e.currentTarget.value)}
      />
      {hasValue && (
        <button
          type="button"
          className="filter-clear"
          tabIndex={-1}
          aria-label="清空筛选"
          data-tip="清空筛选"
          // 按下时不让框失去焦点；点后按钮随即卸载，焦点留在框里（设计规范 4.13）
          onMouseDown={(e) => e.preventDefault()}
          onClick={() => {
            p.onValue("");
            ref.current?.focus();
          }}
        >
          <RemoveIcon />
        </button>
      )}
    </span>
  );
}
