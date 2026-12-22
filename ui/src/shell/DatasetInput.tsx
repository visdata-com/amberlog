// 数据集输入框：统一候选列表、无浏览器自动填充和键盘提交行为。分两块：点输入区是编辑，候选按输入框里的文字筛选；点右侧的
// 下拉按钮列出完整的候选，不按框里的文字筛选，再点一次收起（布局属 REQ-AMB-UI-CONSOLE-V17-FREEDOM 的自由范围）。

import type { JSX } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import { CheckIcon } from "../components/ui/icons.tsx";

export interface DatasetInputProps {
  id: string;
  listId: string;
  value: string;
  options: readonly string[];
  placeholder?: string;
  onInput: (value: string, inputType: string | undefined) => void;
  onBlur?: (value: string) => void;
  onEnter?: (value: string) => void;
  /** 标出输入框（当前数据集不存在，REQ-AMB-UI-CONSOLE-V17-NO-DATASET）。 */
  invalid?: boolean;
}

export function DatasetInput({ id, listId, value, options, placeholder = "输入或选择数据集", onInput, onBlur, onEnter, invalid = false }: DatasetInputProps): JSX.Element {
  const rootRef = useRef<HTMLDivElement>(null);
  const inputRef = useRef<HTMLInputElement>(null);
  const [open, setOpen] = useState(false);
  /** 由下拉按钮打开：列出完整的候选，不筛选。 */
  const [full, setFull] = useState(false);
  /**
   * 键盘选中的候选，连同它所属的输入值一起存；渲染时值变了就当第 0 项。不用 effect 在绘制后归零——输入之后紧接着按 ↓，
   * effect 会在按键之后才执行，把刚移动的选中项又拨回第 0 项。
   */
  const [activeFor, setActiveFor] = useState({ value, index: 0 });
  const activeIndex = activeFor.value === value ? activeFor.index : 0;
  const setActiveIndex = (index: number | ((i: number) => number)): void =>
    setActiveFor((a) => {
      const base = a.value === value ? a.index : 0;
      return { value, index: typeof index === "function" ? index(base) : index };
    });
  /** 选定一项后把焦点还给输入框时，不因获得焦点再打开列表。 */
  const quiet = useRef(false);
  const needle = full ? "" : value.trim().toLowerCase();
  const matches = options.filter((option) => needle === "" || option.toLowerCase().includes(needle));
  const visible = matches.slice(0, 200);
  const listboxId = id + "-listbox";

  useEffect(() => {
    if (!open) return undefined;
    const close = (event: MouseEvent): void => {
      if (!rootRef.current?.contains(event.target as Node)) setOpen(false);
    };
    document.addEventListener("mousedown", close);
    return () => document.removeEventListener("mousedown", close);
  }, [open]);

  const choose = (option: string): void => {
    onInput(option, "insertReplacementText");
    setOpen(false);
    setFull(false);
    quiet.current = true;
    inputRef.current?.focus();
    quiet.current = false;
  };

  /** 进入编辑：候选按框里的文字筛选。 */
  const edit = (): void => {
    if (quiet.current) return;
    setFull(false);
    setOpen(options.some((option) => value.trim() === "" || option.toLowerCase().includes(value.trim().toLowerCase())));
  };

  const onKeyDown = (event: KeyboardEvent): void => {
    switch (event.key) {
      case "ArrowDown":
        if (visible.length === 0) return;
        event.preventDefault();
        setOpen(true);
        setActiveIndex((index) => Math.min(index + 1, visible.length - 1));
        break;
      case "ArrowUp":
        if (visible.length === 0) return;
        event.preventDefault();
        setOpen(true);
        setActiveIndex((index) => Math.max(index - 1, 0));
        break;
      case "Enter":
        if (open && visible[activeIndex] !== undefined) {
          event.preventDefault();
          choose(visible[activeIndex]);
        } else if (onEnter !== undefined) {
          onEnter(inputRef.current?.value ?? value);
        }
        break;
      case "Escape":
        if (open) {
          event.preventDefault();
          setOpen(false);
        }
        break;
      case "Tab":
        setOpen(false);
        break;
    }
  };

  return (
    <div ref={rootRef} class="dataset-input custom-select">
      <input
        ref={inputRef}
        id={id}
        class="dataset-input__input"
        autocomplete="off"
        placeholder={placeholder}
        aria-label="数据集"
        aria-invalid={invalid}
        role="combobox"
        aria-autocomplete="list"
        aria-expanded={open}
        aria-controls={listboxId}
        aria-activedescendant={open && visible[activeIndex] !== undefined ? `${id}-option-${activeIndex}` : undefined}
        value={value}
        onFocus={edit}
        onClick={edit}
        onInput={(event) => {
          onInput(event.currentTarget.value, (event as InputEvent).inputType);
          setFull(false);
          setOpen(true);
        }}
        onBlur={onBlur === undefined ? undefined : (event) => onBlur(event.currentTarget.value)}
        onKeyDown={onKeyDown}
      />
      <button
        type="button"
        class="dataset-input__toggle"
        id={id + "-toggle"}
        tabIndex={-1}
        aria-label="列出全部数据集"
        data-tip="列出全部数据集"
        aria-expanded={open && full}
        aria-controls={listboxId}
        onMouseDown={(event) => event.preventDefault()}
        onClick={() => {
          if (open && full) {
            setOpen(false);
            setFull(false);
          } else {
            setFull(true);
            setActiveIndex(0);
            setOpen(options.length > 0);
          }
        }}
      >
        <span class="custom-select__chevron" aria-hidden="true" />
      </button>
      {open && visible.length > 0 && (
        <div id={listboxId} class="custom-select__menu dataset-input__menu" role="listbox" aria-label="数据集候选">
          {visible.map((option, index) => (
            <div
              id={`${id}-option-${index}`}
              class="custom-select__option"
              role="option"
              aria-selected={option === value}
              data-active={index === activeIndex}
              onMouseDown={(event) => event.preventDefault()}
              onClick={() => choose(option)}
            >
              <span>{option}</span>
              {option === value && <span class="custom-select__check" aria-hidden="true"><CheckIcon /></span>}
            </div>
          ))}
        </div>
      )}
      <datalist id={listId} hidden>
        {options.map((option) => (
          <option value={option} />
        ))}
      </datalist>
    </div>
  );
}
