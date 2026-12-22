// 检索屏的查询栏与条件框（REQ-AMB-UI-SEARCH-V15-MODES、FIELD-COND、TEXT-COND、COND-REMOVE、STAGED、INPUT-HINTS、TO-SQL、TO-COND）：
// 一行从左到右就是一次查询：先定范围（数据集、时间范围），再筛选（条件或 SQL），再执行（「查询」）；与对账屏的顺序一致。
// 条件模式下每个条件是一个胶囊，SQL 模式下换成 SQL 文本框；模式切换修饰的是条件框，收在条件框右端。
// 在条件框里加入或删除条件只暂存，点「查询」（或空框回车）才生效（REQ-AMB-UI-SEARCH-V15-STAGED）；未生效时「查询」旁有标记。

import { Input } from "../../components/ui/Input.tsx";
import type { ComponentChildren as ReactNode, TargetedKeyboardEvent as KeyboardEvent } from "preact";
import { useState } from "preact/hooks";
import { RemoveIcon } from "../../components/ui/icons.tsx";
import { focusAfterVanish } from "../../shell/focus.ts";
import { SqlHighlight } from "./SqlHighlight.tsx";
import type { ValueRow } from "./FieldsBar.tsx";
import { conditionDraft, conditionHints, type ConditionHint } from "./conditionInput.ts";
import type { Condition } from "./sql.ts";

export interface Chip {
  id: number;
  cond: Condition;
}

export function chipText(c: Condition): string {
  if (c.kind === "text") return "全文 " + c.text;
  return c.op === "IS NULL" || c.op === "IS NOT NULL" ? c.field + " " + c.op : c.field + " " + c.op + " " + c.value;
}

export interface CondBoxProps {
  /** 条件框之前的控件（数据集、时间范围）。 */
  leading?: ReactNode;
  /** 条件框之后的控件（「查询」，以及针对整条查询的入口：查询历史、使用指引）。 */
  trailing?: ReactNode;
  mode: "cond" | "sql";
  chips: readonly Chip[];
  columns: readonly string[];
  /** 点进空的条件框时列出的字段名，先后同字段栏（有值的在前）。 */
  emptyNames: readonly string[];
  /** 字段栏已为该字段列出的取值（取值尚未收起时），没有时为 null。 */
  valuesOf: (field: string) => readonly ValueRow[] | null;
  input: string;
  error: string | null;
  onInput: (text: string) => void;
  onError: (error: string) => void;
  sql: string;
  confirming: boolean;
  onAdd: (c: Condition) => void;
  onRemove: (id: number) => void;
  /** 空框按 Backspace 删最后一个条件（KEYS；之后给「撤销」）。 */
  onBackspace: (id: number) => void;
  onMode: (m: "cond" | "sql") => void;
  onSql: (text: string, cursor: number) => void;
  onCursor: (cursor: number) => void;
  onConfirm: (discard: boolean) => void;
  /** 同点「查询」：条件框中没有文字时回车，SQL 文本中按 Ctrl+Enter 或 ⌘+Enter（KEYS）。 */
  onSubmit: () => void;
  /** 条件框中没有文字时按 Ctrl+Z（macOS 另认 ⌘+Z）：有「撤销」时同点它，返回是否撤销了（UNDO）。 */
  onUndo: () => boolean;
  /** 标出条件框或 SQL 文本框：检索请求得到写法有误的应答（SQL-ERROR）。 */
  invalid: boolean;
  /** 输入提示没有显示时按 ↓：焦点到结果表的第一行，返回是否移过去了（结果表没有行时为假，KEYS）。 */
  onToResults: () => boolean;
  /** 一时出现的就地操作（条件框的「撤销」）：与草稿的提示、切回的两个出口一起贴着条件框下沿浮出。 */
  floating?: ReactNode;
}

export function CondBox(p: CondBoxProps) {
  const input = p.input;
  const [open, setOpen] = useState(false);
  const [pick, setPick] = useState(-1);
  const hints = open && p.mode === "cond" ? conditionHints(input, p.columns, p.valuesOf, p.emptyNames) : [];
  const guidance = open && hints.length === 0 && p.error === null ? conditionDraft(input).error : null;

  const commit = (c: Condition | null): void => {
    if (c === null) return;
    p.onAdd(c);
    p.onInput("");
    setOpen(false);
    setPick(-1);
  };
  const choose = (h: ConditionHint): void => {
    if ("condition" in h) commit(h.condition);
    else {
      // 空值运算不再需要额外输入，选择后直接添加。
      const draft = conditionDraft(h.fill);
      if (h.kind === "op" && draft.condition?.kind === "field") commit(draft.condition);
      else p.onInput(h.fill);
      setPick(-1);
    }
  };
  const onKey = (e: KeyboardEvent<HTMLInputElement>): void => {
    if (e.isComposing || e.keyCode === 229) return;
    // 输入提示没有显示、结果表有行时按 ↓：到结果表的第一行（REQ-AMB-UI-SEARCH-V15-KEYS）
    if (e.key === "ArrowDown" && hints.length === 0 && !e.altKey && !e.ctrlKey && !e.metaKey && p.onToResults()) {
      e.preventDefault();
      setOpen(false);
      return;
    }
    if (!open && (e.key === "ArrowDown" || e.key === "ArrowUp")) {
      const available = conditionHints(input, p.columns, p.valuesOf, p.emptyNames);
      if (available.length > 0) {
        e.preventDefault();
        setOpen(true);
        setPick(e.key === "ArrowDown" ? 0 : available.length - 1);
      }
      return;
    }
    if (e.key === "ArrowDown" && hints.length > 0) {
      e.preventDefault();
      setPick((pick + 1) % hints.length);
    } else if (e.key === "ArrowUp" && hints.length > 0) {
      e.preventDefault();
      setPick(pick <= 0 ? hints.length - 1 : pick - 1);
    } else if (e.key === "Escape") {
      setOpen(false);
    } else if (e.key === "Enter") {
      e.preventDefault();
      const h = hints[pick];
      if (h !== undefined) choose(h);
      else if (input.trim() === "") p.onSubmit();
      else {
        const draft = conditionDraft(input);
        if (draft.error !== null) p.onError(draft.error);
        else commit(draft.condition);
      }
    } else if (e.key === "Backspace" && input === "" && p.chips.length > 0) {
      p.onBackspace(p.chips[p.chips.length - 1]!.id);
    } else if ((e.key === "z" || e.key === "Z") && (e.ctrlKey || e.metaKey) && !e.shiftKey && !e.altKey && input === "") {
      if (p.onUndo()) e.preventDefault();
    }
  };
  const floats: ReactNode[] = [];
  if (p.mode === "cond" && p.error !== null) floats.push(<span key="error" className="cond-error" id="s-cond-error" role="alert">{p.error}</span>);
  if (p.mode === "cond" && guidance !== null) floats.push(<span key="guide" className="cond-guide" id="s-cond-guide">{guidance}</span>);
  if (p.confirming) {
    floats.push(
      <div key="confirm" className="confirm" id="s-confirm" role="group" aria-label="切回条件前确认">
        <button
          type="button"
          id="s-confirm-discard"
          onClick={(e) => {
            // 两个出口随即消失：焦点去切回后的条件框，或留在 SQL 文本框（设计规范第 4.13 节）
            focusAfterVanish(e.currentTarget, () => document.getElementById("s-cond-input"));
            p.onConfirm(true);
          }}
        >
          放弃修改并切回
        </button>
        <button
          type="button"
          id="s-confirm-stay"
          onClick={(e) => {
            focusAfterVanish(e.currentTarget, () => document.getElementById("s-sql"));
            p.onConfirm(false);
          }}
        >
          留在 SQL
        </button>
      </div>,
    );
  }
  if (p.floating !== undefined && p.floating !== null && p.floating !== false) floats.push(p.floating);
  return (
    <div className="condbox">
      <div className="query-bar">
        {p.leading}
        <div className={(p.mode === "cond" && p.error !== null) || p.invalid ? "query-box invalid" : "query-box"}>
          {p.mode === "cond" ? (
            <div className={p.error === null ? "chips" : "chips invalid"} id="s-conds">
              {p.chips.map((c) => (
                <span key={c.id} className="chip">
                  <span className="chip-text" data-verbatim title={chipText(c.cond)}>{chipText(c.cond)}</span>
                  <button type="button" className="chip-remove" aria-label="删除条件" data-tip="删除条件" onClick={() => p.onRemove(c.id)}>
                    <RemoveIcon />
                  </button>
                </span>
              ))}
              <span className="cond-input">
                <Input
                  variant="embedded"
                  id="s-cond-input"
                  autoComplete="off"
                  spellcheck={false}
                  aria-label="条件"
                  role="combobox"
                  aria-autocomplete="list"
                  aria-expanded={hints.length > 0}
                  aria-controls={hints.length > 0 ? "s-hints" : undefined}
                  aria-activedescendant={hints[pick] !== undefined ? "s-hint-" + pick : undefined}
                  aria-invalid={p.error !== null || p.invalid}
                  aria-describedby={p.error !== null ? "s-cond-error" : guidance !== null ? "s-cond-guide" : undefined}
                  placeholder={p.chips.length === 0 ? "关键词，或 字段 = 值。按 / 到这里" : "再加一个条件"}
                  value={input}
                  onInput={(e) => {
                    p.onInput(e.currentTarget.value);
                    setOpen(true);
                    setPick(-1);
                  }}
                  onFocus={() => {
                    setOpen(true);
                    setPick(-1);
                  }}
                  // 焦点已在框中时再点一次：提示重新出现（加入条件之后它是关着的）
                  onClick={() => {
                    if (!open) {
                      setOpen(true);
                      setPick(-1);
                    }
                  }}
                  onBlur={() => setOpen(false)}
                  onKeyDown={onKey}
                />
                {hints.length > 0 && (
                  // 提示列表可滚动，浏览器会把它当作 Tab 的一站；它随条件框失去焦点而消失，焦点就掉到页面外。不让它进 Tab 序列
                  <ul className="hints" id="s-hints" role="listbox" tabIndex={-1}>
                    {hints.map((h, i) => (
                      <li
                        key={h.kind + ":" + h.text}
                        id={"s-hint-" + i}
                        role="option"
                        aria-selected={i === pick}
                        className={h.kind}
                        data-verbatim={h.kind === "field" || h.kind === "value"}
                        // mousedown 先于输入框的 blur：在这里选，免得提示先被收起
                        onMouseDown={(e) => {
                          e.preventDefault();
                          choose(h);
                        }}
                      >
                        {h.text}
                      </li>
                    ))}
                  </ul>
                )}
              </span>
            </div>
          ) : (
            <div
              className="sql-box"
              onKeyDown={(e) => {
                if (e.key === "Enter" && (e.ctrlKey || e.metaKey) && !e.isComposing) {
                  e.preventDefault();
                  p.onSubmit();
                }
              }}
            >
              <SqlHighlight sql={p.sql} invalid={p.invalid} onSql={p.onSql} onCursor={p.onCursor} />
            </div>
          )}
          {/* 一时出现的东西贴着条件框下沿浮出，不挤动结果区（设计规范第 2.2、3.7、4.6 节）：草稿的提示、改过 SQL 再切回时的
              两个出口、条件框的「撤销」 */}
          {floats.length > 0 && <div className="query-float">{floats}</div>}
        </div>
        <span className="modes seg" role="group" aria-label="查询方式">
          <button type="button" id="s-mode-cond" aria-pressed={p.mode === "cond"} onClick={() => p.onMode("cond")}>
            条件
          </button>
          <button type="button" id="s-mode-sql" aria-pressed={p.mode === "sql"} onClick={() => p.onMode("sql")}>
            SQL
          </button>
        </span>
        {p.trailing}
      </div>
    </div>
  );
}
