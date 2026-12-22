// 检索屏的结果表（REQ-AMB-UI-SEARCH-V15-TABLE、TIME-COLUMNS、TABLE-SORT、HIGHLIGHT、TABLE-COLUMNS、DETAIL-OPEN）。
// 列由检索屏按 TABLE 定好传进来。表头固定，时刻一列固定在左边；条件模式下 `_timestamp` 一列的时刻写短到毫秒
// （REQ-AMB-UI-CONSOLE-V17-TIME-SHORT），悬停可见完整时刻；其余的列头带「移出这一列」。
// 列宽：正文列（没有正文列时为最后一列）占去剩下的宽度，其余各列按内容定宽、至多 240 像素（布局属自由范围）。
// `level`、`severity` 为出错一类的行在时刻格左边带一条砖红的细竖条（只是读表的参照，不表示判定）。
// 键盘（REQ-AMB-UI-SEARCH-V15-KEYS）：行上 ↑ ↓ 换行、第一行 ↑ 回到条件框，回车打开详情。

import { RemoveIcon, SortIcon } from "../../components/ui/icons.tsx";
import { intOf, rawText, type Hit, type Json } from "../../lib/json.ts";
import { ShortTime, Time, TimeHeader } from "../../shell/Time.tsx";
import { highlight } from "./fulltext.ts";

/** 一格的内容：时刻列的整数按时刻显示，字符串标出全文词，其余按原始 JSON 文本。 */
export function Value({ v, time, terms, short = false }: { v: Json | undefined; time: boolean; terms: readonly string[]; short?: boolean }) {
  const us = time ? intOf(v) : null;
  // 写短的时刻：月日与到毫秒的时间（`10-16 16:00:00.123`）
  if (us !== null) return short ? <ShortTime us={us} from={5} to={23} /> : <Time us={us} />;
  if (typeof v === "string" && terms.length > 0) {
    return <>{highlight(v, terms).map((s) => (s.hit ? <mark>{s.text}</mark> : s.text))}</>;
  }
  return <>{rawText(v)}</>;
}

export interface TableProps {
  hits: readonly Hit[];
  /** 各列（hit 的键），按显示的先后。 */
  columns: readonly string[];
  timeKeys: ReadonlySet<string>;
  terms: readonly string[];
  /** `_timestamp` 一列的时刻写短（条件模式下的结果与上下文结果）。 */
  shortTime: boolean;
  /** 条件模式下 `_timestamp` 列头可排序；null 为不可排序（SQL 模式、上下文结果）。 */
  ascending: boolean | null;
  /** 打开着详情的一行，没有时为 -1。 */
  selected: number;
  /** 刚看过详情的一行（DETAIL-CLOSE），没有时为 -1。 */
  viewed: number;
  /** 上下文结果的中心行（CONTEXT-VIEW），没有时为 -1。 */
  center: number;
  onSort: () => void;
  /** 「移出这一列」；null 为不提供（SQL 模式的结果）。 */
  onRemove: ((col: string) => void) | null;
  onOpen: (row: number) => void;
  /** 占去剩下宽度的列（正文列）；没有时为 null（由最后一列占）。 */
  fill: string | null;
  /** 在行上按 ↑ ↓（`d` 为 -1 或 1）；返回是否处理了（详情开着时由详情处理）。 */
  onStep: (row: number, d: -1 | 1) => boolean;
}

/** 出错一类的级别（读表的参照）。 */
const SEVERE = new Set(["error", "err", "fatal", "critical", "crit", "panic", "emerg", "emergency", "alert"]);
const severe = (h: Hit): boolean =>
  ["level", "severity"].some((k) => {
    const v = h.get(k);
    return typeof v === "string" && SEVERE.has(v.trim().toLowerCase());
  });

export function Table(p: TableProps) {
  const fill = p.fill !== null && p.columns.includes(p.fill) ? p.fill : (p.columns[p.columns.length - 1] ?? null);
  const colClass = (c: string): string | undefined => (c === "_timestamp" ? "t" : c === fill ? "fill" : "fit");
  return (
    <table class="hits" aria-label="查询结果">
      <thead>
        <tr>
          {p.columns.map((c) => {
            const time = p.timeKeys.has(c);
            return (
              <th data-col={c} class={colClass(c)}>
                {c === "_timestamp" && p.ascending !== null ? (
                  <button type="button" class="sort" id="s-sort" aria-label={p.ascending ? "时刻升序，点击改为降序" : "时刻降序，点击改为升序"} onClick={p.onSort}>
                    <TimeHeader label="时刻" />
                    <span class={p.ascending ? "sort__dir sort__dir--asc" : "sort__dir"}>
                      <SortIcon />
                    </span>
                  </button>
                ) : c === "_timestamp" ? (
                  <TimeHeader label="时刻" />
                ) : time ? (
                  <TimeHeader label={c} />
                ) : (
                  <span class="col-name" data-verbatim>
                    {c}
                  </span>
                )}
                {p.onRemove !== null && c !== "_timestamp" && (
                  <button type="button" class="ib col-remove" aria-label={"移出这一列：" + c} data-tip="移出这一列" onClick={() => p.onRemove?.(c)}>
                    <RemoveIcon />
                  </button>
                )}
              </th>
            );
          })}
        </tr>
      </thead>
      <tbody>
        {p.hits.map((h, i) => (
          <tr
            tabIndex={0}
            data-row={i}
            aria-selected={i === p.selected}
            class={[i === p.viewed && i !== p.selected ? "viewed" : "", i === p.center ? "center" : "", severe(h) ? "severe" : ""].join(" ").trim() || undefined}
            onClick={() => p.onOpen(i)}
            onKeyDown={(e) => {
              if (e.target !== e.currentTarget) return;
              if (e.key === "Enter" || e.key === " ") {
                e.preventDefault();
                p.onOpen(i);
              } else if ((e.key === "ArrowDown" || e.key === "ArrowUp") && p.onStep(i, e.key === "ArrowDown" ? 1 : -1)) {
                e.preventDefault();
              }
            }}
          >
            {p.columns.map((c) => {
              const cls = colClass(c);
              if (!h.has(c)) return <td class={cls} />;
              const v = h.get(c);
              const time = p.timeKeys.has(c);
              // 时刻格的悬停文字由时刻自己给出；其余格截断时经悬停看全文
              return (
                <td class={cls} data-col={c} title={time && intOf(v) !== null ? undefined : rawText(v)}>
                  {cls === "fit" ? (
                    <span class="cell">
                      <Value v={v} time={time} terms={p.terms} short={p.shortTime && c === "_timestamp"} />
                    </span>
                  ) : (
                    <Value v={v} time={time} terms={p.terms} short={p.shortTime && c === "_timestamp"} />
                  )}
                </td>
              );
            })}
          </tr>
        ))}
      </tbody>
    </table>
  );
}
