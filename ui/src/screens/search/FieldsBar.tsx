// 字段栏（REQ-AMB-UI-SEARCH-V15-FIELDS-BAR、FIELDS-GROUPS、FIELDS-FILTER、FIELDS-COLLAPSE、FIELDS-FAIL、VALUES-SHOW、VALUES-ADD、
// VALUES-FAIL、TABLE-COLUMNS）：有可用的字段概况时字段分三组——「有多个取值」（可展开看取值，取值整行可点即筛选）、
// 「只有一个取值」（名字旁直接写出那个值）、「没有值」（缺省收成一行）；没有时全部字段列成一列。每个字段带类型标记与
// 「加为列」。状态与请求在 SearchScreen，这里只画。

import type { ComponentChildren } from "preact";
import { FilterInput } from "../../components/ui/FilterInput.tsx";
import { ChevronIcon, ClockIcon, ColumnsIcon, NotEqualIcon } from "../../components/ui/icons.tsx";
import { Explain } from "../../shell/Explain.tsx";
import type { Field } from "./fields.ts";
import { GROUP_NAMES, flatFields, profileGroups, type Profile, type ProfiledField } from "./profile.ts";

/** 一个取值：原始 JSON 文本、是否 JSON 字符串、显示的文字，与条数原文。 */
export interface ValueRow {
  json: string;
  isString: boolean;
  text: string;
  n: string;
}

export type Values = { kind: "loading" } | { kind: "ok"; rows: ValueRow[] } | { kind: "error"; lines: string[] };

/** 类型标记：四种类型与 `_timestamp` 各不相同（FIELDS-BAR）。四种类型是 12 号等宽字，时刻是钟的图标（另带读屏文字）。 */
const MARKS: Readonly<Record<string, string>> = { Int64: "123", Float64: "1.5", Boolean: "T/F", Utf8: "Aa" };
// 类型标记的说明提示照写（REQ-AMB-UI-SEARCH-V15-FIELDS-BAR、REQ-AMB-UI-CONSOLE-V17-EXPLAIN）
const TYPE_NAMES: Readonly<Record<string, string>> = { Int64: "整数", Float64: "小数", Boolean: "真或假", Utf8: "文字" };
const markOf = (f: Field): ComponentChildren =>
  f.name === "_timestamp" ? (
    <ClockIcon />
  ) : (
    (MARKS[f.type] ?? "?")
  );
const typeName = (f: Field): string => (f.name === "_timestamp" ? "时刻" : (TYPE_NAMES[f.type] ?? f.type));
const kindOf = (f: Field): string => (f.name === "_timestamp" ? "time" : f.type);

export interface FieldsBarProps {
  /** 当前数据集的字段表；没有时为 null（不列出字段）。 */
  fields: readonly Field[] | null;
  /** 当前数据集可用的字段概况；没有时为 null（不分组）。 */
  profile: Profile | null;
  /** 字段列表请求失败时字段栏显示的各行（FIELDS-FAIL）。 */
  error: readonly string[] | null;
  filter: string;
  onFilter: (text: string) => void;
  /** 「没有值」组展开着。 */
  noneOpen: boolean;
  onToggleNone: () => void;
  /** 展开着取值的那个字段与它的取值；没有时为 null。 */
  expanded: { field: string; values: Values } | null;
  /** 此刻能不能展开字段的取值（VALUES-REQUEST 的前提）。 */
  canExpand: boolean;
  onToggleField: (field: string) => void;
  /** 点一个取值：`negate` 为假是整行（已选中时撤掉这个条件），为真是「≠」。 */
  onValue: (field: string, negate: boolean, v: ValueRow) => void;
  /** 某取值是否已是条件框中的 `=` 条件（带选中状态）。 */
  isSelected: (field: string, v: ValueRow) => boolean;
  /** 「加为列」与「移出这一列」；null 为不提供（SQL 模式）。 */
  columns: ReadonlySet<string> | null;
  onColumn: (field: string) => void;
  onCollapse: () => void;
}

export function FieldsBar(p: FieldsBarProps) {
  const groups = p.fields === null || p.profile === null ? null : profileGroups(p.fields, p.profile, p.filter);
  const flat = p.fields !== null && p.profile === null ? flatFields(p.fields, p.filter) : null;
  const uncovered = p.profile?.uncovered ?? null;

  const columnButton = (name: string): ComponentChildren => {
    if (p.columns === null || name === "_timestamp") return null;
    const on = p.columns.has(name);
    const label = on ? "移出这一列" : "加为列";
    return (
      <button
        type="button"
        class="ib sm fcol"
        data-col-toggle
        aria-pressed={on}
        aria-label={label + "：" + name}
        data-tip={label}
        onClick={(e) => {
          e.stopPropagation();
          p.onColumn(name);
        }}
      >
        <ColumnsIcon />
      </button>
    );
  };

  const field = (f: Field | ProfiledField, expandable: boolean): ComponentChildren => {
    const v = p.expanded?.field === f.name ? p.expanded.values : undefined;
    const can = expandable && f.name !== "_timestamp" && (v !== undefined || p.canExpand);
    const ratio = "ratio" in f ? f.ratio : null;
    const single = "single" in f ? f.single : null;
    return (
      <div key={f.name} class="fitem" data-field={f.name}>
        <div class={single !== null ? "field-row one" : "field-row"}>
          <Explain text={typeName(f)} class="ftype" data={{ type: kindOf(f) }}>
            {markOf(f)}
          </Explain>
          <button type="button" class="fname" data-verbatim disabled={!can} aria-expanded={can ? v !== undefined : undefined} title={f.name} onClick={() => p.onToggleField(f.name)}>
            {f.name}
          </button>
          {ratio !== null && (
            <span class="fratio" title={"所选时间范围内 " + ratio + " 的记录有这个字段"} aria-label={"有值的记录占 " + ratio}>
              {ratio}
            </span>
          )}
          {single !== null && (
            <span class="fsingle" data-verbatim title={single}>
              {single}
            </span>
          )}
          {columnButton(f.name)}
        </div>
        {v?.kind === "loading" && (
          <p class="fvalues-status" role="status">
            正在统计取值…
          </p>
        )}
        {v?.kind === "error" && (
          <div class="fvalues-error">
            {v.lines.map((l) => (
              <p>{l}</p>
            ))}
          </div>
        )}
        {v?.kind === "ok" && v.rows.length === 0 && (
          <p class="fvalues-status" role="status">
            没有取值
          </p>
        )}
        {v?.kind === "ok" && v.rows.length > 0 && (
          <ul class="fvalues">
            {v.rows.map((r) => {
              const on = p.isSelected(f.name, r);
              return (
                <li key={r.json} class="fvalue">
                  <button
                    type="button"
                    class="fv-eq"
                    aria-pressed={on}
                    aria-label={(on ? "撤掉条件：" : "只看：") + f.name + " = " + r.text}
                    onClick={() => p.onValue(f.name, false, r)}
                  >
                    <span class="fv-text" data-verbatim title={r.text}>
                      {r.text}
                    </span>
                    <span class="fv-n" data-verbatim title={r.n + " 条记录"}>
                      {r.n}
                    </span>
                  </button>
                  <button type="button" class="ib sm fv-ne" aria-label={"排除：" + f.name + " ≠ " + r.text} data-tip="排除这个值" onClick={() => p.onValue(f.name, true, r)}>
                    <NotEqualIcon />
                  </button>
                </li>
              );
            })}
          </ul>
        )}
      </div>
    );
  };

  return (
    <aside class="panel fields" id="s-fields" aria-label="字段">
      <div class="fields-head">
        <FilterInput id="s-fields-filter" label="筛选字段名" placeholder="筛选字段名" spellcheck={false} value={p.filter} onValue={p.onFilter} />
        <button type="button" class="ib sm" id="s-fields-toggle" aria-label="收起字段栏" data-tip="收起字段栏" onClick={p.onCollapse}>
          <span class="flip">
            <ChevronIcon />
          </span>
        </button>
      </div>
      <div class="fields-body">
        {p.error !== null && (
          <div class="fields-error" id="s-fields-error">
            {p.error.map((l) => (
              <p>{l}</p>
            ))}
          </div>
        )}
        {flat !== null && (
          <section class="fgroup" data-group="all">
            {flat.map((f) => field(f, true))}
          </section>
        )}
        {groups?.map((g) => {
          // 「没有值」组缺省收成一行；按名字筛选时展开（FIELDS-FILTER）
          const open = g.key !== "none" || p.filter !== "" || p.noneOpen;
          const title = uncovered === null ? undefined : "有 " + uncovered + " 条记录没有计入";
          // 「有多个取值」组里有字段写着百分数时，组名一行的右端写明它是什么
          const ratios = g.key === "many" && g.fields.some((f) => "ratio" in f && f.ratio !== null);
          const head = (
            <>
              <span class="fgroup-name">{GROUP_NAMES[g.key]}</span>
              <span class="fcount">{g.fields.length}</span>
              {ratios && (
                <span class="fgroup-ratio" aria-hidden="true">
                  有值占比
                </span>
              )}
            </>
          );
          return (
            <section key={g.key} class="fgroup" data-group={g.key}>
              {g.key === "none" ? (
                <button type="button" class="fgroup-head" aria-expanded={open} title={title} onClick={p.onToggleNone}>
                  <ChevronIcon />
                  {head}
                </button>
              ) : (
                <h3 class="fgroup-head" title={title}>
                  {head}
                </h3>
              )}
              {open && g.fields.map((f) => field(f, g.key === "many"))}
            </section>
          );
        })}
      </div>
    </aside>
  );
}
