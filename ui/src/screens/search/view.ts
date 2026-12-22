// 检索屏的视图与页面地址（REQ-AMB-UI-SEARCH-V15-VIEW，参数的写法见 REQ-AMB-UI-CONSOLE-V17-VIEW-PARAMS）：`ds` 为当前数据集，
// `c` 为条件模式下各条件的 JSON 数组，`sql` 为 SQL 模式下最近一次发起检索所用的文本（带 `sql` 时不带 `c`）。时间范围的
// 参数三屏共有，在 shell/views.ts。写法不对的取值一律忽略。

import type { Condition, FieldOp } from "./sql.ts";

const OPS: readonly string[] = ["=", "!=", "<", "<=", ">", ">=", "LIKE", "IS NULL", "IS NOT NULL"];
const NULL_OPS: readonly string[] = ["IS NULL", "IS NOT NULL"];

/** 各条件写成 `c` 的取值：字段条件 `[字段名, 运算, 取值原文]`（空值运算没有取值），全文条件 `[文本]`。 */
export function encodeConditions(conds: readonly Condition[]): string {
  return JSON.stringify(
    conds.map((c) => (c.kind === "text" ? [c.text] : NULL_OPS.includes(c.op) ? [c.field, c.op] : [c.field, c.op, c.value])),
  );
}

/** `c` 的取值读成各条件；不是所定的写法时为 null（整个参数忽略）。 */
export function decodeConditions(text: string | null): Condition[] | null {
  if (text === null) return null;
  let v: unknown;
  try {
    v = JSON.parse(text);
  } catch {
    return null;
  }
  if (!Array.isArray(v)) return null;
  const out: Condition[] = [];
  for (const item of v) {
    if (!Array.isArray(item) || !item.every((x) => typeof x === "string")) return null;
    const [a, b, c] = item as string[];
    if (item.length === 1 && a !== undefined && a !== "") out.push({ kind: "text", text: a });
    else if (item.length === 2 && a !== undefined && a !== "" && b !== undefined && NULL_OPS.includes(b)) {
      out.push({ kind: "field", field: a, op: b as FieldOp, value: "" });
    } else if (item.length === 3 && a !== undefined && a !== "" && b !== undefined && OPS.includes(b) && !NULL_OPS.includes(b) && c !== undefined && c !== "") {
      out.push({ kind: "field", field: a, op: b as FieldOp, value: c });
    } else return null;
  }
  return out;
}

/** 检索屏视图里时间范围以外的各项。 */
export interface SearchView {
  dataset: string;
  /** SQL 模式时为那段 SQL 文本，条件模式时为 null。 */
  sql: string | null;
  conds: Condition[];
}

/** 把视图写进查询串（取缺省值的不写）。 */
export function writeView(p: URLSearchParams, v: SearchView): void {
  if (v.dataset !== "") p.set("ds", v.dataset);
  if (v.sql !== null) p.set("sql", v.sql);
  else if (v.conds.length > 0) p.set("c", encodeConditions(v.conds));
}

/** 查询串读成视图：带 `sql` 的是 SQL 模式（不看 `c`）；`c` 写法不对时没有条件。 */
export function readView(p: URLSearchParams): SearchView {
  const sql = p.get("sql");
  return {
    dataset: (p.get("ds") ?? "").trim(),
    sql,
    conds: sql !== null ? [] : (decodeConditions(p.get("c")) ?? []),
  };
}
