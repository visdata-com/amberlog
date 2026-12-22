// 检索屏写给人看的几样文字（REQ-AMB-UI-SEARCH-V15）：「每柱」的中文间隔（HIST-DRAW）、写法有误时按 `reason` 的说明与改法
// （SQL-ERROR）、耗时与扫描量的写法（INFO）、长值的收起（DETAIL-LONG）、略去全为 0 的小数秒（HIST-TOOLTIP）。纯函数。

import { intOf, rawText, type Json } from "../../lib/json.ts";
import { bytesInt, groupInt } from "../ledger/format.ts";

const UNIT: Record<string, string> = { s: "秒", m: "分钟", h: "小时", d: "天" };

/** HIST-INTERVAL 所选间隔的中文写法：`30m` 写作「30 分钟」，`1d` 写作「1 天」；认不出的照原样。 */
export function intervalLabel(name: string): string {
  const m = /^(\d+)([smhd])$/.exec(name);
  return m === null ? name : m[1] + " " + UNIT[m[2]!];
}

/** 写法有误的说明与改法（SQL-ERROR）；`fix` 为 null 时不另写改法。 */
export interface SqlExplain {
  what: string;
  fix: string | null;
}

/** 检索请求得到 HTTP 400 时按 `reason` 的说明与改法；`mode` 为发出它时的模式（SQL 模式下的 `stream_not_found` 另有一句）。 */
export function sqlExplain(reason: string, mode: "cond" | "sql"): SqlExplain {
  switch (reason) {
    case "invalid_sql":
      return { what: "SQL 写法有误", fix: "检查拼写、括号与引号：字符串用单引号，字段名可用双引号" };
    case "sql_unsupported":
      return { what: "不支持这种写法", fix: "这种写法不在支持的 SQL 范围内，请改用更简单的写法" };
    case "unknown_column":
      return { what: "有不存在的字段", fix: "字段栏列出了这个数据集现有的字段" };
    case "stream_not_found":
      if (mode === "sql") return { what: "SQL 里的数据集不存在", fix: "数据集输入框的候选列出了现有的数据集" };
      return { what: "查询写法有误", fix: null };
    default:
      return { what: "查询写法有误", fix: null };
  }
}

/** 耗时与扫描量的一项（INFO）：显示的写法与悬停可见的原始 JSON 文本。 */
export interface InfoItem {
  name: string;
  text: string;
  raw: string;
}

/** 响应的 `took`、`scan_files`、`scan_bytes`、`scan_records`：数加千分位，字节按 1024 进位，不是整数的照原样。 */
export function infoItems(body: ReadonlyMap<string, Json>): InfoItem[] {
  const item = (name: string, key: string, unit: string, bytes = false): InfoItem => {
    const v = body.get(key);
    const n = intOf(v);
    const raw = rawText(v);
    const text = n === null ? raw : bytes && n >= 0n ? bytesInt(n) : groupInt(n) + unit;
    return { name, text, raw };
  };
  return [
    item("耗时", "took", " 毫秒"),
    item("读取文件", "scan_files", " 个"),
    item("读取字节", "scan_bytes", "", true),
    item("读取记录", "scan_records", " 条"),
  ];
}

/** 收起长值的门槛（DETAIL-LONG）：按 Unicode 码点计。 */
export const LONG_LIMIT = 500;

/** 显示的文字长于门槛时，前 500 个码点；不长时为 null。 */
export function clipped(text: string): string | null {
  if (text.length <= LONG_LIMIT) return null;
  const points = Array.from(text);
  return points.length <= LONG_LIMIT ? null : points.slice(0, LONG_LIMIT).join("");
}

/** 时刻写法 `YYYY-MM-DD HH:MM:SS.ffffff` 略去全为 0 的小数秒（HIST-TOOLTIP）；小数秒不全为 0 的照原样。 */
export function dropZeroFraction(text: string): string {
  return text.replace(/\.0+$/, "");
}
