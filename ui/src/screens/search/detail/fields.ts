// 单条详情的字段页与原始 JSON 页的纯函数（REQ-AMB-UI-SEARCH-V15-DETAIL-GROUPS 的筛选、DETAIL-JSON、DETAIL-ADD）；
// 字段页里键的先后在 ../profile.ts 的 detailKeys。

import { Num, toJsonText, type Json } from "../../../lib/json.ts";

/** 筛选：字段名或显示的值含 `filter`（ASCII 字母不区分大小写）；`filter` 去掉首尾空白后为空时都留。 */
export function matches(filter: string, key: string, shown: string): boolean {
  const f = filter.trim().toLowerCase();
  return f === "" || key.toLowerCase().includes(f) || shown.toLowerCase().includes(f);
}

/** hit 的 JSON 写法，两格缩进；数字照原文、键照原先后。 */
export function prettyJson(v: Json, indent = ""): string {
  const inner = indent + "  ";
  if (v instanceof Map) {
    if (v.size === 0) return "{}";
    const items = [...v].map(([k, x]) => inner + JSON.stringify(k) + ": " + prettyJson(x, inner));
    return "{\n" + items.join(",\n") + "\n" + indent + "}";
  }
  if (Array.isArray(v)) {
    if (v.length === 0) return "[]";
    return "[\n" + v.map((x) => inner + prettyJson(x, inner)).join(",\n") + "\n" + indent + "]";
  }
  if (v instanceof Num) return v.text;
  return JSON.stringify(v);
}

/** 原始 JSON 页的一段：照原样的文字，或一个字符串值的 JSON 写法（`path` 标出它在 hit 中的位置，收起与展开按它记）。 */
export type JsonPart = string | { path: string; text: string };

/**
 * 同 `prettyJson`，但把显示的文字长于 `limit` 个码点的字符串值单独成段（DETAIL-LONG）；相邻的照原样的文字合成一段。
 */
export function jsonParts(v: Json, limit: number): JsonPart[] {
  const out: JsonPart[] = [];
  const put = (t: string): void => {
    const last = out[out.length - 1];
    if (typeof last === "string") out[out.length - 1] = last + t;
    else out.push(t);
  };
  const walk = (x: Json, indent: string, path: string): void => {
    const inner = indent + "  ";
    if (x instanceof Map) {
      if (x.size === 0) return put("{}");
      put("{\n");
      let i = 0;
      for (const [k, y] of x) {
        put((i++ > 0 ? ",\n" : "") + inner + JSON.stringify(k) + ": ");
        walk(y, inner, path + "/" + k);
      }
      return put("\n" + indent + "}");
    }
    if (Array.isArray(x)) {
      if (x.length === 0) return put("[]");
      put("[\n");
      x.forEach((y, i) => {
        put((i > 0 ? ",\n" : "") + inner);
        walk(y, inner, path + "/" + i);
      });
      return put("\n" + indent + "]");
    }
    const text = x instanceof Num ? x.text : JSON.stringify(x);
    if (typeof x === "string" && Array.from(text).length > limit) out.push({ path, text });
    else put(text);
  };
  walk(v, "", "");
  return out;
}

/** 「复制」写入剪贴板的文字（DETAIL-COPY）：JSON 字符串为字符串本身，其余为原始 JSON 文本（`_timestamp` 为原始整数）。 */
export const copyText = (v: Json): string => (typeof v === "string" ? v : toJsonText(v));

/** 字段的取值写成「加入」所需的形状（`detailCondition` 的参数）。 */
export function addValue(v: Json): { json: string; isString: boolean; text: string } {
  return { json: toJsonText(v), isString: typeof v === "string", text: typeof v === "string" ? v : "" };
}
