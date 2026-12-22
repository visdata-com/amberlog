// 字段概况（REQ-AMB-UI-SEARCH-V15-FIELD-PROFILE、FIELDS-GROUPS、FIELDS-FILTER、TABLE、DETAIL-GROUPS）：系统表 `_field_profile`
// 的各行读成概况，字段栏据此分三组，结果表据此挑区分字段。全是纯函数。分组只看服务端给的概况，不按当前这一页估算。

import { intOf, parseJson, rawText, type Hit, type Json } from "../../lib/json.ts";
import { byCodePoint, type Field } from "./fields.ts";

export type Cardinality = "many" | "one" | "none" | "unknown";

/** 一个字段的概况。 */
export interface FieldProfile {
  type: string;
  cardinality: Cardinality;
  recordCount: bigint;
  valueCount: bigint;
  /** `cardinality` 为 `one` 时那个取值按取值的显示规则写出的文字（Utf8 不带引号，数值按原始 JSON 文本）。 */
  single: string | null;
}

/** 某 stream 的字段概况：各字段的概况，与没有计入的记录数（原始 JSON 文本；为 0 或没有时为 null）。 */
export interface Profile {
  fields: ReadonlyMap<string, FieldProfile>;
  uncovered: string | null;
}

const CARDINALITIES: readonly string[] = ["many", "one", "none", "unknown"];

/** `single_value` 是那个取值的 JSON 文本：读出来按取值的显示规则写；读不出时照原样。 */
function singleText(v: Json | undefined): string | null {
  if (typeof v !== "string") return null;
  try {
    return rawText(parseJson(v));
  } catch {
    return v;
  }
}

/** 字段概况请求的 `hits` 读成概况；`cardinality` 不认识的行按 `unknown`。 */
export function readProfile(hits: readonly Hit[]): Profile {
  const fields = new Map<string, FieldProfile>();
  let uncovered: string | null = null;
  for (const h of hits) {
    const name = h.get("field");
    if (typeof name !== "string") continue;
    const c = h.get("cardinality");
    const cardinality = (typeof c === "string" && CARDINALITIES.includes(c) ? c : "unknown") as Cardinality;
    const type = h.get("type");
    fields.set(name, {
      type: typeof type === "string" ? type : "",
      cardinality,
      recordCount: intOf(h.get("record_count")) ?? 0n,
      valueCount: intOf(h.get("value_count")) ?? 0n,
      single: cardinality === "one" ? singleText(h.get("single_value")) : null,
    });
    const u = intOf(h.get("uncovered_record_count"));
    if (u !== null && u > 0n) uncovered = rawText(h.get("uncovered_record_count"));
  }
  return { fields, uncovered };
}

export type GroupKey = "many" | "one" | "none";
export const GROUP_NAMES: Readonly<Record<GroupKey, string>> = { many: "有多个取值", one: "只有一个取值", none: "没有值" };

export interface ProfiledField extends Field {
  /** 「有多个取值」组里有值的比例（如 `60%`）；每条记录都有、或没有概况时为 null。 */
  ratio: string | null;
  /** 「只有一个取值」组里的那个取值。 */
  single: string | null;
}

export interface ProfileGroup {
  key: GroupKey;
  fields: ProfiledField[];
}

/** 只把 ASCII 字母视为不区分大小写（同 match_all）。 */
const foldAscii = (s: string): string => s.replace(/[A-Z]/g, (c) => String.fromCharCode(c.charCodeAt(0) + 32));

/** 名字含 `filter`（只把 ASCII 字母视为不区分大小写）。 */
export const nameMatches = (name: string, filter: string): boolean => filter === "" || foldAscii(name).includes(foldAscii(filter));

/** 组内的先后：`_timestamp` 在最前，其余按名字的码点升序。 */
const inGroup = (a: Field, b: Field): number =>
  a.name === "_timestamp" ? (b.name === "_timestamp" ? 0 : -1) : b.name === "_timestamp" ? 1 : byCodePoint(a.name, b.name);

/** 有值的比例：`value_count / record_count` 的百分数向下取整，不足 1% 写 `1%`；两者相等（或没有记录）时不写。 */
export function ratioText(valueCount: bigint, recordCount: bigint): string | null {
  if (recordCount <= 0n || valueCount >= recordCount) return null;
  const pct = (valueCount * 100n) / recordCount;
  return (pct < 1n ? 1n : pct) + "%";
}

/**
 * 字段栏的三组（FIELDS-GROUPS）：`_timestamp`、`many`、`unknown` 与概况里没有的字段在「有多个取值」，`one` 在「只有一个
 * 取值」，`none` 在「没有值」。`filter` 不为空时只留名字含它的字段；没有字段的组不列出。
 */
export function profileGroups(fields: readonly Field[], profile: Profile, filter = ""): ProfileGroup[] {
  const by: Record<GroupKey, ProfiledField[]> = { many: [], one: [], none: [] };
  for (const f of fields) {
    if (!nameMatches(f.name, filter)) continue;
    const p = f.name === "_timestamp" ? undefined : profile.fields.get(f.name);
    const key: GroupKey = p === undefined || p.cardinality === "many" || p.cardinality === "unknown" ? "many" : p.cardinality;
    by[key].push({
      ...f,
      ratio: key === "many" && p !== undefined ? ratioText(p.valueCount, p.recordCount) : null,
      single: key === "one" ? (p?.single ?? null) : null,
    });
  }
  return (["many", "one", "none"] as const).filter((k) => by[k].length > 0).map((k) => ({ key: k, fields: by[k].sort(inGroup) }));
}

/** 不分组时的一列（没有可用的字段概况）：`_timestamp` 在最前，其余按名字的码点升序。 */
export function flatFields(fields: readonly Field[], filter = ""): Field[] {
  return fields.filter((f) => nameMatches(f.name, filter)).sort(inGroup);
}

/** 正文字段（TABLE）：字段表中有 `message` 时为它，否则有 `body` 时为 `body`，都没有时为 null。 */
export function bodyField(table: readonly Field[] | undefined): string | null {
  if (table === undefined) return null;
  if (table.some((f) => f.name === "message")) return "message";
  return table.some((f) => f.name === "body") ? "body" : null;
}

/**
 * 区分字段（TABLE）：概况里 `cardinality` 为 `many`、`type` 为 `Utf8`、不是正文字段的各字段中 `value_count` 最大的一个，
 * 并列时取名字码点最小的；没有这样的字段时为 null。
 */
export function distinguishing(profile: Profile | null, body: string | null): string | null {
  if (profile === null) return null;
  let best: string | null = null;
  let count = -1n;
  for (const [name, p] of profile.fields) {
    if (p.cardinality !== "many" || p.type !== "Utf8" || name === body) continue;
    if (p.valueCount > count || (p.valueCount === count && best !== null && byCodePoint(name, best) < 0)) {
      best = name;
      count = p.valueCount;
    }
  }
  return best;
}

/** 各 hit 的键按首次出现先后排成的并集，有 `_timestamp` 时它在首列。 */
export function columnsOf(hits: readonly Hit[]): string[] {
  const seen = new Set<string>();
  const keys: string[] = [];
  for (const h of hits) {
    for (const k of h.keys()) {
      if (!seen.has(k)) {
        seen.add(k);
        keys.push(k);
      }
    }
  }
  const ts = keys.indexOf("_timestamp");
  if (ts > 0) keys.unshift(...keys.splice(ts, 1));
  return keys;
}

export interface ColumnsInput {
  /** 取得这批结果的检索请求是在 SQL 模式下发出的。 */
  sql: boolean;
  hits: readonly Hit[];
  /** 当前数据集用户选的列；没有选过时为 null。 */
  chosen: readonly string[] | null;
  /** 当前数据集的字段表。 */
  table: readonly Field[] | undefined;
  /** 当前数据集可用的字段概况。 */
  profile: Profile | null;
}

/**
 * 结果表的列（TABLE）。SQL 模式的结果：各 hit 的键的并集。条件模式的结果：首列 `_timestamp`；其后有用户选的列时为这些列，
 * 没有而字段表中有正文字段时为缺省列（区分字段与正文字段），两者都不是时为各 hit 的键的并集。
 */
export function tableColumns(i: ColumnsInput): string[] {
  if (i.sql) return columnsOf(i.hits);
  const rest = (): string[] => {
    if (i.chosen !== null) return i.chosen.filter((c) => c !== "_timestamp");
    const body = bodyField(i.table);
    if (body === null) return columnsOf(i.hits).filter((c) => c !== "_timestamp");
    const d = distinguishing(i.profile, body);
    return d === null ? [body] : [d, body];
  };
  return ["_timestamp", ...rest()];
}

/**
 * 详情字段页里键的先后（DETAIL-GROUPS）：正文字段（该 hit 有时）在最前，其余按在 hit 中出现的先后；概况里 `cardinality`
 * 为 `one` 的键排到最后，单成一组。没有可用的字段概况时不分这一组。
 */
export function detailKeys(keys: Iterable<string>, body: string | null, profile: Profile | null): { main: string[]; single: string[] } {
  const main: string[] = [];
  const single: string[] = [];
  for (const k of keys) {
    if (profile?.fields.get(k)?.cardinality === "one" && k !== "_timestamp") single.push(k);
    else if (k === body) main.unshift(k);
    else main.push(k);
  }
  return { main, single };
}

/**
 * 条件框提示里字段名的先后：与字段栏相同——有可用的字段概况时按「有多个取值」「只有一个取值」「没有值」三组，组内
 * `_timestamp` 在最前、其余按名字的码点升序；没有时按名字排（`_timestamp` 在最前）。有值的字段因此在最前。
 */
export function hintNames(fields: readonly Field[], profile: Profile | null): string[] {
  return profile === null
    ? flatFields(fields).map((f) => f.name)
    : profileGroups(fields, profile).flatMap((g) => g.fields.map((f) => f.name));
}
