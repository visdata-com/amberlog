import assert from "node:assert/strict";
import { test } from "node:test";
import { parseJson, type Hit } from "../../lib/json.ts";
import { bodyField, detailKeys, distinguishing, flatFields, hintNames, profileGroups, ratioText, readProfile, tableColumns } from "./profile.ts";

const hits = (src: string): Hit[] => parseJson(src) as unknown as Hit[];
const row = (field: string, type: string, cardinality: string, value: number, more = ""): string =>
  `{"dataset":"default/app","field":"${field}","type":"${type}","record_count":100,"value_count":${value},"cardinality":"${cardinality}","single_value":null,"uncovered_record_count":0${more}}`;
const profile = readProfile(hits("[" + [
  row("message", "Utf8", "many", 100),
  row("event", "Utf8", "many", 100),
  row("tool", "Utf8", "many", 29),
  row("zeta", "Utf8", "many", 100),
  row("ms", "Int64", "many", 84),
  row("plan", "Utf8", "one", 100).replace('"single_value":null', '"single_value":"\\"max\\""'),
  row("ver", "Int64", "one", 100).replace('"single_value":null', '"single_value":"3"'),
  row("gone", "Utf8", "none", 0),
  row("odd", "Utf8", "unknown", 5),
].join(",") + "]"));
const table = ["zeta", "_timestamp", "message", "event", "tool", "ms", "plan", "ver", "gone", "odd", "fresh"].map((name) => ({
  name,
  type: name === "ms" || name === "ver" || name === "_timestamp" ? "Int64" : "Utf8",
}));

test("readProfile：取值与没有计入的记录数", () => {
  assert.equal(profile.fields.get("plan")?.single, "max");
  assert.equal(profile.fields.get("ver")?.single, "3");
  assert.equal(profile.fields.get("tool")?.single, null);
  assert.equal(profile.uncovered, null);
  const p = readProfile(hits("[" + row("a", "Utf8", "many", 1).replace('"uncovered_record_count":0', '"uncovered_record_count":4200') + "]"));
  assert.equal(p.uncovered, "4200");
});

test("ratioText：向下取整，不足 1% 写 1%，相等不写", () => {
  assert.equal(ratioText(60n, 100n), "60%");
  assert.equal(ratioText(299n, 300n), "99%");
  assert.equal(ratioText(1n, 1000n), "1%");
  assert.equal(ratioText(100n, 100n), null);
  assert.equal(ratioText(0n, 0n), null);
});

test("profileGroups：三组的归属、组内先后与比例", () => {
  const g = profileGroups(table, profile);
  assert.deepEqual(g.map((x) => x.key), ["many", "one", "none"]);
  // _timestamp 在最前；unknown 与概况里没有的字段（fresh）也在这一组
  assert.deepEqual(g[0]!.fields.map((f) => f.name), ["_timestamp", "event", "fresh", "message", "ms", "odd", "tool", "zeta"]);
  assert.deepEqual(g[0]!.fields.map((f) => f.ratio), [null, null, null, null, "84%", "5%", "29%", null]);
  assert.deepEqual(g[1]!.fields.map((f) => [f.name, f.single]), [["plan", "max"], ["ver", "3"]]);
  assert.deepEqual(g[2]!.fields.map((f) => f.name), ["gone"]);
});

test("profileGroups：按名字筛选，没有匹配字段的组不列出", () => {
  const g = profileGroups(table, profile, "E");
  assert.deepEqual(g.map((x) => [x.key, x.fields.map((f) => f.name)]), [
    ["many", ["_timestamp", "event", "fresh", "message", "zeta"]],
    ["one", ["ver"]],
    ["none", ["gone"]],
  ]);
  assert.deepEqual(profileGroups(table, profile, "plan").map((x) => x.key), ["one"]);
});

test("flatFields：不分组时 _timestamp 在最前，其余按码点", () => {
  assert.deepEqual(flatFields(table).map((f) => f.name).slice(0, 3), ["_timestamp", "event", "fresh"]);
});

test("区分字段：many、Utf8、不是正文，value_count 最大，并列取名字靠前的", () => {
  assert.equal(bodyField(table), "message");
  assert.equal(bodyField([{ name: "body", type: "Utf8" }]), "body");
  assert.equal(bodyField([{ name: "a", type: "Utf8" }]), null);
  assert.equal(distinguishing(profile, "message"), "event");
  assert.equal(distinguishing(profile, "event"), "message");
  assert.equal(distinguishing(null, "message"), null);
});

test("tableColumns：SQL 模式、用户选的列、缺省列与没有正文时", () => {
  const h = hits('[{"b":1,"_timestamp":5,"a":2},{"c":3}]');
  assert.deepEqual(tableColumns({ sql: true, hits: h, chosen: ["x"], table, profile }), ["_timestamp", "b", "a", "c"]);
  assert.deepEqual(tableColumns({ sql: false, hits: h, chosen: ["x", "y"], table, profile }), ["_timestamp", "x", "y"]);
  assert.deepEqual(tableColumns({ sql: false, hits: h, chosen: [], table, profile }), ["_timestamp"]);
  assert.deepEqual(tableColumns({ sql: false, hits: h, chosen: null, table, profile }), ["_timestamp", "event", "message"]);
  // 概况还没到：缺省列只有正文
  assert.deepEqual(tableColumns({ sql: false, hits: h, chosen: null, table, profile: null }), ["_timestamp", "message"]);
  // 没有正文字段、或没有字段表：各 hit 的键的并集
  assert.deepEqual(tableColumns({ sql: false, hits: h, chosen: null, table: [{ name: "a", type: "Int64" }], profile }), ["_timestamp", "b", "a", "c"]);
  assert.deepEqual(tableColumns({ sql: false, hits: h, chosen: null, table: undefined, profile: null }), ["_timestamp", "b", "a", "c"]);
});

test("detailKeys：正文在最前，只有一个取值的排到最后", () => {
  const keys = ["_timestamp", "plan", "event", "message", "ver", "tool"];
  assert.deepEqual(detailKeys(keys, "message", profile), { main: ["message", "_timestamp", "event", "tool"], single: ["plan", "ver"] });
  assert.deepEqual(detailKeys(keys, "message", null), { main: ["message", "_timestamp", "plan", "event", "ver", "tool"], single: [] });
});

test("hintNames：条件框提示里字段名的先后同字段栏（有值的在最前），没有概况时按名字", () => {
  assert.deepEqual(hintNames(table, profile), [
    "_timestamp", "event", "fresh", "message", "ms", "odd", "tool", "zeta", "plan", "ver", "gone",
  ]);
  assert.deepEqual(hintNames(table, null), [
    "_timestamp", "event", "fresh", "gone", "message", "ms", "odd", "plan", "tool", "ver", "zeta",
  ]);
});
