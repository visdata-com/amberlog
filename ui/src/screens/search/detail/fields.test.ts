import { test } from "node:test";
import assert from "node:assert/strict";
import { parseJson, type Json } from "../../../lib/json.ts";
import { addValue, copyText, jsonParts, matches, prettyJson } from "./fields.ts";

test("筛选按字段名或显示的值", () => {
  assert.equal(matches("502", "http.status", "502"), true);
  assert.equal(matches("502", "http.path", "/x"), false);
  assert.equal(matches("HTTP", "http.path", "/x"), true);
  assert.equal(matches("  ", "a", "b"), true);
});

test("原始 JSON 照原文与键的先后", () => {
  const v = parseJson('{"b":1.50,"a":{"x":[1,"s"],"e":{}},"n":null,"t":true,"arr":[]}');
  const text = prettyJson(v);
  assert.equal(
    text,
    '{\n  "b": 1.50,\n  "a": {\n    "x": [\n      1,\n      "s"\n    ],\n    "e": {}\n  },\n  "n": null,\n  "t": true,\n  "arr": []\n}',
  );
  assert.deepEqual(JSON.parse(text), JSON.parse('{"b":1.50,"a":{"x":[1,"s"],"e":{}},"n":null,"t":true,"arr":[]}'));
});

test("加入的取值：字符串另记原文，其余为原始 JSON 文本", () => {
  const m = parseJson('{"code":"404","status":502,"o":{"k":1}}') as Map<string, Json>;
  assert.deepEqual(addValue(m.get("code")!), { json: '"404"', isString: true, text: "404" });
  assert.deepEqual(addValue(m.get("status")!), { json: "502", isString: false, text: "" });
  assert.deepEqual(addValue(m.get("o")!), { json: '{"k":1}', isString: false, text: "" });
});

test("原始 JSON 的长字符串单独成段，拼回去与 prettyJson 相同（DETAIL-LONG）", () => {
  const v = parseJson('{"a":1,"p":"' + "x".repeat(600) + '","o":{"q":"' + "y".repeat(10) + '"}}');
  const parts = jsonParts(v, 500);
  assert.equal(parts.map((p) => (typeof p === "string" ? p : p.text)).join(""), prettyJson(v));
  const long = parts.filter((p) => typeof p !== "string");
  assert.deepEqual(long, [{ path: "/p", text: JSON.stringify("x".repeat(600)) }]);
});

test("复制的文字：字符串不带引号，其余为原始 JSON 文本（DETAIL-COPY）", () => {
  const v = parseJson('{"s":"abc-123","n":404,"t":1793347200000000,"o":{"k":[1,"x"]},"b":true,"z":null}') as Map<string, Json>;
  assert.deepEqual(
    ["s", "n", "t", "o", "b", "z"].map((k) => copyText(v.get(k) as Json)),
    ["abc-123", "404", "1793347200000000", '{"k":[1,"x"]}', "true", "null"],
  );
});
