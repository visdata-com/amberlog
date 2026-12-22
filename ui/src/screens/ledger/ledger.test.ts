import { test } from "node:test";
import assert from "node:assert/strict";
import { parseJson, type Hit } from "../../lib/json.ts";
import { attentionWindows, disabledTag, lead, needsAttention, nextSort, reconTag, sortRows, streamName, totals, type Sort } from "./ledger.ts";

const hits = (rows: object[]): Hit[] => parseJson(JSON.stringify(rows)) as Hit[];
const names = (rows: readonly Hit[]): (string | null)[] => rows.map(streamName);
const row = (name: string, more: object = {}): object => ({ dataset: "default/" + name, status: "active", ...more });

test("需留意：缺失、重复、上报中断之和大于 0，或已停用；待定与不可判定不算", () => {
  const [calm, pending, missing, disabled, nulls] = hits([
    row("calm", { windows_consistent: 10 }),
    row("pending", { windows_pending: 3, windows_undeterminable: 9 }),
    row("missing", { windows_missing: 1, windows_duplicate: 2, windows_silent: 4 }),
    { dataset: "default/old", status: "disabled_format_version" },
    row("nulls", { windows_missing: null }),
  ]) as [Hit, Hit, Hit, Hit, Hit];
  assert.equal(needsAttention(calm), false);
  assert.equal(needsAttention(pending), false);
  assert.equal(attentionWindows(missing), 7n);
  assert.equal(needsAttention(missing), true);
  assert.equal(attentionWindows(disabled), 0n);
  assert.equal(needsAttention(disabled), true);
  assert.equal(needsAttention(nulls), false);
});

test("缺省排序：需留意的在前，其间按需留意的时间窗数从多到少，其余按 hits 的先后", () => {
  const rows = hits([
    row("aaa"),
    row("bbb", { windows_missing: 2 }),
    row("ccc"),
    row("ddd", { windows_silent: 125, windows_missing: 3 }),
    { dataset: "default/old", status: "disabled_manifest_unreadable" },
    row("eee", { windows_duplicate: 2 }),
  ]);
  assert.deepEqual(names(sortRows(rows, null)), ["ddd", "bbb", "eee", "old", "aaa", "ccc"]);
});

test("列头排序：点一次升序、再点一次降序，NULL 排在最后，相等的保持原来的先后", () => {
  const rows = hits([
    row("aaa", { record_count: 30 }),
    row("bbb", { record_count: 10 }),
    row("ccc", { record_count: 20, windows_missing: 1 }),
    row("nul", { record_count: null }),
    row("dup", { record_count: 20 }),
  ]);
  let sort: Sort | null = null;
  sort = nextSort(sort, "record_count");
  assert.deepEqual(sort, { key: "record_count", descending: false });
  assert.deepEqual(names(sortRows(rows, sort)), ["bbb", "ccc", "dup", "aaa", "nul"]);
  sort = nextSort(sort, "record_count");
  assert.deepEqual(sort, { key: "record_count", descending: true });
  assert.deepEqual(names(sortRows(rows, sort)), ["aaa", "ccc", "dup", "bbb", "nul"]);
  assert.deepEqual(nextSort(sort, "record_count"), { key: "record_count", descending: false });
  // 换一列从升序开始
  assert.deepEqual(nextSort(sort, "dataset"), { key: "dataset", descending: false });
  assert.deepEqual(names(sortRows(rows, { key: "dataset", descending: true })), ["nul", "dup", "ccc", "bbb", "aaa"]);
  // 大于 2^53 的数照整数比
  const big = parseJson('[{"dataset":"default/x","size_bytes":9007199254740993},{"dataset":"default/y","size_bytes":9007199254740992}]') as Hit[];
  assert.deepEqual(names(sortRows(big, { key: "size_bytes", descending: false })), ["y", "x"]);
});

test("合计：个数、各判定的时间窗数、条数、字节数与时间跨度，NULL 按 0 计", () => {
  const t = totals(
    hits([
      row("app", { record_count: 1000, size_bytes: 2048, windows_consistent: 5, windows_missing: 1, time_min: 200, time_max: 900, reconciliation: "three_way" }),
      row("web", { record_count: 234, size_bytes: 1024, windows_consistent: 7, windows_pending: 2, time_min: 100, time_max: 800, reconciliation: "two_way" }),
      { dataset: "default/old", status: "disabled_format_version", reconciliation: "unknown" },
    ]),
  );
  assert.equal(t.datasets, 3);
  assert.equal(t.records, 1234n);
  assert.equal(t.bytes, 3072n);
  assert.equal(t.windows.windows_consistent, 12n);
  assert.equal(t.windows.windows_missing, 1n);
  assert.equal(t.windows.windows_pending, 2n);
  assert.equal(t.windows.windows_silent, 0n);
  assert.equal(t.windowsTotal, 15n);
  assert.equal(t.timeMin, 100n);
  assert.equal(t.timeMax, 900n);
  assert.deepEqual([t.threeWay, t.twoWay, t.unknown], [1, 1, 1]);
  const none = totals(hits([{ dataset: "default/old", status: "disabled_format_version" }]));
  assert.deepEqual([none.timeMin, none.timeMax], [null, null]);
});

test("标签：停用的原因、两方与计数不可读；都不属此列时没有", () => {
  const [a, b, c, d] = hits([
    row("a", { reconciliation: "three_way" }),
    row("b", { reconciliation: "two_way" }),
    { dataset: "default/c", status: "disabled_format_version", reconciliation: "unknown" },
    { dataset: "default/d", status: "disabled_manifest_unreadable" },
  ]) as [Hit, Hit, Hit, Hit];
  assert.deepEqual([disabledTag(a), reconTag(a)], [null, null]);
  assert.deepEqual(reconTag(b), { label: "两方", title: "这段时间没有来源上报发出的条数，只能对平台接收与写入确认两方；来源发出了、平台没收到的部分查不出来。" });
  assert.equal(disabledTag(c), "已停用 · 格式版本不兼容");
  assert.deepEqual(reconTag(c), { label: "计数不可读" });
  assert.equal(disabledTag(d), "已停用 · 清单不可读");
});

test("结论行：点名至多 5 个需留意的数据集，写出各自不为 0 的数；没有需留意的时不出现", () => {
  assert.equal(lead(hits([row("app", { windows_pending: 4 }), row("web")])), null);
  const one = lead(hits([row("web"), row("app", { windows_missing: 1, windows_duplicate: 0 })]));
  assert.deepEqual(one, { count: 1, items: [{ dataset: "default/app", stream: "app", counts: [{ label: "缺失", n: 1n }], tag: null }], rest: 0 });
  const many = lead(
    hits([
      ...[1, 2, 3, 4, 5, 6].map((n) => row("d" + n, { windows_silent: n })),
      { dataset: "default/old", status: "disabled_manifest_unreadable" },
    ]),
  );
  assert.equal(many?.count, 7);
  assert.deepEqual(many?.items.map((i) => i.stream), ["d6", "d5", "d4", "d3", "d2"]);
  assert.equal(many?.rest, 2);
  const off = lead(hits([{ dataset: "default/old", status: "disabled_format_version" }]));
  assert.deepEqual(off?.items, [{ dataset: "default/old", stream: "old", counts: [], tag: "已停用 · 格式版本不兼容" }]);
});
