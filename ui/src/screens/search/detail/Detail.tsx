// 单条详情（REQ-AMB-UI-SEARCH-V15 单条详情一组）：停靠在结果表旁，表让出宽度，详情不遮住表；只读检索屏已到手的本页结果，
// 不发请求。字段页（正文在最前，所选时间范围内只有一个取值的字段排到最后；可筛选；每个字段有「= 加入」「≠ 排除」「加为列」
// 与「复制」）与原始 JSON 页（「复制整条」）；长于 500 个字符的值缺省收起，可展开（DETAIL-LONG，复制与筛选都按全文）；
// ↑↓ 换行，到本页两端停住、不自动翻页；焦点不在输入框中时 Esc 关闭。根元素为 `#s-detail`。

import type { ComponentChildren } from "preact";
import { useEffect, useLayoutEffect, useRef, useState } from "preact/hooks";
import { FilterInput } from "../../../components/ui/FilterInput.tsx";
import { ChevronIcon, CloseIcon, ColumnsIcon, ContextIcon, CopyIcon, EqualIcon, NotEqualIcon } from "../../../components/ui/icons.tsx";
import { intOf, rawText, type Hit, type Json } from "../../../lib/json.ts";
import { useStore } from "../../../lib/store.ts";
import { formatLocal, formatUtc } from "../../../lib/time.ts";
import { settings } from "../../../shell/settings.ts";
import { timeTitle } from "../../../shell/Time.tsx";
import { detailKeys, type Profile } from "../profile.ts";
import { type Condition, detailCondition } from "../sql.ts";
import { Value } from "../Table.tsx";
import { LONG_LIMIT, clipped } from "../explain.ts";
import { addValue, copyText, jsonParts, matches, prettyJson } from "./fields.ts";
import "./detail.css";

const SINGLE_GROUP = "所选时间范围内只有一个取值的字段";

/** 写入系统剪贴板；成功为真（DETAIL-COPY）。 */
async function writeClipboard(text: string): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    return false;
  }
}

/** 长值的收起与展开（DETAIL-LONG）：收起时前 500 个字符接「…」与「展开」，展开时全文接「收起」。 */
function Long({ text, full, open, onToggle }: { text: string; full: ComponentChildren; open: boolean; onToggle: () => void }) {
  const clip = clipped(text);
  if (clip === null) return <>{full}</>;
  return (
    <>
      {open ? full : clip + "…"}
      <button type="button" class="link detail-long" data-long={open ? "collapse" : "expand"} onClick={onToggle}>
        {open ? "收起" : "展开"}
      </button>
    </>
  );
}

export interface DetailProps {
  /** 本页结果与当前行的下标。 */
  hits: readonly Hit[];
  index: number;
  onIndex: (i: number) => void;
  /** 按时刻显示的键（同结果表）。 */
  timeKeys: ReadonlySet<string>;
  /** 取得这批结果的检索请求所带各全文条件的文本（标出用）。 */
  textTerms: readonly string[];
  /** 正文字段（该批结果在条件模式下取得、字段表里有时），没有时为 null。 */
  body: string | null;
  /** 当前数据集可用的字段概况（结果在 SQL 模式下取得时给 null：不分「只有一个取值」一组）。 */
  profile: Profile | null;
  /** 「= 加入」「≠ 排除」：条件模式下加入条件并立即检索，SQL 模式下插到光标处，由检索屏按模式处理。 */
  onAdd: (c: Condition) => void;
  /** 结果表此刻的各列；null 为不提供「加为列」（SQL 模式的结果）。 */
  columns: ReadonlySet<string> | null;
  onColumn: (key: string) => void;
  onClose: () => void;
  /** 提供「看前后记录」时的处理（参数为是否勾选「保留当前条件」）；不提供时为 undefined（CONTEXT-ENTRY）。 */
  onContext?: ((keepConditions: boolean) => void) | undefined;
}

/** 键盘事件发自输入框时，↑↓ 与 Esc 留给输入框。 */
const inInput = (e: KeyboardEvent): boolean => {
  const t = e.target as HTMLElement | null;
  return t !== null && (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.tagName === "SELECT" || t.isContentEditable);
};

const NONE: ReadonlySet<string> = new Set();

export function Detail(p: DetailProps) {
  const { timezone } = useStore(settings);
  const [page, setPage] = useState<"fields" | "json">("fields");
  const [filter, setFilter] = useState("");
  const [keepConditions, setKeepConditions] = useState(false);
  /**
   * 展开着的长值：字段页按 `f:<键>`，原始 JSON 页按 `j:<位置>`；换一行时都收起。集合连同它所属的那一行一起存，
   * 渲染时比对：行变了就当空集。不用 effect 在绘制后清空——详情刚打开或刚换行时紧接着点「展开」，effect 会在点击之后
   * 才执行，把刚展开的值又收起。
   */
  const [openedFor, setOpenedFor] = useState<{ hit: Hit | undefined; keys: ReadonlySet<string> }>({ hit: undefined, keys: new Set() });
  /** 刚复制完的结果：「已复制」或「无法复制」，过一会儿消失。 */
  const [copied, setCopied] = useState<{ text: string; seq: number } | null>(null);
  const copySeq = useRef(0);
  const n = p.hits.length;
  const hit = p.hits[p.index];
  const opened: ReadonlySet<string> = openedFor.hit === hit ? openedFor.keys : NONE;
  useEffect(() => {
    if (copied === null) return undefined;
    const t = setTimeout(() => setCopied((c) => (c?.seq === copied.seq ? null : c)), 2000);
    return () => clearTimeout(t);
  }, [copied]);
  const toggle = (key: string): void =>
    setOpenedFor((o) => {
      const next = new Set(o.hit === hit ? o.keys : NONE);
      if (!next.delete(key)) next.add(key);
      return { hit, keys: next };
    });
  /** 复制：不发请求、不改检索屏的输入，当场说「已复制」（DETAIL-COPY）。 */
  const copy = (text: string): void => {
    const seq = ++copySeq.current;
    void writeClipboard(text).then((ok) => setCopied({ text: ok ? "已复制" : "无法复制", seq }));
  };
  // 到头用按钮的状态表达：第一行时「上一条」不可用，最后一行时「下一条」不可用；按 ↑ ↓ 到头停在原行
  const atFirst = p.index <= 0;
  const atLast = p.index >= n - 1;

  const move = (d: -1 | 1): void => {
    const i = p.index + d;
    if (i >= 0 && i < n) p.onIndex(i);
  };

  // 键盘：只挂一次，经 ref 取此刻的处理
  const keys = useRef({ move, onClose: p.onClose });
  keys.current = { move, onClose: p.onClose };
  useLayoutEffect(() => {
    const onKey = (e: KeyboardEvent): void => {
      if (e.defaultPrevented || e.isComposing || inInput(e)) return;
      if (e.key === "Escape") {
        e.preventDefault();
        keys.current.onClose();
      } else if (e.key === "ArrowUp" || e.key === "ArrowDown") {
        e.preventDefault();
        keys.current.move(e.key === "ArrowUp" ? -1 : 1);
      }
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, []);

  if (hit === undefined) return null;
  const ts = intOf(hit.get("_timestamp"));
  const shown = (k: string, v: Json | undefined): string => {
    const us = p.timeKeys.has(k) ? intOf(v) : null;
    return us !== null ? formatLocal(us, timezone) : rawText(v);
  };
  const order = detailKeys(hit.keys(), p.body !== null && hit.has(p.body) ? p.body : null, p.profile);

  const row = (k: string, dim: boolean) => {
    const v = hit.get(k) as Json;
    if (!matches(filter, k, shown(k, v))) return null;
    const add = (negate: boolean): void => p.onAdd(detailCondition(k, negate, addValue(v)));
    const isColumn = p.columns?.has(k) === true;
    return (
      <tr data-key={k} class={dim ? "dim" : undefined}>
        <th class="key" data-verbatim title={k}>
          {k}
        </th>
        <td class="value" title={clipped(shown(k, v)) === null ? shown(k, v) : undefined} data-verbatim>
          <Long text={shown(k, v)} full={<Value v={v} time={p.timeKeys.has(k)} terms={p.textTerms} />} open={opened.has("f:" + k)} onToggle={() => toggle("f:" + k)} />
        </td>
        <td class="adds">
          {/* 四个按钮位：没有「加为列」的行（`_timestamp`）留空位，各行的「=」「≠」「复制」上下对齐 */}
          <span>
          <button type="button" class="ib sm copy" data-copy aria-label="复制" data-tip="复制" onClick={() => copy(copyText(v))}>
            <CopyIcon />
          </button>
          <button type="button" class="ib sm add-eq" aria-label="= 加入" data-tip="= 加入" onClick={() => add(false)}>
            <EqualIcon />
          </button>
          <button type="button" class="ib sm add-ne" aria-label="≠ 排除" data-tip="≠ 排除" onClick={() => add(true)}>
            <NotEqualIcon />
          </button>
          {p.columns !== null && k !== "_timestamp" ? (
            <button
              type="button"
              class="ib sm add-col"
              data-col-toggle
              aria-pressed={isColumn}
              aria-label={isColumn ? "移出这一列" : "加为列"}
              data-tip={isColumn ? "移出这一列" : "加为列"}
              onClick={() => p.onColumn(k)}
            >
              <ColumnsIcon />
            </button>
          ) : (
            <span aria-hidden="true" />
          )}
          </span>
        </td>
      </tr>
    );
  };
  const main = order.main.map((k) => row(k, false)).filter((r) => r !== null);
  const single = order.single.map((k) => row(k, true)).filter((r) => r !== null);

  return (
    <aside id="s-detail" class="panel detail" aria-label="单条详情">
      <header class="detail-head">
        {ts !== null ? (
          <span id="s-detail-time" class="detail-time time" title={timeTitle(ts, timezone)} data-utc={formatUtc(ts)}>
            {formatLocal(ts, timezone)}
          </span>
        ) : (
          <span class="detail-time">单条详情</span>
        )}
        <span id="s-detail-pos" class="detail-pos">
          {p.index + 1 + " / " + n}
        </span>
        <span class="grow" />
        <span class="detail-copied" id="s-detail-copied" role="status">
          {copied?.text ?? ""}
        </span>
        <button type="button" class="ib up" id="s-detail-prev" aria-label="上一条" data-tip="上一条" disabled={atFirst} onClick={() => move(-1)}>
          <ChevronIcon />
        </button>
        <button type="button" class="ib down" id="s-detail-next" aria-label="下一条" data-tip="下一条" disabled={atLast} onClick={() => move(1)}>
          <ChevronIcon />
        </button>
        <button type="button" class="ib" id="s-detail-close" aria-label="关闭" data-tip="关闭" onClick={p.onClose}>
          <CloseIcon />
        </button>
      </header>
      <div class="detail-tabs">
        <span class="seg" role="tablist">
          <button type="button" role="tab" id="s-detail-tab-fields" aria-selected={page === "fields"} aria-pressed={page === "fields"} onClick={() => setPage("fields")}>
            字段
          </button>
          <button type="button" role="tab" id="s-detail-tab-json" aria-selected={page === "json"} aria-pressed={page === "json"} onClick={() => setPage("json")}>
            原始 JSON
          </button>
        </span>
        {page === "json" && (
          <button type="button" class="link" id="s-detail-copy-all" onClick={() => copy(prettyJson(hit))}>
            <CopyIcon />
            复制整条
          </button>
        )}
        {page === "fields" && (
          <FilterInput id="s-detail-filter" inputClass="detail-filter" label="按字段名或值筛选" placeholder="筛选字段名或值" value={filter} onValue={setFilter} />
        )}
      </div>
      {p.onContext !== undefined && (
        <div class="detail-context">
          <button type="button" class="link" id="s-detail-context" onClick={() => p.onContext?.(keepConditions)}>
            <ContextIcon />
            看前后记录
          </button>
          <label>
            <input type="checkbox" id="s-detail-keep" checked={keepConditions} onChange={(e) => setKeepConditions(e.currentTarget.checked)} />
            保留当前条件
          </label>
        </div>
      )}
      <div class="detail-body">
        {page === "fields" ? (
          <table class="detail-fields" id="s-detail-fields">
            {main.length > 0 && <tbody class="group" data-group="">{main}</tbody>}
            {single.length > 0 && (
              <tbody class="group" data-group="one">
                <tr class="group-name">
                  <th colSpan={3}>{SINGLE_GROUP}</th>
                </tr>
                {single}
              </tbody>
            )}
          </table>
        ) : (
          <pre class="detail-json" id="s-detail-json" data-verbatim>
            {jsonParts(hit, LONG_LIMIT).map((part) =>
              typeof part === "string" ? (
                part
              ) : (
                <span data-path={part.path}>
                  <Long text={part.text} full={part.text} open={opened.has("j:" + part.path)} onToggle={() => toggle("j:" + part.path)} />
                </span>
              ),
            )}
          </pre>
        )}
      </div>
    </aside>
  );
}
