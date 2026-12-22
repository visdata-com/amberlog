// 检索屏（REQ-AMB-UI-SEARCH-V15）：记录表是底，详情停靠在右侧、表让出宽度。换数据集、改时间范围、点字段栏的取值等一次
// 点击就完成的事立即检索（AUTO-QUERY）；在条件框里加入、删除条件与收窄只暂存为未生效的改动，点「查询」才查（STAGED）。查询栏一行是一次查询：数据集、时间范围、条件或 SQL、「查询」；字段栏按字段概况分三组；结果头里是总条数、
// 出处与分布图。屏内的状态放在一个可变对象里（改完调 redraw）：同一个操作里先后改的几项当场可读，「同一操作只发起一次」
// 「还原之后立即发起检索」都不必等下一次渲染。退格删条件、清空查询历史、从查询历史恢复之后就地给「撤销」（UNDO）；写法有误按
// `reason` 说明（SQL-ERROR），数据集不存在只在结果头说一次（DATASET-MISSING）；看前后记录记一条浏览历史（CONTEXT-HISTORY）。

import type { ComponentChildren } from "preact";
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { Button } from "../../components/ui/Button.tsx";
import { BrandMark, ChevronIcon, InfoIcon, UndoIcon } from "../../components/ui/icons.tsx";
import { Num, intOf, rawText, toJsonText, type Hit, type Json } from "../../lib/json.ts";
import { useStore } from "../../lib/store.ts";
import { DAY_US, HOUR_US, MINUTE_US, nowUs } from "../../lib/time.ts";
import { type FieldsOutcome, postSearch, type Query } from "../../shell/api.ts";
import { DatasetInput } from "../../shell/DatasetInput.tsx";
import { datasetOf, datasets, setDatasets, streamOf } from "../../shell/datasets.ts";
import { entries, show } from "../../shell/entries.ts";
import { CANCELLED, EMPTY, TOO_MANY, errorLines } from "../../shell/errors.ts";
import { condInput, focusAfterVanish } from "../../shell/focus.ts";
import { closeGuide, guide } from "../../shell/guide.ts";
import { usePopover } from "../../shell/Popover.tsx";
import { Provenance, RangeControl, type RangeHandle } from "../../shell/RangeControl.tsx";
import { summaryTime } from "../../shell/range-control.ts";
import { shownView, useResultRequest, useTokenRetry, type ResultRequest, type ResultView } from "../../shell/requests.ts";
import { ErrorNotice, MissingNotice, Skeleton, SlowCancel, StaleNote, useTicking } from "../../shell/ResultStack.tsx";
import { groupInt } from "../ledger/format.ts";
import { onTokenConfirmed, settings } from "../../shell/settings.ts";
import { ShortTime, Time } from "../../shell/Time.tsx";
import { useTimeRange, type QuickChoice, type TimeRange } from "../../shell/TimeRange.tsx";
import { TokenGate } from "../../shell/TokenGate.tsx";
import { TzHint } from "../../shell/TzHint.tsx";
import { readRange, replaceView, useViewPort, viewChanged, writeRange } from "../../shell/views.ts";
import { writeRangeParams } from "../../shell/view-params.ts";
import { type Bar, bars, countsByStart, pageRows, total } from "./chart.ts";
import { type Chip, CondBox, chipText } from "./CondBox.tsx";
import { conditionDraft } from "./conditionInput.ts";
import { combine, contextQueries, sameObject, whereOf, type ContextResult } from "./context/context.ts";
import { Detail } from "./detail/Detail.tsx";
import { infoItems, intervalLabel, sqlExplain } from "./explain.ts";
import { type Field, isStreamName } from "./fields.ts";
import { FieldsBar, type ValueRow, type Values } from "./FieldsBar.tsx";
import { FULLTEXT_LIMIT_TEXT, FULLTEXT_LIMIT_US, FULLTEXT_NARROW_US, SQL_FULLTEXT_NOTE, fulltextBlocked, narrowOnAdd } from "./fulltext.ts";
import { Histogram } from "./Histogram.tsx";
import { buckets, chooseInterval, zoomRange } from "./histogram.ts";
import { type HistoryItem, type HistoryRange, sameCondition } from "./history/history.ts";
import { HistoryPanel } from "./history/HistoryPanel.tsx";
import { addHistory, clearHistory, history as historyStore, restoreHistory } from "./history/store.ts";
import { type Profile, bodyField, hintNames, readProfile, tableColumns } from "./profile.ts";
import { SearchGuide } from "./SearchGuide.tsx";
import {
  type Condition, conditionSql, countSql, detailCondition, histogramSql, insertAtCursor, mentionsFulltext, searchSql, selectSql,
  sqlString, timeColumns, valuesSql, whereClause,
} from "./sql.ts";
import { Table } from "./Table.tsx";
import { readView, writeView } from "./view.ts";
import { zoneOf } from "./zone.ts";
import "./search.css";

const SIZE = 100;
const HIST_SIZE = 1000;
const PROFILE_SIZE = 10000;
const QUICK: QuickChoice[] = [
  { label: "15 分钟", us: 15n * MINUTE_US },
  { label: "1 小时", us: HOUR_US },
  { label: "6 小时", us: 6n * HOUR_US },
  { label: "24 小时", us: 24n * HOUR_US },
  { label: "7 天", us: 7n * DAY_US },
  { label: "30 天", us: 30n * DAY_US },
];
/** 不并排列出、列在弹层「更多范围」里的两项（RANGE-CUSTOM）。 */
const MORE: QuickChoice[] = QUICK.filter((c) => c.us === 6n * HOUR_US || c.us === 30n * DAY_US);

// 浏览器本地存储里的三项（LOCAL-STORAGE）：分布图与字段栏的收起状态、各数据集用户选的列
const HIST_KEY = "amberlog.search.histogram";
const FIELDS_KEY = "amberlog.search.fields";
const COLUMNS_KEY = "amberlog.search.columns";
/** 上次的数据集与时间范围（LAST-VIEW）。 */
const LAST_KEY = "amberlog.search.last";

/** 读上次的数据集与时间范围；没有或读不出时为 null。 */
function loadLast(): { ds: string; range: HistoryRange } | null {
  try {
    const v: unknown = JSON.parse(loadText(LAST_KEY) ?? "null");
    if (v === null || typeof v !== "object") return null;
    const o = v as { ds?: unknown; quick?: unknown; start?: unknown; end?: unknown };
    if (typeof o.ds !== "string" || o.ds === "") return null;
    const int = (x: unknown): bigint | null => (typeof x === "string" && /^\d+$/.test(x) ? BigInt(x) : null);
    const quick = int(o.quick);
    if (quick !== null) return { ds: o.ds, range: { quick } };
    const start = int(o.start);
    const end = int(o.end);
    return start !== null && end !== null && start < end ? { ds: o.ds, range: { start, end } } : null;
  } catch {
    return null;
  }
}
function loadText(key: string): string | null {
  try {
    return localStorage.getItem(key);
  } catch {
    return null;
  }
}
function saveText(key: string, value: string): void {
  try {
    localStorage.setItem(key, value);
  } catch {
    // 存储不可用时照常工作，只是不记
  }
}
function loadColumns(): Map<string, string[]> {
  const out = new Map<string, string[]>();
  try {
    const v: unknown = JSON.parse(loadText(COLUMNS_KEY) ?? "{}");
    if (v !== null && typeof v === "object" && !Array.isArray(v)) {
      for (const [k, cols] of Object.entries(v)) {
        if (Array.isArray(cols) && cols.every((c) => typeof c === "string")) out.set(k, cols as string[]);
      }
    }
  } catch {
    // 读不出时当作没有选过
  }
  return out;
}

const FIELDS_FAIL = "无法读取字段列表";
const VALUES_TOO_MANY = "取值太多，无法统计";
const CENTER_MISSING = "与这条记录同一时刻的记录过多，无法标出这条记录";
const CONTEXT_FEW = "这条记录前后 1 小时内的记录不足 20 条";
const NARROW_WHY = "全文条件在更长的范围上很慢";
const HINT_LOOSEN = "可以放宽时间范围";
const HINT_FEWER = "可以去掉一个条件，或放宽时间范围";
const HINT_LATEST = "这个数据集最新的记录在 ";
/** 「撤销」至少显示这么久（UNDO）。 */
const UNDO_MS = 10000;

/** 附属请求得到 401：只在口令处说（REQ-AMB-UI-CONSOLE-V17-TOKEN-SUB-401）。 */
const isUnauthorized = (o: { kind: string; status?: number }): boolean => o.kind === "http" && o.status === 401;
/** 应答是「数据集不存在」（DATASET-MISSING）。 */
const isNoStream = (o: { kind: string; status?: number; reason?: string | null }): boolean =>
  o.kind === "http" && o.status === 400 && o.reason === "stream_not_found";

/** 字段列表请求失败时字段栏显示的各行（FIELDS-FAIL）。 */
function fieldsErrorLines(o: Exclude<FieldsOutcome, { kind: "ok" } | { kind: "aborted" }>): string[] {
  if (o.kind === "connect") return [FIELDS_FAIL];
  return o.reason !== null ? [FIELDS_FAIL, String(o.status), o.reason] : [FIELDS_FAIL, String(o.status)];
}

/** 打开页面时查一次数据集候选；得到 401 时在口令被修改后再查一次（DATASET-QUERY、DATASET-FAIL）。 */
function useDatasetCandidates(req: ResultRequest): void {
  useEffect(() => {
    let off: (() => void) | null = null;
    const run = async (): Promise<void> => {
      const now = nowUs();
      let confirmed = false;
      const watch = onTokenConfirmed(() => {
        confirmed = true;
      });
      const o = await req.ancillary({ sql: "SELECT dataset, time_max FROM _ledger", start_time: now - MINUTE_US, end_time: now, size: 10000 }, "datasets");
      watch();
      if (o === null) return;
      if (o.kind === "ok") setDatasets(o.hits);
      else if (o.kind === "http" && o.status === 401 && confirmed) {
        // 应答到达之前口令已被修改：马上再查一次
        void run();
      } else if (o.kind === "http" && o.status === 401 && off === null) {
        off = onTokenConfirmed(() => {
          off?.();
          off = null;
          void run();
        });
      }
    };
    void run();
    return () => off?.();
  }, [req]);
}

/** 分布请求的输入：stream、检索请求的 ` WHERE ` 部分与时间范围（改时区、「重画分布图」时沿用）。 */
interface HistInput {
  stream: string;
  where: string;
  start: bigint;
  end: bigint;
}

type Chart =
  | { kind: "none" }
  | { kind: "bars"; name: string; us: bigint; zone: string; bars: Bar[]; range: [bigint, bigint] }
  | { kind: "busy" }
  | { kind: "error"; lines: string[] };

/** 一次发起检索。 */
interface Launched {
  mode: "cond" | "sql";
  query: Query;
  /** 这次检索请求所带的各条件（条件模式）。 */
  conds: readonly Condition[];
  stream: string;
  /** 检索请求的 ` WHERE ` 部分（条件模式；不含 ` ORDER BY`）。 */
  where: string;
}

/** 正在显示的上下文结果（上下文浏览一组）：t 为打开详情的那一行的 `_timestamp`，`stream` 为所查的 stream。 */
interface Context extends ContextResult {
  t: bigint;
  stream: string;
}

/** 引起发起检索的事：点「查询」（或回车）、加入或删除条件、时间范围被设定、其余（数据集改变、切回条件模式、恢复、重试）。 */
type Cause = "button" | "cond" | "range" | "other";

/** 撤销恢复时要还原的检索屏（UNDO）：选那一项之前的输入、结果与各标记。 */
interface Snapshot {
  fields: Pick<
    State,
    | "stream" | "current" | "mode" | "chips" | "input" | "condError" | "sql" | "sqlBase" | "sqlApplied" | "confirming" | "ascending"
    | "chart" | "count" | "launched" | "histInput" | "sqlNote" | "detail" | "viewed" | "expanded" | "ctx" | "inContext" | "profileAsked"
    | "narrowed" | "applied" | "preNarrow" | "sqlFromStaged" | "zoomed" | "missing" | "badBox"
  >;
  range: HistoryRange | null;
  view: ResultView;
}

/** 此刻可以撤销的那一次操作（UNDO；同一时刻只有最近一次）。 */
type Undo =
  | { kind: "chip"; chip: Chip; at: number; narrowed: State["narrowed"] }
  | { kind: "clear"; items: readonly HistoryItem[] }
  | { kind: "restore"; snap: Snapshot };

const numText = (v: Json | undefined): string | null => (v instanceof Num ? v.text : null);

/** 浏览历史条目 state 里记的上下文结果条目编号（CONTEXT-HISTORY）；没有时为 null。 */
const entryId = (state: unknown): number | null => {
  const v = state !== null && typeof state === "object" ? (state as { amberlogContext?: unknown }).amberlogContext : undefined;
  return typeof v === "number" ? v : null;
};

const snapOf = (range: TimeRange): HistoryRange | null => {
  const m = range.model;
  if (m.quick !== null) return { quick: m.quick };
  return m.start !== null && m.end !== null ? { start: m.start, end: m.end } : null;
};
const snapKey = (r: HistoryRange | null): string => (r === null ? "" : "quick" in r ? "q" + r.quick : r.start + "-" + r.end);

/** SQL 文本在出处里至多写这么多字符（PROVENANCE）。 */
const PROV_SQL = 80;

/**
 * 出处里这批结果所用的查询（REQ-AMB-UI-SEARCH-V15-PROVENANCE）：条件模式写 stream 名与各条件（写法同条件框），SQL 模式写 SQL 文本
 * （长于 80 个字符时写前 80 个接「…」，悬停见全文）。
 */
function ProvLead({ l }: { l: Launched }) {
  if (l.mode === "sql") {
    const chars = Array.from(l.query.sql);
    const long = chars.length > PROV_SQL;
    return (
      <span class="prov__sql" id="s-prov-sql" data-verbatim title={long ? l.query.sql : undefined}>
        {long ? chars.slice(0, PROV_SQL).join("") + "…" : l.query.sql}
      </span>
    );
  }
  return (
    <>
      <span data-verbatim>{l.stream}</span>
      {l.conds.map((c) => (
        <span class="prov__cond" data-verbatim>
          {chipText(c)}
        </span>
      ))}
    </>
  );
}

/** 屏内的状态。 */
interface State {
  /** 数据集输入框里的文字。 */
  stream: string;
  /** 当前数据集（CURRENT-DATASET）；没有时为空串。 */
  current: string;
  mode: "cond" | "sql";
  chips: Chip[];
  /** 草稿（DRAFT）与它的提示。 */
  input: string;
  condError: string | null;
  sql: string;
  /** 切到 SQL 模式（或恢复、还原）时填入的文本（TO-COND 据此判断改过没有）。 */
  sqlBase: string;
  /** 最近一次在 SQL 模式下发起检索所用的文本；填入之后还没有发起过时为填入的文本（STAGED、VIEW）。 */
  sqlApplied: string;
  confirming: boolean;
  ascending: boolean;
  /** 分布图收起着（HIST-COLLAPSE）。 */
  collapsed: boolean;
  chart: Chart;
  count: bigint | null;
  /** 最近一次发起检索。 */
  launched: Launched | null;
  histInput: HistInput | null;
  sqlNote: boolean;
  /** 打开着详情的一行，与刚看过的一行。 */
  detail: number | null;
  viewed: number;
  /** 各 stream 的字段表（FIELDS-TABLE）与字段列表请求的出错文字，只在本次页面里。 */
  tables: Map<string, readonly Field[]>;
  fieldErrors: Map<string, string[]>;
  fieldsCollapsed: boolean;
  fieldsFilter: string;
  noneOpen: boolean;
  /** 展开着取值的那个字段（VALUES-REQUEST：同一时刻至多一个）。 */
  expanded: { field: string; values: Values } | null;
  ctx: Context | null;
  /** 结果区此刻的说明来自上下文请求（CONTEXT-FAIL：不占结果头、结果不算已过时）。 */
  inContext: boolean;
  /** 各 stream 的字段概况（FIELD-PROFILE）；最近一次字段概况请求失败的 stream。 */
  profiles: Map<string, Profile>;
  profileBad: Set<string>;
  /** 最近一次发出的字段概况请求：stream 与时间范围；`done` 为假表示它尚未得到响应。 */
  profileAsked: { key: string; done: boolean; failed: boolean } | null;
  /** 各数据集用户选的列（TABLE-COLUMNS）。 */
  chosen: Map<string, string[]>;
  /** 界面收窄了时间范围（FULLTEXT-NARROW）：收窄之前与之后的时间范围。 */
  narrowed: { from: HistoryRange; to: HistoryRange } | null;
  /**
   * 已生效的条件（STAGED 用来作比较的那一组）：最近一次在条件模式下发起检索所用的，或其后由查询历史、页面地址设定的。
   * 条件框中的条件与它不同，就是条件有未生效的改动。
   */
  applied: readonly Condition[];
  /** 时间范围是收窄所得、收窄以来还没有发起过检索（STAGED）：收窄之前的时间范围（视图里写它，VIEW）；否则为 null。 */
  preNarrow: HistoryRange | null;
  /** 由条件模式切到 SQL 模式时条件有未生效的改动、切换以来还没有发起过检索（STAGED）：切换之前的视图查询串；否则为 null。 */
  sqlFromStaged: string | null;
  /** 各次点柱缩放之前的时间范围（HIST-ZOOM-BACK）。 */
  zoomed: HistoryRange[];
  infoOpen: boolean;
  /** 此刻可以撤销的操作（UNDO）；没有时为 null。 */
  undo: Undo | null;
  /** 认定不存在的当前数据集（DATASET-MISSING）：数据集输入框标出，直到当前数据集改变；没有时为 null。 */
  missing: string | null;
  /** 检索请求得到写法有误的应答：标出条件框或 SQL 文本框，直到其中的内容被修改或又发起了检索（SQL-ERROR）。 */
  badBox: boolean;
  /**
   * 上下文结果的浏览历史条目（CONTEXT-HISTORY）：`id` 记在条目的 state 里；`ctx` 为这个条目上显示过的上下文结果，
   * `seq` 为那时的发起检索编号（其后又发起过检索的，前进时不再显示它）。
   */
  ctxEntry: { id: number; ctx: Context; seq: number } | null;
  /** 下一次发起检索不记入查询历史（恢复上次的数据集与时间范围，LAST-VIEW）。 */
  quiet: boolean;
  /** 下一次发起检索把地址改写在当前的浏览历史条目上，不新增条目（LAST-VIEW）。 */
  replaceUrl: boolean;
}

const initial = (): State => ({
  stream: "",
  current: "",
  mode: "cond",
  chips: [],
  input: "",
  condError: null,
  sql: "",
  sqlBase: "",
  sqlApplied: "",
  confirming: false,
  ascending: false,
  collapsed: loadText(HIST_KEY) === "collapsed",
  chart: { kind: "none" },
  count: null,
  launched: null,
  histInput: null,
  sqlNote: false,
  detail: null,
  viewed: -1,
  tables: new Map(),
  fieldErrors: new Map(),
  fieldsCollapsed: loadText(FIELDS_KEY) === "collapsed",
  fieldsFilter: "",
  noneOpen: false,
  expanded: null,
  ctx: null,
  inContext: false,
  profiles: new Map(),
  profileBad: new Set(),
  profileAsked: null,
  chosen: loadColumns(),
  narrowed: null,
  applied: [],
  preNarrow: null,
  sqlFromStaged: null,
  zoomed: [],
  infoOpen: false,
  undo: null,
  missing: null,
  badBox: false,
  ctxEntry: null,
  quiet: false,
  replaceUrl: false,
});

export function SearchScreen({ hidden }: { hidden: boolean }) {
  const req = useResultRequest({ keepPrevious: true });
  const range = useTimeRange(QUICK, HOUR_US);
  useStore(range.store);
  const { list, timeMax } = useStore(datasets);
  const { timezone } = useStore(settings);
  const guideOpen = useStore(guide).open;
  const s = useRef<State>(null as unknown as State);
  if (s.current === null) s.current = initial();
  const st = s.current;
  const [, tick] = useState(0);
  const redraw = (): void => tick((n) => n + 1);
  const nextId = useRef(1);
  const cursor = useRef<number | null>(null);
  /** 发起检索的编号：等字段表期间又发起了一次的，先前那一次不再发。 */
  const launchSeq = useRef(0);
  /** 上下文结果的浏览历史条目的编号（CONTEXT-HISTORY）。 */
  const ctxIds = useRef(0);
  /** 上一次画出的上下文结果：换了一批时把中心行滚进可视区域（CONTEXT-VIEW）。 */
  const ctxDrawn = useRef<Context | null>(null);
  /** 尚未得到响应的字段列表请求：stream → 它完成时兑现的 Promise。 */
  const fieldsPending = useRef(new Map<string, Promise<void>>());
  /** 各检索请求所属的那次发起检索（结果表的列、时刻列、全文标出、翻页与排序按它）。 */
  const launchedOf = useRef(new WeakMap<Query, Launched>());
  /** 最近一次发出的检索请求（「保留当前条件」取它的 WHERE 部分）。 */
  const lastSearch = useRef<Query | null>(null);
  /** 指针按在「查询」上（数据集输入框因此失去焦点时，不另按数据集改变发起一次）。 */
  const pressing = useRef(false);
  const handle = useMemo<RangeHandle>(() => ({ open: () => {}, toggle: () => {} }), []);
  /** 耗时与扫描量的入口与弹层（关法同其他弹层，Popover.tsx）。 */
  const infoTrigger = useRef<HTMLButtonElement>(null);
  const infoPanel = useRef<HTMLSpanElement>(null);
  useDatasetCandidates(req);

  const table = st.current === "" ? undefined : st.tables.get(st.current);
  /** 条件模式下按当前数据集的字段表写字面量（LITERAL；取写出 SQL 之时的字段表）。 */
  const utf8 = (f: string): boolean => (st.tables.get(st.current) ?? []).some((x) => x.name === f && x.type === "Utf8");
  const conds = (): Condition[] => st.chips.map((c) => c.cond);
  /** 条件有未生效的改动（STAGED ①）：条件与已生效的不同、收窄而没查过、或条件框中有草稿。 */
  const condStaged = (): boolean =>
    st.mode === "cond" &&
    (st.preNarrow !== null ||
      st.input.trim() !== "" ||
      st.chips.length !== st.applied.length ||
      st.chips.some((c, i) => !sameCondition(c.cond, st.applied[i]!)));
  /** SQL 文本有未生效的改动（STAGED ②）。 */
  const sqlStaged = (): boolean => st.mode === "sql" && (st.sql !== st.sqlApplied || st.sqlFromStaged !== null);
  /** 有未生效的改动（STAGED）：条件的，或 SQL 文本的。 */
  const staged = (): boolean => condStaged() || sqlStaged();
  const blocked = (): boolean => st.mode === "cond" && fulltextBlocked(conds(), range.length());
  /** 此刻不得发起检索（QUERY）。 */
  const cannotQuery = (): boolean => req.queryDisabled || (st.mode === "cond" && (st.current === "" || blocked()));

  // ---- 附属请求 ----

  const requestFields = (name: string): void => {
    const p: Promise<void> = req.fields(name, "fields:" + name).then((o) => {
      if (fieldsPending.current.get(name) === p) fieldsPending.current.delete(name);
      if (o === null || o.kind === "aborted") return;
      if (o.kind === "ok") {
        // 成功：先前的出错文字消失（REQ-AMB-UI-CONSOLE-V17-ERR-CLEARED）
        st.tables.set(name, o.fields);
        st.fieldErrors.delete(name);
      } else if (isUnauthorized(o) || isNoStream(o)) {
        // 401 只在口令处说（TOKEN-SUB-401）；数据集不存在只在结果头说（DATASET-MISSING）
        st.fieldErrors.delete(name);
      } else {
        st.fieldErrors.set(name, fieldsErrorLines(o));
      }
      redraw();
    });
    fieldsPending.current.set(name, p);
  };

  const requestProfile = async (stream: string, key: string, start: bigint, end: bigint): Promise<void> => {
    const asked = { key, done: false, failed: false };
    st.profileAsked = asked;
    const sql = "SELECT * FROM _field_profile WHERE dataset = " + sqlString(datasetOf(stream));
    // 同一个槽：新的字段概况请求中止尚未得到响应的上一个（FIELD-PROFILE-REQUEST）
    const o = await req.inSlot("profile", (signal) => postSearch({ sql, start_time: start, end_time: end, size: PROFILE_SIZE, from: 0 }, signal));
    if (st.profileAsked !== asked) return;
    if (o === null) {
      // 被「取消」中止：当作没有发过，下一次发起检索时再发
      st.profileAsked = null;
      return;
    }
    asked.done = true;
    if (o.kind === "ok") {
      st.profiles.set(stream, readProfile(o.hits));
      st.profileBad.delete(stream);
    } else {
      // 失败：字段栏不分组，也不按这一页的结果估算（FIELD-PROFILE-FAIL）
      asked.failed = true;
      st.profileBad.add(stream);
    }
    redraw();
  };

  const requestValues = async (f: string, l: Launched): Promise<void> => {
    st.expanded = { field: f, values: { kind: "loading" } };
    const q = l.query;
    const vq: Query = { sql: valuesSql(l.stream, l.where, f), start_time: q.start_time, end_time: q.end_time, size: 10, from: 0 };
    const o = await req.inSlot("values", (signal) => postSearch(vq, signal));
    if (o === null || st.expanded?.field !== f) return;
    let v: Values;
    if (isUnauthorized(o)) {
      // 只在口令处说（TOKEN-SUB-401）：取值收起
      st.expanded = null;
      redraw();
      return;
    }
    if (o.kind === "ok") {
      const rows: ValueRow[] = o.hits.map((h) => {
        const x = h.get(f);
        return { json: x === undefined ? "null" : toJsonText(x), isString: typeof x === "string", text: rawText(x), n: rawText(h.get("n__")) };
      });
      v = { kind: "ok", rows };
    } else if (o.kind === "http" && o.status === 400 && o.reason === "query_memory_exceeded") {
      v = { kind: "error", lines: [VALUES_TOO_MANY] };
    } else {
      v = { kind: "error", lines: errorLines(o) };
    }
    st.expanded = { field: f, values: v };
    redraw();
  };

  /** 收起展开着的取值，中止尚未得到响应的取值请求（VALUES-RESET）。 */
  const resetValues = (): void => {
    req.dropSlot("values");
    st.expanded = null;
  };

  const sendHist = async (h: HistInput): Promise<void> => {
    const tz = settings.get().timezone;
    const zone = zoneOf(tz);
    const iv = chooseInterval(h.start, h.end, zone);
    st.chart = { kind: "none" };
    st.count = null;
    const q: Query = { sql: histogramSql(h.stream, h.where, iv.name), start_time: h.start, end_time: h.end, size: HIST_SIZE, from: 0 };
    // 同一个槽：更晚的分布请求、计数请求中止先发的（QUERY-SUPERSEDE）
    const o = await req.inSlot("total", (signal) => postSearch(q, signal));
    if (o === null) return;
    if (o.kind === "ok") {
      const rows = o.hits.map((x) => ({ t: numText(x.get("t")), n: numText(x.get("n")) }));
      const starts = buckets(h.start, h.end, iv.us, zone);
      st.chart = { kind: "bars", name: iv.name, us: iv.us, zone: tz, bars: bars(starts, countsByStart(rows)), range: [h.start, h.end] };
      st.count = total(rows);
    } else if (isUnauthorized(o) || isNoStream(o)) {
      // 401 只在口令处说（TOKEN-SUB-401）；数据集不存在只在结果头说（DATASET-MISSING）
      st.chart = { kind: "none" };
    } else {
      // HIST-FAIL 只说「得到 HTTP 429」，不论响应体
      st.chart = o.kind === "http" && o.status === 429 ? { kind: "busy" } : { kind: "error", lines: errorLines(o) };
    }
    redraw();
  };

  const sendCount = async (h: HistInput): Promise<void> => {
    st.chart = { kind: "none" };
    st.count = null;
    const q: Query = { sql: countSql(h.stream, h.where), start_time: h.start, end_time: h.end, size: 1, from: 0 };
    const o = await req.inSlot("total", (signal) => postSearch(q, signal));
    if (o === null || o.kind !== "ok") return;
    const n = numText(o.hits[0]?.get("n"));
    st.count = n !== null && /^\d+$/.test(n) ? BigInt(n) : null;
    redraw();
  };

  // ---- 检索请求与结果 ----

  /** 结果表换成另一批结果时详情跟着走（DETAIL-FOLLOW）：有相同的行时显示第一个，没有时显示第一行，新结果为空时关闭。 */
  const follow = (open: Hit | undefined, rows: readonly Hit[]): void => {
    st.viewed = -1;
    if (open === undefined) {
      st.detail = null;
      return;
    }
    const i = rows.findIndex((h) => sameObject(h, open));
    st.detail = rows.length === 0 ? null : Math.max(0, i);
  };

  /** 结果表此刻显示的各行（上下文结果或检索请求的结果）。 */
  const rowsNow = (): readonly Hit[] => {
    if (st.ctx !== null) return st.ctx.rows;
    const v = shownView(req.view);
    return v.kind === "ok" ? v.hits : [];
  };
  const openHit = (): Hit | undefined => (st.detail === null ? undefined : rowsNow()[st.detail]);

  /** 发检索请求；成功时详情跟着走，失败时清掉结果头里上一次检索的总条数与分布图（HIST-CLEAR）。 */
  const runResult = (l: Launched, q: Query): void => {
    lastSearch.current = q;
    launchedOf.current.set(q, l);
    st.inContext = false;
    st.infoOpen = false;
    const open = openHit();
    st.ctx = null;
    void req.result(q).then((o) => {
      if (o === null) return;
      if (o.kind === "ok") {
        follow(open, o.hits);
        st.missing = null;
      } else {
        req.dropSlot("total");
        st.chart = { kind: "none" };
        st.count = null;
        if (o.kind === "http" && o.status === 400 && o.reason !== null && o.message !== null && o.reason !== "query_memory_exceeded") {
          // 条件模式下数据集不存在：标出数据集输入框（DATASET-MISSING）；其余写法有误标出出错的输入框（SQL-ERROR）
          if (l.mode === "cond" && o.reason === "stream_not_found") st.missing = l.stream;
          else st.badBox = true;
        }
      }
      redraw();
    });
  };

  /** 发出一次发起检索的各请求（QUERY）；`mode` 与 `chips` 取决定发起之时的。 */
  const send = (cause: Cause, same: boolean, mode: "cond" | "sql", chips: readonly Chip[]): void => {
    const r = range.resolve();
    if (r === null) return;
    const [start, end] = r;
    const stream = st.current;
    const cs = chips.map((c) => c.cond);
    const where = mode === "cond" ? whereClause(cs, utf8) : "";
    const text = mode === "cond" ? selectSql(stream, where, st.ascending) : st.sql;
    const query: Query = { sql: text, start_time: start, end_time: end, size: SIZE, from: 0 };
    const l: Launched = { mode, query, conds: cs, stream, where };
    st.launched = l;
    if (mode === "sql") st.sqlApplied = text;
    const kept = snapOf(range) ?? { start, end };
    const at = nowUs();
    // 恢复上次视图引起的这一次不记入查询历史（LAST-VIEW）
    if (st.quiet) st.quiet = false;
    else addHistory(mode === "cond" ? { mode, stream, range: kept, conds: cs, at } : { mode, range: kept, sql: text, at });
    // 条件模式下记下这次的数据集与时间范围（LAST-VIEW、LOCAL-STORAGE）
    if (mode === "cond") {
      saveText(LAST_KEY, JSON.stringify("quick" in kept ? { ds: stream, quick: String(kept.quick) } : { ds: stream, start: String(kept.start), end: String(kept.end) }));
    }
    st.sqlNote = mode === "sql" && mentionsFulltext(text) && end - start > FULLTEXT_LIMIT_US;
    // 加入或删除条件引起的：展开着取值的字段保持展开，按这次检索重发取值请求；其余的收起（VALUES-RESET）
    const field = cause === "cond" && mode === "cond" ? st.expanded?.field : undefined;
    if (field !== undefined) void requestValues(field, l);
    else resetValues();
    runResult(l, query);
    if (mode === "sql") {
      // SQL 模式不发分布请求与计数请求（HIST-SQL-MODE）
      req.dropSlot("total");
      st.histInput = null;
      st.chart = { kind: "none" };
      st.count = null;
      return;
    }
    const h: HistInput = { stream, where, start, end };
    st.histInput = h;
    void (st.collapsed ? sendCount(h) : sendHist(h));
    // 只有点「查询」（或回车）引起的发起检索另请求字段列表（FIELDS-REQUEST）
    if (cause === "button" && isStreamName(stream) && !fieldsPending.current.has(stream)) requestFields(stream);
    // 字段概况：数据集或时间范围变了、上一次失败了、或点的是已选中的快捷项，才取（FIELD-PROFILE-REQUEST）
    const key = stream + "\n" + snapKey(kept);
    const asked = st.profileAsked;
    if (asked === null || asked.key !== key || asked.failed || same) void requestProfile(stream, key, start, end);
  };

  /**
   * 发起检索（QUERY、AUTO-QUERY）：不得发起的情形不发；条件框中有字段条件而当前数据集的字段表还在路上时，等它回来再发。
   * 视图多半已因引起它的操作而变，所以无论发不发都更新页面地址。
   */
  const launch = (cause: Cause, same = false): void => {
    const seq = ++launchSeq.current;
    // 又发起了检索：「撤销」让位（UNDO；恢复所引起的这一次由恢复自己再给出），出错的输入框不再标出（SQL-ERROR）
    st.undo = null;
    st.badBox = false;
    if (!cannotQuery()) {
      const mode = st.mode;
      const chips = st.chips;
      // 这次发起检索按屏上此刻的全部输入发出：未生效的改动随之生效（STAGED、AUTO-QUERY）
      if (mode === "cond") st.applied = chips.map((c) => c.cond);
      st.preNarrow = null;
      st.sqlFromStaged = null;
      const waiting =
        mode === "cond" && chips.some((c) => c.cond.kind === "field") && !st.tables.has(st.current)
          ? fieldsPending.current.get(st.current)
          : undefined;
      if (waiting !== undefined) {
        void waiting.then(() => {
          if (seq !== launchSeq.current || req.queryDisabled) return;
          send(cause, same, mode, chips);
          redraw();
        });
      } else {
        send(cause, same, mode, chips);
      }
    }
    if (st.replaceUrl) {
      st.replaceUrl = false;
      replaceView("search");
    } else viewChanged("search");
    redraw();
  };

  /** 翻页与排序：只重发检索请求（PAGING、TABLE-SORT）。 */
  const resend = (l: Launched, q: Query): void => {
    runResult(l, q);
    redraw();
  };

  // ---- 数据集 ----

  /** 确定数据集（CURRENT-DATASET）；`auto` 为真且它变了时，条件模式下立即发起检索（AUTO-QUERY）。 */
  const determine = (value: string, auto: boolean): void => {
    const name = value.trim();
    const changed = name !== st.current;
    st.stream = name;
    if (changed) {
      // 当前数据集改变：中止在途的上下文请求（CONTEXT-STALE），收起取值（VALUES-RESET）；字段栏先前的出错文字消失
      // （REQ-AMB-UI-CONSOLE-V17-ERR-CLEARED），数据集输入框不再标出（NO-DATASET）
      req.dropContext();
      st.fieldErrors.delete(st.current);
      st.missing = null;
      st.current = name;
      st.noneOpen = false;
      resetValues();
    }
    if (name !== "" && isStreamName(name) && !st.tables.has(name) && !fieldsPending.current.has(name)) requestFields(name);
    if (!changed || !auto) {
      redraw();
      return;
    }
    // 指针正按在「查询」上：这一下点击自己会发起检索，这里不另发
    if (pressing.current) redraw();
    else if (st.mode === "cond" && name !== "") launch("other");
    else {
      viewChanged("search");
      redraw();
    }
  };

  // ---- 时间范围 ----

  const setSnap = (r: HistoryRange): void => {
    if ("quick" in r) range.setQuick(r.quick);
    else range.setRange(r.start, r.end);
  };

  /** 时间范围被设定之后（AUTO-QUERY）：条件模式立即发起；SQL 模式没有未生效的改动才发起。 */
  const afterRange = (same = false): void => {
    if (st.mode === "cond" || !staged()) launch("range", same);
    else {
      viewChanged("search");
      redraw();
    }
  };

  /** 用户在时间范围控件里设定了时间范围：收窄的说明消失，不再提供「回到上一个时间范围」。 */
  const userRange = (same: boolean): void => {
    st.narrowed = null;
    st.preNarrow = null;
    st.zoomed = [];
    afterRange(same);
  };

  const zoom = (a: number, b: number): void => {
    const chart = st.chart;
    if (chart.kind !== "bars") return;
    const first = chart.bars[a], last = chart.bars[b];
    const before = snapOf(range);
    if (first === undefined || last === undefined || before === null) return;
    const [zs, ze] = zoomRange(first.start, last.start, chart.us, zoneOf(chart.zone), chart.range);
    st.zoomed.push(before);
    st.narrowed = null;
    st.preNarrow = null;
    range.setRange(zs, ze);
    afterRange();
  };

  const zoomBack = (): void => {
    const r = st.zoomed.pop();
    if (r === undefined) return;
    setSnap(r);
    afterRange();
  };

  // ---- 条件 ----

  /** 加入一个条件，不发起检索；加入第一个全文条件而时间范围长于 24 小时时把它收到 24 小时，并留下说明（FULLTEXT-NARROW）。 */
  const pushCondition = (c: Condition): void => {
    const before = snapOf(range);
    if (before !== null && narrowOnAdd(conds(), c, range.length())) {
      const to: HistoryRange = "quick" in before ? { quick: FULLTEXT_NARROW_US } : { start: before.end - FULLTEXT_NARROW_US, end: before.end };
      setSnap(to);
      st.narrowed = { from: before, to };
      // 收窄后的时间范围是未生效的改动，视图里仍写收窄之前的（STAGED、VIEW）
      if (st.preNarrow === null) st.preNarrow = before;
      st.zoomed = [];
    }
    st.chips = [...st.chips, { id: nextId.current++, cond: c }];
    st.badBox = false;
  };

  /**
   * 加入一个条件。`now` 为真（点字段栏的取值、详情里的「=」「≠」）时立即发起检索（AUTO-QUERY）；为假（在条件框里加入）
   * 时只暂存，是未生效的改动，等点「查询」（STAGED）。
   */
  const addCondition = (c: Condition, now: boolean): void => {
    pushCondition(c);
    if (now) launch("cond");
    else redraw();
  };

  /** 删除一个条件；`now` 同 `addCondition`（条件框里删除与空框按 Backspace 只暂存）。 */
  const removeChip = (id: number, now: boolean): void => {
    st.badBox = false;
    st.chips = st.chips.filter((c) => c.id !== id);
    // 条件框中不再有全文条件：收窄的说明消失（时间范围仍是收窄所得，照旧算未生效的改动）
    if (!st.chips.some((c) => c.cond.kind === "text")) st.narrowed = null;
    if (now) launch("cond");
    else redraw();
  };

  /** 空框按 Backspace 删最后一个条件，就地给「撤销」（KEYS、UNDO）。 */
  const backspace = (id: number): void => {
    const at = st.chips.findIndex((c) => c.id === id);
    const chip = st.chips[at];
    if (chip === undefined) return;
    const narrowed = st.narrowed;
    removeChip(id, false);
    setUndo({ kind: "chip", chip, at, narrowed });
  };

  /** 撤回收窄：时间范围改回收窄之前的那一个，不因此再次收窄（FULLTEXT-NARROW 的「恢复」）。 */
  const undoNarrow = (): void => {
    const n = st.narrowed;
    if (n === null) return;
    st.narrowed = null;
    st.preNarrow = null;
    setSnap(n.from);
    afterRange();
  };

  /** 处理草稿（DRAFT）：不完整的显示提示并返回 false；完整的加入为条件（不发起检索）。`added` 说明有没有加入。 */
  const takeDraft = (): { ok: boolean; added: boolean } => {
    const draft = conditionDraft(st.input);
    if (draft.error !== null) {
      st.condError = draft.error;
      document.getElementById("s-cond-input")?.focus();
      redraw();
      return { ok: false, added: false };
    }
    st.input = "";
    st.condError = null;
    if (draft.condition === null) return { ok: true, added: false };
    pushCondition(draft.condition);
    return { ok: true, added: true };
  };

  /** 点「查询」、条件框中没有文字时回车、SQL 文本中 Ctrl+Enter（QUERY、KEYS）。 */
  const submit = (): void => {
    pressing.current = false;
    if (st.mode === "cond" && !takeDraft().ok) return;
    launch("button");
  };

  const switchMode = (m: "cond" | "sql"): void => {
    if (m === st.mode) return;
    if (m === "sql") {
      // 有草稿时先加入为条件（如同回车，不发起检索），再切换（TO-SQL）
      const d = takeDraft();
      if (!d.ok) return;
      // 条件有未生效的改动：填入的 SQL 文本也算有，视图仍为切换之前的（STAGED、VIEW）
      const before = condStaged() ? port.query() : null;
      const text = searchSql(st.current, conds(), st.ascending, utf8);
      st.sql = text;
      st.sqlBase = text;
      st.sqlApplied = text;
      cursor.current = null;
      st.confirming = false;
      st.mode = "sql";
      st.sqlFromStaged = before;
      st.narrowed = null;
      // 切到 SQL 模式：收起取值（VALUES-RESET）
      resetValues();
      redraw();
    } else if (st.sql === st.sqlBase) backToCond();
    else {
      st.confirming = true;
      redraw();
    }
  };

  /** 切回条件模式；正在显示的结果不是条件模式下取得的，就立即重查（AUTO-QUERY）。 */
  const backToCond = (): void => {
    st.confirming = false;
    st.sql = st.sqlBase;
    st.mode = "cond";
    st.sqlFromStaged = null;
    st.sqlNote = false;
    if (st.launched?.mode === "sql") launch("other");
    else redraw();
  };

  // ---- 恢复：查询历史、页面地址、跳转 ----

  /** 按一项设定检索屏（HISTORY-RESTORE、VIEW）：不收窄；不发请求，由调用处决定发不发。 */
  const apply = (it: { sql: string } | { stream: string; conds: readonly Condition[] }, r: HistoryRange): void => {
    st.input = "";
    st.condError = null;
    st.confirming = false;
    st.narrowed = null;
    st.preNarrow = null;
    st.sqlFromStaged = null;
    st.zoomed = [];
    cursor.current = null;
    setSnap(r);
    if ("sql" in it) {
      st.chips = [];
      st.applied = [];
      st.sql = it.sql;
      st.sqlBase = it.sql;
      st.sqlApplied = it.sql;
      if (st.mode !== "sql") resetValues();
      st.mode = "sql";
      return;
    }
    // 与此刻相同的条件沿用其编号
    const unused = [...st.chips];
    st.chips = it.conds.map((cond) => {
      const k = unused.findIndex((a) => sameCondition(a.cond, cond));
      return k < 0 ? { id: nextId.current++, cond } : { id: unused.splice(k, 1)[0]!.id, cond };
    });
    // 设定的条件就是已生效的那一组：条件框中原有的未生效改动直接被替换（STAGED）
    st.applied = [...it.conds];
    st.mode = "cond";
    st.sqlNote = false;
    determine(it.stream, false);
  };

  /** 记下此刻的检索屏，撤销恢复时还原（UNDO）。 */
  const snapshot = (): Snapshot => ({
    fields: {
      stream: st.stream, current: st.current, mode: st.mode, chips: st.chips, input: st.input, condError: st.condError, sql: st.sql,
      sqlBase: st.sqlBase, sqlApplied: st.sqlApplied, confirming: st.confirming, ascending: st.ascending, chart: st.chart,
      count: st.count, launched: st.launched, histInput: st.histInput, sqlNote: st.sqlNote, detail: st.detail, viewed: st.viewed,
      expanded: st.expanded, ctx: st.ctx, inContext: st.inContext, profileAsked: st.profileAsked, narrowed: st.narrowed,
      applied: st.applied, preNarrow: st.preNarrow, sqlFromStaged: st.sqlFromStaged, zoomed: [...st.zoomed], missing: st.missing,
      badBox: st.badBox,
    },
    range: snapOf(range),
    view: req.view,
  });

  const restore = (it: HistoryItem): void => {
    const snap = snapshot();
    apply(it.mode === "sql" ? { sql: it.sql } : { stream: it.stream, conds: it.conds }, it.range);
    launch("other");
    setUndo({ kind: "restore", snap });
  };

  // ---- 撤销（UNDO） ----

  /** 给出对这一次操作的「撤销」：取代先前的，至少显示 10 秒。 */
  const undoTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const setUndo = (u: Undo): void => {
    st.undo = u;
    clearTimeout(undoTimer.current);
    undoTimer.current = setTimeout(() => {
      if (st.undo === u) {
        st.undo = null;
        redraw();
      }
    }, UNDO_MS);
    redraw();
  };

  /** 「清空查询历史」：记下各项，给出「撤销」。 */
  const clearAll = (): void => {
    const items = historyStore.get().items;
    clearHistory();
    setUndo({ kind: "clear", items });
  };

  /** 点「撤销」（或空框按 Ctrl+Z）：不发请求，不发起检索；返回是否撤销了。 */
  const undo = (): boolean => {
    const u = st.undo;
    if (u === null) return false;
    st.undo = null;
    clearTimeout(undoTimer.current);
    if (u.kind === "chip") {
      // 被删的条件放回它原来的位置；此后按 STAGED 重新判断有没有未生效的改动
      const chips = [...st.chips];
      chips.splice(Math.min(u.at, chips.length), 0, u.chip);
      st.chips = chips;
      if (u.narrowed !== null && st.narrowed === null && chips.some((c) => c.cond.kind === "text")) st.narrowed = u.narrowed;
    } else if (u.kind === "clear") {
      restoreHistory(u.items);
    } else {
      // 恢复所发而尚未得到响应的各请求中止；检索屏回到选那一项之前的样子，连同当时的结果与各标记
      const f = u.snap.fields;
      const slots = ["total", "profile", "values"];
      if (st.current !== f.current) {
        slots.push("fields:" + st.current);
        fieldsPending.current.delete(st.current);
      }
      launchSeq.current++;
      req.restore(u.snap.view, slots);
      Object.assign(st, f);
      st.chips = [...f.chips];
      if (u.snap.range !== null) setSnap(u.snap.range);
      viewChanged("search");
    }
    redraw();
    return true;
  };

  const port = {
    // 视图只含已生效的输入（VIEW）：条件取已生效的那一组，收窄而没查过的取收窄之前的时间范围；由有未生效改动的条件模式
    // 切到 SQL 模式而还没查过的，仍为切换之前的视图
    query: (): string => {
      if (st.mode === "sql" && st.sqlFromStaged !== null) return st.sqlFromStaged;
      const p = new URLSearchParams();
      writeView(p, { dataset: st.current, sql: st.mode === "sql" ? st.sqlApplied : null, conds: [...st.applied] });
      const r = st.preNarrow;
      if (r === null) writeRange(p, range, HOUR_US);
      else writeRangeParams(p, "quick" in r ? { quick: r.quick, start: null, end: null } : { quick: null, start: r.start, end: r.end }, HOUR_US);
      return p.toString();
    },
    restore: (p: URLSearchParams): void => {
      const before = port.query();
      const v = readView(p);
      const r = readRange(p, range, HOUR_US);
      if (v.sql !== null) {
        apply({ sql: v.sql }, r);
        determine(v.dataset, false);
      } else {
        apply({ stream: v.dataset, conds: v.conds }, r);
      }
      // 视图变了、或这一屏还没有结果：立即发起检索（VIEW-RESTORE）
      if (port.query() !== before || req.view.kind === "idle") launch("other");
      else redraw();
    },
    // 后退离开上下文结果的条目：如同点「返回检索结果」；前进回到它、其间没有发起过检索：再显示同一批，不发请求（CONTEXT-HISTORY）
    pop: (state: unknown): boolean => {
      const e = st.ctxEntry;
      if (e === null) return false;
      const sameUrl = new URLSearchParams(location.search).toString() === port.query();
      if (entryId(state) === e.id) {
        if (st.ctx !== null || launchSeq.current !== e.seq || !sameUrl) return false;
        st.ctx = e.ctx;
        st.inContext = false;
        st.detail = null;
        st.viewed = -1;
        redraw();
        return true;
      }
      if (st.ctx !== null) endContext();
      redraw();
      return sameUrl;
    },
  };
  useViewPort("search", port);

  const latest = useRef({ launch, determine, requestFields, sendHist });
  latest.current = { launch, determine, requestFields, sendHist };

  useEffect(() => {
    entries.search = {
      setStream(name, r) {
        // 「检索」跳转：填入数据集（与那一段时间），不改条件；条件模式下立即查一次，SQL 模式下只填入
        st.narrowed = null;
        const rangeSet = r !== undefined;
        if (rangeSet) {
          st.zoomed = [];
          range.setRange(r[0], r[1]);
        }
        latest.current.determine(name, false);
        show("search");
        if (st.mode === "cond") latest.current.launch("other");
        else redraw();
      },
    };
    return () => {
      entries.search = null;
    };
  }, []);

  useEffect(
    () =>
      req.onCancel((e) => {
        // 取消上下文请求：结果表回到检索请求的结果，分布图与总条数不变（CONTEXT-FAIL）
        if (e.context) {
          st.ctx = null;
          redraw();
          return;
        }
        // 取消检索请求：结果头不再显示总条数与分布图（HIST-CLEAR），展开着的取值收起（VALUES-RESET）
        st.chart = { kind: "none" };
        st.count = null;
        st.expanded = null;
        if (st.profileAsked?.done === false) st.profileAsked = null;
        redraw();
      }),
    [req],
  );

  // 改时区：最近一次检索在条件模式下发出且分布图显示时，以新时区重发分布请求（HIST-TZ）
  useEffect(() => {
    let tz = settings.get().timezone;
    return settings.subscribe(() => {
      const now = settings.get().timezone;
      if (now === tz) return;
      tz = now;
      if (st.launched?.mode === "cond" && !st.collapsed && st.histInput !== null) void latest.current.sendHist(st.histInput);
    });
  }, []);

  // 口令被修改之后，当前数据集没有字段表时补发字段列表请求（FIELDS-REQUEST）
  useEffect(
    () =>
      onTokenConfirmed(() => {
        const name = st.current;
        if (name !== "" && isStreamName(name) && !st.tables.has(name) && !fieldsPending.current.has(name)) latest.current.requestFields(name);
      }),
    [],
  );

  // 口令被修改而检索屏最近一次结果请求得到的是 401：检索屏正在显示时立即重新发起检索（REQ-AMB-UI-CONSOLE-V17-TOKEN-RETRY）
  useTokenRetry(req, hidden, () => launch("other"));

  // 检索屏在本次页面中第一次显示、地址不带它的任何参数、也没有由跳转填入数据集时：恢复上次的数据集与时间范围并查一次，
  // 不记入查询历史，地址改写在当前的浏览历史条目上（REQ-AMB-UI-SEARCH-V15-LAST-VIEW）
  const lastTried = useRef(false);
  useEffect(() => {
    if (hidden || lastTried.current) return;
    lastTried.current = true;
    const p = new URLSearchParams(location.search);
    const own = ["ds", "c", "sql", "range", "from", "to"].some((k) => p.has(k));
    if (own || st.current !== "" || st.mode !== "cond" || st.launched !== null || st.chips.length > 0) return;
    const last = loadLast();
    if (last === null) return;
    setSnap(last.range);
    latest.current.determine(last.ds, false);
    st.quiet = true;
    st.replaceUrl = true;
    latest.current.launch("other");
    st.quiet = false;
    st.replaceUrl = false;
  }, [hidden]);

  // 键盘（KEYS）：焦点不在任何输入框中时按 `/`，焦点移到条件框（SQL 模式下是 SQL 文本）
  useLayoutEffect(() => {
    if (hidden) return undefined;
    const onKey = (e: KeyboardEvent): void => {
      if (e.key !== "/" || e.ctrlKey || e.metaKey || e.altKey || e.isComposing) return;
      const t = e.target as HTMLElement | null;
      if (t !== null && (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.tagName === "SELECT" || t.isContentEditable)) return;
      const box = document.getElementById("s-cond-input") ?? document.getElementById("s-sql");
      if (box === null) return;
      e.preventDefault();
      box.focus();
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [hidden]);

  // 指针按在「查询」上而没有点成（移开后松手）：补上被按住期间略过的那次发起
  useEffect(() => {
    const up = (): void => {
      if (!pressing.current) return;
      setTimeout(() => {
        if (!pressing.current) return;
        pressing.current = false;
        if (st.mode === "cond" && st.current !== "" && st.launched?.stream !== st.current) latest.current.launch("other");
      }, 0);
    };
    document.addEventListener("pointerup", up);
    return () => document.removeEventListener("pointerup", up);
  }, []);

  // ---- 取值、列、上下文 ----

  /** 能展开字段的取值（VALUES-REQUEST 的前提）。 */
  const canExpand =
    st.mode === "cond" && st.launched?.mode === "cond" && st.launched.stream === st.current && st.expanded?.values.kind !== "loading";

  const toggleField = (f: string): void => {
    if (st.expanded?.field === f) resetValues();
    else if (canExpand && st.launched !== null && f !== "_timestamp") void requestValues(f, st.launched);
    redraw();
  };

  const valueCondition = (f: string, negate: boolean, v: ValueRow): Condition => detailCondition(f, negate, v);
  const chipOf = (c: Condition): Chip | undefined => st.chips.find((x) => sameCondition(x.cond, c));

  const view = req.view;
  const shown = shownView(view);
  const ok = shown.kind === "ok" ? shown : null;
  const shownLaunch = ok === null ? null : (launchedOf.current.get(ok.query) ?? null);
  /** 正在显示的结果由 SQL 模式下发出的检索请求取得。 */
  const sqlResult = shownLaunch?.mode === "sql" && st.ctx === null;
  const hits: readonly Hit[] = ok?.hits ?? [];
  const rows: readonly Hit[] = st.ctx !== null ? st.ctx.rows : hits;
  /** 当前数据集可用的字段概况（FIELD-PROFILE）：SQL 模式、最近一次失败之后、还没有成功过时没有。 */
  const profile = st.mode === "cond" && st.current !== "" && !st.profileBad.has(st.current) ? (st.profiles.get(st.current) ?? null) : null;
  const columns = tableColumns({ sql: sqlResult, hits: rows, chosen: st.chosen.get(st.current) ?? null, table, profile });
  /** 可以加列与移出列：条件模式，且正在显示的结果不是 SQL 模式下取得的（TABLE-COLUMNS）。 */
  const canPickColumns = st.mode === "cond" && st.current !== "" && !sqlResult;
  const columnSet = canPickColumns ? new Set(columns) : null;

  /** 加列或移出列：第一次时以结果表此刻的各列为这个数据集用户选的列（TABLE-COLUMNS）；不发请求。 */
  const toggleColumn = (name: string): void => {
    if (!canPickColumns || name === "_timestamp") return;
    const base = st.chosen.get(st.current) ?? columns.filter((c) => c !== "_timestamp");
    st.chosen.set(st.current, base.includes(name) ? base.filter((c) => c !== name) : [...base, name]);
    saveText(COLUMNS_KEY, JSON.stringify(Object.fromEntries(st.chosen)));
    redraw();
  };

  /** 结束上下文结果的显示：不发请求，结果表恢复为最近一次检索请求的结果，详情跟着走（CONTEXT-BACK、DETAIL-FOLLOW）。 */
  const endContext = (): void => {
    const open = openHit();
    st.ctx = null;
    const v = shownView(req.view);
    follow(open, v.kind === "ok" ? v.hits : []);
  };

  /** 此刻的浏览历史条目就是上下文结果的那一个。 */
  const onCtxEntry = (): boolean => st.ctxEntry !== null && entryId(history.state) === st.ctxEntry.id;

  /** 「看前后记录」：关闭详情，同时发出前段与后段两个上下文请求（CONTEXT-REQUEST）。 */
  const browse = async (row: Hit, from: string, keepConditions: boolean): Promise<void> => {
    const t = intOf(row.get("_timestamp"));
    if (t === null) return;
    // 在上下文结果里再点：沿用同一个浏览历史条目（CONTEXT-HISTORY）
    const reuse = st.ctx !== null && onCtxEntry();
    st.detail = null;
    st.inContext = true;
    redraw();
    const where = keepConditions && lastSearch.current !== null ? whereOf(lastSearch.current.sql, from) : "";
    const outs = await req.context(contextQueries(from, t, where));
    if (outs === null) {
      // 失败或被取消：结果表保持最近一次检索请求的结果（CONTEXT-FAIL）；被取代时由取代者处理
      const k = req.view.kind;
      if (k === "error" || k === "unauthorized" || k === "busy" || k === "cancelled") st.ctx = null;
      redraw();
      return;
    }
    const [before, after] = outs;
    if (before?.kind !== "ok" || after?.kind !== "ok") return;
    st.ctx = { ...combine(before.hits, after.hits, row), t, stream: from };
    st.viewed = -1;
    if (reuse && st.ctxEntry !== null) st.ctxEntry = { ...st.ctxEntry, ctx: st.ctx, seq: launchSeq.current };
    else {
      // 进入上下文结果：浏览历史新增一个条目，页面地址不变（上下文结果不属视图）
      const id = ++ctxIds.current;
      const prev: unknown = history.state;
      history.pushState({ ...(prev !== null && typeof prev === "object" ? prev : {}), amberlogContext: id }, "", location.href);
      st.ctxEntry = { id, ctx: st.ctx, seq: launchSeq.current };
    }
    redraw();
  };

  /** 打开详情的那一行可「看前后记录」时，该行所属请求的 stream（CONTEXT-ENTRY）；不可时为 null。 */
  const contextStream = (row: Hit | undefined): string | null => {
    if (row === undefined || intOf(row.get("_timestamp")) === null) return null;
    if (st.ctx !== null) return st.ctx.stream;
    return shownLaunch?.mode === "cond" ? shownLaunch.stream : null;
  };

  const toggleHist = (): void => {
    if (st.chart.kind === "busy") {
      // 「重画分布图」只重发分布请求
      if (st.histInput !== null) void sendHist(st.histInput);
      redraw();
      return;
    }
    st.collapsed = !st.collapsed;
    saveText(HIST_KEY, st.collapsed ? "collapsed" : "shown");
    // 由收起改为显示：最近一次检索在条件模式下发出、而分布图区没有它的分布结果时补发分布请求（HIST-COLLAPSE）
    if (!st.collapsed && st.launched?.mode === "cond" && st.chart.kind === "none" && st.histInput !== null) void sendHist(st.histInput);
    redraw();
  };

  const setFieldsCollapsed = (collapsed: boolean): void => {
    st.fieldsCollapsed = collapsed;
    saveText(FIELDS_KEY, collapsed ? "collapsed" : "shown");
    redraw();
  };

  usePopover({
    open: st.infoOpen,
    onClose: () => {
      st.infoOpen = false;
      redraw();
    },
    trigger: infoTrigger,
    panel: infoPanel,
  });

  // 新的一批上下文结果画出后，中心行处在结果表的可视区域之内（CONTEXT-VIEW）
  useLayoutEffect(() => {
    if (st.ctx === ctxDrawn.current) return;
    ctxDrawn.current = st.ctx;
    if (st.ctx === null || hidden) return;
    document.querySelector<HTMLElement>("#s-result tbody tr.center")?.scrollIntoView({ block: "center" });
  });

  /** 焦点移到结果表的第 `i` 行（从 0 起）；没有这一行时返回假（KEYS）。 */
  const focusRow = (i: number): boolean => {
    const tr = document.querySelector<HTMLElement>('#s-result table.hits tbody tr[data-row="' + i + '"]');
    if (tr === null) return false;
    tr.focus();
    tr.scrollIntoView({ block: "nearest" });
    return true;
  };

  // ---- 画 ----

  const now = useTicking(view.kind === "busy");
  const running = view.kind === "running";
  const isStaged = staged();
  const isBlocked = blocked();
  const from = ok?.query.from ?? 0;
  const timeKeys = timeColumns(ok?.query.sql ?? "");
  const terms = shownLaunch?.mode === "cond" ? shownLaunch.conds.flatMap((c) => (c.kind === "text" ? [c.text] : [])) : [];
  const detailIndex = st.detail !== null && st.detail < rows.length ? st.detail : null;

  let notice: ComponentChildren = null;
  /** 失败的那次检索请求所属的发起检索（写法有误按它的模式说明）。 */
  const failedLaunch = lastSearch.current === null ? undefined : launchedOf.current.get(lastSearch.current);
  const bad = view.kind === "error" && !st.inContext ? view.http : undefined;
  const badReason = bad !== undefined && bad.status === 400 && bad.reason !== null && bad.message !== null && bad.reason !== "query_memory_exceeded" ? bad.reason : null;
  if (view.kind === "error" && badReason === "stream_not_found" && failedLaunch?.mode === "cond") {
    // 条件模式下数据集不存在：只在结果头说一次（DATASET-MISSING、REQ-AMB-UI-CONSOLE-V17-NO-DATASET）
    notice = <MissingNotice stream={failedLaunch.stream} prefix="s" />;
  } else if (view.kind === "error" && badReason !== null && bad !== undefined) {
    // 写法有误：按 reason 写说明与改法，技术原文收在「详情」里（SQL-ERROR）
    const ex = sqlExplain(badReason, failedLaunch?.mode ?? "sql");
    notice = (
      <div class="notice notice--error" role="alert" id="s-sql-error">
        <p class="notice__what">{ex.what}</p>
        {ex.fix !== null && <p class="notice__fix">{ex.fix}</p>}
        <details class="notice__details">
          <summary id="s-sql-error-details">详情</summary>
          <p class="notice__tech">{badReason + " · " + (bad.message ?? "")}</p>
        </details>
        {view.requestId !== null && (
          <p class="notice__tech">
            <span class="request-id">
              {"请求编号 "}
              <span class="request-id-value">{view.requestId}</span>
            </span>
          </p>
        )}
      </div>
    );
  } else if (view.kind === "error") {
    notice = <ErrorNotice lines={view.lines} requestId={view.requestId} onRetry={st.inContext ? undefined : () => launch("other")} />;
  } else if (view.kind === "busy") {
    const left = Math.max(0, Math.ceil((view.until - now) / 1000));
    // 倒计时期间写剩下的秒数；结束后给「重查」，不自动重查（REQ-AMB-UI-CONSOLE-V17-ERR-429）
    notice = (
      <ErrorNotice
        lines={[TOO_MANY]}
        requestId={view.requestId}
        {...(left > 0 ? { wait: left + " 秒后可以重查" } : st.inContext ? {} : { onRequery: () => launch("other") })}
      />
    );
  } else if (view.kind === "cancelled") {
    notice = (
      <div class="notice notice--note" role="status">
        <p>{CANCELLED}</p>
      </div>
    );
  }
  /** 说明占结果头的位置、上一次的结果标为已过时（RESULT-KEPT）；上下文请求的说明不占（CONTEXT-FAIL）。 */
  const replaced = notice !== null && ok !== null && !st.inContext;
  /** 数据集输入框里有还没有确定的另一个名字（REQ-AMB-UI-CONSOLE-V17-STALE）。 */
  const typing = st.stream.trim() !== "" && st.stream.trim() !== st.current;
  /** 输入已经改变而没有发出新的检索请求（STALE）：有未生效的改动、全文范围超限、没有当前数据集、数据集还没有确定。 */
  const outdated =
    ok !== null && !running && notice === null && view.kind !== "unauthorized" && (isStaged || isBlocked || typing || (st.mode === "cond" && st.current === ""));
  /** 空结果（EMPTY）：结果头不画分布图区、总条数与行范围，也不显示翻页器。 */
  const emptyResult = ok !== null && st.ctx === null && hits.length === 0 && from === 0;

  const quickName = (r: HistoryRange): ComponentChildren =>
    "quick" in r ? (
      <b>{QUICK.find((c) => c.us === r.quick)?.label ?? ""}</b>
    ) : (
      <b>{summaryTime(r.start, timezone) + " → " + summaryTime(r.end, timezone)}</b>
    );

  const emptyHint = (): ComponentChildren | null => {
    if (ok === null || shownLaunch === null || shownLaunch.mode === "sql" || from !== 0) return null;
    if (shownLaunch.conds.length > 0) return HINT_FEWER;
    const latestAt = timeMax.get(datasetOf(shownLaunch.stream));
    // 时刻写到秒，悬停见完整时刻（REQ-AMB-UI-CONSOLE-V17-TIME-SHORT）
    if (latestAt !== undefined && latestAt < ok.query.start_time) {
      return (
        <>
          {HINT_LATEST}
          <ShortTime us={latestAt} from={0} to={19} />
        </>
      );
    }
    return HINT_LOOSEN;
  };

  const head = ok !== null && !replaced && (
    <div class="s-head" id="s-head">
      <div class="s-head__row">
        {emptyResult ? null : sqlResult ? (
          <span id="s-page-count" class="s-total">
            {"本页 "}
            <b>{hits.length}</b>
            {" 行"}
            {/* 取不到总数：本页满 100 行时写「后面可能还有」，不另发请求确认（TOTAL） */}
            {hits.length === SIZE && (
              <span class="s-more" id="s-more">
                {" · 后面可能还有"}
              </span>
            )}
          </span>
        ) : (
          <span id="s-total" class="s-total">
            {"共 "}
            <b>{st.count === null ? "—" : groupInt(st.count)}</b>
            {" 条"}
          </span>
        )}
        <Provenance
          prefix="s"
          start={ok.query.start_time}
          end={ok.query.end_time}
          at={ok.at}
          {...(shownLaunch === null || st.ctx !== null ? {} : { lead: <ProvLead l={shownLaunch} /> })}
          onTimezone={() => handle.toggle()}
          stale={outdated}
        />
        {/* 已过时的说明叠在结果头这一行里，代替出处里「取于 <时刻>」那一段（不另占一行，一行里只有一个「取于」） */}
        {outdated && <StaleNote at={ok.at} prefix="s" />}
        {st.zoomed.length > 0 && (
          <button type="button" class="link s-zoom-back" id="s-zoom-back" disabled={req.queryDisabled} onClick={zoomBack}>
            <UndoIcon />
            回到上一个时间范围
          </button>
        )}
        <span class="s-head__tools">
        {st.mode === "cond" && !st.collapsed && st.chart.kind === "bars" && !emptyResult && (
          <span class="per-bar" id="s-per-bar">
            {"每柱 " + intervalLabel(st.chart.name)}
          </span>
        )}
        {st.mode === "cond" && (
          <button type="button" class="link" id="s-hist-toggle" onClick={toggleHist}>
            {st.chart.kind === "busy" ? "重画分布图" : st.collapsed ? "显示分布图" : "收起分布图"}
          </button>
        )}
        {st.ctx === null && (
          <span class="s-info">
            <button
              type="button"
              ref={infoTrigger}
              class="ib"
              id="s-info-toggle"
              aria-label="这次请求的耗时与扫描量"
              aria-haspopup="dialog"
              aria-expanded={st.infoOpen}
              data-tip="耗时与扫描量"
              onClick={() => {
                st.infoOpen = !st.infoOpen;
                redraw();
              }}
            >
              <InfoIcon />
            </button>
            {st.infoOpen && (
              <span ref={infoPanel} class="pop s-info__pop" id="s-info" role="dialog" aria-label="这次请求的耗时与扫描量">
                {/* 数加千分位、字节带单位，悬停见原始 JSON 文本（INFO） */}
                {infoItems(ok.body).map((it) => (
                  <span>
                    <i>{it.name}</i>
                    <span class="s-info__v" title={it.raw}>
                      {it.text}
                    </span>
                  </span>
                ))}
              </span>
            )}
          </span>
        )}
        {!emptyResult && (
        <span class="pager">
          <button
            type="button"
            class="ib sm flip"
            id="s-prev"
            aria-label="上一页"
            data-tip="上一页"
            disabled={shownLaunch === null || st.ctx !== null || from === 0 || req.queryDisabled}
            onClick={() => shownLaunch !== null && resend(shownLaunch, { ...ok.query, from: Math.max(0, from - SIZE) })}
          >
            <ChevronIcon />
          </button>
          <span class="pager-range" id="s-rows">
            {st.ctx === null ? (pageRows(Number(rawText(ok.body.get("from"))), hits.length, sqlResult ? "行" : "条") ?? "") : ""}
          </span>
          <button
            type="button"
            class="ib sm"
            id="s-next"
            aria-label="下一页"
            data-tip="下一页"
            disabled={shownLaunch === null || st.ctx !== null || hits.length < SIZE || req.queryDisabled}
            onClick={() => shownLaunch !== null && resend(shownLaunch, { ...ok.query, from: from + SIZE })}
          >
            <ChevronIcon />
          </button>
        </span>
        )}
        </span>
      </div>
      {st.mode === "cond" && !st.collapsed && !emptyResult && (st.chart.kind === "bars" || st.chart.kind === "error") && (
        <div class="hist-area" id="s-hist">
          {st.chart.kind === "bars" && <Histogram bars={st.chart.bars} interval={st.chart.us} range={st.chart.range} onZoom={zoom} />}
          {st.chart.kind === "error" && (
            <div class="message">
              {st.chart.lines.map((l, i) => (
                <p key={i}>{l}</p>
              ))}
            </div>
          )}
        </div>
      )}
    </div>
  );

  const hint = emptyHint();
  /** 输入时提示的字段名：有字段表取字段表，否则取正在显示的结果中各 hit 的键（INPUT-HINTS）。 */
  const hintColumns = table !== undefined ? table.map((f) => f.name) : tableColumns({ sql: true, hits, chosen: null, table: undefined, profile: null });
  const detailRow = detailIndex === null ? undefined : rows[detailIndex];
  const detailFrom = contextStream(detailRow);

  return (
    <section id="search" class="screen" hidden={hidden}>
      <div class="s-bar" role="region" aria-label="查询条件">
        <CondBox
          leading={
            <>
              <DatasetInput
                id="s-stream"
                listId="s-streams"
                placeholder="数据集"
                value={st.stream}
                options={list.map(streamOf)}
                invalid={st.missing !== null && st.missing === st.current}
                onInput={(value, inputType) => {
                  st.stream = value;
                  // 从候选中选定（不是逐字输入）即确定数据集
                  if (inputType === undefined || inputType === "insertReplacementText") determine(value, true);
                  else redraw();
                }}
                onBlur={(value) => determine(value, true)}
                onEnter={(value) => determine(value, true)}
              />
              <RangeControl range={range} prefix="s" hidden={hidden} label="查询的时间范围" disabled={req.queryDisabled} onQuery={userRange} handle={handle} more={MORE} />
            </>
          }
          trailing={
            <>
              {/* SQL 文本有未生效的改动时「查询」右上角有一个圆点（STAGED） */}
              <span class="query-run">
                <Button
                  id="s-query"
                  variant="primary"
                  disabled={cannotQuery()}
                  onPointerDown={() => {
                    pressing.current = true;
                  }}
                  onClick={submit}
                >
                  查询
                </Button>
                {isStaged && <span class="staged-mark" id="s-staged" role="img" aria-label="有未生效的改动" />}
              </span>
              {/* 恢复查询历史只在 SQL 文本有未生效的改动时先确认；条件的未生效改动直接被替换（HISTORY-RESTORE） */}
              <HistoryPanel sqlEdited={sqlStaged()} onRestore={restore} onClear={clearAll} onUndoClear={st.undo?.kind === "clear" ? () => void undo() : null} />
            </>
          }
          mode={st.mode}
          chips={st.chips}
          columns={hintColumns}
          emptyNames={hintNames(table ?? hintColumns.map((name) => ({ name, type: "" })), profile)}
          input={st.input}
          error={st.condError}
          onInput={(text) => {
            if (text !== st.input) st.badBox = false;
            st.input = text;
            st.condError = null;
            redraw();
          }}
          onError={(e) => {
            st.condError = e;
            redraw();
          }}
          valuesOf={(f) => (st.expanded?.field === f && st.expanded.values.kind === "ok" ? st.expanded.values.rows : null)}
          sql={st.sql}
          confirming={st.confirming}
          onAdd={(c) => addCondition(c, false)}
          onRemove={(id) => removeChip(id, false)}
          onBackspace={backspace}
          onUndo={undo}
          onToResults={() => focusRow(0)}
          invalid={st.badBox}
          onMode={switchMode}
          onSql={(text, at) => {
            if (text !== st.sql) st.badBox = false;
            st.sql = text;
            cursor.current = at;
            redraw();
          }}
          onCursor={(at) => {
            cursor.current = at;
          }}
          onConfirm={(discard) => {
            if (discard) backToCond();
            else {
              st.confirming = false;
              redraw();
            }
          }}
          onSubmit={submit}
          floating={
            (st.undo?.kind === "chip" || st.undo?.kind === "restore") && (
              <p class="s-undo" id="s-undo" role="status">
                <button
                  type="button"
                  class="link"
                  id="s-undo-button"
                  onClick={(e) => {
                    // 「撤销」随即消失：焦点回到条件框的输入位置（设计规范第 4.13 节）
                    focusAfterVanish(e.currentTarget, condInput);
                    void undo();
                  }}
                >
                  <UndoIcon />
                  撤销
                </button>
              </p>
            )
          }
        />
        <TzHint prefix="s" />
        {st.narrowed !== null && (
          <p class="s-note" id="s-narrow" role="status">
            <span>
              {"时间范围已从 "}
              {quickName(st.narrowed.from)}
              {" 改为 "}
              {quickName(st.narrowed.to)}
              {"。" + NARROW_WHY + "。"}
            </span>
            <button
              type="button"
              class="link"
              id="s-narrow-undo"
              disabled={req.queryDisabled}
              onClick={(e) => {
                // 提示条随即消失：焦点回到条件框的输入位置（设计规范第 4.13 节）
                focusAfterVanish(e.currentTarget, condInput);
                undoNarrow();
              }}
            >
              恢复
            </button>
          </p>
        )}
        {isBlocked && (
          <p class="s-note" id="s-limit" role="status">
            {FULLTEXT_LIMIT_TEXT}
          </p>
        )}
        {st.sqlNote && (
          <p class="s-note" id="s-sql-note" role="status">
            {SQL_FULLTEXT_NOTE}
          </p>
        )}
      </div>
      <div class={"s-body" + (st.fieldsCollapsed ? " no-fields" : "") + (detailIndex !== null ? " open" : "")}>
        {!st.fieldsCollapsed && (
          <FieldsBar
            fields={table ?? null}
            profile={profile}
            error={st.current === "" ? null : (st.fieldErrors.get(st.current) ?? null)}
            filter={st.fieldsFilter}
            onFilter={(text) => {
              st.fieldsFilter = text;
              redraw();
            }}
            noneOpen={st.noneOpen}
            onToggleNone={() => {
              st.noneOpen = !st.noneOpen;
              redraw();
            }}
            expanded={st.expanded}
            canExpand={canExpand}
            onToggleField={toggleField}
            onValue={(f, negate, v) => {
              const c = valueCondition(f, negate, v);
              const has = negate ? undefined : chipOf(c);
              // 已选中的取值再点一次：撤掉这个条件（VALUES-ADD）
              if (has !== undefined) removeChip(has.id, true);
              else addCondition(c, true);
            }}
            isSelected={(f, v) => chipOf(valueCondition(f, false, v)) !== undefined}
            columns={columnSet}
            onColumn={toggleColumn}
            onCollapse={() => setFieldsCollapsed(true)}
          />
        )}
        <div class="result-stack s-main" id="s-result" aria-busy={running} tabIndex={-1}>
          {/* 已用秒数与「取消」（SLOW、CANCEL）：有结果时叠在结果表区的右上角（结果头右端有翻页与耗时入口，不是空位）；
              还没有结果时叠在结果区的右上角 */}
          {ok === null && <SlowCancel req={req} prefix="s" />}
          {running && (
            <div class="progress" role="status">
              <span class="visually-hidden">正在查询</span>
            </div>
          )}
          {st.fieldsCollapsed && (
            <button type="button" class="link s-fields-show" id="s-fields-show" onClick={() => setFieldsCollapsed(false)}>
              <ChevronIcon />
              字段
            </button>
          )}
          {view.kind === "unauthorized" ? (
            <TokenGate prefix="s" />
          ) : (
            <>
              {notice !== null && !replaced && notice}
              {running && ok === null && <Skeleton />}
              {view.kind === "idle" && st.mode === "cond" && st.current === "" && (
                <div class="panel empty" role="status">
                  <BrandMark size={40} />
                  <p>选一个数据集</p>
                </div>
              )}
              {ok !== null && (
                <div class={"result-stack__content" + (running ? " stale" : replaced || outdated ? " kept" : "")}>
                  {replaced && notice}
                  {replaced && <StaleNote at={ok.at} prefix="s" />}
                  <div class="panel s-panel">
                    {head}
                    {st.ctx !== null && (
                      <div class="context-bar" id="s-context">
                        <span>
                          {"前后的记录 · "}
                          <Time us={st.ctx.t} />
                        </span>
                        <button
                          type="button"
                          class="link"
                          id="s-context-back"
                          onClick={() => {
                            // 等于后退一步，回到进入之前的浏览历史条目（CONTEXT-HISTORY）；不发请求
                            if (onCtxEntry()) {
                              history.back();
                              return;
                            }
                            endContext();
                            redraw();
                          }}
                        >
                          返回检索结果
                        </button>
                        {st.ctx.center === null && (
                          <span class="hint" id="s-context-center-missing">
                            {CENTER_MISSING}
                          </span>
                        )}
                        {st.ctx.few && (
                          <span class="hint" id="s-context-few">
                            {CONTEXT_FEW}
                          </span>
                        )}
                      </div>
                    )}
                    <div class="s-rows">
                    <SlowCancel req={req} prefix="s" />
                    {rows.length === 0 ? (
                      <div class="empty" role="status">
                        <BrandMark size={40} />
                        <p>{EMPTY}</p>
                        {st.ctx === null && hint !== null && (
                          <p class="empty__hint" id="s-empty-hint">
                            {hint}
                          </p>
                        )}
                      </div>
                    ) : (
                      <div class="s-table">
                        <Table
                          hits={rows}
                          columns={columns}
                          timeKeys={timeKeys}
                          terms={terms}
                          shortTime={!sqlResult}
                          ascending={st.ctx === null && st.mode === "cond" && shownLaunch?.mode === "cond" ? st.ascending : null}
                          selected={detailIndex ?? -1}
                          viewed={st.viewed}
                          center={st.ctx?.center ?? -1}
                          onSort={() => {
                            if (shownLaunch === null || shownLaunch.mode !== "cond" || ok === null) return;
                            st.ascending = !st.ascending;
                            resend(shownLaunch, { ...ok.query, sql: selectSql(shownLaunch.stream, shownLaunch.where, st.ascending), from: 0 });
                          }}
                          onRemove={canPickColumns ? toggleColumn : null}
                          onOpen={(i) => {
                            st.detail = i;
                            st.viewed = i;
                            redraw();
                          }}
                          fill={sqlResult ? null : bodyField(table)}
                          onStep={(i, d) => {
                            // 详情开着时 ↑ ↓ 由详情换行（DETAIL-NAV）
                            if (detailIndex !== null) return false;
                            if (d === -1 && i === 0) {
                              // 第一行按 ↑ 回到条件框（SQL 模式下回到 SQL 文本）
                              (document.getElementById("s-cond-input") ?? document.getElementById("s-sql"))?.focus();
                              return true;
                            }
                            focusRow(Math.min(i + d, rows.length - 1));
                            return true;
                          }}
                        />
                      </div>
                    )}
                    </div>
                  </div>
                </div>
              )}
            </>
          )}
        </div>
        {detailIndex !== null && (
          <Detail
            hits={rows}
            index={detailIndex}
            onIndex={(i) => {
              // 在结果表上按 ↑ ↓ 换了记录：焦点跟着所示的行走，关闭详情后焦点环、「刚看过」与回车将要打开的是同一行
              const onRow = document.activeElement?.closest("#s-result table.hits tbody tr") != null;
              st.detail = i;
              st.viewed = i;
              redraw();
              if (onRow) focusRow(i);
            }}
            timeKeys={timeKeys}
            textTerms={terms}
            body={sqlResult ? null : bodyField(table)}
            profile={sqlResult ? null : profile}
            onAdd={(c) => {
              // 条件模式加入条件并立即检索，SQL 模式插到光标处、不发请求（DETAIL-ADD）
              if (st.mode === "cond") {
                addCondition(c, true);
                return;
              }
              const r = insertAtCursor(st.sql, cursor.current, conditionSql(c));
              st.sql = r.sql;
              cursor.current = r.cursor;
              redraw();
            }}
            columns={columnSet}
            onColumn={toggleColumn}
            onClose={() => {
              st.detail = null;
              redraw();
            }}
            onContext={detailRow === undefined || detailFrom === null ? undefined : (keep: boolean) => void browse(detailRow, detailFrom, keep)}
          />
        )}
      </div>
      {guideOpen && !hidden && <SearchGuide onClose={closeGuide} />}
    </section>
  );
}
