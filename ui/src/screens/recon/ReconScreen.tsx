// 对账屏（REQ-AMB-UI-GOVERNANCE-V12 的 A、C 两节）：看一个数据集在所选时间范围里各时间窗的判定。没有「查询」按钮：
// 选定数据集、点时间范围的快捷项或「应用」、从台账屏跳来，都立即查（RECON-INPUTS）。一次查询发两个请求：按时间分桶、
// 按判定分组的汇总请求（结果请求），与只取需留意时间窗的需留意请求（附属请求）（RECON-QUERY）。
// 从上到下：汇总与时间带、需留意的段、逐日表；分钟明细在点开一段或一天时才显示，点开一天另发一个明细请求。
// 需留意请求与明细请求失败时只在各自的位置显示出错文字，不影响其余（RECON-SUBREQUEST-FAIL）；得到 401 时只在口令处说
// （REQ-AMB-UI-CONSOLE-V17-TOKEN-SUB-401）。汇总结果为空时另问台账有没有这个数据集（存在请求，RECON-MISSING）：没有就写
// 「没有名为 <S> 的数据集」，上一次的结果留在原处、标为已过时，标出数据集输入框（NO-DATASET）。

import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import type { Hit } from "../../lib/json.ts";
import { useStore } from "../../lib/store.ts";
import { DAY_US, HOUR_US, MINUTE_US, nowUs } from "../../lib/time.ts";
import { postSearch, type Outcome, type Query } from "../../shell/api.ts";
import { DatasetInput } from "../../shell/DatasetInput.tsx";
import { datasets, streamOf } from "../../shell/datasets.ts";
import { entries, show } from "../../shell/entries.ts";
import { errorLines } from "../../shell/errors.ts";
import { Provenance, RangeControl, type RangeHandle } from "../../shell/RangeControl.tsx";
import { shownView, useResultRequest, useTokenRetry } from "../../shell/requests.ts";
import { Empty, ErrorNotice, ResultStack } from "../../shell/ResultStack.tsx";
import { settings } from "../../shell/settings.ts";
import { useTimeRange, type QuickChoice } from "../../shell/TimeRange.tsx";
import { applyRange, readRange, useViewPort, viewChanged, writeRange } from "../../shell/views.ts";
import { TzHint } from "../../shell/TzHint.tsx";
import { Daily, Segments, Summary, segmentKey, type DayDetail } from "./parts.tsx";
import type { Segment } from "./recon.ts";
import {
  SIZE, attentionFirst, attentionSql, band, daily, dayBounds, detailSql, existsSql, intervalOf, segmentAt, segments, summarySql, tally,
  type Interval,
} from "./recon.ts";
import "./recon.css";

/** 快捷时间范围（RECON-INPUTS）：缺省 7 天。 */
const QUICK: readonly QuickChoice[] = [
  { label: "24 小时", us: 24n * HOUR_US },
  { label: "7 天", us: 7n * DAY_US },
  { label: "30 天", us: 30n * DAY_US },
];
const DEFAULT_RANGE = 7n * DAY_US;

/** 需留意请求的状态；`dropped` 是被中止而不再有结果（结果请求重发或当前数据集改变）。 */
type Attention = { kind: "loading" } | { kind: "dropped" } | { kind: "ok"; hits: Hit[] } | { kind: "error"; lines: string[]; requestId: string | null };

/** 一次汇总请求连带的东西：它的需留意请求、点开的各天的明细请求，与这份结果上点开了什么。 */
interface Sub {
  /** 发出时的当前数据集。 */
  dataset: string;
  interval: Interval;
  attention: Attention;
  /** 点开的日期与各自的明细。 */
  days: Map<string, DayDetail>;
  /** 点开的段；null 为还没有动过，这时最新的一段是点开的。 */
  segments: Set<string> | null;
  /** 点过「显示全部」的明细。 */
  all: Set<string>;
  /** 需留意请求成功后要点开最新一段的那种判定（从台账的判定数跳来，VERDICT-LINKS）；没有时为 null。 */
  focus: string | null;
}

const failure = (o: Exclude<Outcome, { kind: "ok" }>): { kind: "error"; lines: string[]; requestId: string | null } => ({
  kind: "error",
  lines: errorLines(o),
  requestId: o.kind === "http" ? o.requestId : null,
});

/** 附属请求得到 401：只按 TOKEN-401 在口令处提示，所在区域不另报（TOKEN-SUB-401）。 */
const unauthorized = (o: Outcome): boolean => o.kind === "http" && o.status === 401;

export function ReconScreen({ hidden }: { hidden: boolean }) {
  const req = useResultRequest({ keepPrevious: true });
  const range = useTimeRange(QUICK, DEFAULT_RANGE);
  const { list } = useStore(datasets);
  const { timezone } = useStore(settings);
  /** 数据集输入框里的文字。 */
  const [text, setText] = useState("");
  /** 当前数据集：输入框最近一次被确定的内容（RECON-INPUTS）。 */
  const current = useRef("");
  // 「只看需留意」：放在 ref 里，跳转与按地址还原时当场就要读到新值
  const onlyRef = useRef(false);
  const only = onlyRef.current;
  const setOnly = (v: boolean): void => {
    onlyRef.current = v;
    redraw();
  };
  const subs = useRef(new Map<Query, Sub>());
  const [, tick] = useState(0);
  const redraw = (): void => tick((n) => n + 1);
  const handle = useMemo<RangeHandle>(() => ({ open: () => {}, toggle: () => {} }), []);
  const body = useRef<HTMLDivElement>(null);
  /** 画完之后要滚到看得见的元素的选择器：点时间带之后的那一段、刚点开的那一天的明细。 */
  const reveal = useRef<string | null>(null);
  /** 汇总结果为空、存在请求还没有应答的那次汇总请求（这期间不说「无结果」，RECON-MISSING）。 */
  const asking = useRef<Query | null>(null);
  /** 认定不存在的当前数据集：数据集输入框标出，直到当前数据集改变（NO-DATASET）。 */
  const missing = useRef<string | null>(null);

  /** 中止尚未得到响应的需留意请求与明细请求，其后到的响应不再采用（RECON-SUBREQUEST-FAIL）。 */
  const dropSubrequests = (): void => {
    req.dropSlot("attention");
    // 结果请求重发、当前数据集改变：尚未得到响应的存在请求作废（RECON-MISSING）
    req.dropSlot("exists");
    asking.current = null;
    for (const sub of subs.current.values()) {
      if (sub.attention.kind === "loading") sub.attention = { kind: "dropped" };
      for (const [date, d] of sub.days) {
        req.dropSlot("day:" + date);
        if (d.kind === "loading") sub.days.delete(date);
      }
    }
  };

  /** 发汇总请求与需留意请求。没有当前数据集、或 429 倒计时期间不发（REQ-AMB-UI-CONSOLE-V17-ERR-429）。 */
  const query = (focus: string | null = null): void => {
    const dataset = current.current;
    if (dataset === "" || req.queryDisabled) return;
    const r = range.resolve();
    if (r === null) return;
    const interval = intervalOf(r[1] - r[0]);
    const q: Query = { sql: summarySql(dataset, interval.name), start_time: r[0], end_time: r[1], size: SIZE, from: 0 };
    dropSubrequests();
    // 只留正在显示的那一份（新结果到之前它还在原处）
    const shown = shownView(req.view);
    for (const k of [...subs.current.keys()]) if (shown.kind !== "ok" || k !== shown.query) subs.current.delete(k);
    const sub: Sub = { dataset, interval, attention: { kind: "loading" }, days: new Map(), segments: null, all: new Set(), focus };
    subs.current.set(q, sub);
    /** 只留 `keep` 这一份，其余作废。 */
    const keepOnly = (keep: Query | null): void => {
      for (const k of [...subs.current.keys()]) if (k !== keep) subs.current.delete(k);
    };
    void req.result(q).then((o) => {
      if (o === null) return;
      if (o.kind === "ok" && o.hits.length === 0) {
        // 结果为空：先问台账有没有这个数据集，问清之前上一份留着、不说「无结果」
        void askExists(q, dataset, shown.kind === "ok" ? shown : undefined, keepOnly);
        redraw();
        return;
      }
      // 成功：换成这一份；失败：上一份留在提示之下，这一份作废
      keepOnly(o.kind === "ok" ? q : shown.kind === "ok" ? shown.query : null);
      redraw();
    });
    void req
      .inSlot("attention", (signal) => postSearch({ sql: attentionSql(dataset), start_time: r[0], end_time: r[1], size: SIZE, from: 0 }, signal))
      .then((o) => {
        if (o === null) return;
        sub.attention = o.kind === "ok" ? { kind: "ok", hits: o.hits } : unauthorized(o) ? { kind: "dropped" } : failure(o);
        if (o.kind === "ok" && sub.focus !== null) openLatest(sub, segments(o.hits), sub.focus, true);
        redraw();
      });
  };

  /**
   * 点开判定为 `verdict` 的段中最新的一段，并让它看得见（VERDICT-LINKS）；`only` 为真时只点开它（从台账跳来），否则加开它。
   * 没有这种判定的段时不动。不发请求。
   */
  const openLatest = (s: Sub, segs: readonly Segment[], verdict: string, only: boolean): void => {
    const seg = segs.find((x) => x.verdict === verdict);
    if (seg === undefined) return;
    const key = segmentKey(seg);
    const base = only ? new Set<string>() : new Set(s.segments ?? (segs[0] !== undefined ? [segmentKey(segs[0])] : []));
    base.add(key);
    s.segments = base;
    reveal.current = '.seg-row[data-start="' + key + '"]';
  };

  /**
   * 存在请求（RECON-MISSING）：台账里没有这个数据集就认定它不存在，按 NO-DATASET 呈现，`prev`（上一次的结果）留在原处；
   * 有、或存在请求失败时照常是「无结果」与出路，失败不另报。
   */
  const askExists = async (q: Query, dataset: string, prev: Extract<ReturnType<typeof shownView>, { kind: "ok" }> | undefined, keepOnly: (k: Query | null) => void): Promise<void> => {
    asking.current = q;
    const t = nowUs();
    const o = await req.inSlot("exists", (signal) => postSearch({ sql: existsSql(dataset), start_time: t - MINUTE_US, end_time: t, size: 1, from: 0 }, signal));
    if (o === null || asking.current !== q) return;
    asking.current = null;
    if (o.kind === "ok" && o.hits.length === 0) {
      missing.current = dataset;
      keepOnly(prev?.query ?? null);
      req.markMissing(streamOf(dataset), prev);
    } else keepOnly(q);
    redraw();
  };
  const latest = useRef(query);
  latest.current = query;

  /** 确定数据集输入框的内容：与当前数据集不同时改它；不为空就立即查（RECON-INPUTS）。 */
  const commit = (value: string): void => {
    const v = value.trim();
    if (v === current.current) {
      redraw();
      return;
    }
    current.current = v;
    missing.current = null;
    viewChanged("recon");
    if (v === "") {
      dropSubrequests();
      redraw();
    } else query();
  };
  /** 用户设定了时间范围（或点「重试」）：视图进地址，再查。 */
  const userQuery = (): void => {
    viewChanged("recon");
    query();
  };

  // 对账屏的视图：当前数据集、时间范围、「只看需留意」（REQ-AMB-UI-CONSOLE-V17-VIEW-PARAMS、VIEW-RESTORE，
  // REQ-AMB-UI-GOVERNANCE-V12-RECON-INPUTS：当前数据集可由页面地址设定）
  useViewPort("recon", {
    query() {
      const p = new URLSearchParams();
      if (current.current !== "") p.set("ds", current.current);
      writeRange(p, range, DEFAULT_RANGE);
      if (onlyRef.current) p.set("only", "attention");
      return p.toString();
    },
    restore(params) {
      const before = this.query();
      const ds = (params.get("ds") ?? "").trim();
      if (ds !== current.current) missing.current = null;
      current.current = ds;
      setText(ds);
      applyRange(range, readRange(params, range, DEFAULT_RANGE));
      onlyRef.current = params.get("only") === "attention";
      const changed = this.query() !== before;
      if (ds === "") {
        if (changed) {
          req.reset();
          subs.current.clear();
        }
        redraw();
      } else if (changed || subs.current.size === 0) latest.current();
      else redraw();
    },
  });

  useEffect(() => {
    entries.recon = {
      // 从台账屏跳来：填入数据集与台账请求实际采用的时间范围，立即查；结论行的跳转另置为「只看需留意」（LEDGER-JUMPS、LEDGER-LEAD-JUMP）
      jump(d, start, end, onlyAttention = false, verdict) {
        const stream = streamOf(d);
        setText(stream);
        if (stream !== current.current) missing.current = null;
        current.current = stream;
        range.setRange(start, end);
        if (onlyAttention) onlyRef.current = true;
        // 切屏时地址写的已是这个视图（SWITCH）
        show("recon");
        latest.current(verdict ?? null);
      },
    };
    return () => {
      entries.recon = null;
    };
  }, []);
  useTokenRetry(req, hidden, () => query());

  // 「取消」中止本屏在途的全部请求：还在等的需留意请求与明细请求不再有结果
  useEffect(
    () =>
      req.onCancel(() => {
        for (const sub of subs.current.values()) {
          if (sub.attention.kind === "loading") sub.attention = { kind: "dropped" };
          for (const [date, d] of sub.days) if (d.kind === "loading") sub.days.delete(date);
        }
        redraw();
      }),
    [req],
  );

  // 正在显示的那份结果（等应答、出错或取消时是上一次的）
  const shown = shownView(req.view);
  const ok = shown.kind === "ok" && req.view.kind !== "unauthorized" ? shown : undefined;
  const sub = ok === undefined ? undefined : subs.current.get(ok.query);

  /** 点开或收起一天：点开时发明细请求（RECON-DAY-DETAIL）。 */
  const openDay = (s: Sub, q: Query, date: string, onlyAttention: boolean): void => {
    const bounds = dayBounds(date, settings.get().timezone, q.start_time, q.end_time);
    if (bounds === null) return;
    s.days.set(date, { kind: "loading" });
    reveal.current = 'tr.day-sub[data-date="' + date + '"]';
    redraw();
    void req
      .inSlot("day:" + date, (signal) =>
        postSearch({ sql: detailSql(s.dataset, onlyAttention), start_time: bounds[0], end_time: bounds[1], size: SIZE, from: 0 }, signal),
      )
      .then((o) => {
        if (o === null || !s.days.has(date)) return;
        if (unauthorized(o)) {
          // 只在口令处说（TOKEN-SUB-401）：这一天收起
          s.days.delete(date);
          redraw();
          return;
        }
        s.days.set(date, o.kind === "ok" ? { kind: "ok", hits: attentionFirst(o.hits) } : failure(o));
        reveal.current = 'tr.day-sub[data-date="' + date + '"]';
        redraw();
      });
  };
  const toggleDay = (s: Sub, q: Query, date: string): void => {
    if (s.days.has(date)) {
      req.dropSlot("day:" + date);
      s.days.delete(date);
      redraw();
    } else openDay(s, q, date, only);
  };

  /** 切换「全部／只看需留意」：只影响逐日表与点开的明细，不重发汇总请求；点开着的各天按新的一档重取明细（RECON-DAILY）。 */
  const setFilter = (next: boolean): void => {
    if (next === only) return;
    setOnly(next);
    viewChanged("recon");
    if (ok !== undefined && sub !== undefined) for (const date of [...sub.days.keys()]) openDay(sub, ok.query, date, next);
  };

  // 新结果从顶部开始；点时间带之后把那一段、点开一天之后把它的明细滚到看得见
  useEffect(() => {
    if (body.current !== null) body.current.scrollTop = 0;
  }, [ok?.query]);
  useLayoutEffect(() => {
    if (reveal.current === null) return;
    const target = reveal.current;
    reveal.current = null;
    body.current?.querySelector(target)?.scrollIntoView({ block: "nearest" });
  });

  const toSearch = (s: Sub, start: bigint, end: bigint): void => entries.search?.setStream(streamOf(s.dataset), [start, end]);

  return (
    <section id="recon" class="screen" hidden={hidden}>
      <div class="bar">
        <DatasetInput
          id="r-dataset"
          listId="r-datasets"
          placeholder="数据集"
          value={text}
          options={list.map(streamOf)}
          invalid={missing.current !== null && missing.current === current.current}
          onInput={(value, inputType) => {
            setText(value);
            // 从候选中选定
            if (inputType === "insertReplacementText") commit(value);
          }}
          onBlur={commit}
          onEnter={commit}
        />
        <RangeControl range={range} prefix="r" hidden={hidden} label="对账的时间范围" disabled={req.queryDisabled} onQuery={userQuery} handle={handle} />
        <span class="seg" role="group" aria-label="显示哪些时间窗" id="r-filter">
          <button type="button" id="r-all" aria-pressed={!only} onClick={() => setFilter(false)}>
            全部
          </button>
          <button type="button" id="r-only" aria-pressed={only} onClick={() => setFilter(true)}>
            只看需留意
          </button>
        </span>
        <TzHint prefix="r" />
        {ok !== undefined && sub !== undefined && (
          <Provenance
            prefix="r"
            start={ok.query.start_time}
            end={ok.query.end_time}
            at={ok.at}
            lead={
              <>
                <b id="r-prov-dataset">{streamOf(sub.dataset)}</b>
                {" ·"}
              </>
            }
            notes={only ? ["只看需留意"] : []}
            onTimezone={() => handle.toggle()}
          />
        )}

      </div>
      <ResultStack
        req={req}
        prefix="r"
        idle={<Empty text="选一个数据集" />}
        emptyHint="可以放宽时间范围"
        onRetry={userQuery}
        emptyPending={asking.current !== null}
        outdated={text.trim() !== "" && text.trim() !== current.current}
        render={(hits, view, _body, head) => {
          const s = subs.current.get(view.query);
          if (s === undefined) return null;
          const attention = s.attention;
          const segs = attention.kind === "ok" ? segments(attention.hits) : null;
          // 还没有动过时，最新的一段是点开的
          const opened = s.segments ?? new Set(segs !== null && segs[0] !== undefined ? [segmentKey(segs[0])] : []);
          const toggleSegment = (key: string): void => {
            const next = new Set(opened);
            if (!next.delete(key)) next.add(key);
            s.segments = next;
            redraw();
          };
          const showAll = (key: string): void => {
            s.all.add(key);
            redraw();
          };
          const search = (start: bigint, end: bigint): void => toSearch(s, start, end);
          return (
            <>
              {/* 新的汇总请求失败或被取消：说明与已过时的标记占汇总的位置（RESULT-KEPT） */}
              {head}
              {head === null && <Summary
                tally={tally(hits)}
                segments={segs === null ? null : segs.length}
                buckets={band(hits, view.query.start_time, view.query.end_time, s.interval.us)}
                interval={s.interval}
                start={view.query.start_time}
                end={view.query.end_time}
                onVerdict={(v) => {
                  // 点汇总里的判定数：点开这种判定最新的一段，不发请求（VERDICT-LINKS）
                  if (segs === null) return;
                  openLatest(s, segs, v, false);
                  redraw();
                }}
                onPick={(b) => {
                  // 点开与这个分桶在时间上相交的段中最新的一段，并让它看得见；不发请求（RECON-BAND）
                  const seg = segs === null ? null : segmentAt(segs, b.t, s.interval.us);
                  if (seg === null) return;
                  const next = new Set(opened);
                  next.add(segmentKey(seg));
                  s.segments = next;
                  reveal.current = '.seg-row[data-start="' + segmentKey(seg) + '"]';
                  redraw();
                }}
              />}
              <div class="recon-body" ref={body} data-attention={attention.kind}>
                {attention.kind === "error" && (
                  <>
                    <h3 class="sec">需留意的段</h3>
                    <ErrorNotice id="r-segments-error" lines={attention.lines} requestId={attention.requestId} />
                  </>
                )}
                {segs !== null && segs.length > 0 && (
                  <>
                    <h3 class="sec">需留意的段，从新到旧</h3>
                    <Segments
                      segments={segs}
                      capped={attention.kind === "ok" && attention.hits.length === SIZE}
                      size={SIZE}
                      opened={opened}
                      all={s.all}
                      onToggle={toggleSegment}
                      onAll={showAll}
                      onSearch={search}
                    />
                  </>
                )}
                <h3 class="sec">{only ? "逐日，只列含需留意时间窗的日期" : "逐日"}</h3>
                <Daily
                  days={daily(hits, timezone)}
                  only={only}
                  details={s.days}
                  all={s.all}
                  onToggle={(date) => toggleDay(s, view.query, date)}
                  onAll={showAll}
                  onSearchDay={(date) => {
                    const b = dayBounds(date, timezone, view.query.start_time, view.query.end_time);
                    if (b !== null) search(b[0], b[1]);
                  }}
                  onSearch={search}
                  renderError={(lines, requestId) => <ErrorNotice lines={lines} requestId={requestId} />}
                />
              </div>
            </>
          );
        }}
      />
    </section>
  );
}
