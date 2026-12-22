// 每屏一组数据请求（REQ-AMB-UI-CONSOLE-V17-TERM：结果请求与附属请求）：慢查询与取消、429 倒计时、出错呈现只对结果请求；
// 「取消」中止本屏尚未得到响应的全部数据请求（含附属请求）。检索屏的上下文请求（REQ-AMB-UI-SEARCH-V15 上下文浏览一组）按结果请求
// 呈现，失败或被取消时结果区在出错或取消的文字之下保留原来的结果（`keep`）。台账屏与对账屏的结果请求失败或被取消时同样保留
// 上一次的结果（`keepPrevious`）。结果请求得到 401 时视图为 `unauthorized`，结果区显示口令入口
// （REQ-AMB-UI-CONSOLE-V17-TOKEN-GATE）；口令被修改后的重查见 `useTokenRetry`（TOKEN-RETRY）。

import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import type { Hit, Json } from "../lib/json.ts";
import { getFields, postSearch, type FieldsOutcome, type Outcome, type Query } from "./api.ts";
import { errorLines, isTooMany, retrySeconds } from "./errors.ts";
import { onTokenConfirmed } from "./settings.ts";

export type ResultView =
  | { kind: "idle" }
  | { kind: "running"; since: number; prev: ResultView }
  | { kind: "ok"; hits: Hit[]; size: number; body: Map<string, Json>; query: Query; at: number }
  | { kind: "error"; lines: string[]; requestId: string | null; keep?: ResultView; http?: HttpFailure }
  | { kind: "unauthorized"; keep?: ResultView }
  | { kind: "busy"; until: number; requestId: string | null; keep?: ResultView }
  | { kind: "cancelled"; keep?: ResultView }
  /** 该屏的当前数据集不存在（REQ-AMB-UI-CONSOLE-V17-NO-DATASET）：`stream` 为它的 stream 名。 */
  | { kind: "missing"; stream: string; keep?: ResultView }
  | { kind: "invalidTime" };

/** 结果请求得到的非 2xx 响应的状态码与错误信封（检索屏按 `reason` 说明写法有误，REQ-AMB-UI-SEARCH-V15-SQL-ERROR）。 */
export interface HttpFailure {
  status: number;
  reason: string | null;
  message: string | null;
}

/** 视图中正在显示的结果：等应答时为上一次的视图，出错或取消而保留了原结果时为原结果。 */
export function shownView(v: ResultView): ResultView {
  if (v.kind === "running") return shownView(v.prev);
  if ((v.kind === "error" || v.kind === "unauthorized" || v.kind === "busy" || v.kind === "cancelled" || v.kind === "missing") && v.keep !== undefined) {
    return v.keep;
  }
  return v;
}

/** 「取消」的回调参数：`context` 为真表示取消的是上下文请求。 */
export interface CancelEvent {
  context: boolean;
}

/** 失败或被取消时保留在提示之下的上一次结果：只留成功的结果。 */
const kept = (v: ResultView): ResultView | undefined => {
  const shown = shownView(v);
  return shown.kind === "ok" ? shown : undefined;
};

export class ResultRequest {
  view: ResultView = { kind: "idle" };
  /** 结果请求失败或被取消时，在提示之下保留上一次成功的结果（台账屏与对账屏）。 */
  keepPrevious = false;
  /** 结果请求在途期间口令被修改过：它若得到 401，针对的已不是现在的口令，由 `onStaleUnauthorized` 处置。 */
  tokenChanged = false;
  onStaleUnauthorized: (() => void) | null = null;
  private ctl = new AbortController();
  private resultSeq = 0;
  // 每个附属请求槽：最新请求的编号，与中止该槽在途请求用的控制器
  private slots = new Map<string, { seq: number; ctl: AbortController }>();
  private busyUntil = 0;
  private busyTimer: ReturnType<typeof setTimeout> | undefined;
  private readonly subs = new Set<() => void>();
  private readonly cancelSubs = new Set<(e: CancelEvent) => void>();
  /** 在途的上下文请求的中止器；没有时为 null。 */
  private ctxCtl: AbortController | null = null;
  /** 结果区正在等的是上下文请求。 */
  private runningContext = false;

  /** 结果请求已发出、尚未得到响应。 */
  get running(): boolean {
    return this.view.kind === "running";
  }

  /** ERR-429 倒计时未结束：该屏的「查询」不可用。 */
  get queryDisabled(): boolean {
    return Date.now() < this.busyUntil;
  }

  /** 发结果请求。返回 null 表示已被取消，或已被本屏更晚的结果请求取代（晚到的应答丢弃）。 */
  async result(q: Query): Promise<Outcome | null> {
    this.dropContext();
    const seq = ++this.resultSeq;
    const prev = this.view.kind === "running" ? this.view.prev : this.view;
    // 更晚的结果请求中止此前尚未得到响应的那一个（REQ-AMB-UI-SEARCH-V15-QUERY-SUPERSEDE）
    if (this.view.kind === "running") {
      this.ctl.abort();
      this.ctl = new AbortController();
    }
    this.tokenChanged = false;
    this.setView({ kind: "running", since: Date.now(), prev });
    const o = await postSearch(q, this.ctl.signal);
    if (seq !== this.resultSeq || o.kind === "aborted") return null;
    const stale = this.tokenChanged;
    this.tokenChanged = false;
    if (o.kind === "ok") this.setView({ kind: "ok", hits: o.hits, size: q.size, body: o.body, query: q, at: Date.now() });
    else this.fail(o, this.keepPrevious ? kept(prev) : undefined);
    if (stale && this.unauthorized) this.onStaleUnauthorized?.();
    return o;
  }

  /** 结果请求失败的呈现：429 倒计时，其余按出错各条；`keep` 为出错文字之下保留的原结果。 */
  private fail(o: Outcome, keep: ResultView | undefined): void {
    // 出错文字旁另显示的请求编号（ERR-REQUEST-ID）；连接失败没有响应
    const requestId = o.kind === "http" ? o.requestId : null;
    if (o.kind === "http" && o.status === 401) {
      // 不显示「请求失败」与状态码，结果区给口令入口（TOKEN-GATE）
      this.setView(keep === undefined ? { kind: "unauthorized" } : { kind: "unauthorized", keep });
    } else if (isTooMany(o)) {
      this.busyUntil = Date.now() + retrySeconds(o) * 1000;
      clearTimeout(this.busyTimer);
      this.busyTimer = setTimeout(() => this.notify(), this.busyUntil - Date.now());
      const until = this.busyUntil;
      this.setView(keep === undefined ? { kind: "busy", until, requestId } : { kind: "busy", until, requestId, keep });
    } else {
      const lines = errorLines(o);
      const http: HttpFailure | undefined = o.kind === "http" ? { status: o.status, reason: o.reason, message: o.message } : undefined;
      const base = http === undefined ? { kind: "error" as const, lines, requestId } : { kind: "error" as const, lines, requestId, http };
      this.setView(keep === undefined ? base : { ...base, keep });
    }
  }

  /**
   * 同时发出几个上下文请求，按一个结果请求呈现（慢查询与取消、429 倒计时、出错）；先得到的失败即呈现，并中止其余在途的。
   * 都成功时结果区回到原来的结果、返回各应答（顺序同 `qs`）；失败、被取消，或已被本屏的结果请求、`dropContext` 取代时
   * 返回 null，晚到的应答丢弃。
   */
  async context(qs: readonly Query[]): Promise<Outcome[] | null> {
    this.dropContext();
    const seq = ++this.resultSeq;
    const ctl = new AbortController();
    this.ctxCtl = ctl;
    const keep = shownView(this.view);
    this.setView({ kind: "running", since: Date.now(), prev: keep });
    this.runningContext = true;
    let failed: Outcome | null = null;
    const outs = await Promise.all(
      qs.map((q) =>
        postSearch(q, ctl.signal).then((o) => {
          if (failed === null && o.kind !== "ok" && o.kind !== "aborted") {
            failed = o;
            ctl.abort();
          }
          return o;
        }),
      ),
    );
    if (this.ctxCtl === ctl) this.ctxCtl = null;
    if (seq !== this.resultSeq) return null;
    this.runningContext = false;
    if (failed !== null) {
      this.fail(failed, keep);
      return null;
    }
    if (outs.some((o) => o.kind !== "ok")) return null;
    this.setView(keep);
    return outs;
  }

  /** 中止在途的上下文请求，晚到的应答丢弃；结果区回到原来的结果（CONTEXT-STALE）。 */
  dropContext(): void {
    if (this.ctxCtl === null) return;
    this.ctxCtl.abort();
    this.ctxCtl = null;
    if (this.runningContext && this.view.kind === "running") {
      this.resultSeq++;
      this.runningContext = false;
      this.setView(this.view.prev);
    }
  }

  /**
   * 发附属请求：与结果请求同属本屏、一起被「取消」中止，但不改结果区、不倒计时、不使「查询」不可用。
   * 返回 null 表示已被取消，或已被同一 `slot` 更晚的附属请求取代。
   */
  ancillary(q: Query, slot: string): Promise<Outcome | null> {
    return this.send(slot, (signal) => postSearch(q, signal), false);
  }

  /** 发字段列表请求（附属请求）：同一 `slot` 更晚的调用中止并取代它；被中止或被取代时返回 null。 */
  fields(stream: string, slot: string): Promise<FieldsOutcome | null> {
    return this.inSlot(slot, (signal) => getFields(stream, signal));
  }

  /**
   * 在 `slot` 中发一个附属请求（`run` 用给它的 `signal` 发请求）：同一 `slot` 更晚的调用中止并取代它，
   * 「取消」与 `dropSlot` 也中止它；被中止或被取代时返回 null。
   */
  inSlot<T extends { kind: string }>(slot: string, run: (signal: AbortSignal) => Promise<T>): Promise<T | null> {
    return this.send(slot, run, true);
  }

  // `abortPrev` 为假时被取代的请求不中止，只丢弃其响应
  private async send<T extends { kind: string }>(
    slot: string,
    run: (signal: AbortSignal) => Promise<T>,
    abortPrev: boolean,
  ): Promise<T | null> {
    const prev = this.slots.get(slot);
    if (abortPrev) prev?.ctl.abort();
    const ctl = prev !== undefined && !abortPrev ? prev.ctl : new AbortController();
    const seq = (prev?.seq ?? 0) + 1;
    this.slots.set(slot, { seq, ctl });
    const o = await run(ctl.signal);
    if (this.slots.get(slot)?.seq !== seq || o.kind === "aborted") return null;
    return o;
  }

  /** 中止 `slot` 中尚未得到响应的附属请求，其后到的响应丢弃。 */
  dropSlot(slot: string): void {
    const cur = this.slots.get(slot);
    if (cur === undefined) return;
    cur.ctl.abort();
    this.slots.set(slot, { seq: cur.seq + 1, ctl: new AbortController() });
  }

  /**
   * 认定该屏的当前数据集不存在（NO-DATASET）：结果头的位置写「没有名为 <S> 的数据集」，`keep` 为留在原处、标为已过时的
   * 上一次的结果（没有时不留）。
   */
  markMissing(stream: string, keep: ResultView | undefined): void {
    const shown = keep === undefined ? undefined : kept(keep);
    this.setView(shown === undefined ? { kind: "missing", stream } : { kind: "missing", stream, keep: shown });
  }

  /**
   * 把结果区换回先前记下的视图 `v`，中止本屏尚未得到响应的结果请求、上下文请求与 `slots` 中的附属请求，其后到的响应丢弃；
   * 不发请求（检索屏撤销「从查询历史恢复」，REQ-AMB-UI-SEARCH-V15-UNDO）。
   */
  restore(v: ResultView, slots: readonly string[]): void {
    this.ctl.abort();
    this.ctl = new AbortController();
    this.ctxCtl?.abort();
    this.ctxCtl = null;
    this.runningContext = false;
    this.resultSeq++;
    for (const k of slots) this.dropSlot(k);
    this.setView(v.kind === "running" ? v.prev : v);
  }

  /** 起止框有一框为空或写法不合：结果区显示「时刻格式无效」，不发请求（TIME-INPUT-INVALID）。 */
  invalidTime(): void {
    this.resultSeq++;
    this.setView({ kind: "invalidTime" });
  }

  /** 用户点「取消」：中止本屏尚未得到响应的全部数据请求，结果区显示取消提示（CANCEL）。 */
  cancel(): void {
    const context = this.runningContext && this.view.kind === "running";
    const keep = shownView(this.view);
    this.ctl.abort();
    this.ctl = new AbortController();
    this.ctxCtl?.abort();
    this.ctxCtl = null;
    this.runningContext = false;
    this.resultSeq++;
    for (const k of [...this.slots.keys()]) this.dropSlot(k);
    // 取消上下文请求时结果表保持原来的结果（REQ-AMB-UI-SEARCH-V15-CONTEXT-FAIL）
    this.setView(context || (this.keepPrevious && keep.kind === "ok") ? { kind: "cancelled", keep } : { kind: "cancelled" });
    for (const f of [...this.cancelSubs]) f({ context });
  }

  /** 回到还没有查询过的样子：中止本屏在途的全部数据请求，不显示任何提示（对账屏按地址还原为没有数据集时）。 */
  reset(): void {
    this.ctl.abort();
    this.ctl = new AbortController();
    this.ctxCtl?.abort();
    this.ctxCtl = null;
    this.runningContext = false;
    this.resultSeq++;
    for (const k of [...this.slots.keys()]) this.dropSlot(k);
    this.setView({ kind: "idle" });
  }

  /** 最近一次结果请求得到的是 401（结果区正显示口令入口）。 */
  get unauthorized(): boolean {
    return this.view.kind === "unauthorized";
  }

  /** 撤下口令入口，回到它之前显示的内容（没有时为查询前的样子）：口令被修改而本屏不在显示时用。 */
  dismissUnauthorized(): void {
    if (this.view.kind === "unauthorized") this.setView(this.view.keep ?? { kind: "idle" });
  }

  /** 用户点「取消」时调 `f`。 */
  onCancel(f: (e: CancelEvent) => void): () => void {
    this.cancelSubs.add(f);
    return () => this.cancelSubs.delete(f);
  }

  subscribe(f: () => void): () => void {
    this.subs.add(f);
    return () => this.subs.delete(f);
  }

  private setView(v: ResultView): void {
    this.view = v;
    this.notify();
  }

  private notify(): void {
    for (const f of [...this.subs]) f();
  }
}

/** 本屏的一组数据请求；视图变化时重画调用它的组件。 */
export function useResultRequest(options: { keepPrevious?: boolean } = {}): ResultRequest {
  const r = useMemo(() => {
    const req = new ResultRequest();
    req.keepPrevious = options.keepPrevious === true;
    return req;
  }, []);
  const [, tick] = useState(0);
  useEffect(() => r.subscribe(() => tick((n) => n + 1)), [r]);
  return r;
}

/**
 * 口令被修改（REQ-AMB-UI-CONSOLE-V17-TOKEN-401 所称）而本屏最近一次结果请求得到的是 401 时：本屏正在显示就立即用 `retry`
 * 重新发出结果请求（TOKEN-RETRY）；不在显示就只撤下口令入口，不发请求。结果请求还在途时口令被修改的，等它得到 401 再照此处置
 * （那次 401 针对的是修改之前的口令）。
 */
export function useTokenRetry(req: ResultRequest, hidden: boolean, retry: () => void): void {
  const latest = useRef({ hidden, retry });
  latest.current = { hidden, retry };
  useEffect(() => {
    const settle = (): void => {
      if (latest.current.hidden) req.dismissUnauthorized();
      else latest.current.retry();
    };
    req.onStaleUnauthorized = settle;
    return onTokenConfirmed(() => {
      if (req.unauthorized) settle();
      else if (req.running) req.tokenChanged = true;
    });
  }, [req]);
}
