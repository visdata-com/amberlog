// 结果区的各部件，与台账屏、对账屏的结果区（REQ-AMB-UI-CONSOLE-V17 取值、慢查询与取消、出错时三组，TOKEN-GATE、RESULT-KEPT、STALE、ERR-RETRY）。
// 结果由几块面板上下叠成，页面本身不滚动。出错、取消的说明显示在结果头的位置（台账屏的合计、对账屏的汇总），取代结果头；
// 上一次结果里结果头以外的部分留在原处，标为已过时：变淡、面板的边改成虚线，并写明「下面是上一次查询的结果」与取得它的时刻。
// 等应答时结果变淡、上边一条进度线，版面不动；结果请求得到 401 时只显示口令入口。已用秒数与「取消」见 SlowCancel：叠在结果区右上角，不占查询栏的位置。

import type { ComponentChildren } from "preact";
import { useEffect, useState } from "preact/hooks";
import type { Hit, Json } from "../lib/json.ts";
import { useStore } from "../lib/store.ts";
import { formatLocal } from "../lib/time.ts";
import { BrandMark } from "../components/ui/icons.tsx";
import { CANCELLED, CONNECT, EMPTY, FAILED, STALE, TOO_MANY, UNAVAILABLE } from "./errors.ts";
import { focusAfterVanish, resultStackOf } from "./focus.ts";
import { fetchedTime } from "./range-control.ts";
import { shownView, type ResultRequest, type ResultView } from "./requests.ts";
import { settings } from "./settings.ts";
import { TokenGate } from "./TokenGate.tsx";

type OkView = Extract<ResultView, { kind: "ok" }>;

/** 结果请求发出满这么久仍未得到响应时显示已用秒数与「取消」（REQ-AMB-UI-CONSOLE-V17-SLOW）。 */
export const SLOW_MS = 2000;

/** `on` 为真时每 250 毫秒重画一次。 */
export function useTicking(on: boolean): number {
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    if (!on) return undefined;
    setNow(Date.now());
    const t = setInterval(() => setNow(Date.now()), 250);
    return () => clearInterval(t);
  }, [on]);
  return now;
}

/**
 * 结果请求发出满 2 秒仍未得到响应时的已用秒数与「取消」（SLOW、CANCEL）。叠在该屏结果区的右上角（结果头的右侧），
 * 不在文档流里：出现与消失不挤动结果头里的别的东西，查询栏里也不为它留位置。没在计时时不画。
 */
export function SlowCancel({ req, prefix }: { req: ResultRequest; prefix: string }) {
  const v = req.view;
  const now = useTicking(v.kind === "running");
  const slow = v.kind === "running" && now - v.since >= SLOW_MS;
  return (
    <span class="slow-inline" role="status">
      {slow && <span>{"已用 " + Math.floor((now - v.since) / 1000) + " 秒"}</span>}
      {slow && (
        <button
          type="button"
          class="link"
          id={prefix + "-cancel"}
          onClick={(e) => {
            // 「取消」随即消失：焦点落在结果区（设计规范第 4.13 节）
            focusAfterVanish(e.currentTarget, resultStackOf(e.currentTarget));
            req.cancel();
          }}
        >
          取消
        </button>
      )}
    </span>
  );
}

/** 带「重试」的三种出错（ERR-RETRY）：对象存储不可访问、其他失败、连不上服务。服务繁忙、内存超限与写法有误不带。 */
const RETRYABLE: readonly string[] = [UNAVAILABLE, FAILED, CONNECT];

export interface ErrorNoticeProps {
  lines: string[];
  requestId: string | null;
  /** 服务繁忙的倒计时一句。 */
  wait?: string;
  id?: string;
  /** 点「重试」时重新发出该屏的结果请求；不给时不带「重试」。 */
  onRetry?: (() => void) | undefined;
  /** 服务繁忙的倒计时结束后：点「重查」重新发出该屏的结果请求（REQ-AMB-UI-CONSOLE-V17-ERR-429）；不给时不带。 */
  onRequery?: (() => void) | undefined;
}

/**
 * 出错的说明：第一行说发生了什么，其余各行（状态码、`reason`、`message`）与请求编号是最后一行的技术原文
 * （ERR-REQUEST-ID：编号是可选中复制的文本）。
 */
export function ErrorNotice({ lines, requestId, wait, id, onRetry, onRequery }: ErrorNoticeProps) {
  const tech = lines.slice(1);
  /** 「重试」「重查」随即消失（结果请求重新发出、说明让位）：焦点落在结果区（设计规范第 4.13 节）。 */
  const again = (e: { currentTarget: EventTarget | null }, run: () => void): void => {
    focusAfterVanish(e.currentTarget, resultStackOf(e.currentTarget));
    run();
  };
  const retry = onRetry !== undefined && RETRYABLE.includes(lines[0] ?? "");
  return (
    <div class="notice notice--error" role="alert" id={id}>
      <p class="notice__what">
        {lines[0]}
        {retry && (
          <button type="button" class="link notice__retry" data-retry onClick={(e) => again(e, onRetry)}>
            重试
          </button>
        )}
        {onRequery !== undefined && (
          <button type="button" class="link notice__retry" data-requery onClick={(e) => again(e, onRequery)}>
            重查
          </button>
        )}
      </p>
      {wait !== undefined && <p>{wait}</p>}
      {(tech.length > 0 || requestId !== null) && (
        <p class="notice__tech">
          {tech.join(" · ")}
          {requestId !== null && (
            <span class="request-id">
              {tech.length > 0 ? " · 请求编号 " : "请求编号 "}
              <span class="request-id-value">{requestId}</span>
            </span>
          )}
        </p>
      )}
    </div>
  );
}

/** 「没有名为 <S> 的数据集」（REQ-AMB-UI-CONSOLE-V17-NO-DATASET）。 */
export const noDatasetText = (stream: string): string => "没有名为 " + stream + " 的数据集";

/** 当前数据集不存在的说明（NO-DATASET）：占结果头的位置；不带「无结果」与出路，也不带写法有误的原文。 */
export function MissingNotice({ stream, prefix }: { stream: string; prefix: string }) {
  return (
    <div class="notice notice--error" role="alert" id={prefix + "-missing"}>
      <p class="notice__what">{noDatasetText(stream)}</p>
    </div>
  );
}

/**
 * 已过时的标记（STALE）：照写的一句与取得那批结果的时刻。它说的是一个持续的状态，读屏按状态播报（设计规范第 3.11 节）。
 * 检索屏把它放在出处之后、代替出处里「取于 <时刻>」那一段，一行里只有一个「取于」。
 */
export function StaleNote({ at, prefix }: { at: number; prefix: string }) {
  const { timezone } = useStore(settings);
  const us = BigInt(at) * 1000n;
  return (
    <p class="stale-note" id={prefix + "-stale"} role="status">
      <span class="stale-note__mark" aria-hidden="true" />
      <span class="stale-note__text">
        {STALE}
        <span class="stale-note__at" title={formatLocal(us, timezone)}>
          {" · 取于 " + fetchedTime(us, timezone)}
        </span>
      </span>
    </p>
  );
}

/** 首次加载的骨架：还没有任何结果而结果请求在路上时，画出面板外框与几行灰条，结果到达时只是换上内容（不从无到有地跳出来）。 */
export function Skeleton({ rows = 6 }: { rows?: number }) {
  return (
    <div class="panel skeleton" aria-hidden="true" data-skeleton>
      <div class="skeleton__bar skeleton__bar--head" />
      {Array.from({ length: rows }, (_, i) => (
        <div key={i} class="skeleton__bar" />
      ))}
    </div>
  );
}

/** 「无结果」（EMPTY）：从品牌图形化出来的点线图形与一句话；对账屏选定数据集之前的占位也用它，另写一句。 */
export function Empty({ text = EMPTY, hint }: { text?: string; hint?: string | undefined }) {
  return (
    <div class="panel empty" role="status">
      <BrandMark size={40} />
      <p>{text}</p>
      {hint !== undefined && <p class="empty__hint">{hint}</p>}
    </div>
  );
}

export interface ResultStackProps {
  req: ResultRequest;
  /** 屏的 id 前缀（`l`、`r`）：结果区为 `#<p>-result`。 */
  prefix: string;
  /**
   * 画成功且不为空的结果：返回上下叠放的各块。`head` 不为 null 时，这批结果是上一次的（新的结果请求失败或被取消）：
   * 屏在结果头的位置画 `head`（出错或取消的说明与已过时的标记），不画结果头，其余照旧（RESULT-KEPT）。
   */
  render: (hits: Hit[], view: OkView, body: Map<string, Json>, head: ComponentChildren | null) => ComponentChildren;
  /** 为真时结果满 `size` 行即在最上面显示「结果已达本页上限」（PAGE-LIMIT，只对台账屏）。 */
  pageLimit?: boolean;
  /** 还没有发过结果请求时显示的内容（对账屏选定数据集之前）。 */
  idle?: ComponentChildren;
  /** 「无结果」之下另写的出路（EMPTY：对账屏）。 */
  emptyHint?: string;
  /** 点出错说明里的「重试」时重新发出这一屏的结果请求（ERR-RETRY）。 */
  onRetry?: () => void;
  /** 结果为空而还不能说「无结果」（对账屏等存在请求的应答，REQ-AMB-UI-GOVERNANCE-V12-RECON-MISSING）：这时空着。 */
  emptyPending?: boolean;
  /** 输入已经改变而没有发出新的结果请求（STALE，如数据集输入框里还没有确定的文字）：结果标为已过时。 */
  outdated?: boolean;
}

export function ResultStack({ req, prefix, render, pageLimit = false, idle, emptyHint, onRetry, emptyPending = false, outdated = false }: ResultStackProps) {
  const v = req.view;
  const now = useTicking(v.kind === "busy");
  const shown = shownView(v);
  const ok = shown.kind === "ok" ? shown : undefined;
  const keptOk = v.kind !== "running" && v.kind !== "ok" ? ok : undefined;
  let notice: ComponentChildren = null;
  switch (v.kind) {
    case "error":
      notice = <ErrorNotice lines={v.lines} requestId={v.requestId} onRetry={onRetry} />;
      break;
    case "busy": {
      const left = Math.max(0, Math.ceil((v.until - now) / 1000));
      // 倒计时期间写剩下的秒数；结束后给「重查」，不自动重查（ERR-429）
      notice = (
        <ErrorNotice
          lines={[TOO_MANY]}
          requestId={v.requestId}
          {...(left > 0 ? { wait: left + " 秒后可以重查" } : { onRequery: onRetry })}
        />
      );
      break;
    }
    case "cancelled":
      notice = (
        <div class="notice notice--note" role="status">
          <p>{CANCELLED}</p>
        </div>
      );
      break;
    case "missing":
      notice = <MissingNotice stream={v.stream} prefix={prefix} />;
      break;
    default:
      break;
  }
  const running = v.kind === "running";
  /** 结果没有被说明取代、而输入已经改了：在结果之上标为已过时，结果头照常（STALE）。 */
  const typedStale = outdated && !running && ok !== undefined && keptOk === undefined;
  // 说明与已过时的标记：占结果头的位置
  const head =
    keptOk === undefined ? null : (
      <>
        {notice}
        <StaleNote at={keptOk.at} prefix={prefix} />
      </>
    );
  return (
    <div class="result-stack" id={prefix + "-result"} aria-busy={running} tabIndex={-1}>
      <SlowCancel req={req} prefix={prefix} />
      {running && (
        <div class="progress" role="status">
          <span class="visually-hidden">正在查询</span>
        </div>
      )}
      {v.kind === "unauthorized" ? (
        <TokenGate prefix={prefix} />
      ) : (
        <>
          {head === null && notice}
          {v.kind === "idle" && idle}
          {running && ok === undefined && <Skeleton />}
          {ok !== undefined && (
            <div class={"result-stack__content" + (running ? " stale" : keptOk !== undefined || typedStale ? " kept" : "")}>
              {typedStale && <StaleNote at={ok.at} prefix={prefix} />}
              {ok.hits.length === 0 ? (
                <>
                  {head}
                  {!(emptyPending && keptOk === undefined) && <Empty hint={emptyHint} />}
                </>
              ) : (
                <>
                  {pageLimit && head === null && ok.hits.length === ok.size && <p class="limit">{"结果已达本页上限 " + ok.size + " 行"}</p>}
                  {render(ok.hits, ok, ok.body, head)}
                </>
              )}
            </div>
          )}
        </>
      )}
    </div>
  );
}
