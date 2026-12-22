// 台账屏（REQ-AMB-UI-GOVERNANCE-V12 的 A、B 两节）：落地页。显示时自动查一次 `_ledger`，点时间范围的快捷项或「应用」立即再查，
// 没有「查询」按钮（LEDGER-QUERY）。从上到下：结论行（只在有需留意的数据集时出现）、合计条、账表。账表每个 hit 一行，列分
// 对账（随所选时间范围变）、数据、保存三组；行可点开看不常看的几项，行尾可跳到检索屏与对账屏。只呈现系统表的内容，不判定，
// 不提供编辑台账内容的控件（LEDGER-NO-EDIT）。

import type { ComponentChildren } from "preact";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { Attn } from "../../components/ui/Attn.tsx";
import { ArrowIcon, ChevronIcon, SearchIcon, SortIcon } from "../../components/ui/icons.tsx";
import { intOf, rawText, type Hit, type Json } from "../../lib/json.ts";
import { useStore } from "../../lib/store.ts";
import { DAY_US, HOUR_US } from "../../lib/time.ts";
import { Explain } from "../../shell/Explain.tsx";
import { Legend } from "../recon/parts.tsx";
import { setDatasets, streamOf } from "../../shell/datasets.ts";
import { entries } from "../../shell/entries.ts";
import { applyRange, readRange, useViewPort, viewChanged, writeRange } from "../../shell/views.ts";
import { Provenance, RangeControl, type RangeHandle } from "../../shell/RangeControl.tsx";
import { shownView, useResultRequest, useTokenRetry } from "../../shell/requests.ts";
import { ResultStack } from "../../shell/ResultStack.tsx";
import { ShortTime, TimeHeader } from "../../shell/Time.tsx";
import { useTimeRange, type QuickChoice } from "../../shell/TimeRange.tsx";
import { TzHint } from "../../shell/TzHint.tsx";
import { bytesInt, groupInt, periodText } from "./format.ts";
import { VERDICTS, disabledTag, lead, nextSort, reconTag, sortRows, streamName, totals, type Sort, type SortKey } from "./ledger.ts";
import { Bytes, Count } from "./Numbers.tsx";
import "./ledger.css";

const SIZE = 1000;
/** 快捷时间范围（LEDGER-RANGE）：缺省 7 天。 */
const QUICK: readonly QuickChoice[] = [
  { label: "24 小时", us: 24n * HOUR_US },
  { label: "7 天", us: 7n * DAY_US },
  { label: "30 天", us: 30n * DAY_US },
];
const DEFAULT_RANGE = 7n * DAY_US;

// 取值的中文对照（LEDGER-LABELS）；其他取值按原始 JSON 文本显示
const STATUS: Record<string, string> = {
  active: "未停用",
  disabled_format_version: "已停用（格式版本不兼容）",
  disabled_manifest_unreadable: "已停用（清单不可读）",
};
const TIER: Record<string, string> = { hot: "热层", hot_pending_lake: "热层（待入湖）", cold: "冷层", hot_cold: "热层与冷层" };
const RECONCILIATION: Record<string, string> = { three_way: "三方", two_way: "两方", unknown: "计数不可读" };

const absent = (v: Json | undefined): boolean => v === null || v === undefined;
const mapped = (table: Record<string, string>, v: Json | undefined): string =>
  typeof v === "string" && Object.hasOwn(table, v) ? (table[v] as string) : rawText(v);

/** 没有值的格：一条变淡的横线（REQ-AMB-UI-CONSOLE-V17-VALUE-NULL）。 */
const DASH = <span class="zero">—</span>;

/** 各处说明提示的文字（GLOSSARY；照 REQ-AMB-GOV-LEDGER 与 REQ-AMB-GOV-MISSED-COLLECTION 的定义写）。 */
const GLOSS = {
  windows: "时间窗是对账的单位：一个数据集每一分钟是一个时间窗，各自判定。这六列数的是所选时间范围内各判定的时间窗个数",
  tier: "热层是还没有入湖的数据，同样存放在对象存储里；冷层是已经入湖的列式文件；热层（待入湖）表示有热层数据已经到了该入湖的时候，还没有写进冷层",
  retention: "数据保存多久；超过保留期的数据会被删除，最早数据到期就是最早那批数据按保留期算出的删除时刻（点开一行可见）",
} as const;

/** 时间窗数的一格（EMPHASIS、NUMBER-FORMAT）：千分位；需留意的列里不为 0 的值用强调样式，0 变淡。 */
function windows(n: bigint, attention: boolean): ComponentChildren {
  if (n === 0n) return <span class="zero">0</span>;
  // 表格里不带菱形（EMPHASIS）
  return attention ? <Attn mark={false}>{groupInt(n)}</Attn> : groupInt(n);
}

/** 保留期：`90d` 写「90 天」，悬停可见原文；不合写法的照原文（LEDGER-LABELS）。 */
function Retention({ v }: { v: Json | undefined }) {
  const raw = rawText(v);
  const text = typeof v === "string" ? periodText(v) : null;
  return text === null ? <>{raw}</> : <span title={raw}>{text}</span>;
}

/** 写短的时刻；NULL 为横线，不是整数时按原始 JSON 文本。 */
function time(v: Json | undefined, from?: number): ComponentChildren {
  if (absent(v)) return DASH;
  const us = intOf(v);
  return us === null ? rawText(v) : from === undefined ? <ShortTime us={us} /> : <ShortTime us={us} from={from} />;
}

/** 可排序的列头：一个按钮，当前排序的列带方向标记（LEDGER-SORT）。 */
function SortHeader(props: { k: SortKey; sort: Sort | null; onSort: (k: SortKey) => void; num?: boolean; first?: boolean; children: ComponentChildren }) {
  const { k, sort, onSort, num = false, first = false, children } = props;
  const current = sort !== null && sort.key === k;
  return (
    <th class={[num ? "num" : "", first ? "first" : ""].filter(Boolean).join(" ") || undefined} aria-sort={current ? (sort.descending ? "descending" : "ascending") : undefined}>
      <button type="button" class="sort" data-sort={k} onClick={() => onSort(k)}>
        {children}
        <SortIcon />
      </button>
    </th>
  );
}

/** 结论行（LEDGER-LEAD、LEDGER-LEAD-JUMP）：需留意的数据集的个数，逐个点名；名字通到只看需留意的对账屏。 */
function Lead({ hits, onJump }: { hits: Hit[]; onJump: (dataset: string) => void }) {
  const l = lead(hits);
  if (l === null) return null;
  return (
    <div class="panel lead" id="l-lead">
      <h2>
        <Attn mark={false}>{l.count + " 个数据集需要留意"}</Attn>
      </h2>
      {l.items.map((it) => (
        <span class="lead__item" data-dataset={it.dataset}>
          <button type="button" class="link" title={"看 " + it.stream + " 的对账，只看需留意的"} onClick={() => onJump(it.dataset)}>
            {it.stream}
          </button>
          {it.tag !== null && <Attn class="tag" mark={false}>{it.tag}</Attn>}
          {it.counts.map((c) => (
            <Attn>{c.label + " " + groupInt(c.n)}</Attn>
          ))}
        </span>
      ))}
      {l.rest > 0 && <span class="muted">{"另有 " + l.rest + " 个，见下表"}</span>}
    </div>
  );
}

/** 合计条（LEDGER-TOTALS）：数据集个数、所选范围内的时间窗、全部记录与存储、数据的时间跨度。 */
function Strip({ t }: { t: ReturnType<typeof totals> }) {
  // 右上角是「判定的含义」，与对账屏同一个面板（RECON-LEGEND）
  const modes = [t.twoWay > 0 ? "其中 " + t.twoWay + " 个是两方对账" : "", t.unknown > 0 ? t.unknown + " 个计数不可读" : ""].filter(Boolean);
  const w = t.windows;
  return (
    <div class="panel strip result-head" id="l-totals">
      <div>
        <div class="strip__k">数据集</div>
        <div class="strip__v" id="l-total-datasets">
          {groupInt(BigInt(t.datasets))}
          <small>个</small>
        </div>
        <div class="strip__s">{modes.length > 0 ? modes.join(" · ") : t.threeWay === t.datasets ? "都是三方对账" : ""}</div>
      </div>
      <div>
        <div class="strip__k">所选范围内的时间窗</div>
        <div class="strip__v" id="l-total-windows">
          {groupInt(t.windowsTotal)}
        </div>
        <div class="strip__s">
          {"一致 " + groupInt(w.windows_consistent) + " · 待定 " + groupInt(w.windows_pending) + " · 不可判定 " + groupInt(w.windows_undeterminable)}
        </div>
      </div>
      <div>
        <div class="strip__k">全部记录</div>
        <div class="strip__v" id="l-total-records">
          {groupInt(t.records)}
          <small>条</small>
        </div>
        <div class="strip__s" id="l-total-bytes">
          {"占用存储 " + bytesInt(t.bytes)}
        </div>
      </div>
      <div>
        <div class="strip__k">
          <TimeHeader label="数据跨度" />
        </div>
        <div class="strip__v" id="l-total-span">
          {/* 最早一条是时刻，写全日期并到分（REQ-AMB-UI-CONSOLE-V17-TIME-SHORT） */}
          {t.timeMin === null ? "—" : <ShortTime us={t.timeMin} from={0} to={16} />}
          {t.timeMin !== null && <small>起</small>}
        </div>
        <div class="strip__s">
          {t.timeMax !== null && "最新一条 "}
          {t.timeMax !== null && <ShortTime us={t.timeMax} from={0} />}
        </div>
      </div>
      <Legend prefix="l" />
    </div>
  );
}

/**
 * 点开的一行之下的明细（LEDGER-DETAIL、LEDGER-LABELS）：一串「名 值」对排成一行，名是淡色小字，对与对之间的间隔相同；
 * 一行放不下时整对折到下一行。
 */
function Detail({ h }: { h: Hit }) {
  const g = (k: string): Json | undefined => h.get(k);
  const unknown = g("reconciliation") === "unknown";
  const pair = (k: string, name: ComponentChildren, value: ComponentChildren): ComponentChildren => (
    <div>
      <dt>{name}</dt>
      <dd data-k={k}>{value}</dd>
    </div>
  );
  return (
    <dl class="kv">
      {pair("sources", "来源", absent(g("sources")) ? (unknown ? "—" : "没有来源上报") : rawText(g("sources")))}
      {pair("ts_sources", "按时间戳上报的来源", absent(g("ts_sources")) ? (unknown ? "—" : "无") : rawText(g("ts_sources")))}
      {pair("silent_sources", "上报中断的来源数", <Count v={g("silent_sources")} />)}
      {pair("pending_lake_record_count", "待入湖条数", <Count v={g("pending_lake_record_count")} />)}
      {pair("expires_at", <TimeHeader label="最早数据到期" />, absent(g("expires_at")) ? "未设期限" : time(g("expires_at"), 0))}
      {pair("status", "状态", mapped(STATUS, g("status")))}
      {pair("reconciliation", "对账状态", mapped(RECONCILIATION, g("reconciliation")))}
    </dl>
  );
}

/** 账表的列数：数据集、六种判定、数据四列、保存两列、行尾的操作。 */
const COLUMNS = 14;

interface TableProps {
  hits: Hit[];
  t: ReturnType<typeof totals>;
  sort: Sort | null;
  onSort: (k: SortKey) => void;
  opened: ReadonlySet<string>;
  onToggle: (key: string) => void;
  onJump: (dataset: string, to: "recon" | "search") => void;
  /** 点需留意的一种判定的时间窗数：跳到对账屏只看需留意，点开这种判定最新的一段（VERDICT-LINKS）。 */
  onVerdict: (dataset: string, verdict: string) => void;
}

function LedgerTable({ hits, t, sort, onSort, opened, onToggle, onJump, onVerdict }: TableProps) {
  const head = { sort, onSort };
  return (
    <table class="acct ledger" aria-label="数据资产台账">
      <thead>
        <tr class="g">
          <th />
          {/* 组名写明这六列随所选时间范围变；另两组不随它变（LEDGER-ROWS） */}
          <th class="first" colSpan={6}>
            {"对账 · "}
            {/* 点线只画在要解释的「时间窗」下面（设计规范第 3.4 节） */}
            <Explain text={GLOSS.windows} id="l-gloss-windows">
              所选范围内各判定的<span class="explain__word">时间窗</span>数
            </Explain>
          </th>
          <th class="first" colSpan={4}>
            数据 · 全部
          </th>
          <th class="first" colSpan={2}>
            保存
          </th>
          <th />
        </tr>
        <tr>
          <SortHeader k="dataset" {...head}>
            数据集
          </SortHeader>
          {VERDICTS.map((v, i) => (
            <SortHeader k={v.key} num first={i === 0} {...head}>
              {v.label}
            </SortHeader>
          ))}
          <SortHeader k="record_count" num first {...head}>
            条数
          </SortHeader>
          <SortHeader k="size_bytes" num {...head}>
            存储
          </SortHeader>
          <SortHeader k="time_min" {...head}>
            <TimeHeader label="最早" />
          </SortHeader>
          <SortHeader k="time_max" {...head}>
            <TimeHeader label="最新" />
          </SortHeader>
          <th class="first">
            <Explain text={GLOSS.tier} id="l-gloss-tier">
              所在层
            </Explain>
          </th>
          <th>
            <Explain text={GLOSS.retention} id="l-gloss-retention">
              保留期
            </Explain>
          </th>
          <th />
        </tr>
      </thead>
      <tbody>
        {sortRows(hits, sort).map((h) => {
          const g = (k: string): Json | undefined => h.get(k);
          const dataset = g("dataset");
          const name = streamName(h) ?? rawText(dataset);
          const key = rawText(dataset);
          const open = opened.has(key);
          const off = disabledTag(h);
          const mode = reconTag(h);
          // 六列都为 NULL 时整组显示横线（LEDGER-ROWS）
          const noWindows = VERDICTS.every((v) => absent(g(v.key)));
          return (
            <>
              <tr class="ledger-row" data-dataset={key} onClick={() => onToggle(key)}>
                <td class="name">
                  {/* 尖角、名字与标签排在一行：放不下时截断的是名字（悬停可见全名），标签不换行 */}
                  <span class="name__cell">
                    <button
                      type="button"
                      class="ib expander"
                      aria-expanded={open}
                      aria-label={(open ? "收起 " : "展开 ") + name + " 的明细"}
                      data-tip={open ? "收起明细" : "展开明细"}
                      onClick={(e) => {
                        e.stopPropagation();
                        onToggle(key);
                      }}
                    >
                      <ChevronIcon />
                    </button>
                    <span class="dataset-name" title={name}>
                      {name}
                    </span>
                    {off !== null && <Attn class="tag" mark={false}>{off}</Attn>}
                    {mode !== null &&
                      (mode.title === undefined ? (
                        <span class="tag">{mode.label}</span>
                      ) : (
                        // 「两方」的说明用键盘也取得到（LEDGER-TAGS）；点它不展开这一行
                        <span class="tag-wrap" onClick={(e) => e.stopPropagation()}>
                          <Explain text={mode.title} class="tag" data={{ tag: mode.label }}>
                            {mode.label}
                          </Explain>
                        </span>
                      ))}
                  </span>
                </td>
                {VERDICTS.map((v, i) => {
                  const n = intOf(g(v.key));
                  const linked = v.attention && n !== null && n > 0n && typeof dataset === "string" && !noWindows;
                  return (
                    <td class={i === 0 ? "num first" : "num"} data-k={v.key}>
                      {noWindows || absent(g(v.key)) ? (
                        DASH
                      ) : n === null ? (
                        rawText(g(v.key))
                      ) : linked ? (
                        // 不为 0 的缺失、重复、上报中断：到对账屏看这种判定最新的一段，不展开这一行（VERDICT-LINKS）
                        <button
                          type="button"
                          class="link verdict-link"
                          data-verdict={v.key}
                          aria-label={"看 " + name + " 最新的一段「" + v.label + "」"}
                          onClick={(e) => {
                            e.stopPropagation();
                            onVerdict(dataset, v.key.replace("windows_", ""));
                          }}
                        >
                          {windows(n, v.attention)}
                        </button>
                      ) : (
                        windows(n, v.attention)
                      )}
                    </td>
                  );
                })}
                <td class="num first" data-k="record_count">
                  {absent(g("record_count")) ? DASH : <Count v={g("record_count")} />}
                </td>
                <td class="num" data-k="size_bytes">
                  {absent(g("size_bytes")) ? DASH : <Bytes v={g("size_bytes")} />}
                </td>
                <td data-k="time_min">{time(g("time_min"))}</td>
                <td data-k="time_max">{time(g("time_max"))}</td>
                <td class={absent(g("tier")) ? "first" : "first muted"} data-k="tier">
                  {absent(g("tier")) ? DASH : mapped(TIER, g("tier"))}
                </td>
                <td class={absent(g("retention")) ? "zero" : "muted"} data-k="retention">
                  {absent(g("retention")) ? "未设期限" : <Retention v={g("retention")} />}
                </td>
                <td class="acts">
                  {typeof dataset === "string" && (
                    <span>
                      <button
                        type="button"
                        class="ib"
                        data-jump="search"
                        aria-label={"查询 " + name + " 的记录"}
                        data-tip={"查询 " + name + " 的记录"}
                        onClick={(e) => {
                          e.stopPropagation();
                          onJump(dataset, "search");
                        }}
                      >
                        <SearchIcon />
                      </button>
                      <button
                        type="button"
                        class="ib"
                        data-jump="recon"
                        aria-label={"看 " + name + " 的对账"}
                        data-tip={"看 " + name + " 的对账"}
                        onClick={(e) => {
                          e.stopPropagation();
                          onJump(dataset, "recon");
                        }}
                      >
                        <ArrowIcon />
                      </button>
                    </span>
                  )}
                </td>
              </tr>
              {open && (
                <tr class="ledger-detail" data-dataset={key}>
                  <td colSpan={COLUMNS}>
                    <Detail h={h} />
                  </td>
                </tr>
              )}
            </>
          );
        })}
      </tbody>
      <tfoot>
        <tr>
          <td>{"合计 · " + groupInt(BigInt(t.datasets)) + " 个数据集"}</td>
          {VERDICTS.map((v, i) => (
            <td class={i === 0 ? "num first" : "num"} data-k={v.key}>
              {windows(t.windows[v.key], v.attention)}
            </td>
          ))}
          <td class="num first" data-k="record_count">
            {groupInt(t.records)}
          </td>
          <td class="num" data-k="size_bytes">
            {bytesInt(t.bytes)}
          </td>
          <td>{t.timeMin === null ? DASH : <ShortTime us={t.timeMin} />}</td>
          <td>{t.timeMax === null ? DASH : <ShortTime us={t.timeMax} />}</td>
          <td class="first" />
          <td />
          <td />
        </tr>
      </tfoot>
    </table>
  );
}

/** 账表的滚动区域：表头与合计行固定，新结果回到顶部。 */
function TableWrap({ hits, children }: { hits: Hit[]; children: ComponentChildren }) {
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (ref.current !== null) ref.current.scrollTop = 0;
  }, [hits]);
  return (
    <div class="panel ledger-wrap" ref={ref} role="region" aria-label="数据资产台账，可滚动" tabIndex={0}>
      {children}
    </div>
  );
}

export function LedgerScreen({ hidden }: { hidden: boolean }) {
  const req = useResultRequest({ keepPrevious: true });
  const range = useTimeRange(QUICK, DEFAULT_RANGE);
  // 时间范围一变就重画（出处与时间范围控件随之更新）
  useStore(range.store);
  /** 本次页面中已得到过成功的台账应答（LEDGER-QUERY）。 */
  const succeeded = useRef(false);
  const [sort, setSort] = useState<Sort | null>(null);
  const [opened, setOpened] = useState<ReadonlySet<string>>(new Set());
  const handle = useMemo<RangeHandle>(() => ({ open: () => {}, toggle: () => {} }), []);

  /** 发台账请求。429 倒计时期间不发（REQ-AMB-UI-CONSOLE-V17-ERR-429）。 */
  const query = async (): Promise<void> => {
    if (req.queryDisabled) return;
    const r = range.resolve();
    if (r === null) return;
    const o = await req.result({ sql: "SELECT * FROM _ledger", start_time: r[0], end_time: r[1], size: SIZE, from: 0 });
    if (o?.kind !== "ok") return;
    succeeded.current = true;
    if (o.hits.length < SIZE) setDatasets(o.hits);
  };
  const latest = useRef(query);
  latest.current = query;
  /** 用户设定了时间范围（或点「重试」）：视图进地址，再查。 */
  const userQuery = (): void => {
    viewChanged("ledger");
    void query();
  };

  // 台账屏的视图只有时间范围（REQ-AMB-UI-CONSOLE-V17-VIEW-PARAMS、VIEW-RESTORE）。按地址设定后视图变了、而此前已有结果的，
  // 立即重查；还没有结果的，由下面「显示而还没有成功过」的那一条发
  useViewPort("ledger", {
    query() {
      const p = new URLSearchParams();
      writeRange(p, range, DEFAULT_RANGE);
      return p.toString();
    },
    restore(params) {
      const before = this.query();
      applyRange(range, readRange(params, range, DEFAULT_RANGE));
      if (this.query() !== before && succeeded.current) void latest.current();
    },
  });

  // 台账屏显示而还没有得到过成功的台账应答、也没有在途的台账请求时发一次（页面加载时显示的是它，或切到它）
  useEffect(() => {
    if (!hidden && !succeeded.current && !req.running) void latest.current();
  }, [hidden]);
  useTokenRetry(req, hidden, () => void query());

  const toggle = (key: string): void =>
    setOpened((s) => {
      const next = new Set(s);
      if (!next.delete(key)) next.add(key);
      return next;
    });

  // 正在显示的那份结果（等应答、出错或取消时是上一次的）：出处写的是它
  const shown = shownView(req.view);
  const ok = shown.kind === "ok" && req.view.kind !== "unauthorized" ? shown : undefined;

  return (
    <section id="ledger" class="screen" hidden={hidden}>
      <div class="bar">
        <RangeControl range={range} prefix="l" hidden={hidden} label="对账的时间范围" disabled={req.queryDisabled} onQuery={userQuery} handle={handle} />
        <TzHint prefix="l" />
        {ok !== undefined && (
          <Provenance
            prefix="l"
            start={ok.query.start_time}
            end={ok.query.end_time}
            at={ok.at}
            lead="对账范围"
            notes={["条数与存储是全部数据"]}
            onTimezone={() => handle.toggle()}
          />
        )}

      </div>
      <ResultStack
        req={req}
        prefix="l"
        pageLimit
        onRetry={userQuery}
        render={(hits, view, _body, head) => {
          const t = totals(hits);
          // 两个跳转带上的是这份结果的台账请求实际采用的时间范围（LEDGER-JUMPS、LEDGER-LEAD-JUMP）
          const toRecon = (dataset: string, onlyAttention: boolean): void =>
            entries.recon?.jump(dataset, view.query.start_time, view.query.end_time, onlyAttention);
          return (
            <>
              {/* 新的台账请求失败或被取消：说明与已过时的标记占合计的位置，合计不再显示（RESULT-KEPT） */}
              {head}
              <Lead hits={hits} onJump={(d) => toRecon(d, true)} />
              {head === null && <Strip t={t} />}
              <TableWrap hits={hits}>
                <LedgerTable
                  hits={hits}
                  t={t}
                  sort={sort}
                  onSort={(k) => setSort((s) => nextSort(s, k))}
                  opened={opened}
                  onToggle={toggle}
                  onJump={(d, to) => (to === "search" ? entries.search?.setStream(streamOf(d)) : toRecon(d, false))}
                  onVerdict={(d, verdict) =>
                    entries.recon?.jump(d, view.query.start_time, view.query.end_time, true, verdict)
                  }
                />
              </TableWrap>
            </>
          );
        }}
      />
    </section>
  );
}
