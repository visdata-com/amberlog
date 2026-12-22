// 对账屏结果区的各块（REQ-AMB-UI-GOVERNANCE-V12 的 C 节）：汇总与时间带、「判定的含义」面板、需留意的段、逐日表、
// 逐分钟明细。这里只管画：数据由 ReconScreen 取来，段与逐日的归并在 recon.ts。只呈现系统表的值，不改算判定。
// 需留意的判定文字、不为 0 的需留意时间窗数与不为 0 的差用强调样式（EMPHASIS）；「一致」与 0 中性，0 变淡；不用绿色与红色。

import type { ComponentChildren } from "preact";
import { useRef, useState } from "preact/hooks";
import { Attn } from "../../components/ui/Attn.tsx";
import { ChevronIcon, HelpIcon, SearchIcon } from "../../components/ui/icons.tsx";
import { intOf, rawText, type Hit, type Json } from "../../lib/json.ts";
import { useStore } from "../../lib/store.ts";
import { formatLocal } from "../../lib/time.ts";
import { Explain } from "../../shell/Explain.tsx";
import { usePopover } from "../../shell/Popover.tsx";
import { settings } from "../../shell/settings.ts";
import { ShortTime, TimeHeader } from "../../shell/Time.tsx";
import { groupInt } from "../ledger/format.ts";
import { Count } from "../ledger/Numbers.tsx";
import {
  DAILY_VERDICTS, VERDICTS, attentionOf, bandTicks, dailyTotals, diffOf, diffText, isAttention, silentSources, verdictLabel, weekday,
  type Bucket, type Counts, type Day, type Interval, type Segment, type Tally,
} from "./recon.ts";

/** 逐分钟明细一次至多显示的行数（RECON-MINUTES）。 */
const MINUTES_CAP = 12;
/** 至多列出的段数（RECON-SEGMENTS）。 */
export const SEGMENTS_CAP = 50;

/** 「判定的含义」面板里照写的两条说明（RECON-LEGEND），与各自的记号：其一对应「写入确认」列头，其二对应「判定」列头。 */
const NOTES = [
  { mark: "*", text: "写入确认数在记录写入本机预写日志并确认时计入，不反映此后的丢失（旧的本地目录挂回时被丢弃的记录、节点磁盘损坏时尚未提交的记录）。" },
  { mark: "†", text: "判定按宽限期计算：时间窗结束后要等宽限期过去才下结论，在此之前、或来源可能仍在补发时显示「待定」，结论以后可能改变。" },
] as const;
const [DURABLE_NOTE, VERDICT_NOTE] = NOTES;

/** 六种判定各自的一句说明（文字由实现定，照 REQ-AMB-GOV-MISSED-COLLECTION 的定义写）。 */
const MEANING: Record<string, string> = {
  consistent: "各来源报的条数与存下的条数相等",
  missing: "有来源存下的比它报的少",
  duplicate: "有来源存下的比它报的多",
  silent: "此前一直上报的来源，这个时间窗没有上报",
  pending: "宽限期还没过，或来源可能还在补发",
  undeterminable: "没有可以比的数",
};

const FAINT_DASH = <span class="zero">—</span>;

/** 逐分钟明细两个组名与七个列头的说明（GLOSSARY；照 REQ-AMB-GOV-RECONCILIATION 与 REQ-AMB-GOV-MISSED-COLLECTION 的定义写）。 */
const GLOSS = {
  judged: "判定只依据这一组：按记录自带的时间戳归到这个时间窗的条数",
  reference: "按记录到达平台的时刻归到这个时间窗的条数，只作参考，不参与判定",
  should: "各来源按记录时间戳上报的、属于这个时间窗的发送条数之和",
  have: "记录时间戳落在这个时间窗、已写入确认的条数",
  diff: "实有减应有；任一边没有数时为「—」",
  sent: "各来源报告的、在这个时间窗里发出的条数之和",
  sources: "在这个时间窗上报了发送数的来源名单",
  received: "这个时间窗里平台收到的条数",
  durable: "这个时间窗里平台写入并确认的条数",
} as const;

/** 时间窗数：千分位；0 变淡；需留意的判定里不为 0 的用强调样式。 */
// 下面三个用在表格（逐日表、逐分钟明细）里时不带菱形，用在段里时带（EMPHASIS）
function windows(n: bigint, attention: boolean, mark: boolean): ComponentChildren {
  if (n === 0n) return <span class="zero">0</span>;
  return attention ? <Attn mark={mark}>{groupInt(n)}</Attn> : groupInt(n);
}

/** 条数的合计：千分位；0 变淡。 */
const total = (n: bigint): ComponentChildren => (n === 0n ? <span class="zero">0</span> : groupInt(n));

/** 差：没有时是横线，0 变淡，不为 0 时带正负号并用强调样式。 */
function diff(d: bigint | null, mark: boolean): ComponentChildren {
  if (d === null) return FAINT_DASH;
  return d === 0n ? <span class="zero">0</span> : <Attn mark={mark}>{diffText(d)}</Attn>;
}

/** 判定的文字：需留意的三种用强调样式；六种之外的取值按原始 JSON 文本。 */
function verdict(v: Json | undefined, mark: boolean): ComponentChildren {
  const label = verdictLabel(v) ?? rawText(v);
  return isAttention(v) ? <Attn mark={mark}>{label}</Attn> : label;
}

/** 「停报的来源」与所列来源（判定为上报中断的段与逐分钟明细的行，RECON-SEGMENTS、RECON-MINUTES）；都为 NULL 时为「—」。 */
function Silent({ hits }: { hits: readonly Hit[] }) {
  const names = silentSources(hits);
  return (
    <span class="silent" data-k="silent">
      {"停报的来源 "}
      {names === null ? FAINT_DASH : <b data-verbatim>{names.join(", ")}</b>}
    </span>
  );
}

/** 行尾到检索屏的图标按钮（RECON-JUMPS）。 */
function SearchJump({ what, onClick }: { what: string; onClick: () => void }) {
  return (
    <button
      type="button"
      class="ib"
      data-jump="search"
      aria-label={"查询" + what + "的记录"}
      data-tip={"查询" + what + "的记录"}
      onClick={(e) => {
        e.stopPropagation();
        onClick();
      }}
    >
      <SearchIcon />
    </button>
  );
}

// ---- 逐分钟明细 ----

export interface MinutesProps {
  /** 要显示的各 hit，已按显示的先后排好。 */
  hits: readonly Hit[];
  /** 时间窗一列写到月日（段的明细跨天）；为假时只写时分（点开的一天之内）。 */
  withDate: boolean;
  /** 已点过「显示全部」。 */
  all: boolean;
  onAll: () => void;
  /** 跳到检索屏，带上这个时间窗的起止。 */
  onSearch: (start: bigint, end: bigint) => void;
}

/** 计数的一格：NULL 时显示 `absent`（变淡），0 变淡，其余千分位并可悬停看原始 JSON 文本（NUMBER-FORMAT、RECON-NULLS）。 */
function count(v: Json | undefined, absent: string): ComponentChildren {
  if (v === null || v === undefined) return <span class="zero">{absent}</span>;
  return intOf(v) === 0n ? (
    <span class="zero" title={rawText(v)}>
      0
    </span>
  ) : (
    <Count v={v} />
  );
}

/**
 * 逐分钟明细（RECON-MINUTES、RECON-NULLS）：每个 hit 一行，不补没有计数的分钟。判定紧跟在时间窗后面，然后是它依据的
 * 两个数与差；参考的一组用淡一档的颜色。一次至多 12 行，多了写明总行数并给「显示全部」。
 */
export function Minutes({ hits, withDate, all, onAll, onSearch }: MinutesProps) {
  const { timezone } = useStore(settings);
  const shown = all ? hits : hits.slice(0, MINUTES_CAP);
  return (
    <>
      <table class="minutes" aria-label="逐分钟明细">
        <thead>
          <tr class="g">
            <th />
            <th />
            <th class="first" colSpan={3}>
              <Explain text={GLOSS.judged}>
                <span class="explain__word">判定依据</span> · 按记录时间
              </Explain>
            </th>
            <th class="first" colSpan={4}>
              <Explain text={GLOSS.reference}>
                <span class="explain__word">参考</span> · 按到达时间
              </Explain>
            </th>
            <th />
          </tr>
          <tr>
            <th>
              <TimeHeader label="时间窗" />
            </th>
            <th data-k="verdict">
              判定<sup>{VERDICT_NOTE.mark}</sup>
            </th>
            <th class="num first">
              <Explain text={GLOSS.should}>应有</Explain>
            </th>
            <th class="num">
              <Explain text={GLOSS.have}>实有</Explain>
            </th>
            <th class="num">
              <Explain text={GLOSS.diff}>差</Explain>
            </th>
            <th class="num first">
              <Explain text={GLOSS.sent}>来源发出</Explain>
            </th>
            <th class="num">
              <Explain text={GLOSS.sources}>上报的来源</Explain>
            </th>
            <th class="num">
              <Explain text={GLOSS.received}>平台接收</Explain>
            </th>
            <th class="num" data-k="durable">
              <Explain text={GLOSS.durable}>写入确认</Explain>
              <sup>{DURABLE_NOTE.mark}</sup>
            </th>
            <th />
          </tr>
        </thead>
        <tbody>
          {shown.map((h) => {
            const g = (k: string): Json | undefined => h.get(k);
            const ws = intOf(g("window_start"));
            const we = intOf(g("window_end"));
            const sources = g("sent_sources");
            return (
              <tr data-start={ws === null ? undefined : ws.toString()}>
                <td data-k="window">{ws === null ? rawText(g("window_start")) : withDate ? <ShortTime us={ws} /> : <ShortTime us={ws} from={11} />}</td>
                <td data-k="verdict">
                  {verdict(g("verdict"), false)}
                  {g("verdict") === "silent" && <Silent hits={[h]} />}
                </td>
                <td class="num first" data-k="ts_sent">
                  {count(g("ts_sent"), "未上报")}
                </td>
                <td class="num" data-k="ts_durable">
                  {count(g("ts_durable"), "—")}
                </td>
                <td class="num" data-k="diff">
                  {diff(diffOf(intOf(g("ts_sent")), intOf(g("ts_durable"))), false)}
                </td>
                <td class="num first ref" data-k="sent">
                  {count(g("sent"), "未上报")}
                </td>
                <td class="num ref" data-k="sent_sources">
                  {sources === null || sources === undefined ? FAINT_DASH : intOf(sources) === null ? rawText(sources) : <Count v={sources} />}
                </td>
                <td class="num ref" data-k="received">
                  {count(g("received"), "—")}
                </td>
                <td class="num ref" data-k="durable">
                  {count(g("durable"), "—")}
                </td>
                <td class="acts">
                  {ws !== null && we !== null && (
                    <SearchJump what={" " + formatLocal(ws, timezone).slice(5, 16) + " 这个时间窗"} onClick={() => onSearch(ws, we)} />
                  )}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
      {hits.length > MINUTES_CAP && !all && (
        <p class="more">
          {"显示了 " + MINUTES_CAP + " 个，共 " + groupInt(BigInt(hits.length)) + " 个。"}
          <button type="button" class="link" data-all onClick={onAll}>
            显示全部
          </button>
        </p>
      )}
    </>
  );
}

// ---- 汇总、时间带与「判定的含义」 ----

/**
 * 「判定的含义」（RECON-LEGEND）：问号图标打开一个面板，六种判定各一句，外加照写的两条说明。Escape 或点面板之外关闭。
 * 台账屏与对账屏打开的是同一个面板（`prefix` 只区分元素 id）。
 */
export function Legend({ prefix }: { prefix: string }) {
  const [open, setOpen] = useState(false);
  const button = useRef<HTMLButtonElement>(null);
  const panel = useRef<HTMLDivElement>(null);
  // 关法同其他弹层（Popover.tsx）：Esc、点之外、再点问号
  usePopover({ open, onClose: () => setOpen(false), trigger: button, panel });
  return (
    <span class="legend">
      <button
        type="button"
        class="ib"
        id={prefix + "-legend"}
        ref={button}
        aria-label="判定的含义"
        aria-haspopup="dialog"
        aria-expanded={open}
        data-tip="判定的含义"
        onClick={() => setOpen((o) => !o)}
      >
        <HelpIcon />
      </button>
      {open && (
        <div ref={panel} class="pop legend__panel" id={prefix + "-legend-panel"} role="dialog" aria-label="判定的含义">
          <dl>
            {VERDICTS.map((v) => (
              <>
                <dt data-verdict={v.key}>
                  {v.attention ? <Attn>{v.label}</Attn> : v.label}
                  {v.key === "pending" && <sup>{VERDICT_NOTE.mark}</sup>}
                </dt>
                <dd>{MEANING[v.key]}</dd>
              </>
            ))}
          </dl>
          {NOTES.map((n) => (
            <p class="legend__note">
              <sup>{n.mark}</sup>
              <span>{n.text}</span>
            </p>
          ))}
        </div>
      )}
    </span>
  );
}

/** 时间带上一个分桶的提示文字（RECON-BAND）：分桶的起点与其中各判定的时间窗数。 */
export function bucketTip(b: Bucket, interval: Interval, tz: string): string {
  const length = interval.name === "5m" ? "5 分钟" : interval.name === "1h" ? "1 小时" : "1 天";
  const counts = VERDICTS.filter((v) => b.counts[v.key] > 0n).map((v) => v.label + " " + groupInt(b.counts[v.key]));
  return formatLocal(b.t, tz).slice(5, 16) + " 起的 " + length + "：" + counts.join("，");
}

interface BandProps {
  buckets: readonly Bucket[];
  interval: Interval;
  start: bigint;
  end: bigint;
  /** 点一个含需留意时间窗的分桶。 */
  onPick: (b: Bucket) => void;
}

/**
 * 时间带（RECON-BAND）：横向是时间，自时间范围的起点至止点。有时间窗的位置是中性色（只有待定或不可判定的更淡），
 * 含需留意时间窗的位置是琥珀色、略高出一截，可点。每个分桶带提示文字。
 */
function Band({ buckets, interval, start, end, onPick }: BandProps) {
  const { timezone } = useStore(settings);
  const W = 1000;
  // 很窄的分桶至少画到看得见；需留意的再宽一点
  const rect = (b: Bucket, min: number): { x: string; width: string } => {
    const w = Math.max(b.w * W - (b.w * W > 2 ? 0.6 : 0), min);
    const x = Math.min(Math.max(0, b.x * W + (b.w * W - w) / 2), W - w);
    return { x: x.toFixed(2), width: w.toFixed(2) };
  };
  const axis = bandTicks(start, end, timezone);
  return (
    <div class="band">
      <svg id="r-band" viewBox={"0 0 " + W + " 18"} preserveAspectRatio="none" role="group" aria-label="各时段的时间窗，需留意的用强调色标出">
        {buckets
          .filter((b) => b.attention === 0n)
          .map((b) => (
            <rect class={b.counts.consistent > 0n ? "k" : "u"} data-t={b.t.toString()} y="4" height="10" {...rect(b, 0.5)}>
              <title>{bucketTip(b, interval, timezone)}</title>
            </rect>
          ))}
        {buckets
          .filter((b) => b.attention > 0n)
          .map((b) => (
            <rect
              class="h"
              data-t={b.t.toString()}
              y="0"
              height="18"
              rx="1"
              {...rect(b, 4)}
              tabIndex={0}
              role="button"
              aria-label={bucketTip(b, interval, timezone)}
              onClick={() => onPick(b)}
              onKeyDown={(e) => {
                if (e.key !== "Enter" && e.key !== " ") return;
                e.preventDefault();
                onPick(b);
              }}
            >
              <title>{bucketTip(b, interval, timezone)}</title>
            </rect>
          ))}
      </svg>
      {/* 刻度按时刻定位：长范围在各日零点，标签对准刻度线（首末两个贴边） */}
      <div class="band__ticks" aria-hidden="true">
        {axis.map((k) => (
          <i key={String(k.t)} style={{ left: k.at * 100 + "%" }} />
        ))}
      </div>
      <div class="band__axis" aria-hidden="true">
        {axis.map((k) => (
          <span key={String(k.t)} data-edge={k.at < 0.03 ? "start" : k.at > 0.97 ? "end" : undefined} style={{ left: k.at * 100 + "%" }}>
            {formatLocal(k.t, timezone).slice(5, k.day ? 10 : 16)}
          </span>
        ))}
      </div>
    </div>
  );
}

export interface SummaryProps extends BandProps {
  tally: Tally;
  /** 需留意的段数；需留意请求还没有成功时为 null。 */
  segments: number | null;
  /** 点需留意的一种判定的时间窗数：点开这种判定最新的一段（VERDICT-LINKS）。 */
  onVerdict: (verdict: string) => void;
}

/**
 * 汇总（RECON-SUMMARY、RECON-BAND、RECON-LEGEND）：时间窗的总数与六种判定各自的时间窗数；有段时以「N 段需要留意」开头
 * （没有时不写结论，NO-ALL-CLEAR）；下面是时间带；右上角是「判定的含义」。
 */
export function Summary({ tally, segments, onVerdict, ...bandProps }: SummaryProps) {
  const lead = segments !== null && segments > 0;
  return (
    <div class="panel summary result-head" id="r-summary">
      <div class="summary__line">
        {lead ? (
          <>
            <h2 id="r-sum-lead">
              <Attn mark={false}>{groupInt(BigInt(segments)) + " 段需要留意"}</Attn>
            </h2>
            <span class="muted">
              <span id="r-sum-total">{groupInt(tally.total)}</span> 个时间窗
            </span>
          </>
        ) : (
          <h2>
            <span id="r-sum-total">{groupInt(tally.total)}</span>
            <small> 个时间窗</small>
          </h2>
        )}
        {VERDICTS.map((v) => {
          const n = tally.counts[v.key];
          return (
            <span class="summary__count" data-k={v.key}>
              {v.attention && n > 0n ? (
                // 不为 0 的需留意判定可点：点开这种判定最新的一段，不发请求（VERDICT-LINKS）
                <button type="button" class="link summary__link" data-verdict={v.key} aria-label={"点开最新的一段「" + v.label + "」"} onClick={() => onVerdict(v.key)}>
                  <Attn>
                    {v.label} <span class="v">{groupInt(n)}</span>
                  </Attn>
                </button>
              ) : (
                <>
                  {v.label} <span class={n === 0n ? "v zero" : "v"}>{groupInt(n)}</span>
                </>
              )}
            </span>
          );
        })}
      </div>
      <Band {...bandProps} />
      <Legend prefix="r" />
    </div>
  );
}

// ---- 需留意的段 ----

export interface SegmentsProps {
  /** 全部的段，从新到旧。 */
  segments: readonly Segment[];
  /** 需留意请求的 hits 的元素数等于其 `size`。 */
  capped: boolean;
  size: number;
  opened: ReadonlySet<string>;
  all: ReadonlySet<string>;
  onToggle: (key: string) => void;
  onAll: (key: string) => void;
  onSearch: (start: bigint, end: bigint) => void;
}

/** 段的键：首个时间窗的起点。 */
export const segmentKey = (s: Segment): string => s.start.toString();

/** 应有、实有的一个数：没有时显示 `absent`。 */
const sum = (n: bigint | null, absent: string): ComponentChildren => (n === null ? <span class="zero">{absent}</span> : <b>{groupInt(n)}</b>);

/**
 * 需留意的段（RECON-SEGMENTS、RECON-SEGMENT-DETAIL）：一段一行，从新到旧，至多列最新的 50 段。每行是判定、起止、
 * 时间窗的个数、应有、实有与差；点开在它下面显示所含的时间窗（从新到旧），不发请求。
 */
export function Segments({ segments, capped, size, opened, all, onToggle, onAll, onSearch }: SegmentsProps) {
  const { timezone } = useStore(settings);
  const shown = segments.slice(0, SEGMENTS_CAP);
  return (
    <div class="panel segments" id="r-segments">
      {capped && <p class="more">{"需留意的时间窗超过 " + size + " 个，这里只有最新的 " + size + " 个"}</p>}
      {shown.map((s) => {
        const key = segmentKey(s);
        const open = opened.has(key);
        const sameDay = formatLocal(s.start, timezone).slice(0, 10) === formatLocal(s.end, timezone).slice(0, 10);
        return (
          <>
            <div
              class="seg-row"
              data-start={key}
              data-verdict={s.verdict}
              role="button"
              tabIndex={0}
              aria-expanded={open}
              onClick={() => onToggle(key)}
              onKeyDown={(e) => {
                if (e.target !== e.currentTarget || (e.key !== "Enter" && e.key !== " ")) return;
                e.preventDefault();
                onToggle(key);
              }}
            >
              <span class="seg-row__tw">
                <ChevronIcon />
              </span>
              <span data-k="verdict">{verdict(s.verdict, true)}</span>
              <span class="seg-row__span" data-k="span">
                <b data-k="start">
                  <ShortTime us={s.start} />
                </b>
                {" → "}
                <b data-k="end">{sameDay ? <ShortTime us={s.end} from={11} /> : <ShortTime us={s.end} />}</b>
              </span>
              <span class="muted">
                <span data-k="windows">{groupInt(BigInt(s.hits.length))}</span> 个时间窗
              </span>
              <span class="seg-row__nums muted">
                应有 <span data-k="should">{sum(s.should, "未上报")}</span>
                <span class="seg-row__gap" />
                实有 <span data-k="have">{sum(s.have, "—")}</span>
                <span class="seg-row__gap" />差 <span data-k="diff">{diff(diffOf(s.should, s.have), true)}</span>
                {s.verdict === "silent" && (
                  <>
                    <span class="seg-row__gap" />
                    <Silent hits={s.hits} />
                  </>
                )}
              </span>
              <span class="seg-row__acts">
                <SearchJump what="这一段" onClick={() => onSearch(s.start, s.end)} />
              </span>
            </div>
            {open && (
              <div class="seg-sub" data-start={key}>
                <Minutes hits={[...s.hits].reverse()} withDate all={all.has("s" + key)} onAll={() => onAll("s" + key)} onSearch={onSearch} />
              </div>
            )}
          </>
        );
      })}
      {segments.length > SEGMENTS_CAP && <p class="more">{"共 " + groupInt(BigInt(segments.length)) + " 段，列出了最新的 " + SEGMENTS_CAP + " 段"}</p>}
    </div>
  );
}

// ---- 逐日表 ----

/** 点开的一天的明细请求的状态（RECON-DAY-DETAIL、RECON-SUBREQUEST-FAIL）。 */
export type DayDetail = { kind: "loading" } | { kind: "ok"; hits: Hit[] } | { kind: "error"; lines: string[]; requestId: string | null };

export interface DailyProps {
  /** 全部日期，从新到旧。 */
  days: readonly Day[];
  /** 「只看需留意」。 */
  only: boolean;
  /** 点开的日期与各自的明细。 */
  details: ReadonlyMap<string, DayDetail>;
  all: ReadonlySet<string>;
  onToggle: (date: string) => void;
  onAll: (key: string) => void;
  /** 跳到检索屏，带上这一天（与对账屏时间范围的交）。 */
  onSearchDay: (date: string) => void;
  onSearch: (start: bigint, end: bigint) => void;
  /** 明细请求失败时怎么画（出错各条的文字）。 */
  renderError: (lines: string[], requestId: string | null) => ComponentChildren;
}

/** 逐日表的列数：尖角、日期、六种判定、应有实有差、行尾的操作。 */
const DAILY_COLUMNS = 12;

function dayCells(counts: Counts, should: bigint, have: bigint): ComponentChildren {
  return (
    <>
      {DAILY_VERDICTS.map((v, i) => (
        <td class={i === 0 ? "num first" : "num"} data-k={v.key}>
          {windows(counts[v.key], v.attention, false)}
        </td>
      ))}
      <td class="num first" data-k="should">
        {total(should)}
      </td>
      <td class="num" data-k="have">
        {total(have)}
      </td>
      <td class="num" data-k="diff">
        {diff(have - should, false)}
      </td>
    </>
  );
}

/**
 * 逐日表（RECON-DAILY、RECON-DAY-DETAIL）：每个日期一行，从新到旧；合计行与表头在滚动时保持可见。应有、实有与差只计
 * 已判定的时间窗，组名写明。「只看需留意」时只列含需留意时间窗的日期。点开一天，在它下面显示当天的逐分钟明细。
 */
export function Daily({ days, only, details, all, onToggle, onAll, onSearchDay, onSearch, renderError }: DailyProps) {
  const shown = only ? days.filter((d) => attentionOf(d.counts) > 0n) : days;
  // 合计行是表里显示的各行之和（「各列之和」）：「只看需留意」时也只加列出的日期
  const t = dailyTotals(shown);
  return (
    <div class="panel daily" id="r-daily">
      <table class="acct" aria-label="逐日对账">
        <thead>
          <tr class="g">
            <th />
            <th />
            <th class="first" colSpan={6}>
              各判定的时间窗数
            </th>
            <th class="first" colSpan={3}>
              已判定的时间窗里的条数 · 按记录时间
            </th>
            <th />
          </tr>
          <tr>
            <th />
            <th>
              <TimeHeader label="日期" />
            </th>
            {DAILY_VERDICTS.map((v, i) => (
              <th class={i === 0 ? "num first" : "num"}>{v.label}</th>
            ))}
            <th class="num first">应有</th>
            <th class="num">实有</th>
            <th class="num">差</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {shown.map((d) => {
            const detail = details.get(d.date);
            const open = detail !== undefined;
            return (
              <>
                <tr class="day" data-date={d.date} aria-expanded={open} onClick={() => onToggle(d.date)}>
                  <td class="tw">
                    <button
                      type="button"
                      class="ib expander"
                      aria-expanded={open}
                      aria-label={(open ? "收起 " : "展开 ") + d.date + " 的明细"}
                      data-tip={open ? "收起明细" : "展开明细"}
                      onClick={(e) => {
                        e.stopPropagation();
                        onToggle(d.date);
                      }}
                    >
                      <ChevronIcon />
                    </button>
                  </td>
                  <td class="date" data-k="date">
                    <span class="time" title={d.date}>
                      {d.date.slice(5)}
                    </span>
                    <span class="zero"> 周{weekday(d.date)}</span>
                  </td>
                  {dayCells(d.counts, d.should, d.have)}
                  <td class="acts">
                    <SearchJump what={" " + d.date.slice(5) + " 这一天"} onClick={() => onSearchDay(d.date)} />
                  </td>
                </tr>
                {detail !== undefined && (
                  <tr class="day-sub" data-date={d.date} data-state={detail.kind}>
                    <td colSpan={DAILY_COLUMNS}>
                      {detail.kind === "loading" ? (
                        <p class="more" role="status">
                          正在取这一天的时间窗
                        </p>
                      ) : detail.kind === "error" ? (
                        renderError(detail.lines, detail.requestId)
                      ) : detail.hits.length === 0 ? (
                        <p class="more">{only ? "这一天没有需留意的时间窗" : "这一天没有非一致的时间窗"}</p>
                      ) : (
                        <Minutes hits={detail.hits} withDate={false} all={all.has("d" + d.date)} onAll={() => onAll("d" + d.date)} onSearch={onSearch} />
                      )}
                    </td>
                  </tr>
                )}
              </>
            );
          })}
        </tbody>
        <tfoot>
          <tr>
            <td />
            <td>{"合计 · " + shown.length + " 天"}</td>
            {dayCells(t.counts, t.should, t.have)}
            <td />
          </tr>
        </tfoot>
      </table>
    </div>
  );
}
