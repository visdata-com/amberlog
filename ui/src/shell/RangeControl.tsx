// 三屏共用的时间范围控件与出处（REQ-AMB-UI-GOVERNANCE-V12-RANGE-CONTROL、RANGE-CUSTOM、PROVENANCE；检索屏的
// REQ-AMB-UI-SEARCH-V15-RANGE、RANGE-CUSTOM、PROVENANCE：它的「6 小时」「30 天」不并排列出，列在弹层的「更多范围」里）。
// 控件是并排的快捷项加「自定义」，当前生效的一项带选中状态；点快捷项（含已选中的那一项）就改范围并立即调 `onQuery`。
// 「自定义」打开弹层：起止两框即该屏的起止输入（REQ-AMB-UI-CONSOLE-V17-TIME-INPUT），另有时区选择（TZ-CHOICES，改它只重显、
// 不发请求）与「应用」；点「应用」才改范围并调 `onQuery`，写法不合时在弹层里显示「时刻格式无效」（TIME-INPUT-INVALID）。

import type { ComponentChildren } from "preact";
import { useEffect, useLayoutEffect, useRef, useState } from "preact/hooks";
import { Button } from "../components/ui/Button.tsx";
import { CalendarIcon } from "../components/ui/icons.tsx";
import { Input } from "../components/ui/Input.tsx";
import { createStore, useStore } from "../lib/store.ts";
import { formatLocal } from "../lib/time.ts";
import { BAD_TIME } from "./errors.ts";
import { draftRange, draftText, durationText, fetchedTime, summaryTime, type CustomDraft } from "./range-control.ts";
import { settings } from "./settings.ts";
import { timeTitle } from "./Time.tsx";
import type { QuickChoice, TimeRange } from "./TimeRange.tsx";
import { TimeZonePicker } from "./TimeZonePicker.tsx";
import { usePopover } from "./Popover.tsx";
import "./range-control.css";

/** 从控件之外开关「自定义」弹层的把手（出处里的时区名用它：再点一次先关上）。 */
export interface RangeHandle {
  open: () => void;
  toggle: () => void;
}

/** 此刻开着「自定义」弹层的各屏（按屏的 id 前缀）：出处里的时区名据此写 `aria-expanded`。 */
const openRanges = createStore({ prefixes: [] as readonly string[] });

export interface RangeControlProps {
  range: TimeRange;
  /** 屏的 id 前缀（`l`、`r`）：控件为 `#<p>-range`，「自定义」为 `#<p>-range-custom`，弹层为 `#<p>-range-panel`。 */
  prefix: string;
  hidden: boolean;
  /** 控件的名字（读屏用），如「对账的时间范围」。 */
  label: string;
  /** 为真时快捷项与「应用」不可用（REQ-AMB-UI-CONSOLE-V17-ERR-429 倒计时期间不触发结果请求）。 */
  disabled?: boolean;
  /** 时间范围已设定，发出该屏的结果请求。`same` 为真表示点的是当前已选中的那个快捷项。 */
  onQuery: (same: boolean) => void;
  handle?: RangeHandle;
  /** 不并排列出、而列在弹层「更多范围」里的快捷项（选了其中一项时，带选中状态的是「自定义」）。 */
  more?: readonly QuickChoice[];
}

type Draft = CustomDraft & { bad: "start" | "end" | null };

export function RangeControl({ range, prefix, hidden, label, disabled = false, onQuery, handle, more = [] }: RangeControlProps) {
  const model = useStore(range.store);
  const { timezone, tzUnknown } = useStore(settings);
  const [draft, setDraft] = useState<Draft | null>(null);
  const [left, setLeft] = useState(0);
  const custom = useRef<HTMLButtonElement>(null);
  const panel = useRef<HTMLDivElement>(null);
  const first = useRef<HTMLInputElement>(null);
  const id = prefix + "-range";
  const open = draft !== null && !hidden;

  const close = (refocus: boolean): void => {
    setDraft(null);
    if (refocus) custom.current?.focus({ preventScroll: true });
  };
  const show = (): void => {
    const m = range.model;
    setLeft(custom.current?.offsetLeft ?? 0);
    setDraft({ start: m.start, end: m.end, startText: null, endText: null, bad: null });
  };
  if (handle !== undefined) {
    handle.open = show;
    handle.toggle = () => (open ? setDraft(null) : show());
  }
  useEffect(() => {
    if (!open) return undefined;
    openRanges.set((o) => ({ prefixes: [...o.prefixes, prefix] }));
    return () => openRanges.set((o) => ({ prefixes: o.prefixes.filter((p) => p !== prefix) }));
  }, [open, prefix]);

  const apply = (): void => {
    if (draft === null || disabled) return;
    const r = draftRange(draft, timezone);
    if (r.range === null) {
      setDraft({ ...draft, bad: r.bad });
      return;
    }
    range.setRange(r.range[0], r.range[1]);
    close(true);
    onQuery(false);
  };
  const inline = range.choices.filter((c) => !more.some((x) => x.us === c.us));
  const pick = (us: bigint): void => {
    const same = range.model.quick === us;
    range.setQuick(us);
    onQuery(same);
  };

  // 切到别的屏时收起弹层，不改范围
  useLayoutEffect(() => {
    if (hidden) setDraft(null);
  }, [hidden]);

  // 打开时焦点进起点框
  useLayoutEffect(() => {
    if (open) first.current?.focus({ preventScroll: true });
  }, [open]);

  // Escape、点弹层之外、再点「自定义」关闭：不改范围、不发请求，焦点回到「自定义」（Popover.tsx）。时区下拉开着时，
  // Escape 先收起下拉（由下拉自己处理）
  usePopover({
    open,
    onClose: () => setDraft(null),
    trigger: custom,
    panel,
    holdEscape: () => panel.current?.querySelector('.tz-select [aria-expanded="true"]') != null,
  });

  const preview = draft === null ? null : draftRange({ ...draft }, timezone).range;
  const field = (which: "start" | "end", name: string): ComponentChildren => (
    <>
      <label>
        <span>{name}</span>
        <Input
          id={id + "-" + which}
          {...(which === "start" ? { ref: first } : {})}
          value={draft === null ? "" : draftText(draft, which, timezone)}
          aria-label={which === "start" ? "起点" : "止点"}
          aria-invalid={draft?.bad === which}
          aria-describedby={draft?.bad === which ? id + "-error" : undefined}
          placeholder="YYYY-MM-DD HH:MM"
          autoComplete="off"
          spellcheck={false}
          onInput={(e) => {
            const text = e.currentTarget.value;
            setDraft((d) => (d === null ? d : { ...d, [which + "Text"]: text, bad: null }));
          }}
        />
      </label>
      {/* 写法不对的那一框标成砖红，下面写明（TIME-INPUT-INVALID） */}
      {draft?.bad === which && (
        <p class="range-pop__error" id={id + "-error"} role="alert">
          {BAD_TIME}
        </p>
      )}
    </>
  );

  return (
    <span class="range-control">
      <span class={tzUnknown ? "seg is-invalid" : "seg"} role="group" aria-label={label} id={id}>
        {inline.map((c) => (
          <button
            key={String(c.us)}
            type="button"
            data-us={String(c.us)}
            aria-pressed={model.quick === c.us}
            disabled={disabled}
            onClick={() => {
              setDraft(null);
              pick(c.us);
            }}
          >
            {c.label}
          </button>
        ))}
        <button
          ref={custom}
          type="button"
          id={id + "-custom"}
          aria-pressed={model.quick === null || !inline.some((c) => c.us === model.quick)}
          aria-haspopup="dialog"
          aria-expanded={open}
          aria-controls={open ? id + "-panel" : undefined}
          onClick={() => (open ? close(true) : show())}
        >
          <CalendarIcon />
          自定义
        </button>
      </span>
      {open && (
        <div ref={panel} class="pop range-pop" id={id + "-panel"} role="dialog" aria-label="自定义时间范围" style={{ left: left + "px" }}>
          <form
            onSubmit={(e) => {
              e.preventDefault();
              apply();
            }}
          >
            {more.length > 0 && (
              <div class="range-pop__more" role="group" aria-label="更多范围" id={id + "-more"}>
                <span>更多范围</span>
                {more.map((c) => (
                  <button
                    key={String(c.us)}
                    type="button"
                    class="link"
                    data-us={String(c.us)}
                    aria-pressed={model.quick === c.us}
                    disabled={disabled}
                    onClick={() => {
                      close(true);
                      pick(c.us);
                    }}
                  >
                    {c.label}
                  </button>
                ))}
              </div>
            )}
            {field("start", "起")}
            {field("end", "止")}
            <label>
              <span>时区</span>
              <TimeZonePicker timezone={timezone} />
            </label>
            <div class="range-pop__foot">
              <span class="range-pop__length">{preview === null ? "" : "共 " + durationText(preview[1] - preview[0])}</span>
              {/* 弹层里唯一的操作：普通按钮（设计规范第 3.1 节） */}
              <Button type="submit" id={id + "-apply"} disabled={disabled}>
                应用
              </Button>
            </div>
          </form>
        </div>
      )}
    </span>
  );
}

export interface ProvenanceProps {
  prefix: string;
  /** 这次请求实际采用的起止（UTC 微秒）。 */
  start: bigint;
  end: bigint;
  /** 得到这次结果的时刻（毫秒）。 */
  at: number;
  /** 起止之前的内容（「对账范围」、数据集名）。 */
  lead?: ComponentChildren;
  /** 时区名之后、同在括号里的说明。 */
  zoneNote?: string;
  /** 时区之后、取数时刻之前的各项说明。 */
  notes?: readonly string[];
  /** 点时区名：开关时间范围的弹层（时区在那里选）。时区名是这个弹层的一个触发处（设计规范第 3.3 节）。 */
  onTimezone: () => void;
  /** 结果已过时：不写「取于 <时刻>」，由紧跟在出处后面的已过时说明写（检索屏，设计规范第 4.2 节）。 */
  stale?: boolean;
}

/**
 * 出处（PROVENANCE）：时间范围控件旁写明这次结果实际采用的起止、所选时区名与取得的时刻。起止与取数时刻是时刻摘要
 * （REQ-AMB-UI-CONSOLE-V17-TIME-SUMMARY），悬停可见完整时刻、偏移与 UTC 写法；改时区即重显。它也是该屏时间范围的摘要：
 * 服务端不认识所选时区时被标出（TZ-UNKNOWN）。
 */
export function Provenance({ prefix, start, end, at, lead, zoneNote = "", notes = [], onTimezone, stale = false }: ProvenanceProps) {
  const { timezone, tzUnknown } = useStore(settings);
  const popOpen = useStore(openRanges).prefixes.includes(prefix);
  const id = prefix + "-prov";
  const time = (us: bigint, part: string, text: string): ComponentChildren => (
    <span id={id + "-" + part} title={formatLocal(us, timezone) + " " + timeTitle(us, timezone)}>
      {text}
    </span>
  );
  const fetched = BigInt(at) * 1000n;
  return (
    // 整行的悬停文字写全起止与时区：结果头窄时出处会被截断（检索屏打开详情时）
    <span class={tzUnknown ? "prov is-invalid" : "prov"} id={id} title={formatLocal(start, timezone) + " → " + formatLocal(end, timezone) + "（" + timezone + "）"}>
      {lead}
      {lead !== undefined && " "}
      <b>
        {time(start, "start", summaryTime(start, timezone))}
        {" → "}
        {time(end, "end", summaryTime(end, timezone))}
      </b>
      {"（"}
      <button
        type="button"
        class="prov__zone"
        id={id + "-zone"}
        title="改时区"
        aria-haspopup="dialog"
        aria-expanded={popOpen}
        aria-controls={popOpen ? prefix + "-range-panel" : undefined}
        onClick={onTimezone}
      >
        {timezone}
      </button>
      {zoneNote + "）"}
      {notes.map((n) => " · " + n)}
      {!stale && " · 取于 "}
      {!stale && <span class="print-hide">{time(fetched, "at", fetchedTime(fetched, timezone))}</span>}
      {/* 打印时写完整的取得日期与时刻（纸上没有悬停） */}
      {!stale && <span class="print-only">{formatLocal(fetched, timezone).slice(0, 19)}</span>}
    </span>
  );
}
