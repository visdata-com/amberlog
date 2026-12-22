// 时刻的显示（REQ-AMB-UI-CONSOLE-V17-TIME-FORMAT、TIME-LABEL、TZ-REDRAW）：按所选时区，悬停见偏移与 UTC 形式，改时区即重显。

import { useStore } from "../lib/store.ts";
import { formatLocal, formatOffset, formatUtc } from "../lib/time.ts";
import { settings } from "./settings.ts";

/** 悬停文字：该时刻在所选时区的偏移与 UTC 的 RFC 3339 形式。 */
export function timeTitle(us: bigint, tz: string): string {
  return formatOffset(us, tz) + " " + formatUtc(us);
}

export function Time({ us }: { us: bigint }) {
  const { timezone } = useStore(settings);
  return (
    <span class="time" title={timeTitle(us, timezone)}>
      {formatLocal(us, timezone)}
    </span>
  );
}

/**
 * 台账屏与对账屏写短的时刻（REQ-AMB-UI-CONSOLE-V17-TIME-SHORT）：只写完整写法中 `[from, to)` 的一段，缺省是月日与到分钟的
 * 时间（`10-16 16:00`）；悬停可见完整时刻、偏移与 UTC 写法。
 */
export function ShortTime({ us, from = 5, to = 16 }: { us: bigint; from?: number; to?: number }) {
  const { timezone } = useStore(settings);
  const full = formatLocal(us, timezone);
  return (
    <span class="time" title={full + " " + timeTitle(us, timezone)}>
      {full.slice(from, to)}
    </span>
  );
}

/** 显示时刻的列的列头：标题加所选时区名。 */
export function TimeHeader({ label }: { label: string }) {
  const { timezone } = useStore(settings);
  return <>{label + "（" + timezone + "）"}</>;
}
