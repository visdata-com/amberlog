// 服务端不认识所选时区时的提示（REQ-AMB-UI-CONSOLE-V17-TZ-UNKNOWN）：时区选择在时间范围弹层里，弹层关着时不在页面上，
// 所以提示显示在各屏时间范围控件所在一行的下方（控件本身由 RangeControl 标出），直到所选时区改变。

import { useStore } from "../lib/store.ts";
import { settings } from "./settings.ts";

export function TzHint({ prefix }: { prefix: string }) {
  const { tzUnknown } = useStore(settings);
  if (!tzUnknown) return null;
  return (
    <p class="hint tz-hint" id={prefix + "-tz-hint"} role="status">
      服务端不认识所选时区，请改选其他时区
    </p>
  );
}
