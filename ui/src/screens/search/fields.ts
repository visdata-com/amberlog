// 字段表的类型、stream 名的写法、按码点比较，与输入提示中的取值（REQ-AMB-UI-SEARCH-V15-INPUT-HINTS）。字段栏的分组在 profile.ts。

import type { Field } from "../../shell/api.ts";

export type { Field };

/** REQ-AMB-DM-NAMESPACE-V3 所定 `{stream}` 的合规写法。 */
export const isStreamName = (s: string): boolean => /^[a-z0-9][a-z0-9_]{0,63}$/.test(s);

/** 按码点比较（不按 UTF-16 码元）。 */
export function byCodePoint(a: string, b: string): number {
  const x = [...a], y = [...b];
  for (let i = 0; i < Math.min(x.length, y.length); i++) {
    const d = x[i]!.codePointAt(0)! - y[i]!.codePointAt(0)!;
    if (d !== 0) return d;
  }
  return x.length - y.length;
}

/** 输入的文字为「字段名 f 加一个运算」时返回 f（取 `names` 中能这样读的最长者），否则为 null。 */
export function fieldBeforeOp(input: string, names: readonly string[]): string | null {
  let best: string | null = null;
  for (const n of names) {
    if (!input.trimStart().startsWith(n)) continue;
    const rest = input.trimStart().slice(n.length);
    if (!/^\s*(=|!=|<=|>=|<|>|\sLIKE)\s*$/i.test(rest)) continue;
    if (best === null || n.length > best.length) best = n;
  }
  return best;
}
