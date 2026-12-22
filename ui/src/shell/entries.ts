// 跨屏入口：台账屏的「检索」「对账」跳转、结论行的跳转与对账屏的各「检索」跳转经这里写入目标屏
// （REQ-AMB-UI-GOVERNANCE-V12-LEDGER-JUMPS、LEDGER-LEAD-JUMP、RECON-JUMPS）。各屏挂载时注册自己的入口，
// 别的屏只经这里调，不直接碰别的屏的状态。

import { setScreen, type Screen } from "./settings.ts";

export interface SearchEntry {
  /**
   * 填入 stream 名、切到检索屏，不改条件；检索屏处于条件模式时随即发起一次检索，SQL 模式时只填入。给了 `range` 时另把检索屏的时间范围设为这一段（作为起止时刻，
   * REQ-AMB-UI-GOVERNANCE-V12-RECON-JUMPS），否则不改时间范围。
   */
  setStream(stream: string, range?: readonly [bigint, bigint]): void;
}

export interface ReconEntry {
  /**
   * 填入数据集与起止时刻、切到对账屏，并自动查询一次（REQ-AMB-UI-GOVERNANCE-V12-LEDGER-JUMPS）。`onlyAttention` 为真时
   * 另把「全部／只看需留意」置为「只看需留意」（LEDGER-LEAD-JUMP），否则不改它。给了 `verdict`（`missing`、`duplicate` 或
   * `silent`）时，需留意请求成功后点开这种判定最新的一段并使它可见（REQ-AMB-UI-GOVERNANCE-V12-VERDICT-LINKS）。
   */
  jump(dataset: string, start: bigint, end: bigint, onlyAttention?: boolean, verdict?: string): void;
}

export const entries: { search: SearchEntry | null; recon: ReconEntry | null } = { search: null, recon: null };

/** 切到某屏（不发请求，REQ-AMB-UI-CONSOLE-V17-SWITCH）。 */
export function show(screen: Screen): void {
  setScreen(screen);
}
