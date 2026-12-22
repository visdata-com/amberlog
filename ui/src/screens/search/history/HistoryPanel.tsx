// 查询历史的列表（REQ-AMB-UI-SEARCH-V15-HISTORY-LIST、HISTORY-RESTORE、HISTORY-CLEAR）：从新到旧列出，选一项交给检索屏恢复；
// 恢复会放弃 SQL 文本中未生效的修改时先请用户确认。各项的发起时刻写到秒，悬停见完整时刻（REQ-AMB-UI-CONSOLE-V17-TIME-SHORT）。
// 清空之后在列表处给「撤销」（REQ-AMB-UI-SEARCH-V15-UNDO，撤销由检索屏做）。

import { HistoryIcon } from "../../../components/ui/icons.tsx";
import { useLayoutEffect, useRef, useState } from "preact/hooks";
import { useStore } from "../../../lib/store.ts";
import { ShortTime } from "../../../shell/Time.tsx";
import { focusAfterVanish } from "../../../shell/focus.ts";
import { PopClose, usePopover } from "../../../shell/Popover.tsx";
import { useVisibleViewport } from "../../../shell/useVisibleViewport.ts";
import { chipText } from "../CondBox.tsx";
import type { HistoryItem } from "./history.ts";
import { history } from "./store.ts";
import "./history.css";

export interface HistoryPanelProps {
  /** SQL 文本此刻有未生效的修改。 */
  sqlEdited: boolean;
  onRestore: (item: HistoryItem) => void;
  /** 点「清空查询历史」。 */
  onClear: () => void;
  /** 清空之后的「撤销」；不提供时为 null。 */
  onUndoClear: (() => void) | null;
}

export function HistoryPanel(p: HistoryPanelProps) {
  const { items } = useStore(history);
  const [open, setOpen] = useState(false);
  const [asking, setAsking] = useState<HistoryItem | null>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const panel = useRef<HTMLDivElement>(null);
  const confirm = useRef<HTMLDivElement>(null);
  const viewportStyle = useVisibleViewport(open || asking !== null);
  // 关法同其他弹层（Popover.tsx）：Esc、点之外、再点图标；恢复前的确认同样
  usePopover({ open, onClose: () => setOpen(false), trigger, panel });
  usePopover({ open: asking !== null, onClose: () => setAsking(null), trigger, panel: confirm });
  // 打开时焦点进入弹层：落到最新的一项（没有项时落到关闭按钮）
  useLayoutEffect(() => {
    if (open) (panel.current?.querySelector<HTMLElement>(".history-item") ?? panel.current?.querySelector<HTMLElement>(".pop__close"))?.focus({ preventScroll: true });
  }, [open]);

  const choose = (it: HistoryItem): void => {
    setOpen(false);
    if (p.sqlEdited) setAsking(it);
    else p.onRestore(it);
  };

  return (
    <span class="history">
      <button
        ref={trigger}
        type="button"
        id="s-history-open"
        class="icon-button"
        aria-label="查询历史"
        data-tip="查询历史"
        aria-haspopup="dialog"
        aria-expanded={open}
        onClick={() => {
          setAsking(null);
          setOpen(!open);
        }}
      >
        <HistoryIcon />
      </button>
      {open && (
        <div ref={panel} class="pop history-panel" id="s-history" role="dialog" aria-labelledby="s-history-title" style={viewportStyle}>
          <div class="history-heading">
            <span id="s-history-title">查询历史</span>
            <PopClose
              label="关闭查询历史"
              onClick={() => {
                setOpen(false);
                trigger.current?.focus({ preventScroll: true });
              }}
            />
          </div>
          <ol id="s-history-list">
            {items.map((it) => (
              <li>
                <button type="button" class="history-item" onClick={() => choose(it)}>
                  <ShortTime us={it.at} from={0} to={19} />
                  {it.mode === "cond" ? (
                    <>
                      <span class="history-stream">{it.stream}</span>
                      {it.conds.map((c) => (
                        <span class="history-cond" data-verbatim>
                          {chipText(c)}
                        </span>
                      ))}
                    </>
                  ) : (
                    <code class="history-sql" data-verbatim>
                      {it.sql}
                    </code>
                  )}
                </button>
              </li>
            ))}
          </ol>
          {p.onUndoClear !== null && (
            <p class="history-undo" role="status">
              <button
                type="button"
                class="link"
                id="s-history-undo"
                onClick={(e) => {
                  // 「撤销」随即消失：焦点回到查询历史的触发按钮（设计规范第 4.13 节）
                  focusAfterVanish(e.currentTarget, () => document.getElementById("s-history-open"));
                  p.onUndoClear?.();
                }}
              >
                撤销
              </button>
            </p>
          )}
          <button type="button" class="link history-clear" id="s-history-clear" onClick={p.onClear}>
            清空查询历史
          </button>
        </div>
      )}
      {asking !== null && (
        <div ref={confirm} class="pop confirm" id="s-history-confirm" role="group" aria-label="恢复前确认" style={viewportStyle}>
          <button
            type="button"
            id="s-history-confirm-restore"
            onClick={() => {
              setAsking(null);
              p.onRestore(asking);
            }}
          >
            放弃修改并恢复
          </button>
          <button type="button" id="s-history-confirm-keep" onClick={() => setAsking(null)}>
            不恢复
          </button>
        </div>
      )}
    </span>
  );
}
