// 「关于」（REQ-AMB-UI-CONSOLE-V17 K 组）：打开时发恰一个版本请求（ABOUT-REQUEST），取到时显示版本号与提交号
// （ABOUT-VERSION；提交号全由 0 组成时写「未记录」），取不到时显示「无法取得版本号」（ABOUT-FAILED；401、403 另由取数入口在口令框旁提示）。
// 页面本身不含版本号（PAGE-CONTENT），只在这里运行时取。不写浏览器本地存储。

import type { RefObject } from "preact";
import { useEffect, useLayoutEffect, useRef, useState } from "preact/hooks";
import { BrandMark } from "../components/ui/icons.tsx";
import { getVersion } from "./api.ts";
import { PopClose, usePopover } from "./Popover.tsx";

type State = { kind: "loading" } | { kind: "ok"; version: string; commit: string } | { kind: "failed" };

/** 弹层的触发处是顶栏的问号（「关于」从帮助菜单里打开），关闭后焦点回到它。 */
export function About({ trigger, onClose }: { trigger: RefObject<HTMLElement | null>; onClose: () => void }) {
  const [state, setState] = useState<State>({ kind: "loading" });
  const panel = useRef<HTMLDivElement>(null);
  usePopover({ open: true, onClose, trigger, panel });

  useEffect(() => {
    const ctl = new AbortController();
    void getVersion(ctl.signal).then((r) => {
      if (ctl.signal.aborted) return;
      setState(r.kind === "ok" ? { kind: "ok", version: r.version, commit: r.commit } : { kind: "failed" });
    });
    return () => ctl.abort();
  }, []);
  // 打开时焦点落到关闭按钮
  useLayoutEffect(() => {
    panel.current?.querySelector<HTMLElement>(".pop__close")?.focus({ preventScroll: true });
  }, []);

  return (
    <div ref={panel} class="pop about" id="about" role="dialog" aria-label="关于">
      <div class="about__heading">
        <span class="brand">
          <BrandMark size={22} />
          Amberlog
        </span>
        <PopClose
          id="about-close"
          label="关闭关于"
          onClick={() => {
            onClose();
            trigger.current?.focus({ preventScroll: true });
          }}
        />
      </div>
      <p class="about__version" id="about-version" aria-live="polite">
        {state.kind === "loading" ? "…" : state.kind === "ok" ? (
          <>
            {/* 两个取值照原样显示（ABOUT-VERSION），各带一个名字，免得一串数字没有标注 */}
            <span class="about__item">
              <span class="about__k">版本</span>
              <span data-verbatim>{state.version}</span>
            </span>
            <span class="about__item">
              <span class="about__k">提交</span>
              {/* 发版以外的构建没有写入提交号，版本端点给的是一串 0：不把它当提交号给人看 */}
              {/^0+$/.test(state.commit) ? (
                <span class="about__commit">未记录</span>
              ) : (
                <span class="about__commit" data-verbatim>
                  {state.commit}
                </span>
              )}
            </span>
          </>
        ) : (
          "无法取得版本号"
        )}
      </p>
    </div>
  );
}
