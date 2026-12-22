// 按钮消失后焦点去哪里（设计规范第 4.13 节）：点了一个按钮、它随即消失（被卸载）时，浏览器把焦点丢回页面最外层。
// 这里等那个按钮离开页面（至多 2 秒），那时焦点若在页面最外层，就移到下一步最可能用到的地方；按钮没有消失、或焦点已经
// 去了别处（用户点了别的控件），都不动。

/** 等多久：按钮在这之内还没有消失，就当它不会消失。 */
const WAIT_MS = 2000;

/**
 * 按钮 `from` 消失以后，焦点若掉到了页面最外层，就移到 `to()` 取得的元素上（取不到时不动）。在按钮的点击处理里调，
 * `from` 传 `event.currentTarget`。
 */
export function focusAfterVanish(from: EventTarget | null, to: () => HTMLElement | null | undefined): void {
  const el = from instanceof Element ? from : null;
  const start = performance.now();
  const check = (): void => {
    if (el !== null && el.isConnected && el.getClientRects().length > 0 && performance.now() - start < WAIT_MS) {
      requestAnimationFrame(check);
      return;
    }
    const a = document.activeElement;
    if (a === null || a === document.body || a === document.documentElement) to()?.focus({ preventScroll: true });
  };
  requestAnimationFrame(check);
}

/** 按钮 `from` 所在的结果区（`.result-stack`）：「取消」「重试」「重查」「进入」消失后焦点的去处。 */
export const resultStackOf = (from: EventTarget | null): (() => HTMLElement | null) => {
  const stack = from instanceof Element ? from.closest<HTMLElement>(".result-stack") : null;
  return () => (stack !== null && stack.isConnected ? stack : null);
};

/** 条件框的输入位置（SQL 模式下是 SQL 文本框）。 */
export const condInput = (): HTMLElement | null => document.getElementById("s-cond-input") ?? document.getElementById("s-sql");
