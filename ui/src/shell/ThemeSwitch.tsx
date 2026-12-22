// 外观选择（REQ-AMB-UI-CONSOLE-V17-THEME）：三个图标并排的单选组，当前外观高亮，不另加文字标签。

import type { ComponentChildren } from "preact";
import { DarkIcon, LightIcon, SystemIcon } from "../components/ui/icons.tsx";
import { setTheme, type Theme } from "./settings.ts";

const THEMES: { id: Theme; label: string; icon: () => ComponentChildren }[] = [
  { id: "system", label: "跟随系统", icon: SystemIcon },
  { id: "light", label: "浅色", icon: LightIcon },
  { id: "dark", label: "深色", icon: DarkIcon },
];

export function ThemeSwitch({ theme }: { theme: Theme }) {
  const move = (e: KeyboardEvent, index: number): void => {
    const step = e.key === "ArrowRight" || e.key === "ArrowDown" ? 1 : e.key === "ArrowLeft" || e.key === "ArrowUp" ? -1 : 0;
    if (step === 0) return;
    e.preventDefault();
    const next = THEMES[(index + step + THEMES.length) % THEMES.length]!;
    setTheme(next.id);
    const group = (e.currentTarget as HTMLElement).parentElement;
    group?.querySelector<HTMLElement>(`[data-value="${next.id}"]`)?.focus();
  };
  return (
    <div class="theme-switch" id="theme" role="radiogroup" aria-label="外观">
      {THEMES.map((t, i) => (
        <button
          key={t.id}
          type="button"
          role="radio"
          data-value={t.id}
          aria-checked={theme === t.id}
          aria-label={t.label}
          data-tip={t.label}
          tabIndex={theme === t.id ? 0 : -1}
          onClick={() => setTheme(t.id)}
          onKeyDown={(e) => move(e, i)}
        >
          <t.icon />
        </button>
      ))}
    </div>
  );
}
