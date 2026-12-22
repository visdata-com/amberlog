// 样式值的静态检查（设计规范第 1 节）：扫 ui/src 下的全部 CSS 与 TSX 里的内联样式，找出
//   ① 令牌以外的颜色：裸色值（#rgb、rgb()、hsl()、颜色名）只许出现在 style.css 定义令牌的 :root 与外观块（含打印块）里；
//   ② 令牌以外的字号：font-size 与 font 简写里的字号只许用 var(--font-size-*)、inherit；
//   ③ 令牌以外的圆角：border-radius 只许用 var(--radius*)、0；
//   ④ 不是 4 的倍数的间距：padding、margin、gap 里的像素值须为 4 的倍数（0 也算）；为让边线重叠而用的 -1px 外边距不算；
//   ⑤ 令牌以外的字重：font-weight 只许用 var(--font-weight-*)、inherit，font 简写里不许写数字字重或 bold 一类的词；
//   ⑥ 令牌以外的阴影：box-shadow 的每一层要么是 var(--shadow-*)，要么是不模糊的细线或描边（模糊半径为 0、颜色取令牌，
//      外侧的一层偏移也为 0）——后者画的是竖条、下划线、描边，不是阴影；text-shadow 与 drop-shadow 一律不许；
//   ⑦ 对比度：按 style.css 里浅色与两个深色外观块的令牌值，算设计规范第 1.1 节对比度表里的每一对（CONTRAST），
//      文字不低于 4.5:1，控件边框与焦点环不低于 3:1。
// 例外写在下面的 ALLOW 里，每条带理由；白名单里有一条再也匹配不上任何声明时也算失败（免得白名单越积越多）。
//   node scripts/style-check.mjs          检查，有违规即以 1 退出
//   node scripts/style-check.mjs --list   另列出白名单各条与命中的位置
//   node scripts/style-check.mjs --contrast   另列出各对颜色的对比度
// 只用 Node 自带的模块：pre-commit 不必先装依赖。

import { readFileSync, readdirSync, statSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = fileURLToPath(new URL("..", import.meta.url));
const SRC = join(ROOT, "src");

/**
 * 白名单：`file` 为相对 ui/ 的路径，`where` 与「选择器 { 属性: 值 }」这串文字（TSX 为「属性: 值」）做正则匹配。
 */
const ALLOW = [
  {
    file: "src/style.css",
    where: /^@media \(max-width: 640px\) and \(pointer: coarse\) \{ input:not\(\[type="checkbox"\]\), textarea \{ font-size: 16px$/,
    reason: "触屏上输入框字号低于 16 像素时 iOS Safari 会在聚焦时放大整页；这里的 16 是浏览器的门槛，不是排版的字号档",
  },
  {
    file: "src/screens/search/searchGuide.css",
    where: /\.search-guide__mask \{ background: rgba\(13, 22, 30, 0\.68\)/,
    reason: "使用指引的遮罩：两种外观下都要同一种暗度压住页面，令牌里没有半透明的遮罩色",
  },
  {
    file: "src/screens/search/search.css",
    where: /^#search \.hbar \.fill \{ border-radius: 2px 2px 0 0$/,
    reason: "分布图的柱顶略圆（设计规范第 1.4 节，1～2 像素）；柱只有几像素宽，用控件的 6 像素圆角就成了半圆",
  },
];

/**
 * 对比度表（设计规范第 1.1 节）：前景、背景、门槛。文字 4.5:1；控件边框与焦点环是非文字的界面部件，3:1。
 * 表里加了一对，这里也加一对。
 */
const CONTRAST = [
  ["--text", "--panel", 4.5],
  ["--muted", "--panel", 4.5],
  ["--muted", "--bg", 4.5],
  ["--muted-faint", "--panel", 4.5],
  ["--muted-faint", "--panel-subtle", 4.5],
  ["--muted-faint", "--bg", 4.5],
  ["--link", "--panel", 4.5],
  ["--link", "--select-soft", 4.5],
  ["--amber-ink", "--panel", 4.5],
  ["--amber-ink", "--amber-soft", 4.5],
  ["--brick", "--panel", 4.5],
  ["--button-text", "--button", 4.5],
  ["--line-control", "--panel", 3],
  ["--focus", "--panel", 3],
  ["--muted", "--panel-subtle", 4.5],
  ["--amber-ink", "--panel-subtle", 4.5],
  ["--muted", "--danger-soft", 4.5],
  ["--link", "--danger-soft", 4.5],
];

const PROPS_SPACING = /^(padding|margin)(-(top|right|bottom|left|inline|block)(-(start|end))?)?$|^(gap|row-gap|column-gap)$/;
const COLOR_NAMES = /\b(white|black|red|green|blue|gray|grey|orange|yellow|purple|pink|brown|silver)\b/i;
const RAW_COLOR = /#[0-9a-fA-F]{3,8}\b|\b(rgba?|hsla?|hwb|lab|lch|oklab|oklch)\(/;

function walk(dir, out = []) {
  for (const name of readdirSync(dir)) {
    const p = join(dir, name);
    if (statSync(p).isDirectory()) walk(p, out);
    else out.push(p);
  }
  return out;
}

const lineOf = (text, at) => text.slice(0, at).split("\n").length;

/** 一条声明的各项检查；返回违规说明（空数组为通过）。 */
function checkDecl(prop, value, tokenBlock) {
  const bad = [];
  const custom = prop.startsWith("--");
  if (!(custom && tokenBlock) && (RAW_COLOR.test(value) || (!custom && COLOR_NAMES.test(value) && !/var\(|font|family/.test(prop)))) {
    bad.push("令牌以外的颜色");
  }
  if (custom) return bad;
  if (prop === "font-size" && !/^(var\(--font-size-(sm|base|title|key)\)|inherit)$/.test(value)) bad.push("令牌以外的字号");
  if (prop === "font") {
    const size = value.replace(/var\([^)]*\)/g, "").match(/(^|\s)(\d+(\.\d+)?(px|em|rem|%))(\/|\s|$)/);
    if (size !== null) bad.push("令牌以外的字号");
  }
  if (/^border(-(top|bottom)-(left|right))?-radius$/.test(prop)) {
    const parts = value.split(/\s+/);
    if (!parts.every((v) => /^(0|var\(--radius(-sm|-pill)?\)|inherit|revert)$/.test(v))) bad.push("令牌以外的圆角");
  }
  if (prop === "font-weight" && !/^(var\(--font-weight-(normal|medium|semibold)\)|inherit)$/.test(value)) bad.push("令牌以外的字重");
  if (prop === "font" && /(^|\s)([1-9]00|bold|bolder|lighter)(\s|$)/.test(value.replace(/var\([^)]*\)/g, ""))) bad.push("令牌以外的字重");
  if (prop === "box-shadow" && !shadowOk(value)) bad.push("令牌以外的阴影");
  if (prop === "text-shadow" && value !== "none") bad.push("令牌以外的阴影");
  if (/^(backdrop-)?filter$/.test(prop) && /drop-shadow/.test(value)) bad.push("令牌以外的阴影");
  if (PROPS_SPACING.test(prop)) {
    for (const m of value.matchAll(/(-?\d+(\.\d+)?)px/g)) {
      const n = Number(m[1]);
      if (n % 4 === 0) continue;
      if (n === -1 && prop.startsWith("margin")) continue;
      bad.push("间距 " + m[0] + " 不是 4 的倍数");
    }
  }
  return bad;
}

/** box-shadow 的值：none、inherit，或每一层是阴影令牌、不模糊的细线或描边（见文件头 ⑥）。 */
function shadowOk(value) {
  if (/^(none|inherit)$/.test(value)) return true;
  const layers = value.split(/,(?![^(]*\))/).map((x) => x.trim());
  return layers.every((layer) => {
    if (/^var\(--shadow-[a-z]+\)$/.test(layer)) return true;
    const m = layer.match(/^(inset )?(-?\d+)(?:px)? (-?\d+)(?:px)? (\d+)(?:px)?(?: (\d+)(?:px)?)? var\(--[a-z0-9-]+\)$/);
    if (m === null || m[4] !== "0") return false;
    return m[1] !== undefined || (m[2] === "0" && m[3] === "0");
  });
}

/** 令牌块里的一组令牌：`--名字` → 值（只收直接写在块里的，不展开）。 */
function tokensOf(css, selector) {
  const out = new Map();
  const clean = css.replace(/\/\*[\s\S]*?\*\//g, "");
  const at = clean.indexOf(selector + " {");
  if (at < 0) return out;
  const body = clean.slice(at + selector.length + 2, clean.indexOf("}", at));
  for (const m of body.matchAll(/(--[a-z0-9-]+)\s*:\s*([^;]+);/g)) out.set(m[1], m[2].trim());
  return out;
}

/** 把令牌解到 #rrggbb；解不出（不是不透明的十六进制色）时为 null。深色块没写的令牌取浅色块的值。 */
function resolveColor(name, theme, base, depth = 0) {
  const v = theme.get(name) ?? base.get(name);
  if (v === undefined || depth > 8) return null;
  const ref = v.match(/^var\((--[a-z0-9-]+)\)$/);
  if (ref !== null) return resolveColor(ref[1], theme, base, depth + 1);
  const hex = v.match(/^#([0-9a-fA-F]{3}|[0-9a-fA-F]{6})$/);
  if (hex === null) return null;
  const h = hex[1].length === 3 ? [...hex[1]].map((c) => c + c).join("") : hex[1];
  return [0, 2, 4].map((i) => parseInt(h.slice(i, i + 2), 16));
}

/** WCAG 2.2 的对比度。 */
function contrast(a, b) {
  const lum = (rgb) => {
    const [r, g, bl] = rgb.map((c) => {
      const x = c / 255;
      return x <= 0.04045 ? x / 12.92 : ((x + 0.055) / 1.055) ** 2.4;
    });
    return 0.2126 * r + 0.7152 * g + 0.0722 * bl;
  };
  const [hi, lo] = [lum(a), lum(b)].sort((x, y) => y - x);
  return (hi + 0.05) / (lo + 0.05);
}

/** 对比度检查：浅色（:root）与两个深色外观块各算一遍 CONTRAST 的每一对。 */
function checkContrast() {
  const file = "src/style.css";
  const css = readFileSync(join(SRC, "style.css"), "utf8");
  const light = tokensOf(css, ":root");
  const themes = [
    ["浅色", light],
    ["深色（跟随系统）", tokensOf(css, ':root:not([data-theme="light"])')],
    ["深色", tokensOf(css, ':root[data-theme="dark"]')],
  ];
  const found = [];
  const pairs = [];
  for (const [label, theme] of themes) {
    if (theme.size === 0) {
      found.push({ file, line: 1, where: label + "外观块", why: "找不到令牌块，无法计算对比度" });
      continue;
    }
    for (const [fg, bg, min] of CONTRAST) {
      const a = resolveColor(fg, theme, light);
      const b = resolveColor(bg, theme, light);
      const where = label + " " + fg + " / " + bg;
      if (a === null || b === null) {
        found.push({ file, line: 1, where, why: "解不出不透明的颜色，无法计算对比度" });
        continue;
      }
      const r = contrast(a, b);
      pairs.push(where + " " + r.toFixed(2));
      if (r < min) found.push({ file, line: 1, where, why: "对比度 " + r.toFixed(2) + ":1 低于 " + min + ":1" });
    }
  }
  return { found, pairs };
}

function checkCss(file, text) {
  const found = [];
  const clean = text.replace(/\/\*[\s\S]*?\*\//g, (c) => c.replace(/[^\n]/g, " "));
  // 逐字扫：`{` 压入选择器（含 @media 等外层），`;` 与 `}` 结束一条声明；声明的位置写作「外层 { 选择器 { 属性: 值」
  const stack = [];
  let buf = "";
  let start = 0;
  const decl = () => {
    const i = buf.indexOf(":");
    if (stack.length === 0 || i < 0) return;
    const prop = buf.slice(0, i).trim().toLowerCase();
    if (prop === "" || /\s/.test(prop)) return;
    const value = buf.slice(i + 1).trim().replace(/\s+/g, " ").replace(/\s*!important$/, "");
    const sel = stack[stack.length - 1];
    // 定义令牌的块：style.css 的 :root 与外观块（含打印时改用浅色令牌的那一块）
    const tokenBlock =
      file === "src/style.css" &&
      sel.split(/\s*,\s*/).every((x) => /^(:root|:root\[data-theme="dark"\]|:root:not\(\[data-theme="light"\]\))$/.test(x));
    const lead = buf.length - buf.trimStart().length;
    for (const why of checkDecl(prop, value, tokenBlock)) {
      found.push({ file, line: lineOf(text, start + lead), where: stack.join(" { ") + " { " + prop + ": " + value, why });
    }
  };
  for (let i = 0; i < clean.length; i++) {
    const c = clean[i];
    if (c === "{") {
      stack.push(buf.trim().replace(/\s+/g, " "));
    } else if (c === "}") {
      decl();
      stack.pop();
    } else if (c === ";") {
      decl();
    } else {
      buf += c;
      continue;
    }
    buf = "";
    start = i + 1;
  }
  return found;
}

/** TSX：内联样式对象里写死的字号、圆角、间距与颜色，以及任何字符串里的裸色值。 */
function checkTsx(file, text) {
  const found = [];
  for (const m of text.matchAll(/style=\{\{([^}]*)\}\}/g)) {
    for (const d of m[1].matchAll(/(\w+)\s*:\s*("[^"]*"|'[^']*'|-?\d+(\.\d+)?)/g)) {
      const prop = d[1].replace(/[A-Z]/g, (c) => "-" + c.toLowerCase());
      const raw = d[2].replace(/^["']|["']$/g, "");
      const value = /^-?\d+(\.\d+)?$/.test(raw) && prop !== "opacity" && prop !== "flex" ? raw + "px" : raw;
      for (const why of checkDecl(prop, value, false)) found.push({ file, line: lineOf(text, m.index + d.index), where: prop + ": " + value, why });
    }
  }
  // 字符串里的裸色值（如 SVG 的 fill="#…"、样式字符串里的 rgb(…)）
  for (const m of text.matchAll(/["'`](#[0-9a-fA-F]{3}|#[0-9a-fA-F]{6}|#[0-9a-fA-F]{8})["'`]|\b(rgba?|hsla?)\(\s*\d/g)) {
    found.push({ file, line: lineOf(text, m.index), where: m[0], why: "令牌以外的颜色" });
  }
  return found;
}

const files = walk(SRC).filter((f) => /\.(css|tsx)$/.test(f) && !f.includes(join("src", "callback")));
const all = [];
for (const f of files) {
  const rel = relative(ROOT, f).split("\\").join("/");
  const text = readFileSync(f, "utf8");
  all.push(...(f.endsWith(".css") ? checkCss(rel, text) : checkTsx(rel, text)));
}

const contrastResult = checkContrast();
all.push(...contrastResult.found);

const used = new Map(ALLOW.map((a) => [a, []]));
const violations = all.filter((v) => {
  const a = ALLOW.find((x) => x.file === v.file && x.where.test(v.where));
  if (a === undefined) return true;
  used.get(a).push(v);
  return false;
});
const stale = ALLOW.filter((a) => used.get(a).length === 0);

if (process.argv.includes("--list")) {
  for (const [a, hits] of used) {
    console.log("白名单：" + a.file + " " + a.where + "\n  理由：" + a.reason);
    for (const h of hits) console.log("  命中 " + h.file + ":" + h.line + "  " + h.where);
  }
}
if (process.argv.includes("--contrast")) for (const p of contrastResult.pairs) console.log("对比度 " + p);
for (const v of violations) console.error(v.file + ":" + v.line + "  " + v.why + "  " + v.where);
for (const a of stale) console.error("白名单里这一条没有匹配到任何声明，删掉它：" + a.file + " " + a.where);
const allowed = all.length - violations.length;
if (violations.length > 0 || stale.length > 0) {
  console.error(`style-check：${violations.length} 处违规，白名单放过 ${allowed} 处，失效的白名单 ${stale.length} 条`);
  process.exit(1);
}
console.log(`style-check：0 处违规（扫了 ${files.length} 个文件；对比度 ${contrastResult.pairs.length} 对；白名单 ${ALLOW.length} 条，放过 ${allowed} 处）`);
