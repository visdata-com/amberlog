//! 检索界面（REQ-AMB-UI-CONSOLE、REQ-AMB-UI-SEARCH、REQ-AMB-UI-GOVERNANCE）三屏的系统测试共用部件：起实例、以无头浏览器
//! 打开 `/ui`、按元素 id 操作三屏、区分页面发出的各种数据请求、造数据。
//!
//! 元素 id（用户看不到，只给测试用）：顶栏 `token`、`tz`、`theme`，屏切换为 `nav button[data-screen=search|ledger|recon]`；
//! 三屏各以 `s-`、`l-`、`r-` 为前缀：`#<p>-result`（结果区）、`#<p>-cancel`（「取消」）；检索屏另有 `#s-query`（「查询」），
//! 用 `#s-time-trigger` 打开时间范围弹层，在绝对时间页签用 `#s-time-start`、`#s-time-end` 输入，摘要为 `#s-time-summary`。
//! 台账屏与对账屏没有「查询」，用时间范围控件 `#<p>-range`：快捷项是其中的 `button[data-us=<微秒数>]`，「自定义」为
//! `#<p>-range-custom`，弹层 `#<p>-range-panel` 里有起止两框 `#<p>-range-start`、`#<p>-range-end`、时区选择 `#tz`、「应用」
//! `#<p>-range-apply` 与出错文字 `#<p>-range-error`；出处为 `#<p>-prov`（起止 `#<p>-prov-start`、`#<p>-prov-end`，时区名
//! `#<p>-prov-zone`，取数时刻 `#<p>-prov-at`）。
//! 结果请求得到 401 时结果区里是口令入口 `#<p>-gate`（输入框 `#<p>-gate-token`，「进入」`#<p>-gate-enter`，说明 `#<p>-gate-note`）。
//! 另有 `#s-stream`、`#s-mode-cond`、`#s-mode-sql`、`#s-sql`，对账屏的元素见下文「对账屏」一段。其余 id 由各屏的测试文件在文件头写明。

use std::time::Duration;

use serde_json::{Value, json};

use super::browser::{Browser, Request};
use super::{Fixture, Kv, Server, TOKEN};

pub const WAIT: Duration = Duration::from_secs(20);

/// 以给定配置起一个实例（`auth.enabled` 为缺省的 true，对象存储为 `file://` 临时目录）。
pub fn start(overrides: &[Kv]) -> (Fixture, Server) {
    let fx = Fixture::new();
    let s = fx.start(overrides);
    (fx, s)
}

/// `/ui`：显示台账屏（REQ-AMB-UI-CONSOLE-V15-SCREENS），打开后台账屏自动发一次台账请求。
pub fn url(s: &Server) -> String {
    format!("http://{}/ui", s.addr)
}

/// 检索屏的屏地址 `/ui/search`：打开后台账屏不显示，不发台账请求。
pub fn search_url(s: &Server) -> String {
    format!("http://{}/ui/search", s.addr)
}

/// 起浏览器、先做 `setup`（改时区、外观、改答规则等），再打开 `/ui`。
pub fn open_with(s: &Server, setup: impl FnOnce(&mut Browser)) -> Browser {
    let mut b = Browser::launch();
    setup(&mut b);
    b.open(&url(s));
    b
}

/// 打开 `/ui` 的浏览器。
pub fn open(s: &Server) -> Browser {
    open_with(s, |_| {})
}

/// 起浏览器、先做 `setup`，再打开检索屏的屏地址 `/ui/search`。
pub fn open_search_with(s: &Server, setup: impl FnOnce(&mut Browser)) -> Browser {
    let mut b = Browser::launch();
    setup(&mut b);
    b.open(&search_url(s));
    b
}

/// 打开 `/ui/search` 的浏览器。
pub fn open_search(s: &Server) -> Browser {
    open_search_with(s, |_| {})
}

/// 打开 `/ui/search` 并填入访问口令。
pub fn open_search_with_token(s: &Server) -> Browser {
    let mut b = open_search(s);
    fill_token(&mut b, TOKEN);
    b
}

/// 打开 `/ui` 并填入访问口令。
pub fn open_with_token(s: &Server) -> Browser {
    let mut b = open(s);
    fill_token(&mut b, TOKEN);
    b
}

/// 填口令并确认（失去焦点）。
pub fn fill_token(b: &mut Browser, token: &str) {
    b.fill("token", token);
    b.blur("token");
}

/// 该屏时间范围弹层的元素 id（三屏都是并排快捷项加「自定义」的时间范围控件，弹层由「自定义」打开）。
fn time_panel(prefix: &str) -> String {
    format!("{prefix}-range-panel")
}

/// 打开指定屏幕的时间范围弹层；打开本身不改时间范围、不发请求。
fn open_time(b: &mut Browser, prefix: &str) {
    let panel = time_panel(prefix);
    if !b.exists(&format!("#{panel}")) {
        b.click(&format!("{prefix}-range-custom"));
        assert!(b.wait_until(
            &format!("document.getElementById({}) !== null", json!(panel)),
            WAIT
        ));
    }
}

/// 关上指定屏幕的时间范围弹层（再点一次「自定义」即收起，不改范围、不发请求）。
fn close_time(b: &mut Browser, prefix: &str) {
    let panel = time_panel(prefix);
    if b.exists(&format!("#{panel}")) {
        b.click(&format!("{prefix}-range-custom"));
    }
    assert!(b.wait_until(
        &format!("document.getElementById({}) === null", json!(panel)),
        WAIT
    ));
}

/// 当前显示的那一屏的元素 id 前缀（检索屏 `s`、台账屏 `l`、对账屏 `r`）。
fn current_prefix(b: &mut Browser) -> String {
    b.eval("({search: 's', ledger: 'l', recon: 'r'})[document.querySelector('main .screen:not([hidden])').id]")
        .as_str()
        .expect("有一屏在显示")
        .to_owned()
}

/// 打开当前屏的时间范围弹层（不关闭）。时区选择 `#tz` 在弹层里页签一行的右侧。
pub fn open_time_panel(b: &mut Browser) {
    let p = current_prefix(b);
    open_time(b, &p);
}

/// 所选时区：打开当前屏的时间范围弹层读时区选择的取值；弹层原先关着的读完关上。
pub fn timezone(b: &mut Browser) -> String {
    let p = current_prefix(b);
    let panel = time_panel(&p);
    let was_open = b.exists(&format!("#{panel}"));
    open_time(b, &p);
    let v = b.value("tz");
    if !was_open {
        close_time(b, &p);
    }
    v
}

/// 在界面上选时区：打开当前屏的时间范围弹层，在时区选择里选定，再关上弹层（改时区不关弹层）。
pub fn select_timezone(b: &mut Browser, tz: &str) {
    let p = current_prefix(b);
    open_time(b, &p);
    b.select("tz", tz);
    let panel = time_panel(&p);
    assert!(
        b.exists(&format!("#{panel}")),
        "改时区后时间范围弹层被关掉了"
    );
    close_time(b, &p);
}

/// 点指定屏幕时间范围控件的快捷项（`us` 为其时长的微秒数）：该屏立即发出结果请求
/// （REQ-AMB-UI-GOVERNANCE-V12-RANGE-CONTROL、REQ-AMB-UI-SEARCH-V13-RANGE）。检索屏的「6 小时」「30 天」不并排列出，
/// 在弹层的「更多范围」里（REQ-AMB-UI-SEARCH-V13-RANGE-CUSTOM）：这里先打开弹层再点。
pub fn range_quick(b: &mut Browser, prefix: &str, us: i64) {
    let inline = format!("#{prefix}-range button[data-us='{us}']");
    if b.exists(&inline) {
        b.click_sel(&inline);
    } else {
        open_time(b, prefix);
        b.click_sel(&format!("#{prefix}-range-more button[data-us='{us}']"));
    }
}

/// 在指定屏幕时间范围控件的「自定义」弹层里填起止两框并点「应用」：写法合适时该屏立即发出结果请求
/// （REQ-AMB-UI-GOVERNANCE-V12-RANGE-CUSTOM、REQ-AMB-UI-SEARCH-V13-RANGE-CUSTOM）。
pub fn range_custom(b: &mut Browser, prefix: &str, start: &str, end: &str) {
    open_time(b, prefix);
    b.fill(&format!("{prefix}-range-start"), start);
    b.fill(&format!("{prefix}-range-end"), end);
    b.click(&format!("{prefix}-range-apply"));
}

/// 检索屏在「自定义」弹层里填起止并点「应用」：条件模式下界面随即发起检索（没有当前数据集时只改时间范围）。
pub fn search_range(b: &mut Browser, start: &str, end: &str) {
    range_custom(b, "s", start, end);
}

/// 打开检索屏的时间范围弹层（不关闭）：读起止两框或逐框填写时用。
pub fn open_search_absolute(b: &mut Browser) {
    open_time(b, "s");
}

/// 关闭检索屏的时间范围弹层。
pub fn close_search_range(b: &mut Browser) {
    close_time(b, "s");
}

/// 点检索屏时间范围的快捷项：条件模式下界面随即发起检索。
pub fn search_quick(b: &mut Browser, us: i64) {
    range_quick(b, "s", us);
}

// ---- 数据请求 ----

/// 请求体的 `query.sql`；没有请求体或请求体不是 JSON 时为空串（改答规则对 `GET /ui` 也会调判断函数）。
pub fn sql_of(r: &Request) -> String {
    r.body
        .as_deref()
        .and_then(|b| serde_json::from_str::<Value>(b).ok())
        .and_then(|v| v["query"]["sql"].as_str().map(str::to_owned))
        .unwrap_or_default()
}

/// 数据集候选查询（REQ-AMB-UI-SEARCH-V13-DATASET-QUERY）。
pub fn is_candidates(r: &Request) -> bool {
    sql_of(r) == "SELECT dataset, time_max FROM _ledger"
}

/// 字段概况请求（REQ-AMB-UI-SEARCH-V13-FIELD-PROFILE-REQUEST）。
pub fn is_profile(r: &Request) -> bool {
    sql_of(r).starts_with("SELECT * FROM _field_profile WHERE dataset = ")
}

/// 取值请求（REQ-AMB-UI-SEARCH-V13-VALUES-REQUEST）。
pub fn is_values(r: &Request) -> bool {
    sql_of(r).contains(", count(*) AS n__ FROM ")
}

/// 分布请求（REQ-AMB-UI-SEARCH-V13-HIST-REQUEST）。对账屏的汇总请求也以 `histogram(` 开头，但分的是 `window_start`。
pub fn is_histogram(r: &Request) -> bool {
    sql_of(r).starts_with("SELECT histogram(_timestamp, ")
}

/// 计数请求（REQ-AMB-UI-SEARCH-V13-TOTAL）。
pub fn is_count(r: &Request) -> bool {
    sql_of(r).starts_with("SELECT count(*) AS n")
}

/// 附属请求：数据集候选查询、分布请求、计数请求、字段概况请求与取值请求（REQ-AMB-UI-CONSOLE-V15-TERM）。
pub fn is_ancillary(r: &Request) -> bool {
    is_candidates(r) || is_histogram(r) || is_count(r) || is_profile(r) || is_values(r)
}

/// 台账请求（REQ-AMB-UI-GOVERNANCE-V12-LEDGER-QUERY）。
pub fn is_ledger(r: &Request) -> bool {
    sql_of(r) == "SELECT * FROM _ledger"
}

/// 对账屏的汇总请求（REQ-AMB-UI-GOVERNANCE-V12-RECON-QUERY）：对账屏的结果请求。
pub fn is_recon_summary(r: &Request) -> bool {
    sql_of(r).starts_with("SELECT histogram(window_start, ")
}

/// 对账屏的需留意请求（REQ-AMB-UI-GOVERNANCE-V12-RECON-QUERY；「只看需留意」时点开一天的明细请求也是这条 `sql`）。
pub fn is_recon_attention(r: &Request) -> bool {
    let sql = sql_of(r);
    sql.starts_with("SELECT * FROM _reconciliation WHERE dataset = ")
        && sql.ends_with(" AND verdict IN ('missing', 'duplicate', 'silent')")
}

/// 对账屏「全部」时点开一天的明细请求（REQ-AMB-UI-GOVERNANCE-V12-RECON-DAY-DETAIL）。
pub fn is_recon_detail(r: &Request) -> bool {
    let sql = sql_of(r);
    sql.starts_with("SELECT * FROM _reconciliation WHERE dataset = ")
        && sql.ends_with(" AND verdict != 'consistent'")
}

/// 对账屏的存在请求（REQ-AMB-UI-GOVERNANCE-V12-RECON-MISSING）：汇总结果为空时问台账有没有这个数据集。
pub fn is_recon_exists(r: &Request) -> bool {
    sql_of(r).starts_with("SELECT dataset FROM _ledger WHERE dataset = ")
}

/// 对账屏发出的请求：汇总请求、需留意请求、明细请求与存在请求。
pub fn is_recon(r: &Request) -> bool {
    is_recon_summary(r) || is_recon_attention(r) || is_recon_detail(r) || is_recon_exists(r)
}

/// 检索请求：附属请求、台账请求与对账请求以外的数据请求。
pub fn is_search(r: &Request) -> bool {
    r.method == "POST"
        && r.path() == "/api/default/_search"
        && !is_ancillary(r)
        && !is_ledger(r)
        && !is_recon(r)
}

/// 到此刻为止页面发出的数据请求（`POST /api/default/_search`）。
pub fn data_requests(b: &mut Browser) -> Vec<Request> {
    b.requests()
        .into_iter()
        .filter(|r| r.method == "POST" && r.path() == "/api/default/_search")
        .collect()
}

/// 到此刻为止满足 `pred` 的数据请求。
pub fn requests_where(b: &mut Browser, pred: impl Fn(&Request) -> bool) -> Vec<Request> {
    data_requests(b).into_iter().filter(|r| pred(r)).collect()
}

/// 等满足 `pred` 的数据请求累计达到 `n` 个（至多 [`WAIT`]），返回全部。
pub fn wait_requests(b: &mut Browser, n: usize, pred: impl Fn(&Request) -> bool) -> Vec<Request> {
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let rs = requests_where(b, &pred);
        if rs.len() >= n {
            return rs;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{WAIT:?} 内只发出 {} 个，要 {n} 个：{rs:?}",
            rs.len()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// 等打开页面时的数据集候选查询发出并收到应答（之后再数请求，不受它干扰）。
pub fn wait_candidates(b: &mut Browser) {
    let r = wait_requests(b, 1, is_candidates).remove(0);
    assert!(
        b.wait_finished(&r, WAIT),
        "数据集候选查询 {WAIT:?} 内未收到应答"
    );
}

// ---- 三屏 ----

/// 切到某屏（`search`、`ledger`、`recon`）。
pub fn screen(b: &mut Browser, id: &str) {
    b.click_sel(&format!("nav button[data-screen={id}]"));
}

/// 当前显示的屏。
pub fn shown_screen(b: &mut Browser) -> String {
    b.eval("[...document.querySelectorAll('main > section')].filter(s => !s.hidden).map(s => s.id).join(',')")
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

/// 某屏（前缀 `p`）的结果区不在等应答（显示了结果、出错或提示）。
pub fn settled_js(p: &str) -> String {
    format!(
        "(() => {{ const r = document.getElementById('{p}-result'); \
         return r !== null && r.getAttribute('aria-busy') !== 'true' && r.querySelector('.stale') === null \
         && r.innerText.trim() !== ''; }})()"
    )
}

/// 等某屏的结果区出结果或提示（至多 [`WAIT`]）。
pub fn wait_settled(b: &mut Browser, p: &str) {
    let ok = b.wait_until(&settled_js(p), WAIT);
    assert!(ok, "{p}-result：{}", b.text(&format!("{p}-result")));
}

/// 检索屏选定数据集（填入输入框，如同从候选中选定）：与当前数据集不同且不为空时，条件模式下界面立即发起检索
/// （REQ-AMB-UI-SEARCH-V13-AUTO-QUERY）。不等结果。
pub fn search_pick(b: &mut Browser, stream: &str) {
    b.fill("s-stream", stream);
}

/// 等检索请求累计达到 `n` 个，且检索屏的结果区不在等应答。
pub fn wait_searched(b: &mut Browser, n: usize) -> Vec<Request> {
    let rs = wait_requests(b, n, is_search);
    wait_settled(b, "s");
    rs
}

/// 点检索屏的「查询」：先等它可用，再点。前提条件：「查询」此刻可用。之前的某次检索可能得到 429（服务端的执行名额
/// 还被先前的查询占着，机器负载高时常见），检索屏随即进入倒计时，倒计时结束前「查询」不可用
/// （REQ-AMB-UI-CONSOLE-V15-ERR-429）；这时点它不发起检索，是条款规定的行为，不是要测的事。所以等它可用再点，
/// [`WAIT`] 内一直不可用时带上结果区的文字报失败。要断言「点了不可用的『查询』不发请求」的测试不用它，直接点。
pub fn click_query(b: &mut Browser) {
    let ok = b.wait_until(
        "document.getElementById('s-query')?.disabled === false",
        WAIT,
    );
    assert!(ok, "「查询」{WAIT:?} 内一直不可用：{}", b.text("s-result"));
    b.click("s-query");
}

/// 检索屏以条件模式查询 stream（不加条件），等结果区出结果：数据集没变时点「查询」，变了时选定它即查。
pub fn search_stream(b: &mut Browser, stream: &str) {
    screen(b, "search");
    let n = requests_where(b, is_search).len();
    if b.value("s-stream") == stream {
        click_query(b);
    } else {
        search_pick(b, stream);
    }
    wait_searched(b, n + 1);
}

/// 检索屏切到 SQL 模式、以 `sql` 查询，等结果区出结果。
pub fn search_sql(b: &mut Browser, sql: &str) {
    screen(b, "search");
    let n = requests_where(b, is_search).len();
    if !b.exists("#s-sql") {
        b.click("s-mode-sql");
    }
    b.fill("s-sql", sql);
    click_query(b);
    wait_searched(b, n + 1);
}

// ---- 对账屏 ----
//
// 元素：数据集输入框 `#r-dataset`（失焦、回车或从候选中选定即确定，确定后立即查）；时间范围控件 `#r-range`（同台账屏）；
// 「全部」`#r-all` 与「只看需留意」`#r-only`（`aria-pressed`）；汇总 `#r-summary`（「N 段需要留意」`#r-sum-lead`、时间窗总数
// `#r-sum-total`、各判定的时间窗数 `.summary__count[data-k=<判定>] .v`）；时间带 `#r-band` 的各分桶 `rect[data-t=<起点微秒>]`
// （含需留意时间窗的带类 `h`，提示文字在它的 `title` 子元素）；「判定的含义」`#r-legend` 与面板 `#r-legend-panel`；
// 汇总之下的滚动区 `.recon-body[data-attention=loading|ok|error|dropped]`；段 `#r-segments .seg-row[data-start][data-verdict]`
// （`aria-expanded`，各值带 `data-k`：`verdict`、`start`、`end`、`windows`、`should`、`have`、`diff`），点开的明细是紧随其后的
// `.seg-sub[data-start]`；需留意请求失败时的出错文字 `#r-segments-error`；逐日表 `#r-daily`：数据行 `tr.day[data-date]`
// （各格带 `data-k`），点开的明细 `tr.day-sub[data-date][data-state=loading|ok|error]`，合计行在 `tfoot`；逐分钟明细
// `table.minutes`：行 `tr[data-start]`，各格带 `data-k`（`window`、`verdict`、`ts_sent`、`ts_durable`、`diff`、`sent`、
// `sent_sources`、`received`、`durable`）。到检索屏的各跳转是 `button[data-jump=search]`。

/// 对账屏确定数据集 `d`（填入输入框后回车）：与当前数据集不同且不为空时界面立即发出汇总请求与需留意请求
/// （REQ-AMB-UI-GOVERNANCE-V12-RECON-INPUTS）。不等结果。
pub fn recon_dataset(b: &mut Browser, d: &str) {
    b.fill("r-dataset", d);
    b.press("r-dataset", "Enter");
    b.blur("r-dataset");
}

/// 等对账屏的结果区出结果或提示，且需留意请求已有着落（成功、失败或被中止）。
pub fn wait_recon(b: &mut Browser) {
    wait_settled(b, "r");
    let ok = b.wait_until(
        "(() => { const e = document.querySelector('#recon .recon-body'); \
         return e === null || e.dataset.attention !== 'loading'; })()",
        WAIT,
    );
    assert!(ok, "需留意请求 {WAIT:?} 内没有着落");
}

/// 做 `act`（它使对账屏发出一次汇总请求），等这次的汇总请求与需留意请求都收到应答、结果区出结果或提示。
pub fn recon_after(b: &mut Browser, act: impl FnOnce(&mut Browser)) {
    let n = requests_where(b, is_recon_summary).len();
    let m = requests_where(b, is_recon_attention).len();
    act(b);
    let summary = wait_requests(b, n + 1, is_recon_summary).pop().unwrap();
    let attention = wait_requests(b, m + 1, is_recon_attention).pop().unwrap();
    assert!(b.wait_finished(&summary, WAIT), "汇总请求未收到应答");
    assert!(b.wait_finished(&attention, WAIT), "需留意请求未收到应答");
    wait_recon(b);
}

/// 切到对账屏、以数据集 `d` 与此刻的时间范围（缺省 7 天）查询，等结果。
pub fn query_recon(b: &mut Browser, d: &str) {
    screen(b, "recon");
    recon_after(b, |b| recon_dataset(b, d));
}

/// 切到对账屏、先在「自定义」里填好起止（所选时区的本地时刻；还没有数据集，不发请求），再确定数据集 `d`，等结果。
pub fn query_recon_range(b: &mut Browser, d: &str, start: &str, end: &str) {
    screen(b, "recon");
    range_custom(b, "r", start, end);
    recon_after(b, |b| recon_dataset(b, d));
}

/// 汇总里的文字：`(「N 段需要留意」或 None, 时间窗总数, 六种判定各自的时间窗数（按 consistent、missing、duplicate、silent、
/// pending、undeterminable）)`。
pub fn recon_summary(b: &mut Browser) -> (Option<String>, String, Vec<String>) {
    let v = b.eval(
        "(() => { const s = document.getElementById('r-summary'); const t = (e) => e === null ? null : e.innerText.trim(); \
         return [t(s.querySelector('#r-sum-lead')), t(s.querySelector('#r-sum-total')), \
           ['consistent', 'missing', 'duplicate', 'silent', 'pending', 'undeterminable'] \
             .map(k => t(s.querySelector(`.summary__count[data-k=${k}] .v`)))]; })()",
    );
    (
        v[0].as_str().map(str::to_owned),
        v[1].as_str().unwrap().to_owned(),
        serde_json::from_value(v[2].clone()).unwrap(),
    )
}

/// 各段（按显示的先后）：每段是 `{start, verdict（判定的文字）, open, from, to, windows, should, have, diff, silent}`，`start` 为首个
/// 时间窗起点的微秒数（字符串），`from`、`to` 为起止处悬停可见的完整时刻，`silent` 为「停报的来源」一处的文字（没有时为 null，
/// REQ-AMB-UI-GOVERNANCE-V12-RECON-SEGMENTS）。
pub fn recon_segments(b: &mut Browser) -> Vec<Value> {
    let v = b.eval(
        "[...document.querySelectorAll('#r-segments .seg-row')].map(r => { \
           const t = (k) => r.querySelector(`[data-k=${k}]`).innerText.trim(); \
           const full = (k) => r.querySelector(`[data-k=${k}] [title]`).title; \
           return { start: r.dataset.start, verdict: t('verdict'), open: r.getAttribute('aria-expanded') === 'true', \
             from: full('start'), to: full('end'), windows: t('windows'), should: t('should'), have: t('have'), diff: t('diff'), \
             silent: r.querySelector('[data-k=silent]')?.innerText.trim() ?? null }; })",
    );
    v.as_array().unwrap().clone()
}

/// 点开首个时间窗起点为 `start` 的段（已点开时不动）。
pub fn recon_open_segment(b: &mut Browser, start: &str) {
    let sel = format!("#r-segments .seg-row[data-start='{start}']");
    if b.eval(&format!(
        "document.querySelector({}).getAttribute('aria-expanded')",
        json!(sel)
    )) != json!("true")
    {
        b.click_sel(&sel);
    }
    assert!(
        b.wait_until(
            &format!(
                "document.querySelector(\"#r-segments .seg-sub[data-start='{start}']\") !== null"
            ),
            WAIT
        ),
        "段 {start} 没有点开"
    );
}

/// 选择器 `scope` 之内逐分钟明细的各行：每行是各格 `data-k` 到文字的对象，另有 `start`（时间窗起点的微秒数，字符串）、
/// `full`（时间窗一格悬停可见的完整时刻）与 `silent`（判定之后「停报的来源」一处的文字，没有时为 null，
/// REQ-AMB-UI-GOVERNANCE-V12-RECON-MINUTES；`verdict` 只取判定的文字）。
pub fn recon_minutes(b: &mut Browser, scope: &str) -> Vec<Value> {
    let v = b.eval(&format!(
        "[...document.querySelectorAll({} + ' table.minutes tbody tr')].map(r => {{ \
           const o = {{ start: r.dataset.start, full: r.querySelector('[data-k=window] [title]')?.title ?? null, \
             silent: r.querySelector('[data-k=silent]')?.innerText.trim() ?? null }}; \
           for (const c of r.querySelectorAll('td[data-k]')) o[c.dataset.k] = [...c.childNodes] \
             .filter(n => !n.classList?.contains('silent')).map(n => n.innerText ?? n.textContent).join('').trim(); \
           return o; }})",
        json!(scope)
    ));
    v.as_array().unwrap().clone()
}

/// 逐分钟明细的两行表头：`(组名一行各格的文字（去掉空格）, 列头一行各格的文字)`。
pub fn recon_minutes_header(b: &mut Browser, scope: &str) -> (Vec<String>, Vec<String>) {
    let v = b.eval(&format!(
        "[...document.querySelector({} + ' table.minutes').tHead.rows].map(r => \
           [...r.cells].map(c => c.innerText.trim()).filter(t => t !== ''))",
        json!(scope)
    ));
    (
        serde_json::from_value(v[0].clone()).unwrap(),
        serde_json::from_value(v[1].clone()).unwrap(),
    )
}

/// 逐日表的各行（按显示的先后）：每行是各格 `data-k` 到文字的对象，另有 `day`（`YYYY-MM-DD`）。
pub fn recon_days(b: &mut Browser) -> Vec<Value> {
    let v = b.eval(
        "[...document.querySelectorAll('#r-daily tr.day')].map(r => { const o = { day: r.dataset.date }; \
           for (const c of r.querySelectorAll('td[data-k]')) o[c.dataset.k] = c.innerText.trim(); return o; })",
    );
    v.as_array().unwrap().clone()
}

/// 逐日表合计行各格 `data-k` 到文字的对象。
pub fn recon_day_totals(b: &mut Browser) -> Value {
    b.eval(
        "(() => { const o = {}; for (const c of document.querySelectorAll('#r-daily tfoot td[data-k]')) \
           o[c.dataset.k] = c.innerText.trim(); return o; })()",
    )
}

/// 点开逐日表中日期为 `day`（`YYYY-MM-DD`）的一行，等它的明细请求有着落；返回明细的状态（`ok` 或 `error`）。
pub fn recon_open_day(b: &mut Browser, day: &str) -> String {
    b.click_sel(&format!("#r-daily tr.day[data-date='{day}']"));
    let sub = format!("#r-daily tr.day-sub[data-date='{day}']");
    let ok = b.wait_until(
        &format!(
            "(() => {{ const e = document.querySelector({}); return e !== null && e.dataset.state !== 'loading'; }})()",
            json!(sub)
        ),
        WAIT,
    );
    assert!(ok, "{day} 的明细 {WAIT:?} 内没有着落");
    b.eval(&format!(
        "document.querySelector({}).dataset.state",
        json!(sub)
    ))
    .as_str()
    .unwrap()
    .to_owned()
}

/// 逐日表中日期为 `day` 的一行之下明细的选择器。
pub fn recon_day_sub(day: &str) -> String {
    format!("#r-daily tr.day-sub[data-date='{day}']")
}

/// 所选时区为 UTC 时微秒时刻所在的日期（`YYYY-MM-DD`）。
pub fn utc_day(us: i64) -> String {
    utc_text(us)[..10].to_owned()
}

/// 7 天的微秒数：台账屏缺省的快捷项。
pub const DAYS_7: i64 = 604_800_000_000;

/// 切到台账屏、点时间范围控件的「7 天」（台账屏没有「查询」，点快捷项即查），等这次台账请求收到应答、结果区出结果。
pub fn query_ledger(b: &mut Browser) {
    screen(b, "ledger");
    let n = requests_where(b, is_ledger).len();
    range_quick(b, "l", DAYS_7);
    let r = wait_requests(b, n + 1, is_ledger).pop().unwrap();
    assert!(b.wait_finished(&r, WAIT), "台账请求 {WAIT:?} 内未收到应答");
    wait_settled(b, "l");
}

/// 等台账屏显示时自动发出的台账请求（至今最后一个）收到应答、结果区出结果
/// （REQ-AMB-UI-GOVERNANCE-V12-LEDGER-QUERY；填口令后重发的那次同样算，REQ-AMB-UI-CONSOLE-V15-TOKEN-RETRY）。
pub fn wait_ledger_shown(b: &mut Browser) {
    let r = wait_requests(b, 1, is_ledger).pop().unwrap();
    assert!(b.wait_finished(&r, WAIT), "台账请求 {WAIT:?} 内未收到应答");
    wait_settled(b, "l");
}

/// 打开 `/ui`（台账屏）、填入访问口令，等带口令的台账请求出结果。
pub fn open_ledger(s: &Server) -> Browser {
    let mut b = open_with_token(s);
    wait_ledger_authorized(&mut b);
    b
}

/// 等带口令的台账请求（填口令后自动重发的那次）收到应答、结果区出结果。
pub fn wait_ledger_authorized(b: &mut Browser) {
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let rs = requests_where(b, |r| is_ledger(r) && r.header("Authorization").is_some());
        if let Some(r) = rs.last() {
            assert!(b.wait_finished(r, WAIT), "台账请求 {WAIT:?} 内未收到应答");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{WAIT:?} 内没有带口令的台账请求"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    wait_settled(b, "l");
}

// ---- 台账屏 ----

/// 数据集的完整名：`d` 不含 `/` 时为 `default/` 接它。
fn dataset_of(d: &str) -> String {
    if d.contains('/') {
        d.to_owned()
    } else {
        format!("default/{d}")
    }
}

/// 台账行（数据集 `d`，可写 stream 名或完整名）的选择器。行带 `data-dataset`（`dataset` 原样）。
pub fn ledger_row_sel(d: &str) -> String {
    format!(
        "#l-result tr.ledger-row[data-dataset={}]",
        json!(dataset_of(d))
    )
}

/// 台账行 `d` 中 `_ledger` 的列 `key`（如 `windows_missing`、`record_count`、`time_max`、`tier`、`retention`）那一格的文字。
pub fn ledger_cell(b: &mut Browser, d: &str, key: &str) -> String {
    let v = b.eval(&format!(
        "document.querySelector({})?.innerText ?? null",
        json!(format!("{} td[data-k={key}]", ledger_row_sel(d)))
    ));
    v.as_str()
        .unwrap_or_else(|| panic!("台账行 {d} 没有 {key} 一格"))
        .trim()
        .to_owned()
}

/// 台账行 `d` 数据集名旁的各标签的文字。
pub fn ledger_tags(b: &mut Browser, d: &str) -> Vec<String> {
    let v = b.eval(&format!(
        "[...document.querySelectorAll({})].map(t => t.innerText.trim())",
        json!(format!("{} td.name .tag", ledger_row_sel(d)))
    ));
    serde_json::from_value(v).unwrap()
}

/// 点台账行 `d` 行尾的跳转：`to` 为 `recon`（「对账」）或 `search`（「检索」）。两个跳转是只有图标的按钮，带 `data-jump`。
pub fn ledger_jump(b: &mut Browser, d: &str, to: &str) {
    let sel = format!("{} button[data-jump={to}]", ledger_row_sel(d));
    assert!(b.exists(&sel), "台账行 {d} 没有到 {to} 的跳转");
    b.click_sel(&sel);
}

/// 点开或收起台账行 `d`（点该行）。
pub fn ledger_toggle(b: &mut Browser, d: &str) {
    let sel = ledger_row_sel(d);
    assert!(b.exists(&sel), "台账没有 {d} 一行");
    b.click_sel(&sel);
}

/// 台账行 `d` 点开的明细里 `_ledger` 的列 `key`（`sources`、`ts_sources`、`silent_sources`、`pending_lake_record_count`、
/// `expires_at`、`status`、`reconciliation`）的值；没有点开时为 None。
pub fn ledger_detail(b: &mut Browser, d: &str, key: &str) -> Option<String> {
    let v = b.eval(&format!(
        "document.querySelector({})?.innerText ?? null",
        json!(format!(
            "#l-result tr.ledger-detail[data-dataset={}] dd[data-k={key}]",
            json!(dataset_of(d))
        ))
    ));
    v.as_str().map(|x| x.trim().to_owned())
}

/// 台账各数据行的数据集名，按显示的先后。
pub fn ledger_names(b: &mut Browser) -> Vec<String> {
    let v = b.eval(
        "[...document.querySelectorAll('#l-result tr.ledger-row .dataset-name')].map(e => e.innerText)",
    );
    serde_json::from_value(v).unwrap()
}

/// 切到台账屏，等带口令的台账请求（显示时自动发的，或填口令后重发的）出结果。
pub fn show_ledger(b: &mut Browser) {
    screen(b, "ledger");
    wait_ledger_authorized(b);
}

/// 结果区里表格的表头（各格文字，不含检索屏列头里「隐藏列」按钮的文字）：表头有几行时取最后一行（台账屏、对账屏在上一行另有组名），
/// 它与数据行逐格对应。列名因为有组名而写短了的列（对账屏的差值与按时间戳两组）以 `aria-label` 给出全名，这里取全名。
pub fn header(b: &mut Browser, p: &str) -> Vec<String> {
    let v = b.eval(&format!(
        "(() => {{ const t = document.querySelector('#{p}-result table'); if (t === null) return []; \
         const rows = t.tHead !== null && t.tHead.rows.length > 0 ? t.tHead.rows : t.rows; \
         const last = rows[rows.length - 1]; \
         return last === undefined ? [] : [...last.children].map(c => {{ let t = c.getAttribute('aria-label') ?? c.innerText; \
         const h = c.querySelector('.hide'); if (h !== null && t.endsWith(h.innerText)) t = t.slice(0, -h.innerText.length); \
         return t.trim(); }}); }})()"
    ));
    serde_json::from_value(v).unwrap()
}

/// 结果区表格中第一格为 `first` 的一行（各格文字）。
pub fn row(b: &mut Browser, p: &str, first: &str) -> Vec<String> {
    b.table(&format!("{p}-result"))
        .into_iter()
        .find(|r| r.first().map(String::as_str) == Some(first))
        .unwrap_or_else(|| panic!("{p}-result 没有 {first} 一行"))
}

/// 列头为 `name`（显示时刻的列另带「（<时区名>）」）的列的下标。整名比较：「条数」不会对上「首条数据时间」。
pub fn col(b: &mut Browser, p: &str, name: &str) -> usize {
    let h = header(b, p);
    let zoned = format!("{name}（");
    h.iter()
        .position(|c| c == name || c.starts_with(&zoned))
        .unwrap_or_else(|| panic!("{p}-result 没有「{name}」列：{h:?}"))
}

/// 三屏全部可见文字（含当前隐藏的屏）。
pub fn all_text(b: &mut Browser) -> String {
    b.eval("document.body.textContent")
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

// ---- 造数据 ----

/// 摄取一条 `_timestamp` 为 `us` 的记录（以 RFC 3339 字符串写入，不受数值单位推断影响）。
pub fn ingest_at(s: &Server, stream: &str, us: i64, fields: Value) {
    let mut rec = fields;
    rec["_timestamp"] = json!(super::gov::rfc3339(us));
    super::api::ingest_ok(s, stream, &json!([rec]).to_string());
}

/// 等 `sql` 在 `[start, end)` 中查到至少 `n` 行（摄取后到可见可能有延迟）。
pub fn wait_visible(s: &Server, sql: &str, range: (i64, i64), n: usize) {
    let (hits, ok) = super::api::poll(
        WAIT,
        || super::gov::query_ok(s, sql, range),
        |h| h.len() >= n,
    );
    assert!(ok, "{sql}：{hits:?}");
}

// ---- 停住查询 ----

/// 可放行暂停点的 `hold-all` 闸门（测试专用 feature `fault-injection`）：每个走到该步骤的查询都停住，
/// [`Gate::release`] 后一并放行。
pub struct Gate {
    step: &'static str,
    file: std::path::PathBuf,
}

impl Gate {
    pub fn new(fx: &Fixture, step: &'static str) -> Gate {
        let file = fx.root().join(format!("gate-{step}"));
        std::fs::write(&file, "hold-all").unwrap();
        Gate { step, file }
    }

    pub fn release(&self) {
        std::fs::write(&self.file, "go").unwrap();
    }

    /// 再次停住此后走到该步骤的查询（以 [`Gate::release`] 放开的闸门，场景中途「随后启用注入点」时用）。
    pub fn hold(&self) {
        std::fs::write(&self.file, "hold-all").unwrap();
    }

    /// 此刻停在该步骤的调用数。
    pub fn held(&self) -> usize {
        let mut held = self.file.clone().into_os_string();
        held.push(".held");
        std::fs::read_to_string(held)
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0)
    }

    /// 等停住的调用数达到 `n`（至多 [`WAIT`]）。
    pub fn wait_held(&self, n: usize) {
        let deadline = std::time::Instant::now() + WAIT;
        while self.held() < n {
            assert!(
                std::time::Instant::now() < deadline,
                "{WAIT:?} 内停在 {} 的调用只有 {} 个",
                self.step,
                self.held()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    pub fn env(&self) -> (String, String) {
        (
            "TESTBED_FAULT_GATES".into(),
            format!("{}={}", self.step, self.file.display()),
        )
    }
}

/// 以配置 `overrides` 与闸门 `gate` 起实例。
pub fn start_gated(fx: &Fixture, overrides: &[Kv], gate: &Gate) -> Server {
    let mut cmd = fx.serve(overrides);
    let (k, v) = gate.env();
    cmd.env(k, v);
    Server::start(cmd)
}

/// 页面中选择器 `selector` 选中的各元素的计算样式：实际可见的背景（自元素向上第一个不透明的背景色）、元素自身的前景色，
/// 以及元素全部后代的前景色与背景色。
pub fn cell_styles(b: &mut Browser, selector: &str) -> Vec<Value> {
    let v = b.eval(&format!(
        "[...document.querySelectorAll({})].map(c => {{ \
           const clear = (x) => x === 'transparent' || x === 'rgba(0, 0, 0, 0)'; \
           let bg = null; \
           for (let e = c; e && !bg; e = e.parentElement) {{ \
             const x = getComputedStyle(e).backgroundColor; if (!clear(x)) bg = x; }} \
           const inner = [...c.querySelectorAll('*')].map(d => {{ const s = getComputedStyle(d); \
             return s.color + ' ' + s.backgroundColor; }}); \
           return [getComputedStyle(c).color, bg, inner]; }})",
        json!(selector)
    ));
    v.as_array().unwrap().clone()
}

/// 选择器 `selector` 选中的第一个元素是不是用等宽字体：它的计算字体与令牌 `--font-family-mono` 的值相同（去掉引号与空白后比）。
pub fn is_mono(b: &mut Browser, selector: &str) -> bool {
    let v = b.eval(&format!(
        "(() => {{ const e = document.querySelector({sel}); if (e === null) return null; \
           const n = (x) => x.replace(/[\"'\\s]/g, ''); \
           const mono = getComputedStyle(document.documentElement).getPropertyValue('--font-family-mono'); \
           return n(getComputedStyle(e).fontFamily) === n(mono); }})()",
        sel = json!(selector)
    ));
    assert!(!v.is_null(), "页面里没有 {selector}");
    v == json!(true)
}

/// 选择器 `selector` 选中的第一个元素里文字的实际样式：取它里面第一段非空文字所在的元素（没有文字时取它自身），
/// 返回 `{color, weight, mark, bg}`——前景色、字重（数值）、文字前有没有标记（文字之前的图形元素，或带内容的 `::before`），
/// 以及实际可见的背景色（自该元素向上第一个不透明的背景色）。
pub fn text_style(b: &mut Browser, selector: &str) -> Value {
    let v = b.eval(&format!(
        "(() => {{ const c = document.querySelector({sel}); if (c === null) return null; \
           const w = document.createTreeWalker(c, NodeFilter.SHOW_TEXT); let e = c; \
           for (let n = w.nextNode(); n !== null; n = w.nextNode()) {{ \
             if (n.textContent.trim() !== '') {{ e = n.parentElement; break; }} }} \
           const clear = (x) => x === 'transparent' || x === 'rgba(0, 0, 0, 0)'; \
           let bg = null; \
           for (let x = e; x && !bg; x = x.parentElement) {{ \
             const y = getComputedStyle(x).backgroundColor; if (!clear(y)) bg = y; }} \
           const s = getComputedStyle(e); \
           const before = (x) => {{ const v = getComputedStyle(x, '::before').content; return v !== 'none' && v !== 'normal' && v !== '\"\"'; }}; \
           let mark = false; \
           for (let x = e; x !== null && c.contains(x) && !mark; x = x === c ? null : x.parentElement) {{ \
             mark = before(x); \
             for (let y = x.firstElementChild; y !== null && !mark; y = y.nextElementSibling) {{ \
               if (y.contains(w.currentNode)) break; if (y.matches('svg, img, i, .attn__mark') || before(y)) mark = true; }} }} \
           return {{ color: s.color, weight: Number(s.fontWeight), mark, bg }}; }})()",
        sel = json!(selector)
    ));
    assert!(!v.is_null(), "页面里没有 {selector}");
    v
}

/// `rgb(r, g, b)`（或 `rgba(…)`）写法的颜色是不是绿色或红色：按色相判，饱和度很低的灰色不算。
/// 强调色（琥珀，色相约 35°）与靛青都不算；界面出错文字的砖红算红色。
pub fn is_green_or_red(color: &str) -> bool {
    let nums: Vec<f64> = color
        .trim_start_matches("rgba(")
        .trim_start_matches("rgb(")
        .trim_end_matches(')')
        .split(',')
        .filter_map(|x| x.trim().parse().ok())
        .collect();
    assert!(nums.len() >= 3, "不认识的颜色写法：{color}");
    let (r, g, b) = (nums[0] / 255.0, nums[1] / 255.0, nums[2] / 255.0);
    let (max, min) = (r.max(g).max(b), r.min(g).min(b));
    let d = max - min;
    if d < 0.12 {
        return false;
    }
    let hue = if max == r {
        60.0 * ((g - b) / d).rem_euclid(6.0)
    } else if max == g {
        60.0 * ((b - r) / d + 2.0)
    } else {
        60.0 * ((r - g) / d + 4.0)
    };
    !(20.0..=340.0).contains(&hue) || (80.0..=170.0).contains(&hue)
}

/// UTC 微秒在 UTC 中的界面写法（`YYYY-MM-DD HH:MM:SS.ffffff`）。
pub fn utc_text(us: i64) -> String {
    super::gov::rfc3339(us)
        .replace('T', " ")
        .trim_end_matches('Z')
        .to_owned()
}

// ---------------------------------------------------------------------------
// 通用界面断言（不绑场景）：三屏各有一个 `ui_*_common_*` 测试调它。断言的是设计规范里对每个控件都成立的几条：
// 焦点可见、按钮有可访问名称、弹层按 Esc 关闭且焦点回到触发处、常用宽度下整页不横向滚动。
// ---------------------------------------------------------------------------

/// 当前屏与顶栏里看得见的元素的选择范围（隐藏的屏不算）。
const IN_VIEW: &str = "(e => e.closest('header.topbar') !== null || e.closest('main .screen:not([hidden])') !== null)";

/// 发一个真实的按键（经调试协议），浏览器因此进入「键盘操作」状态：此后程序设定的焦点也按 `:focus-visible` 画出。
fn real_key(b: &mut Browser, key: &str, code: &str, vk: i64) {
    for t in ["keyDown", "keyUp"] {
        b.call(
            "Input.dispatchKeyEvent",
            json!({"type": t, "key": key, "code": code, "windowsVirtualKeyCode": vk}),
        );
    }
}

/// 每个看得见的按钮（含 `role=button`、`tab`、`radio`、`menuitem`、`option` 以外的可点元素）都有可访问名称：
/// `aria-label`、`aria-labelledby` 所指的文字、自身的文字（含只给读屏的文字）或 `title`。
pub fn assert_buttons_named(b: &mut Browser) {
    let bad = b.eval(&format!(
        "(() => {{ const inView = {IN_VIEW}; \
         const name = e => (e.getAttribute('aria-label') ?? '').trim() \
           || (e.getAttribute('aria-labelledby') ?? '').split(/\\s+/).map(i => document.getElementById(i)?.textContent ?? '').join('').trim() \
           || (e.textContent ?? '').trim() || (e.getAttribute('title') ?? '').trim(); \
         return [...document.querySelectorAll('button, [role=button], [role=tab], [role=radio], [role=menuitem]')] \
           .filter(e => inView(e) && e.getClientRects().length > 0) \
           .filter(e => name(e) === '') \
           .map(e => e.outerHTML.slice(0, 160)); }})()"
    ));
    assert_eq!(bad, json!([]), "这些按钮没有可访问名称");
}

/// 每个看得见、可用 Tab 到达的控件在键盘聚焦时都有看得见的焦点样式：自身（或表格行的第一格）有 2 像素以上的轮廓线或
/// 阴影，或嵌在条件框里而条件框画出了焦点环。返回检查过的控件数。
pub fn assert_focus_visible(b: &mut Browser) -> usize {
    real_key(b, "Shift", "ShiftLeft", 16);
    let v = b.eval(&format!(
        "(() => {{ const inView = {IN_VIEW}; \
         const ring = e => {{ if (e === null) return false; const c = getComputedStyle(e); \
           return (c.outlineStyle !== 'none' && parseFloat(c.outlineWidth) >= 2 && c.outlineColor !== 'rgba(0, 0, 0, 0)') \
             || (c.boxShadow !== 'none' && c.boxShadow !== ''); }}; \
         const all = [...document.querySelectorAll('a[href], button, input, select, textarea, [tabindex]')] \
           .filter(e => inView(e) && e.getClientRects().length > 0 && !e.disabled && e.tabIndex >= 0); \
         const bad = []; \
         for (const e of all) {{ \
           e.focus({{ preventScroll: true }}); \
           if (document.activeElement !== e) continue; \
           const ok = e.matches(':focus-visible') && (ring(e) || ring(e.firstElementChild) || ring(e.closest('.query-box'))); \
           if (!ok) bad.push((e.id ? '#' + e.id + ' ' : '') + e.outerHTML.slice(0, 140)); \
         }} \
         document.activeElement?.blur(); \
         return {{ n: all.length, bad }}; }})()"
    ));
    assert_eq!(v["bad"], json!([]), "这些控件聚焦时看不出焦点");
    let n = v["n"].as_u64().unwrap_or(0) as usize;
    assert!(n > 0, "没有找到可聚焦的控件");
    // 聚焦时可能打开了提示与候选：按一次 Esc 收起
    real_key(b, "Escape", "Escape", 27);
    n
}

/// 点触发处打开弹层（触发处的 `aria-expanded` 变为 true），按 Esc：弹层关闭，焦点回到触发处。
/// `open` 为打开弹层要先点的各元素 id（如「关于」要先点问号再点菜单里的「关于」），最后一个之后检查 `trigger` 的状态。
pub fn assert_popover_escape(b: &mut Browser, trigger: &str, open: &[&str]) {
    real_key(b, "Shift", "ShiftLeft", 16);
    for id in open {
        assert!(
            b.wait_until(
                &format!("document.getElementById({}) !== null", json!(id)),
                WAIT
            ),
            "找不到 {id}"
        );
        b.eval(&format!(
            "(() => {{ const e = document.getElementById({}); e.focus(); e.click(); }})()",
            json!(id)
        ));
    }
    let expanded = format!(
        "document.getElementById({})?.getAttribute('aria-expanded')",
        json!(trigger)
    );
    assert!(
        b.wait_until(&format!("{expanded} === 'true'"), WAIT),
        "点 {open:?} 后 {trigger} 的弹层没有打开"
    );
    real_key(b, "Escape", "Escape", 27);
    assert!(
        b.wait_until(&format!("{expanded} === 'false'"), WAIT),
        "按 Esc 后 {trigger} 的弹层没有关闭"
    );
    assert_eq!(
        b.eval("document.activeElement?.id ?? null"),
        json!(trigger),
        "按 Esc 关闭 {trigger} 的弹层后焦点没有回到触发处"
    );
}

/// 1280、1440、2560 三个宽度下，整页都没有横向滚动（页面宽度不超过窗口宽度）。
pub fn assert_no_page_scroll_x(b: &mut Browser) {
    for w in [1280, 1440, 2560] {
        b.call(
            "Emulation.setDeviceMetricsOverride",
            json!({"width": w, "height": 900, "deviceScaleFactor": 1, "mobile": false}),
        );
        std::thread::sleep(Duration::from_millis(300));
        let v = b.eval(
            "[document.documentElement.scrollWidth, document.body.scrollWidth, window.innerWidth]",
        );
        let a: Vec<i64> = serde_json::from_value(v.clone()).unwrap();
        assert!(
            a[0] <= a[2] && a[1] <= a[2],
            "{w} 宽时整页横向溢出：[页面, 正文, 窗口] = {v}"
        );
    }
    b.call("Emulation.clearDeviceMetricsOverride", json!({}));
}

// ---- 说明提示（REQ-AMB-UI-CONSOLE-V15-EXPLAIN） ----

/// 选择器 `selector` 选中的带说明提示的元素此刻显示着的说明；没有显示时为 None。
pub fn explain_shown(b: &mut Browser, selector: &str) -> Option<String> {
    let v = b.eval(&format!(
        "(() => {{ const e = document.querySelector({}); const id = e?.getAttribute('aria-describedby'); \
         const t = id ? document.getElementById(id) : null; \
         return t !== null && !t.hidden && t.getClientRects().length > 0 ? t.textContent : null; }})()",
        json!(selector)
    ));
    v.as_str().map(str::to_owned)
}

/// 用键盘把焦点移到 `selector` 选中的元素上：显示一段非空的说明，它就是该元素的可访问描述；焦点移开后不再显示。
/// 返回说明的文字。
pub fn assert_explain_by_focus(b: &mut Browser, selector: &str) -> String {
    b.eval(&format!(
        "document.querySelector({}).focus()",
        json!(selector)
    ));
    assert!(
        b.wait_until(
            &format!(
                "document.activeElement === document.querySelector({})",
                json!(selector)
            ),
            WAIT
        ),
        "{selector} 拿不到焦点"
    );
    let mut text = None;
    for _ in 0..50 {
        text = explain_shown(b, selector);
        if text.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let text = text.unwrap_or_else(|| panic!("焦点移到 {selector} 上没有显示说明"));
    assert!(!text.trim().is_empty(), "{selector} 的说明是空的");
    assert_eq!(b.ax_description(selector), text, "{selector} 的可访问描述");
    b.eval(&format!(
        "document.querySelector({}).blur()",
        json!(selector)
    ));
    assert!(
        b.wait_until(
            &format!(
                "(() => {{ const e = document.querySelector({}); \
                 return document.getElementById(e.getAttribute('aria-describedby')).hidden; }})()",
                json!(selector)
            ),
            WAIT
        ),
        "焦点移开后 {selector} 的说明仍在"
    );
    text
}

// ---- 查询栏的版面（防退化，不绑场景） ----

/// 1280、1440、2560 三个宽度下，查询栏 `bar`（选择器）里最右边的控件右缘与内容区（`main` 的内容框）右缘相差不超过
/// 4 像素；查询栏里没有常驻的空白控件位（已用秒数与「取消」不在查询栏里，没有占位而什么也不显示的元素）。
pub fn assert_bar_flush_right(b: &mut Browser, bar: &str) {
    bar_layout(b, bar, true);
}

/// 同 [`assert_bar_flush_right`]，但不要求最右边的控件贴着内容区右缘（台账屏与对账屏的查询栏右边是出处文字）。
pub fn assert_bar_no_blank(b: &mut Browser, bar: &str) {
    bar_layout(b, bar, false);
}

fn bar_layout(b: &mut Browser, bar: &str, flush: bool) {
    for w in [1280, 1440, 2560] {
        b.call(
            "Emulation.setDeviceMetricsOverride",
            json!({"width": w, "height": 900, "deviceScaleFactor": 1, "mobile": false}),
        );
        std::thread::sleep(Duration::from_millis(300));
        let v = b.eval(&format!(
            "(() => {{ const bar = document.querySelector({bar}); \
             const main = document.querySelector('main'); const cs = getComputedStyle(main); \
             const edge = main.getBoundingClientRect().right - parseFloat(cs.paddingRight); \
             const ctl = [...bar.querySelectorAll('button, input, textarea')].filter(e => e.getClientRects().length > 0 \
               && getComputedStyle(e).visibility !== 'hidden' && !e.closest('.pop, [role=listbox], [role=tooltip]')); \
             const right = Math.max(...ctl.map(e => e.getBoundingClientRect().right)); \
             const blank = [...bar.querySelectorAll('*')].filter(e => {{ const r = e.getBoundingClientRect(); \
               return r.width >= 24 && r.height > 0 && e.innerText.trim() === '' && e.querySelector('button, input, textarea, svg, select') === null \
               && !['BUTTON', 'INPUT', 'TEXTAREA', 'SVG', 'svg', 'PRE'].includes(e.tagName) && !e.closest('button, .pop'); }}) \
               .map(e => e.tagName + '.' + e.className); \
             return {{ edge, right, slow: bar.querySelector('.slow-inline') !== null, blank }}; }})()",
            bar = json!(bar)
        ));
        if flush {
            let edge = v["edge"].as_f64().unwrap();
            let right = v["right"].as_f64().unwrap();
            assert!(
                (edge - right).abs() <= 4.0,
                "{w} 宽时 {bar} 最右边的控件右缘 {right} 与内容区右缘 {edge} 相差超过 4 像素"
            );
        }
        assert_eq!(
            v["slow"],
            json!(false),
            "{w} 宽时 {bar} 里有已用秒数与「取消」的位置"
        );
        assert_eq!(v["blank"], json!([]), "{w} 宽时 {bar} 里有常驻的空白控件位");
    }
    b.call("Emulation.clearDeviceMetricsOverride", json!({}));
}

// ---- 浮层、主按钮、图标按钮、按钮消失后的焦点（设计规范第 9 节：样式检查管不到的几类回退） ----

/// `rgb(…)`／`rgba(…)` 写法的颜色是不是不透明的。
fn opaque(color: &str) -> bool {
    if color.starts_with("rgb(") {
        return true;
    }
    color.starts_with("rgba(")
        && color
            .trim_end_matches(')')
            .rsplit(',')
            .next()
            .and_then(|a| a.trim().parse::<f64>().ok())
            .is_some_and(|a| a >= 1.0)
}

/// 浮层不透明：选择器 `selector` 选中的、看得见的每个元素（弹层、下拉、输入提示、分布图提示、已用秒数）的背景色不透明，
/// 盖在表格上也读得清。至少要有一个看得见的。
pub fn assert_opaque(b: &mut Browser, selector: &str) {
    let v = b.eval(&format!(
        "[...document.querySelectorAll({})] \
           .filter(e => e.getClientRects().length > 0 && getComputedStyle(e).visibility !== 'hidden') \
           .map(e => [(e.id ? '#' + e.id : e.tagName + '.' + e.className), getComputedStyle(e).backgroundColor])",
        json!(selector)
    ));
    let a = v.as_array().cloned().unwrap_or_default();
    assert!(!a.is_empty(), "页面里没有看得见的 {selector}");
    for x in a {
        let c = x[1].as_str().unwrap_or_default();
        assert!(opaque(c), "浮层 {} 的背景不是不透明的：{c}", x[0]);
    }
}

/// 主按钮（`.ui-button--primary`）的计算字重是 600：看得见的每一个。返回检查过的个数。
pub fn assert_primary_weight(b: &mut Browser) -> usize {
    let v = b.eval(&format!(
        "(() => {{ const inView = {IN_VIEW}; \
         return [...document.querySelectorAll('.ui-button--primary')] \
           .filter(e => inView(e) && e.getClientRects().length > 0) \
           .map(e => [(e.id ? '#' + e.id : e.outerHTML.slice(0, 80)), Number(getComputedStyle(e).fontWeight)]); }})()"
    ));
    let a = v.as_array().cloned().unwrap_or_default();
    for x in &a {
        assert_eq!(x[1], json!(600), "主按钮 {} 的字重", x[0]);
    }
    a.len()
}

/// 每个看得见的、只有图标的按钮（没有文字的 `button`）都有非空的 `data-tip` 悬停提示：原生 `title` 在键盘聚焦时
/// 不显示，不能代替。返回检查过的个数。
pub fn assert_icon_buttons_tipped(b: &mut Browser) -> usize {
    let v = b.eval(&format!(
        "(() => {{ const inView = {IN_VIEW}; \
         const all = [...document.querySelectorAll('button')] \
           .filter(e => (inView(e) || e.closest('.pop') !== null) && e.getClientRects().length > 0 \
             && (e.textContent ?? '').trim() === ''); \
         return {{ n: all.length, bad: all.filter(e => (e.getAttribute('data-tip') ?? '').trim() === '') \
           .map(e => (e.id ? '#' + e.id + ' ' : '') + e.outerHTML.slice(0, 140)) }}; }})()"
    ));
    assert_eq!(v["bad"], json!([]), "这些只有图标的按钮没有 data-tip");
    v["n"].as_u64().unwrap_or(0) as usize
}

/// 点一个点了就消失的按钮（先聚焦再点，同指针点按）：等它从页面上消失，焦点不得掉到页面最外层（设计规范第 4.13 节）。
/// 返回焦点所在元素的 id（没有 id 时为标签名与样式类）。
pub fn click_vanish(b: &mut Browser, selector: &str) -> String {
    let found = b.eval(&format!(
        "(() => {{ const e = document.querySelector({}); if (e === null) return false; \
           window.__vanish = e; e.focus(); e.click(); return true; }})()",
        json!(selector)
    ));
    assert_eq!(found, json!(true), "页面里没有 {selector}");
    assert!(
        b.wait_until(
            "!window.__vanish.isConnected || window.__vanish.getClientRects().length === 0",
            WAIT
        ),
        "点了 {selector} 后它没有消失"
    );
    // 焦点在按钮消失后的下一帧落定
    std::thread::sleep(Duration::from_millis(300));
    let v = b.eval(
        "(() => { const a = document.activeElement; \
           return a === null || a === document.body || a === document.documentElement ? null \
             : (a.id ? a.id : a.tagName + '.' + a.className); })()",
    );
    assert!(
        !v.is_null(),
        "点了 {selector}、它消失以后焦点掉到了页面最外层"
    );
    v.as_str().unwrap_or_default().to_owned()
}
