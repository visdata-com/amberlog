//! REQ-AMB-UI-SEARCH-V13 的系统测试：以子进程启动 `amberlog`（`auth.enabled` 为缺省的
//! true），以无头浏览器（`common::browser`）打开检索屏的屏地址 `/ui/search` 操作检索屏（`/ui` 显示的是台账屏，
//! REQ-AMB-UI-CONSOLE-V15-SCREENS）。对象存储用 `file://` 临时目录。
//! 条件模式下一改就查（REQ-AMB-UI-SEARCH-V13-AUTO-QUERY）：选定数据集、点快捷项、「应用」、加入或删除条件都立即发起检索，
//! 所以各测试先设好时间范围、再选定数据集，按检索请求的先后取所要的那一个。
//! 三屏共用的元素 id 见 `common::ui` 的文件头；检索屏另用：`#s-cond-input`（条件框的输入）、`#s-conds .chip`（胶囊）、
//! `#s-hints li`（输入提示，`li.text` 为全文项）、`#s-cond-error`（条件框旁的提示）、`#s-confirm-discard` 与 `#s-confirm-stay`（切回条件的确认）、
//! `#s-staged`（「查询」旁的未生效标记）、`#s-stale`（已过时的标记）、`#s-narrow`（收窄的说明，「恢复」为 `#s-narrow-undo`）、
//! `#s-limit`（全文范围超限的说明）、`#s-sql-note`（SQL 模式长范围全文的提示）、`#s-head`（结果头）、`#s-total`（总条数）、
//! `#s-page-count`（SQL 模式结果的本页行数）、`#s-prov`（出处）、`#s-zoom-back`（「回到上一个时间范围」）、
//! `#s-rows`（本页行范围，夹在两个翻页按钮中间）、`#s-info-toggle` 与 `#s-info`（耗时与扫描量的入口与内容）、
//! `#s-hist-toggle`（分布图开关）、`#s-hist`（分布图区）、`#s-hist .hbar`（柱，`data-start` 为分桶起点）、
//! `#s-hist-tooltip`（柱的提示浮层，起点在 `.hist-tooltip__start`）、`#s-per-bar`（「每柱 <间隔>」）、`#s-sort`（`_timestamp` 列头）、
//! `th[data-col] .col-remove`（移出这一列）、`#s-prev`、`#s-next`、`#s-streams option`（数据集候选）、`#s-empty-hint`（空结果的出路）。
//! 时间范围控件 `#s-range` 与弹层 `#s-range-panel`（更多范围 `#s-range-more`）见 `common::ui`。
//! 分布请求、计数请求按请求体 `sql` 的开头区分（`common::ui::is_histogram`、`is_count`），字段概况请求按 `sql` 含 `_field_profile`
//! 区分（`common::ui::is_profile`），由台架以 `Fetch.fulfillRequest` 改答（`answer_where`）。场景用到晚于接收时刻的记录时以
//! `ingest.max_future` 放宽摄取的时间窗。
//! 字段栏与取值提示一组在「fields」分区，其后依次为单条详情「detail」、上下文浏览「context」与本地查询历史「history」分区。

mod common;

use std::time::Duration;

use common::api::{HOUR_US, MINUTE_US, ingest_ok, now_us};
use common::browser::{Browser, Request};
use common::gov::query_ok;
use common::ui::*;
use common::{Kv, Server, TOKEN};
use serde_json::{Value, json};

/// 摄取时间窗放到很远，2026-10-30 等未来时刻的记录也能写入。
const FUTURE: Kv = ("ingest.max_future", Some("\"3000000d\""));

/// 2026-10-30T08:00:00Z。
const T0830: i64 = 1_793_347_200_000_000;

const LIMIT_TEXT: &str = "含全文检索时，时间范围最多 7 天。可以先用字段条件缩小，或分段查询";
const SQL_NOTE: &str = "含全文检索的长范围查询会扫描范围内的全部文本字段，可能很慢";
const BUSY: &str = "服务繁忙：同时执行的查询已满";

// ---------------------------------------------------------------------------
// 部件
// ---------------------------------------------------------------------------

/// 以时区 `tz` 打开检索屏的屏地址 `/ui/search`、填口令，等数据集候选查询（填口令后重发的那次）收到应答。
fn open_in(s: &Server, tz: &str, setup: impl FnOnce(&mut Browser)) -> Browser {
    let mut b = open_search_with(s, |b| {
        b.set_timezone(tz);
        setup(b);
    });
    // 先等打开页面时的候选查询（不带口令）收到应答，再填口令：页面加载完时组件可能还没发出它
    let first = wait_requests(&mut b, 1, is_candidates).remove(0);
    assert!(b.wait_finished(&first, WAIT), "数据集候选查询未收到应答");
    fill_token(&mut b, TOKEN);
    let second = wait_requests(&mut b, 2, is_candidates).remove(1);
    assert!(b.wait_finished(&second, WAIT), "数据集候选查询未收到应答");
    b
}

/// 在条件框输入一段文字并回车。
fn add(b: &mut Browser, text: &str) {
    b.fill("s-cond-input", text);
    b.press("s-cond-input", "Enter");
    // 等输入框清空：条件已加入
    assert!(
        b.wait_until("document.getElementById('s-cond-input').value === ''", WAIT),
        "条件 {text} 未加入"
    );
}

/// 在条件框加入一个条件（只暂存，REQ-AMB-UI-SEARCH-V13-STAGED）再点「查询」，等这次检索的结果，返回它的检索请求。
fn add_query(b: &mut Browser, text: &str) -> Request {
    add(b, text);
    searched_by(b, click_query)
}

/// 切到 SQL 模式，返回 SQL 文本。
fn to_sql(b: &mut Browser) -> String {
    b.click("s-mode-sql");
    assert!(
        b.wait_until("document.getElementById('s-sql') !== null", WAIT),
        "未切到 SQL 模式"
    );
    b.value("s-sql")
}

/// 胶囊的文字（条件一经加入即生效，没有未生效的胶囊；第二项恒为 false，留着与旧断言同形）。
fn chips(b: &mut Browser) -> Vec<(String, bool)> {
    let v = b.eval(
        "[...document.querySelectorAll('#s-conds .chip')].map(c => \
         [c.querySelector('.chip-text').innerText, false])",
    );
    serde_json::from_value(v).unwrap()
}

/// 点胶囊 `text` 的删除。
fn remove_chip(b: &mut Browser, text: &str) {
    b.eval(&format!(
        "[...document.querySelectorAll('#s-conds .chip')].find(c => c.querySelector('.chip-text').innerText === {})\
         .querySelector('.chip-remove').click()",
        json!(text)
    ));
}

/// 数据集候选。
fn candidates(b: &mut Browser) -> Vec<String> {
    let v = b.eval("[...document.querySelectorAll('#s-streams option')].map(o => o.value)");
    serde_json::from_value(v).unwrap()
}

fn query_of(r: &Request) -> Value {
    r.json()["query"].clone()
}

fn range_of(r: &Request) -> (i64, i64) {
    let q = query_of(r);
    (
        q["start_time"].as_i64().unwrap(),
        q["end_time"].as_i64().unwrap(),
    )
}

/// 先在时间范围弹层填起止并「应用」（还没有选数据集时不查；按所选时区的本地时刻），再选定数据集：界面随即以这段时间
/// 发起检索。等这次检索的结果。
fn fill_range(b: &mut Browser, stream: &str, start: &str, end: &str) {
    screen(b, "search");
    let n = requests_where(b, is_search).len();
    let changed = b.value("s-stream") != stream;
    search_range(b, start, end);
    if changed {
        search_pick(b, stream);
    }
    wait_searched(b, n + 1);
}

/// 点「查询」，等这次检索的结果。
fn query(b: &mut Browser) {
    let n = requests_where(b, is_search).len();
    click_query(b);
    wait_searched(b, n + 1);
}

/// 最后一个满足 `pred` 的数据请求。
fn last_where(b: &mut Browser, pred: impl Fn(&Request) -> bool) -> Request {
    requests_where(b, pred).pop().expect("没有这样的请求")
}

/// 做 `act`（它使界面发起一次检索），等这次检索的结果，返回它的检索请求。
fn searched_by(b: &mut Browser, act: impl FnOnce(&mut Browser)) -> Request {
    let n = requests_where(b, is_search).len();
    act(b);
    wait_searched(b, n + 1).remove(n)
}

/// 选定数据集 `stream`（条件模式下立即发起检索），等结果。
fn pick(b: &mut Browser, stream: &str) -> Request {
    screen(b, "search");
    searched_by(b, |b| search_pick(b, stream))
}

/// 时间范围控件中带选中状态的各项（快捷项为 `data-us`，「自定义」为 `custom`）。
fn pressed_range(b: &mut Browser) -> Vec<String> {
    let v = b.eval(
        "[...document.querySelectorAll('#s-range button[aria-pressed=true]')].map(e => e.dataset.us ?? 'custom')",
    );
    serde_json::from_value(v).unwrap()
}

/// 检索屏没有发出新的检索请求（等 `ms` 毫秒再数）。
fn no_new_search(b: &mut Browser, n: usize, ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
    let rs = requests_where(b, is_search);
    assert_eq!(
        rs.len(),
        n,
        "发出了检索请求：{:?}",
        rs.iter().skip(n).map(sql_of).collect::<Vec<_>>()
    );
}

fn disabled(b: &mut Browser, id: &str) -> bool {
    b.eval(&format!("document.getElementById({}).disabled", json!(id))) == json!(true)
}

/// 分布图的柱：分桶起点与悬停文字。
fn bars(b: &mut Browser) -> Vec<(String, String)> {
    let v = b.eval(
        "[...document.querySelectorAll('#s-hist .hbar')].map(e => [e.dataset.start, e.getAttribute('aria-label')])",
    );
    serde_json::from_value(v).unwrap()
}

/// 等分布图画出 `n` 根柱。
fn wait_bars(b: &mut Browser, n: usize) {
    let ok = b.wait_until(
        &format!("document.querySelectorAll('#s-hist .hbar').length === {n}"),
        WAIT,
    );
    assert!(ok, "分布图：{:?}；图区：{}", bars(b), b.text("search"));
}

/// 结果表的列名（`th` 的 `data-col`）。
fn columns(b: &mut Browser) -> Vec<String> {
    let v = b.eval("[...document.querySelectorAll('#s-result th')].map(t => t.dataset.col)");
    serde_json::from_value(v).unwrap()
}

/// 结果表的行数。
fn row_count(b: &mut Browser) -> usize {
    b.eval("document.querySelectorAll('#s-result tbody tr').length")
        .as_u64()
        .unwrap() as usize
}

/// 以 HTTP `status` 与 `reason` 的错误信封改答满足 `pred` 的请求。
fn answer_error(b: &mut Browser, pred: fn(&Request) -> bool, status: u16, reason: &str) {
    let envelope =
        json!({"code": status, "reason": reason, "message": format!("injected {reason}")});
    b.answer_where(
        // 打开页面的 GET /ui 没有请求体，只判断数据请求
        move |r| r.method == "POST" && pred(r),
        status,
        &[("Content-Type", "application/json")],
        &envelope.to_string(),
    );
}

/// 摄取一条记录到 `stream`（接收时刻），等它可查。
fn ingest_now(s: &Server, stream: &str, record: Value) {
    ingest_ok(s, stream, &json!([record]).to_string());
    let now = now_us();
    wait_visible(
        s,
        &format!("SELECT * FROM \"{stream}\""),
        (now - HOUR_US, now + MINUTE_US),
        1,
    );
}

/// 「分布图画出全部分桶」的数据：stream `app` 中 08:15:10、08:15:20、08:15:30 与 08:40:00（2026-10-30，UTC）四条。
fn draw_data(s: &Server) {
    for us in [
        T0830 + 15 * MINUTE_US + 10_000_000,
        T0830 + 15 * MINUTE_US + 20_000_000,
        T0830 + 15 * MINUTE_US + 30_000_000,
        T0830 + 40 * MINUTE_US,
    ] {
        ingest_at(s, "app", us, json!({"k": "v"}));
    }
    wait_visible(s, "SELECT * FROM \"app\"", (T0830, T0830 + HOUR_US), 4);
}

/// 场景「分布图画出全部分桶」：UTC，`app` 在 2026-10-30 08:00～09:00 查询，分布图画完。
fn drawn(s: &Server) -> Browser {
    draw_data(s);
    let mut b = open_in(s, "UTC", |_| {});
    fill_range(&mut b, "app", "2026-10-30 08:00", "2026-10-30 09:00");
    wait_bars(&mut b, 60);
    b
}

// ---------------------------------------------------------------------------
// dataset-range — 数据集与时间范围
// ---------------------------------------------------------------------------

#[test]
fn ui_search_dataset_query_on_open() {
    let (_fx, s) = start(&[("auth.enabled", Some("false"))]);
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    ingest_ok(&s, "web", r#"[{"a":1}]"#);
    let now = now_us();
    wait_visible(
        &s,
        "SELECT dataset FROM _ledger",
        (now - MINUTE_US, now + MINUTE_US),
        2,
    );
    let mut b = open_search(&s);
    std::thread::sleep(Duration::from_secs(5));
    let rs = data_requests(&mut b);
    assert_eq!(rs.len(), 1, "{rs:?}");
    let q = query_of(&rs[0]);
    assert_eq!(q["sql"], "SELECT dataset, time_max FROM _ledger");
    assert_eq!(q["size"], 10000);
    let (start, end) = range_of(&rs[0]);
    assert_eq!(end - start, 60_000_000);
    let c = candidates(&mut b);
    assert!(
        c.contains(&"app".into()) && c.contains(&"web".into()),
        "{c:?}"
    );
}

#[test]
fn ui_search_dataset_manual() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    assert!(!candidates(&mut b).contains(&"late".into()));
    screen(&mut b, "search");
    type_dataset(&mut b, "late");
    assert!(
        requests_where(&mut b, is_search).is_empty(),
        "逐字输入时发起了检索"
    );
    b.press("s-stream", "Enter");
    let r = wait_requests(&mut b, 1, is_search).remove(0);
    assert_eq!(sql_of(&r), "SELECT * FROM \"late\"");
}

/// 在数据集输入框逐字输入 `text`（`input` 事件带 `inputType`，不算从候选中选定），不回车。
fn type_dataset(b: &mut Browser, text: &str) {
    b.eval(&format!(
        "(() => {{ const e = document.getElementById('s-stream'); e.focus(); e.value = {}; \
         e.dispatchEvent(new InputEvent('input', {{bubbles: true, inputType: 'insertText'}})); }})()",
        json!(text)
    ));
}

/// 数据集输入框分两块：输入区按框里的文字筛选候选，右侧的下拉按钮列出完整的候选、再点一次收起（布局属
/// REQ-AMB-UI-CONSOLE-V15-FREEDOM 的自由范围，这个测试不绑场景）。
#[test]
fn ui_search_dataset_toggle_full_list() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    ingest_ok(&s, "web", r#"[{"a":1}]"#);
    let now = now_us();
    wait_visible(
        &s,
        "SELECT dataset FROM _ledger",
        (now - MINUTE_US, now + MINUTE_US),
        2,
    );
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    let listed = |b: &mut Browser| -> Vec<String> {
        serde_json::from_value(b.eval(
            "[...document.querySelectorAll('#s-stream-listbox [role=option]')].map(o => o.innerText.trim())",
        ))
        .unwrap()
    };
    type_dataset(&mut b, "ap");
    assert!(b.wait_until("document.getElementById('s-stream-listbox') !== null", WAIT));
    assert_eq!(listed(&mut b), vec!["app".to_owned()]);
    let label = b.eval("document.getElementById('s-stream-toggle').getAttribute('aria-label')");
    assert!(
        !label.as_str().unwrap_or_default().is_empty(),
        "下拉按钮没有可访问名称"
    );
    b.click("s-stream-toggle");
    assert!(b.wait_until(
        "document.querySelectorAll('#s-stream-listbox [role=option]').length >= 2",
        WAIT
    ));
    let all = listed(&mut b);
    assert!(
        all.contains(&"app".into()) && all.contains(&"web".into()),
        "{all:?}"
    );
    assert_eq!(
        b.eval("document.getElementById('s-stream-toggle').getAttribute('aria-expanded')"),
        json!("true")
    );
    assert_eq!(b.value("s-stream"), "ap", "打开完整列表改了框里的文字");
    b.click("s-stream-toggle");
    assert!(
        b.wait_until("document.getElementById('s-stream-listbox') === null", WAIT),
        "再点一次没有收起"
    );
    assert!(
        requests_where(&mut b, is_search).is_empty(),
        "开合候选列表发起了检索"
    );
}

#[test]
fn ui_search_dataset_401_retry() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"a": 1}));
    let mut b = open_search(&s);
    let first = wait_requests(&mut b, 1, is_candidates).remove(0);
    assert!(b.wait_finished(&first, WAIT));
    assert!(
        b.wait_until(
            "document.getElementById('token').classList.contains('invalid')",
            WAIT
        ),
        "口令框未标出"
    );
    // 结果区没有出错文字（DATASET-FAIL）
    assert!(
        !b.exists("#s-result .notice--error"),
        "{}",
        b.text("s-result")
    );
    fill_token(&mut b, TOKEN);
    wait_requests(&mut b, 2, is_candidates);
    assert!(
        b.wait_until(
            "[...document.querySelectorAll('#s-streams option')].some(o => o.value === 'app')",
            WAIT
        ),
        "候选：{:?}",
        candidates(&mut b)
    );
}

#[test]
fn ui_search_dataset_from_ledger() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"a": 1}));
    let mut b = open_in(&s, "UTC", |_| {});
    assert!(!candidates(&mut b).contains(&"fresh".into()));
    ingest_now(&s, "fresh", json!({"a": 1}));
    let now = now_us();
    let (_, ok) = common::api::poll(
        WAIT,
        || {
            query_ok(
                &s,
                "SELECT dataset FROM _ledger WHERE dataset = 'default/fresh'",
                (now - MINUTE_US, now + MINUTE_US),
            )
        },
        |h| !h.is_empty(),
    );
    assert!(ok, "台账没有 default/fresh");
    query_ledger(&mut b);
    screen(&mut b, "search");
    let c = candidates(&mut b);
    assert!(c.contains(&"fresh".into()), "{c:?}");
}

#[test]
fn ui_search_default_range() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    let before = now_us();
    search_pick(&mut b, "app");
    let r = wait_requests(&mut b, 1, is_search).remove(0);
    let after = now_us();
    let (start, end) = range_of(&r);
    assert!(
        before - 1000 <= end && end <= after + 1000,
        "{before} ≤ {end} ≤ {after}"
    );
    assert_eq!(end - start, 3_600_000_000);
    assert_eq!(pressed_range(&mut b), vec![HOUR_US.to_string()]);
}

#[test]
fn ui_search_range_control() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    let inline: Vec<String> = serde_json::from_value(b.eval(
        "[...document.querySelectorAll('#s-range > button')].map(e => e.dataset.us ?? (e.id === 's-range-custom' ? 'custom' : '?'))",
    ))
    .unwrap();
    let want: Vec<String> = [15 * MINUTE_US, HOUR_US, 24 * HOUR_US, 7 * 24 * HOUR_US]
        .iter()
        .map(|u| u.to_string())
        .chain(["custom".to_owned()])
        .collect();
    assert_eq!(inline, want);
    assert_eq!(pressed_range(&mut b), vec![HOUR_US.to_string()]);
    let t0 = now_us();
    let r = searched_by(&mut b, |b| search_quick(b, 15 * MINUTE_US));
    let t1 = now_us();
    let (start, end) = range_of(&r);
    assert!(t0 - 1000 <= end && end <= t1 + 1000, "{t0} ≤ {end} ≤ {t1}");
    assert_eq!(end - start, 900_000_000);
    assert_eq!(pressed_range(&mut b), vec![(15 * MINUTE_US).to_string()]);
    // 再点一次已选中的「15 分钟」：照样发起检索
    searched_by(&mut b, |b| search_quick(b, 15 * MINUTE_US));
}

#[test]
fn ui_search_range_custom_apply() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "Asia/Shanghai", |_| {});
    pick(&mut b, "app");
    let n = data_requests(&mut b).len();
    open_search_absolute(&mut b);
    b.fill("s-range-start", "2026-10-16 08:00");
    b.fill("s-range-end", "2026-10-16 09:00");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), n, "点「应用」之前发出了请求");
    let r = searched_by(&mut b, |b| b.click("s-range-apply"));
    assert!(!b.exists("#s-range-panel"), "弹层没有关闭");
    assert_eq!(range_of(&r), (1_792_108_800_000_000, 1_792_112_400_000_000));
    assert_eq!(pressed_range(&mut b), vec!["custom".to_owned()]);
}

#[test]
fn ui_search_range_more() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    open_search_absolute(&mut b);
    let more: Vec<(String, String)> = serde_json::from_value(b.eval(
        "[...document.querySelectorAll('#s-range-more button')].map(e => [e.innerText.trim(), e.dataset.us])",
    ))
    .unwrap();
    assert_eq!(
        more,
        vec![
            ("6 小时".to_owned(), (6 * HOUR_US).to_string()),
            ("30 天".to_owned(), (720 * HOUR_US).to_string())
        ]
    );
    let t0 = now_us();
    let r = searched_by(&mut b, |b| {
        b.click_sel(&format!("#s-range-more button[data-us='{}']", 6 * HOUR_US))
    });
    let t1 = now_us();
    assert!(!b.exists("#s-range-panel"), "弹层没有关闭");
    let (start, end) = range_of(&r);
    assert!(t0 - 1000 <= end && end <= t1 + 1000, "{t0} ≤ {end} ≤ {t1}");
    assert_eq!(end - start, 21_600_000_000);
    assert_eq!(pressed_range(&mut b), vec!["custom".to_owned()]);
}

#[test]
fn ui_search_provenance() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"a": 1}));
    let mut b = open_in(&s, "Asia/Shanghai", |_| {});
    pick(&mut b, "app");
    let r = searched_by(&mut b, |b| search_quick(b, HOUR_US));
    let (start, end) = range_of(&r);
    // 所选时区 Asia/Shanghai 是 +08:00，没有夏令时
    for (id, us) in [("s-prov-start", start), ("s-prov-end", end)] {
        let full = utc_text(us + 8 * HOUR_US);
        let text = b.text(id);
        assert!(
            !text.is_empty() && full.contains(&text),
            "{id}：{text} 不是 {full} 中的一段"
        );
        let title = b.eval(&format!("document.getElementById({}).title", json!(id)));
        assert!(
            title.as_str().unwrap_or_default().contains(&full),
            "{id}：{title}"
        );
    }
    let prov = b.text("s-prov");
    assert!(
        prov.contains("Asia/Shanghai") && prov.contains("app"),
        "{prov}"
    );
    assert!(b.exists("#s-head #s-prov"), "出处不在结果头里");
}

#[test]
fn ui_search_provenance_conditions() {
    let (_fx, s) = start(&[]);
    ingest_now(
        &s,
        "app",
        json!({"status": 503, "host": "h1", "msg": "timeout here"}),
    );
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    // 出处写出这批结果所用的条件（REQ-AMB-UI-SEARCH-V13-PROVENANCE）
    add(&mut b, "status >= 500");
    add(&mut b, "timeout");
    query(&mut b);
    let prov = b.text("s-prov");
    for part in ["app", "status >= 500", "timeout"] {
        assert!(prov.contains(part), "出处没有 {part}：{prov}");
    }
    // SQL 模式写出 SQL 文本
    to_sql(&mut b);
    b.fill("s-sql", r#"SELECT host FROM "app""#);
    query(&mut b);
    let prov = b.text("s-prov");
    assert!(prov.contains(r#"SELECT host FROM "app""#), "{prov}");
}

// ---------------------------------------------------------------------------
// conditions — 条件框
// ---------------------------------------------------------------------------

#[test]
fn ui_search_modes() {
    let (_fx, s) = start(&[]);
    let mut b = open_search(&s);
    screen(&mut b, "search");
    assert_eq!(
        b.eval("document.getElementById('s-mode-cond').getAttribute('aria-pressed')"),
        json!("true")
    );
    assert!(b.exists("#s-cond-input"));
    to_sql(&mut b);
    assert_eq!(
        b.eval("document.getElementById('s-mode-sql').getAttribute('aria-pressed')"),
        json!("true")
    );
}

#[test]
fn ui_search_field_condition_split() {
    let (_fx, s) = start(&[]);
    let mut b = open_search(&s);
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    for t in [
        "status>=500",
        "host.name = a b",
        "msg like %err%",
        "user Is Not Null",
    ] {
        add(&mut b, t);
    }
    assert_eq!(
        to_sql(&mut b),
        r#"SELECT * FROM "app" WHERE "status" >= 500 AND "host.name" = 'a b' AND "msg" LIKE '%err%' AND "user" IS NOT NULL"#
    );
}

#[test]
fn ui_search_text_condition() {
    let (_fx, s) = start(&[]);
    let mut b = open_search(&s);
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    for t in ["timeout", "it's", "\"user=alice\"", "= 5"] {
        add(&mut b, t);
    }
    assert_eq!(
        to_sql(&mut b),
        r#"SELECT * FROM "app" WHERE match_all('timeout') AND match_all('it''s') AND match_all('user=alice') AND match_all('= 5')"#
    );
}

#[test]
fn ui_search_condition_remove() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add(&mut b, "status >= 500");
    add_query(&mut b, "timeout");
    let n = data_requests(&mut b).len();
    remove_chip(&mut b, "status >= 500");
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(data_requests(&mut b).len(), n, "删除条件发出了请求");
    assert!(b.exists("#s-staged"), "删除条件后「查询」旁没有标记");
    let r = searched_by(&mut b, click_query);
    assert_eq!(
        sql_of(&r),
        r#"SELECT * FROM "app" WHERE match_all('timeout')"#
    );
    assert!(!b.exists("#s-staged"), "查询后标记未消失");
}

#[test]
fn ui_search_staged_marker() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"host": "h1"}));
    let mut b = open_in(&s, "UTC", |_| {});
    search_sql(&mut b, r#"SELECT * FROM "app""#);
    assert!(!b.exists("#s-staged"), "查询后仍有标记");
    let n = data_requests(&mut b).len();
    b.fill("s-sql", r#"SELECT host FROM "app""#);
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(data_requests(&mut b).len(), n, "改 SQL 文本发出了请求");
    assert!(b.exists("#s-staged"), "改过 SQL 文本后没有标记");
    let text = b.text("s-result");
    assert!(
        text.contains("h1") && text.contains("下面是上一次查询的结果"),
        "{text}"
    );
    let r = searched_by(&mut b, click_query);
    assert_eq!(sql_of(&r), r#"SELECT host FROM "app""#);
    assert!(!b.exists("#s-staged"), "查询后标记未消失");
    assert!(!b.exists("#s-stale"), "查询后仍标为已过时");
}

#[test]
fn ui_search_draft_marks_stale() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"level": "info"}));
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    assert!(!b.exists("#s-staged"), "查询后仍有标记");
    let n = requests_where(&mut b, is_search).len();
    // 条件框里打了字而没有回车：草稿也算未生效的改动（REQ-AMB-UI-SEARCH-V13-STAGED），打字照旧不查
    b.fill("s-cond-input", "level = error");
    no_new_search(&mut b, n, 3000);
    assert!(b.exists("#s-staged"), "有草稿时「查询」旁没有标记");
    let text = b.text("s-result");
    assert!(
        text.contains("info") && text.contains("下面是上一次查询的结果"),
        "{text}"
    );
    // 字删光：标记与已过时的说明随之消失
    b.fill("s-cond-input", "");
    assert!(
        b.wait_until(
            "document.getElementById('s-staged') === null && document.getElementById('s-stale') === null",
            WAIT
        ),
        "清空草稿后标记仍在：{}",
        b.text("s-result")
    );
    assert!(!b.text("s-result").contains("下面是上一次查询的结果"));
}

#[test]
fn ui_search_input_hints() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"level": "info"}));
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    b.fill("s-cond-input", "lev");
    let h = hints(&mut b);
    assert!(h.contains(&"level".into()), "{h:?}");
    pick_last_fulltext(&mut b, "lev");
}

/// 输入提示的最后一项是全文项（`li.text`；它的文字按控件名由实现决定，不比对，REQ-AMB-UI-SEARCH-V13-INPUT-HINTS）：
/// 选它后条件框中加入全文条件 `text`。
fn pick_last_fulltext(b: &mut Browser, text: &str) {
    assert_eq!(
        b.eval("(() => { const l = [...document.querySelectorAll('#s-hints li')].pop(); return l !== undefined && l.classList.contains('text'); })()"),
        json!(true),
        "最后一项不是全文项：{:?}",
        hints(b)
    );
    b.eval(
        "[...document.querySelectorAll('#s-hints li')].pop().dispatchEvent(new MouseEvent('mousedown', {bubbles: true, cancelable: true}))",
    );
    let want = format!("全文 {text}");
    assert!(
        b.wait_until(
            &format!(
                "[...document.querySelectorAll('#s-conds .chip .chip-text')].some(c => c.innerText === {})",
                json!(want)
            ),
            WAIT
        ),
        "{:?}",
        chips(b)
    );
    assert_eq!(chips(b), vec![(want, false)]);
}

/// 提示中有没有全文项。
fn has_fulltext_hint(b: &mut Browser) -> bool {
    b.eval("document.querySelector('#s-hints li.text') !== null") == json!(true)
}

#[test]
fn ui_search_input_empty_focus_and_commit_close_hints() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"level": "info"}));
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    // 点进空的条件框：立即列出字段名，没有全文项（REQ-AMB-UI-SEARCH-V13-INPUT-HINTS）
    b.eval(
        "(() => { const e = document.getElementById('s-cond-input'); e.focus(); e.click(); })()",
    );
    let h = hints(&mut b);
    assert!(h.contains(&"level".into()), "{h:?}");
    assert!(!has_fulltext_hint(&mut b), "{h:?}");
    add(&mut b, "timeout");
    assert_eq!(chips(&mut b), vec![("全文 timeout".into(), false)]);
    assert_eq!(b.value("s-cond-input"), "");
    assert!(!b.exists("#s-hints"), "回车后仍显示提示");
    // 焦点还在框中，再点一次：提示重新出现
    b.click("s-cond-input");
    assert!(hints(&mut b).contains(&"level".into()));
}

#[test]
fn ui_search_input_query_commits_draft_once() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"level": "error"}));
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    wait_field(&mut b, "level");
    // 不回车，直接点「查询」：草稿先如同回车加入为条件，再发起检索，两者合为一次（REQ-AMB-UI-SEARCH-V13-QUERY）
    b.fill("s-cond-input", "level = error");
    let n = requests_where(&mut b, is_search).len();
    query(&mut b);
    no_new_search(&mut b, n + 1, 500);
    let first = last_where(&mut b, is_search);
    assert_eq!(
        query_of(&first)["sql"],
        r#"SELECT * FROM "app" WHERE "level" = 'error'"#
    );
    assert_eq!(b.value("s-cond-input"), "");
    assert_eq!(chips(&mut b), vec![("level = error".into(), false)]);
    query(&mut b);
    let second = last_where(&mut b, is_search);
    assert_eq!(query_of(&first)["sql"], query_of(&second)["sql"]);
    assert_eq!(chips(&mut b), vec![("level = error".into(), false)]);
}

#[test]
fn ui_search_input_incomplete_blocks_query_and_sql() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    let before = requests_where(&mut b, is_search).len();
    // 不回车，点「查询」：不发起检索，提示，焦点回到条件框（QUERY、DRAFT）
    b.fill("s-cond-input", "status >=");
    click_query(&mut b);
    assert!(
        b.wait_text("s-cond-error", "请填写字段值后再添加条件", WAIT),
        "{}",
        b.text("s-cond-error")
    );
    assert_eq!(
        b.eval("document.activeElement && document.activeElement.id"),
        json!("s-cond-input")
    );
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(requests_where(&mut b, is_search).len(), before);
    // 切到 SQL：不切换（TO-SQL）
    b.click("s-mode-sql");
    std::thread::sleep(Duration::from_millis(300));
    assert!(!b.exists("#s-sql"), "不完整的输入时切到了 SQL 模式");
    assert_eq!(b.value("s-cond-input"), "status >=");
    assert!(chips(&mut b).is_empty());
    // 改成完整的输入再切：草稿先加入，再按全部条件写 SQL
    b.fill("s-cond-input", "status >= 500");
    assert_eq!(
        to_sql(&mut b),
        r#"SELECT * FROM "app" WHERE "status" >= 500"#
    );
}

#[test]
fn ui_search_input_incomplete_enter_rejected() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    for (text, hint) in [
        ("status >=", "请填写字段值后再添加条件"),
        ("msg like", "请填写字段值后再添加条件"),
        ("user is not", "请选择完整的运算符"),
        ("\"abc", "请补全全文内容的双引号"),
        ("name = \"abc", "请补全字段值的双引号"),
    ] {
        b.fill("s-cond-input", text);
        b.press("s-cond-input", "Enter");
        assert!(
            b.wait_until("document.getElementById('s-cond-error') !== null", WAIT),
            "{text} 回车后没有提示"
        );
        assert_eq!(b.text("s-cond-error"), hint, "{text}");
        assert_eq!(b.value("s-cond-input"), text);
        assert!(chips(&mut b).is_empty(), "{text}：{:?}", chips(&mut b));
        b.fill("s-cond-input", "");
        assert!(
            b.wait_until("document.getElementById('s-cond-error') === null", WAIT),
            "{text}：清空后提示仍在"
        );
    }
}

// ---------------------------------------------------------------------------
// condition-sql — 条件与 SQL
// ---------------------------------------------------------------------------

#[test]
fn ui_search_sql_gen_quoting() {
    let (_fx, s) = start(&[]);
    let mut b = open_search(&s);
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    add(&mut b, "a\"b = 1");
    add(&mut b, "x");
    assert_eq!(
        to_sql(&mut b),
        r#"SELECT * FROM "app" WHERE "a""b" = 1 AND match_all('x')"#
    );
}

#[test]
fn ui_search_literal_rules() {
    let (_fx, s) = start(&[]);
    let mut b = open_search(&s);
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    for t in [
        "code = \"404\"",
        "n = -3.5",
        "ok = true",
        "name = O'Brien",
        "p LIKE \"a%\"",
    ] {
        add(&mut b, t);
    }
    assert_eq!(
        to_sql(&mut b),
        r#"SELECT * FROM "app" WHERE "code" = '404' AND "n" = -3.5 AND "ok" = true AND "name" = 'O''Brien' AND "p" LIKE '"a%"'"#
    );
}

#[test]
fn ui_search_to_condition_confirm() {
    let (_fx, s) = start(&[]);
    let mut b = open_search(&s);
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    add(&mut b, "status >= 500");
    to_sql(&mut b);
    b.fill("s-sql", "SELECT host FROM \"app\"");
    b.click("s-mode-cond");
    assert!(b.wait_until("document.getElementById('s-confirm') !== null", WAIT));
    // 确认里有「放弃修改并切回」与「留在 SQL」两个入口
    assert!(b.exists("#s-confirm #s-confirm-discard") && b.exists("#s-confirm #s-confirm-stay"));
    b.click("s-confirm-stay");
    assert!(b.wait_until("document.getElementById('s-confirm') === null", WAIT));
    assert_eq!(b.value("s-sql"), "SELECT host FROM \"app\"");
    b.click("s-mode-cond");
    assert!(b.wait_until("document.getElementById('s-confirm') !== null", WAIT));
    b.click("s-confirm-discard");
    assert!(b.wait_until("document.getElementById('s-cond-input') !== null", WAIT));
    assert_eq!(chips(&mut b), vec![("status >= 500".into(), false)]);
}

#[test]
fn ui_search_to_sql_commits_draft() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add_query(&mut b, "status >= 500");
    b.fill("s-cond-input", "level = error");
    let n = requests_where(&mut b, is_search).len();
    let sql = to_sql(&mut b);
    let want = r#"SELECT * FROM "app" WHERE "status" >= 500 AND "level" = 'error'"#;
    assert_eq!(sql, want);
    no_new_search(&mut b, n, 1000);
    assert!(b.exists("#s-staged"), "切换后「查询」旁没有标记");
    let r = searched_by(&mut b, click_query);
    assert_eq!(sql_of(&r), want);
    assert!(!b.exists("#s-staged"), "查询后标记未消失");
}

// ---------------------------------------------------------------------------
// query — 查询
// ---------------------------------------------------------------------------

#[test]
fn ui_search_sql_mode_query() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"host": "h1"}));
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    to_sql(&mut b);
    let sql = "SELECT host, count(*) AS n FROM \"app\" GROUP BY host";
    b.fill("s-sql", sql);
    click_query(&mut b);
    let q = query_of(&wait_requests(&mut b, 1, is_search).remove(0));
    assert_eq!(q["sql"], sql);
    assert_eq!(q["size"], 100);
    assert_eq!(q["from"], 0);
}

#[test]
fn ui_search_fulltext_narrow_24h() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    fill_range(&mut b, "app", "2026-10-10 00:00", "2026-10-16 00:00");
    add(&mut b, "timeout");
    open_search_absolute(&mut b);
    let (start, end) = (b.value("s-range-start"), b.value("s-range-end"));
    assert!(end.starts_with("2026-10-16 00:00"), "{end}");
    assert!(start.starts_with("2026-10-15 00:00"), "{start}");
    close_search_range(&mut b);
}

#[test]
fn ui_search_fulltext_limit_7d() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"m": "timeout"}));
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add_query(&mut b, "timeout");
    let n = requests_where(&mut b, is_search).len();
    search_quick(&mut b, 30 * 24 * HOUR_US);
    assert!(b.wait_until("document.getElementById('s-query').disabled === true", WAIT));
    assert!(
        b.wait_text("search", LIMIT_TEXT, WAIT),
        "{}",
        b.text("search")
    );
    no_new_search(&mut b, n, 500);
    let text = b.text("s-result");
    assert!(
        text.contains("timeout") && text.contains("下面是上一次查询的结果"),
        "{text}"
    );
}

#[test]
fn ui_search_sql_fulltext_note() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"m": "timeout"}));
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    search_quick(&mut b, 30 * 24 * HOUR_US);
    to_sql(&mut b);
    let sql = "SELECT * FROM \"app\" WHERE MATCH_ALL('timeout')";
    b.fill("s-sql", sql);
    click_query(&mut b);
    let r = wait_requests(&mut b, 1, is_search).remove(0);
    assert_eq!(sql_of(&r), sql);
    assert!(
        b.wait_text("search", SQL_NOTE, WAIT),
        "{}",
        b.text("search")
    );
}

#[test]
fn ui_search_auto_query() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"status": 503}));
    let mut b = open_in(&s, "UTC", |_| {});
    let r1 = pick(&mut b, "app");
    let r2 = searched_by(&mut b, |b| search_quick(b, 24 * HOUR_US));
    add(&mut b, "status >= 500");
    no_new_search(&mut b, 2, 3000);
    let r3 = searched_by(&mut b, click_query);
    remove_chip(&mut b, "status >= 500");
    no_new_search(&mut b, 3, 3000);
    let r4 = searched_by(&mut b, click_query);
    no_new_search(&mut b, 4, 500);
    let sqls: Vec<String> = [&r1, &r2, &r3, &r4].iter().map(|r| sql_of(r)).collect();
    assert_eq!(
        sqls,
        vec![
            r#"SELECT * FROM "app""#,
            r#"SELECT * FROM "app""#,
            r#"SELECT * FROM "app" WHERE "status" >= 500"#,
            r#"SELECT * FROM "app""#
        ]
    );
    let (start, end) = range_of(&r2);
    assert_eq!(end - start, 86_400_000_000);
}

#[test]
fn ui_search_typing_no_query() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    let n = data_requests(&mut b).len();
    b.fill("s-cond-input", "status >= 5");
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(data_requests(&mut b).len(), n, "输入时发出了 _search 请求");
    assert!(chips(&mut b).is_empty());
    assert_eq!(b.value("s-cond-input"), "status >= 5");
}

#[test]
fn ui_search_no_dataset_no_query() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    search_quick(&mut b, 24 * HOUR_US);
    add(&mut b, "a = 1");
    assert!(disabled(&mut b, "s-query"), "没有选数据集时「查询」可用");
    no_new_search(&mut b, 0, 1000);
}

#[test]
fn ui_search_back_to_condition_requeries() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"status": 503, "host": "h1"}));
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add_query(&mut b, "status >= 500");
    let n = requests_where(&mut b, is_search).len();
    to_sql(&mut b);
    b.click("s-mode-cond");
    assert!(b.wait_until("document.getElementById('s-cond-input') !== null", WAIT));
    no_new_search(&mut b, n, 500);
    to_sql(&mut b);
    b.fill("s-sql", r#"SELECT host FROM "app""#);
    searched_by(&mut b, click_query);
    let r = searched_by(&mut b, |b| {
        b.click("s-mode-cond");
        assert!(b.wait_until("document.getElementById('s-confirm') !== null", WAIT));
        b.click("s-confirm-discard");
    });
    assert_eq!(sql_of(&r), r#"SELECT * FROM "app" WHERE "status" >= 500"#);
}

#[test]
fn ui_search_sql_mode_range_change() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"host": "h1", "level": "info"}));
    let mut b = open_in(&s, "UTC", |_| {});
    search_sql(&mut b, r#"SELECT host FROM "app""#);
    let r = searched_by(&mut b, |b| search_quick(b, 24 * HOUR_US));
    assert_eq!(sql_of(&r), r#"SELECT host FROM "app""#);
    let (start, end) = range_of(&r);
    assert_eq!(end - start, 86_400_000_000);
    b.fill("s-sql", r#"SELECT host, level FROM "app""#);
    let n = requests_where(&mut b, is_search).len();
    search_quick(&mut b, 7 * 24 * HOUR_US);
    no_new_search(&mut b, n, 1000);
    assert!(b.exists("#s-staged"), "「查询」旁没有标记");
}

#[test]
fn ui_search_query_supersede() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"status":200},{"status":503}]"#);
    let now = now_us();
    wait_visible(
        &s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        2,
    );
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    b.hold("*/api/default/_search");
    search_pick(&mut b, "app");
    let is_first = |r: &Request| is_search(r) && sql_of(r) == r#"SELECT * FROM "app""#;
    let first = loop {
        if let Some(h) = b.held().into_iter().find(|h| is_first(&h.request)) {
            break h;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    add(&mut b, "status >= 0");
    click_query(&mut b);
    // 其余被拦住的请求一律放行，直到第二次检索的结果显示出来
    let second_sql = r#"SELECT * FROM "app" WHERE "status" >= 0"#;
    let mut released = std::collections::HashSet::new();
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        for h in b.held() {
            if h.id != first.id && released.insert(h.id.clone()) {
                b.release_nowait(&h);
            }
        }
        let done = b.eval(&settled_js("s")) == json!(true)
            && b.exists("#s-result table")
            && requests_where(&mut b, is_search)
                .iter()
                .any(|r| sql_of(r) == second_sql);
        if done {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{}",
            b.text("s-result")
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let shown = b.text("s-result");
    let late = json!({"hits": [{"late": 1}], "total": 1, "from": 0, "size": 100, "took": 1,
        "scan_files": 0, "scan_bytes": 0, "scan_records": 0});
    b.fulfill_nowait(
        &first,
        200,
        &[("Content-Type", "application/json")],
        &late.to_string(),
    );
    for _ in 0..20 {
        for h in b.held() {
            if h.id != first.id && released.insert(h.id.clone()) {
                b.release_nowait(&h);
            }
        }
        assert!(!b.text("s-result").contains("late"), "结果表出现了 late");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(shown.contains("503") && shown.contains("200"), "{shown}");
    let now = b.text("s-result");
    assert!(now.contains("503") && now.contains("200"), "{now}");
}

#[test]
fn ui_search_keys() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add(&mut b, "a = 1");
    add_query(&mut b, "b = 2");
    b.eval("document.activeElement?.blur()");
    b.eval("document.body.dispatchEvent(new KeyboardEvent('keydown', {key: '/', bubbles: true, cancelable: true}))");
    assert_eq!(
        b.eval("document.activeElement && document.activeElement.id"),
        json!("s-cond-input")
    );
    let n = data_requests(&mut b).len();
    b.press("s-cond-input", "Backspace");
    assert!(b.wait_until(
        "document.querySelectorAll('#s-conds .chip').length === 1",
        WAIT
    ));
    assert_eq!(chips(&mut b), vec![("a = 1".into(), false)]);
    std::thread::sleep(Duration::from_millis(1000));
    assert_eq!(data_requests(&mut b).len(), n, "按 Backspace 发出了请求");
    assert!(b.exists("#s-staged"), "按 Backspace 后「查询」旁没有标记");
    let r = searched_by(&mut b, |b| b.press("s-cond-input", "Enter"));
    assert_eq!(sql_of(&r), r#"SELECT * FROM "app" WHERE "a" = 1"#);
    assert!(!b.exists("#s-staged"), "回车查询后标记未消失");
    to_sql(&mut b);
    b.fill("s-sql", r#"SELECT host FROM "app""#);
    let r = searched_by(&mut b, |b| {
        b.eval(
            "document.getElementById('s-sql').dispatchEvent(new KeyboardEvent('keydown', {key: 'Enter', ctrlKey: true, bubbles: true, cancelable: true}))",
        );
    });
    assert_eq!(sql_of(&r), r#"SELECT host FROM "app""#);
}

/// 此刻有焦点的元素：结果表的行写 `row:<序号>`，其余写元素 id。
fn focused(b: &mut Browser) -> String {
    b.eval(
        "(() => { const a = document.activeElement; if (a === null) return 'null'; \
         if (a.dataset?.row !== undefined) return 'row:' + a.dataset.row; return a.id || a.tagName; })()",
    )
    .as_str()
    .unwrap_or_default()
    .to_owned()
}

/// 在此刻有焦点的元素上按一个键（`keydown`）。
fn press_focused(b: &mut Browser, key: &str) {
    b.eval(&format!(
        "document.activeElement.dispatchEvent(new KeyboardEvent('keydown', {{key: {}, bubbles: true, cancelable: true}}))",
        json!(key)
    ));
}

#[test]
fn ui_search_keys_to_results() {
    let (_fx, s) = start(&[]);
    three_records(&s);
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    for r in data_requests(&mut b) {
        assert!(b.wait_finished(&r, WAIT), "{r:?} 未收到应答");
    }
    b.eval("document.activeElement?.blur()");
    let n = data_requests(&mut b).len();
    // `/` 到条件框，输入提示随之显示；Esc 关掉提示
    b.eval("document.body.dispatchEvent(new KeyboardEvent('keydown', {key: '/', bubbles: true, cancelable: true}))");
    assert_eq!(focused(&mut b), "s-cond-input");
    assert!(
        b.wait_until("document.getElementById('s-hints') !== null", WAIT),
        "输入提示没有显示"
    );
    press_focused(&mut b, "Escape");
    assert!(
        b.wait_until("document.getElementById('s-hints') === null", WAIT),
        "Esc 没有关掉输入提示"
    );
    // 提示关着时按 ↓ 到结果表第一行（REQ-AMB-UI-SEARCH-V13-KEYS）
    press_focused(&mut b, "ArrowDown");
    assert_eq!(focused(&mut b), "row:0");
    press_focused(&mut b, "ArrowDown");
    assert_eq!(focused(&mut b), "row:1");
    press_focused(&mut b, "ArrowUp");
    assert_eq!(focused(&mut b), "row:0");
    press_focused(&mut b, "ArrowUp");
    assert_eq!(focused(&mut b), "s-cond-input");
    assert!(!b.exists("#s-detail"), "按键打开了详情");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), n, "按键发出了请求");
}

#[test]
fn ui_search_fulltext_narrow_notice_undo() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    search_quick(&mut b, 7 * 24 * HOUR_US);
    pick(&mut b, "app");
    let n = data_requests(&mut b).len();
    add(&mut b, "timeout");
    std::thread::sleep(Duration::from_millis(1000));
    assert_eq!(data_requests(&mut b).len(), n, "加入全文条件发出了请求");
    assert_eq!(pressed_range(&mut b), vec![(24 * HOUR_US).to_string()]);
    assert!(b.exists("#s-staged"), "收窄后「查询」旁没有标记");
    let note = b.text("s-narrow");
    for part in ["7 天", "24 小时", "全文条件在更长的范围上很慢", "恢复"] {
        assert!(note.contains(part), "{part}：{note}");
    }
    // 说明紧挨着时间范围控件（同在查询栏里）
    assert!(b.exists("#search .s-bar #s-narrow"));
    let m = requests_where(&mut b, is_search).len();
    let r = searched_by(&mut b, click_query);
    no_new_search(&mut b, m + 1, 500);
    assert_eq!(
        sql_of(&r),
        r#"SELECT * FROM "app" WHERE match_all('timeout')"#
    );
    let (start, end) = range_of(&r);
    assert_eq!(end - start, 86_400_000_000);
    assert!(b.exists("#s-narrow"), "查询后说明消失了");
    let r = searched_by(&mut b, |b| b.click("s-narrow-undo"));
    assert!(!b.exists("#s-narrow"), "点「恢复」后说明仍在");
    assert_eq!(pressed_range(&mut b), vec![(7 * 24 * HOUR_US).to_string()]);
    let (start, end) = range_of(&r);
    assert_eq!(end - start, 604_800_000_000);
    assert_eq!(chips(&mut b), vec![("全文 timeout".into(), false)]);
}

#[test]
fn ui_search_fulltext_narrow_undo_before_query() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    search_quick(&mut b, 7 * 24 * HOUR_US);
    pick(&mut b, "app");
    let n = data_requests(&mut b).len();
    add(&mut b, "timeout");
    std::thread::sleep(Duration::from_millis(1000));
    assert_eq!(data_requests(&mut b).len(), n, "加入全文条件发出了请求");
    let m = requests_where(&mut b, is_search).len();
    let r = searched_by(&mut b, |b| b.click("s-narrow-undo"));
    no_new_search(&mut b, m + 1, 500);
    assert!(!b.exists("#s-narrow"), "点「恢复」后说明仍在");
    assert_eq!(pressed_range(&mut b), vec![(7 * 24 * HOUR_US).to_string()]);
    assert_eq!(
        sql_of(&r),
        r#"SELECT * FROM "app" WHERE match_all('timeout')"#
    );
    let (start, end) = range_of(&r);
    assert_eq!(end - start, 604_800_000_000);
    assert!(!b.exists("#s-staged"), "恢复查询后标记未消失");
}

#[test]
fn ui_search_staged_conditions_query_once() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"status": 503, "m": "timeout"}));
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    let params =
        |b: &mut Browser| b.eval("Object.fromEntries(new URLSearchParams(location.search))");
    assert_eq!(params(&mut b), json!({"ds": "app"}));
    let href = b.eval("location.href");
    let n = data_requests(&mut b).len();
    let m = requests_where(&mut b, is_search).len();
    add(&mut b, "status >= 500");
    // 输入 `timeout` 并选中提示中的全文项
    b.fill("s-cond-input", "timeout");
    assert!(b.wait_until("document.querySelector('#s-hints li.text') !== null", WAIT));
    b.eval(
        "document.querySelector('#s-hints li.text').dispatchEvent(new MouseEvent('mousedown', {bubbles: true, cancelable: true}))",
    );
    assert!(b.wait_until(
        "document.querySelectorAll('#s-conds .chip').length === 2",
        WAIT
    ));
    // 点条件框之外的空白处
    b.eval("document.getElementById('s-cond-input').blur(); document.body.click()");
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(
        data_requests(&mut b).len(),
        n,
        "点「查询」之前发出了 _search 请求"
    );
    assert!(b.exists("#s-staged"), "「查询」旁没有标记");
    let text = b.text("s-result");
    assert!(
        text.contains("503") && text.contains("下面是上一次查询的结果"),
        "{text}"
    );
    assert_eq!(b.eval("location.href"), href, "页面地址变了");
    let r = searched_by(&mut b, click_query);
    no_new_search(&mut b, m + 1, 500);
    assert_eq!(
        sql_of(&r),
        r#"SELECT * FROM "app" WHERE "status" >= 500 AND match_all('timeout')"#
    );
    assert!(
        !b.exists("#s-staged") && !b.exists("#s-stale"),
        "{}",
        b.text("search")
    );
    assert!(
        b.wait_until("location.search.includes('c=')", WAIT),
        "{}",
        b.eval("location.href")
    );
    assert_eq!(
        params(&mut b),
        json!({"ds": "app", "c": r#"[["status",">=","500"],["timeout"]]"#})
    );
}

// ---------------------------------------------------------------------------
// histogram — 分布图
// ---------------------------------------------------------------------------

#[test]
fn ui_search_histogram_request() {
    let (_fx, s) = start(&[FUTURE]);
    draw_data(&s);
    let mut b = open_in(&s, "UTC", |_| {});
    fill_range(&mut b, "app", "2026-10-30 08:00", "2026-10-30 09:00");
    add_query(&mut b, "status >= 500");
    let h = wait_requests(&mut b, 2, is_histogram).remove(1);
    let r = last_where(&mut b, is_search);
    let q = query_of(&h);
    assert_eq!(
        q["sql"],
        r#"SELECT histogram(_timestamp, '1m') AS t, count(*) AS n FROM "app" WHERE "status" >= 500 GROUP BY histogram(_timestamp, '1m') ORDER BY t"#
    );
    assert_eq!(range_of(&h), range_of(&r));
    assert_eq!(q["size"], 1000);
    assert_eq!(q["timezone"], "UTC");
}

#[test]
fn ui_search_histogram_interval_timezone() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "Asia/Kolkata", |_| {});
    fill_range(&mut b, "app", "2026-10-16 00:00", "2026-10-20 04:00");
    let h = wait_requests(&mut b, 1, is_histogram).remove(0);
    assert!(
        sql_of(&h).starts_with("SELECT histogram(_timestamp, '1h')"),
        "{}",
        sql_of(&h)
    );
}

#[test]
fn ui_search_histogram_interval_dst_fall_back() {
    let (_fx, s) = start(&[FUTURE]);
    ingest_at(&s, "app", 1_793_160_000_000_000 + HOUR_US, json!({"a": 1}));
    wait_visible(&s, "SELECT * FROM \"app\"", (0, common::api::FAR_END_US), 1);
    let mut b = open_in(&s, "America/New_York", |_| {});
    fill_range(&mut b, "app", "2026-10-28 00:00", "2026-11-01 04:00");
    let h = wait_requests(&mut b, 1, is_histogram).remove(0);
    assert!(
        sql_of(&h).starts_with("SELECT histogram(_timestamp, '3h')"),
        "{}",
        sql_of(&h)
    );
    wait_bars(&mut b, 34);
}

#[test]
fn ui_search_histogram_draw() {
    let (_fx, s) = start(&[FUTURE]);
    let mut b = drawn(&s);
    // 「每柱」的间隔写中文单位（REQ-AMB-UI-SEARCH-V13-HIST-DRAW）
    assert_eq!(b.text("s-per-bar"), "每柱 1 分钟");
    assert!(b.exists("#s-hist .hist-axis"));
    assert!(b.text("s-hist").contains("08:00"));
    assert!(b.text("s-hist").contains("09:00"));
    assert!(
        b.wait_text("s-total", "共 4 条", WAIT),
        "{}",
        b.text("s-total")
    );
}

#[test]
fn ui_search_histogram_tooltip_timezone() {
    let (_fx, s) = start(&[FUTURE]);
    draw_data(&s);
    let mut b = open_in(&s, "Asia/Shanghai", |_| {});
    fill_range(&mut b, "app", "2026-10-30 16:00", "2026-10-30 17:00");
    wait_bars(&mut b, 60);
    // 每根柱的提示（聚焦或悬停时的浮层）写分桶起点按所选时区的时刻（略去全为 0 的小数秒）与 `n` 的原始文本
    // （REQ-AMB-UI-SEARCH-V13-HIST-TOOLTIP）
    for (start, label) in bars(&mut b) {
        // Asia/Shanghai 为 UTC+8，没有夏令时；分桶的起点都是整秒，略去的 `.000000` 全为 0
        let full = utc_text(start.parse::<i64>().unwrap() + 8 * HOUR_US);
        let at = full
            .strip_suffix(".000000")
            .expect("分桶起点是整秒")
            .to_owned();
        assert!(!label.contains(&full), "柱的提示带了小数秒：{label}");
        b.eval(&format!(
            "document.querySelector('#s-hist .hbar[data-start=\"{start}\"]').focus()"
        ));
        assert!(
            b.wait_until(
                &format!(
                    "(() => {{ const e = document.querySelector('#s-hist-tooltip .hist-tooltip__start'); \
                     return e !== null && e.innerText === {}; }})()",
                    json!(at)
                ),
                WAIT
            ),
            "{at} 的提示：{}",
            b.eval("document.getElementById('s-hist-tooltip')?.innerText ?? null")
        );
        let n = b.eval(
            "document.querySelector('#s-hist-tooltip .hist-tooltip__count strong').innerText",
        );
        let n = n
            .as_str()
            .unwrap_or_default()
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .to_owned();
        let want = match at.as_str() {
            "2026-10-30 16:15:00" => "3",
            "2026-10-30 16:40:00" => "1",
            _ => "0",
        };
        assert_eq!(n, want, "{at}");
        let tip = b
            .eval("document.getElementById('s-hist-tooltip').innerText")
            .as_str()
            .unwrap_or_default()
            .to_owned();
        assert!(!tip.contains(".000000"), "提示文字带了小数秒：{tip}");
    }
}

#[test]
fn ui_search_histogram_zoom() {
    let (_fx, s) = start(&[FUTURE]);
    let mut b = drawn(&s);
    b.click_sel("#s-hist .hbar[data-start='1793348100000000']");
    let r = wait_requests(&mut b, 2, is_search).remove(1);
    let h = wait_requests(&mut b, 2, is_histogram).remove(1);
    let want = (1_793_348_100_000_000, 1_793_348_160_000_000);
    assert_eq!(range_of(&r), want);
    assert_eq!(range_of(&h), want);
}

#[test]
fn ui_search_histogram_collapse() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"a": 1}));
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    assert!(b.wait_text("s-hist-toggle", "收起分布图", WAIT));
    b.click("s-hist-toggle");
    let h0 = requests_where(&mut b, is_histogram).len();
    let c0 = requests_where(&mut b, is_count).len();
    query(&mut b);
    let counts = wait_requests(&mut b, c0 + 1, is_count);
    assert_eq!(sql_of(&counts[c0]), "SELECT count(*) AS n FROM \"app\"");
    let c1 = requests_where(&mut b, is_count).len();
    b.reopen(&search_url(&s));
    fill_token(&mut b, TOKEN);
    // 重新打开时界面恢复上次的数据集 `app` 并查询（REQ-AMB-UI-SEARCH-V13-LAST-VIEW），填好口令后重查
    reopened_with(&mut b, "app");
    assert!(b.wait_text("s-hist-toggle", "显示分布图", WAIT));
    query(&mut b);
    // 重新打开以后选定数据集与点「查询」各一个计数请求（请求记录跨标签页累计）
    let counts = wait_requests(&mut b, c1 + 2, is_count);
    for c in &counts[c0..] {
        assert_eq!(sql_of(c), "SELECT count(*) AS n FROM \"app\"");
    }
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        requests_where(&mut b, is_histogram).len(),
        h0,
        "收起以后发出了分布请求"
    );
    assert!(!b.exists("#s-hist"), "收起后分布图区仍占位");
    assert_eq!(b.text("s-hist-toggle"), "显示分布图");
}

#[test]
fn ui_search_histogram_expand_refetch() {
    let (_fx, s) = start(&[FUTURE]);
    // 条件引用的字段 `status` 要在数据里（不存在的列会让查询出错）
    ingest_at(&s, "app", T0830 + 15 * MINUTE_US, json!({"status": 500}));
    wait_visible(&s, "SELECT * FROM \"app\"", (T0830, T0830 + HOUR_US), 1);
    let mut b = open_in(&s, "UTC", |_| {});
    fill_range(&mut b, "app", "2026-10-30 08:00", "2026-10-30 09:00");
    assert!(b.wait_text("s-hist-toggle", "收起分布图", WAIT));
    b.click("s-hist-toggle");
    add_query(&mut b, "status >= 500");
    let r = query_and_last(&mut b);
    let c = last_where(&mut b, is_count);
    assert!(b.wait_finished(&c, WAIT));
    let (n_search, n_count, n_hist) = (
        requests_where(&mut b, is_search).len(),
        requests_where(&mut b, is_count).len(),
        requests_where(&mut b, is_histogram).len(),
    );
    // 由收起改为显示：按这次检索补发一个分布请求（REQ-AMB-UI-SEARCH-V13-HIST-COLLAPSE）
    b.click("s-hist-toggle");
    let h = wait_requests(&mut b, n_hist + 1, is_histogram).remove(n_hist);
    assert_eq!(
        sql_of(&h),
        "SELECT histogram(_timestamp, '1m') AS t, count(*) AS n FROM \"app\" WHERE \"status\" >= 500 GROUP BY histogram(_timestamp, '1m') ORDER BY t"
    );
    assert_eq!(range_of(&h), range_of(&r));
    wait_bars(&mut b, 60);
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(requests_where(&mut b, is_search).len(), n_search);
    assert_eq!(requests_where(&mut b, is_count).len(), n_count);
    assert_eq!(requests_where(&mut b, is_histogram).len(), n_hist + 1);
}

/// 重新打开检索屏并填好口令之后：等界面恢复上次的数据集 `stream`、口令入口撤下、结果区出结果（REQ-AMB-UI-SEARCH-V13-LAST-VIEW）。
fn reopened_with(b: &mut Browser, stream: &str) {
    assert!(
        b.wait_until(
            &format!(
                "document.getElementById('s-stream').value === {} && document.getElementById('s-gate') === null",
                json!(stream)
            ),
            WAIT
        ),
        "没有恢复上次的数据集 {stream}：{}",
        b.text("s-result")
    );
    wait_settled(b, "s");
}

/// 点「查询」，等结果，返回这次的检索请求。
fn query_and_last(b: &mut Browser) -> Request {
    searched_by(b, click_query)
}

#[test]
fn ui_search_histogram_all_zero() {
    let (_fx, s) = start(&[FUTURE]);
    // 有记录，但都不在 2026-10-30 08:00～09:00（UTC）之内
    ingest_at(&s, "app", T0830 + 2 * HOUR_US, json!({"k": "v"}));
    wait_visible(&s, "SELECT * FROM \"app\"", (T0830, T0830 + 3 * HOUR_US), 1);
    let mut b = open_in(&s, "UTC", |_| {});
    fill_range(&mut b, "app", "2026-10-30 08:00", "2026-10-30 09:00");
    // 等分布请求得到应答：有分布结果也不画（REQ-AMB-UI-SEARCH-V13-EMPTY）
    let h = wait_requests(&mut b, 1, is_histogram).pop().unwrap();
    assert!(b.wait_finished(&h, WAIT), "分布请求未收到应答");
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        b.text("s-result").contains("无结果"),
        "{}",
        b.text("s-result")
    );
    for id in [
        "s-hist",
        "s-total",
        "s-rows",
        "s-per-bar",
        "s-prev",
        "s-next",
    ] {
        assert!(!b.exists(&format!("#{id}")), "空结果时显示了 #{id}");
    }
    assert!(!b.exists("#s-hist .hbar"), "空结果时画了柱");
    assert!(!disabled(&mut b, "s-hist-toggle"), "分布图的开关不可用");
}

#[test]
fn ui_search_histogram_429() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"a": 1}));
    let mut b = open_in(&s, "UTC", |b| {
        answer_error(b, is_histogram, 429, "too_many_queries")
    });
    search_stream(&mut b, "app");
    let h = wait_requests(&mut b, 1, is_histogram).remove(0);
    assert!(b.wait_finished(&h, WAIT));
    assert!(
        b.wait_text("s-hist-toggle", "重画分布图", WAIT),
        "{}",
        b.text("s-hist-toggle")
    );
    assert!(!b.exists("#s-hist"), "分布图区仍占位");
    assert_eq!(row_count(&mut b), 1);
    assert!(!b.text("s-result").contains(BUSY));
    assert!(!disabled(&mut b, "s-query"));
}

#[test]
fn ui_search_histogram_sql_mode() {
    let (_fx, s) = start(&[]);
    for h in ["h1", "h2", "h3"] {
        ingest_ok(&s, "app", &json!([{"host": h}]).to_string());
    }
    let now = now_us();
    wait_visible(
        &s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        3,
    );
    let mut b = open_in(&s, "UTC", |_| {});
    let before = data_requests(&mut b).len();
    search_sql(&mut b, "SELECT host FROM \"app\"");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), before + 1);
    assert!(!b.exists("#s-hist-toggle"), "SQL 模式下显示了分布图的开关");
    assert!(!b.exists("#s-hist"), "SQL 模式下显示了分布图区");
    assert!(!b.exists("#s-total"), "SQL 模式下显示了总条数");
    let page = b.text("s-page-count");
    assert!(page.contains('3'), "{page}");
    assert!(!b.text("s-head").contains("共 — 条"));
}

#[test]
fn ui_search_histogram_timezone_change() {
    let (_fx, s) = start(&[FUTURE]);
    let mut b = drawn(&s);
    let r = last_where(&mut b, is_search);
    let n = requests_where(&mut b, is_search).len();
    select_timezone(&mut b, "Asia/Shanghai");
    let h = wait_requests(&mut b, 2, is_histogram).remove(1);
    assert_eq!(query_of(&h)["timezone"], "Asia/Shanghai");
    assert_eq!(range_of(&h), range_of(&r));
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(requests_where(&mut b, is_search).len(), n);
}

#[test]
fn ui_search_histogram_zoom_back() {
    let (_fx, s) = start(&[FUTURE]);
    let mut b = drawn(&s);
    searched_by(&mut b, |b| {
        b.click_sel("#s-hist .hbar[data-start='1793348100000000']")
    });
    assert!(
        b.exists("#s-head #s-zoom-back"),
        "缩放后结果头没有「回到上一个时间范围」"
    );
    let nh = requests_where(&mut b, is_histogram).len();
    let r = searched_by(&mut b, |b| b.click("s-zoom-back"));
    let h = wait_requests(&mut b, nh + 1, is_histogram).remove(nh);
    let want = (T0830, T0830 + HOUR_US);
    assert_eq!(range_of(&r), want);
    assert_eq!(range_of(&h), want);
    assert!(
        !b.exists("#s-zoom-back"),
        "退回之后仍提供「回到上一个时间范围」"
    );
}

#[test]
fn ui_search_histogram_cleared_on_failure() {
    let (_fx, s) = start(&[FUTURE]);
    let mut b = drawn(&s);
    assert!(
        b.wait_text("s-total", "共 4 条", WAIT),
        "{}",
        b.text("s-total")
    );
    answer_error(&mut b, is_search, 503, "unavailable");
    query(&mut b);
    let text = b.text("s-result");
    assert!(
        text.contains("暂时无法读取数据（对象存储不可访问或服务正在停止）"),
        "{text}"
    );
    assert!(!b.exists("#s-hist .hbar"), "分布图区仍有柱");
    assert!(
        !b.exists("#s-total"),
        "仍显示总条数：{}",
        b.text("s-result")
    );
    assert_eq!(row_count(&mut b), 4);
    assert!(text.contains("下面是上一次查询的结果"), "{text}");
}

// ---------------------------------------------------------------------------
// total — 总条数与结果信息
// ---------------------------------------------------------------------------

#[test]
fn ui_search_total_unknown_on_failure() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"a": 1}));
    let mut b = open_in(&s, "UTC", |b| {
        answer_error(b, is_histogram, 500, "internal")
    });
    search_stream(&mut b, "app");
    let h = wait_requests(&mut b, 1, is_histogram).remove(0);
    assert!(b.wait_finished(&h, WAIT));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(b.text("s-total"), "共 — 条");
}

#[test]
fn ui_search_count_429_total_only() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"a": 1}));
    let mut b = open_in(&s, "UTC", |b| {
        answer_error(b, is_count, 429, "too_many_queries")
    });
    screen(&mut b, "search");
    search_stream(&mut b, "app");
    assert!(b.wait_text("s-hist-toggle", "收起分布图", WAIT));
    b.click("s-hist-toggle");
    search_stream(&mut b, "app");
    let c = wait_requests(&mut b, 1, is_count).remove(0);
    assert!(b.wait_finished(&c, WAIT));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(b.text("s-total"), "共 — 条");
    assert_eq!(row_count(&mut b), 1);
    assert!(!b.text("s-result").contains(BUSY));
    assert!(!disabled(&mut b, "s-query"));
}

/// 摄取 150 条 `_timestamp` 在最近一小时内的记录，等它们都可查。
fn ingest_150(s: &Server) {
    let now = now_us();
    let recs: Vec<Value> = (0..150)
        .map(|i| json!({"_timestamp": common::gov::rfc3339(now - (i + 1) * 1_000_000), "i": i}))
        .collect();
    ingest_ok(s, "app", &Value::Array(recs).to_string());
    wait_visible(
        s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        150,
    );
}

#[test]
fn ui_search_info_line() {
    let (_fx, s) = start(&[]);
    ingest_150(&s);
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    let r = searched_by(&mut b, |b| b.click("s-next"));
    assert!(
        // 查记录时写「条」（REQ-AMB-UI-SEARCH-V13-INFO）
        b.wait_text("s-rows", "第 101～150 条", WAIT),
        "{}",
        b.text("s-rows")
    );
    // 耗时与扫描量收在结果头的一个入口里（REQ-AMB-UI-SEARCH-V13-INFO）
    assert!(!b.exists("#s-info"), "没点开入口就显示了扫描量");
    b.click("s-info-toggle");
    assert!(b.wait_until("document.getElementById('s-info') !== null", WAIT));
    // 同一请求由测试直接再发一次：扫描量相同
    let resp = s.request(
        "POST",
        "/api/default/_search",
        &[("Authorization", common::BEARER)],
        r.body.as_deref().unwrap().as_bytes(),
    );
    let v = resp.json();
    // 各项：显示的写法（可加千分位，字节可带单位）与悬停可见的原始 JSON 文本
    let items: Vec<(String, String, String)> = serde_json::from_value(b.eval(
        "[...document.querySelectorAll('#s-info > span')].map(e => \
         [e.querySelector('i').innerText, e.querySelector('.s-info__v').innerText, e.querySelector('.s-info__v').title])",
    ))
    .unwrap();
    let names: Vec<&str> = items.iter().map(|(k, _, _)| k.as_str()).collect();
    assert_eq!(
        names,
        ["耗时", "读取文件", "读取字节", "读取记录"],
        "{items:?}"
    );
    // 耗时只看有没有（两次请求的耗时不同）
    assert!(
        items[0].1.contains("毫秒") && !items[0].2.is_empty(),
        "{items:?}"
    );
    let digits = |t: &str| t.chars().filter(char::is_ascii_digit).collect::<String>();
    for (i, k) in [(1, "scan_files"), (2, "scan_bytes"), (3, "scan_records")] {
        let raw = v[k].to_string();
        assert_eq!(items[i].2, raw, "{k} 悬停的原文");
        if k != "scan_bytes" {
            assert_eq!(digits(&items[i].1), raw, "{k} 显示的数：{items:?}");
        }
    }
}

#[test]
fn ui_search_sql_page_more() {
    let (_fx, s) = start(&[]);
    ingest_150(&s);
    let mut b = open_in(&s, "UTC", |_| {});
    search_sql(&mut b, r#"SELECT * FROM "app""#);
    // 取不到总数：本页满 100 行时写「后面可能还有」，范围写「行」（REQ-AMB-UI-SEARCH-V13-TOTAL、INFO）
    let count = b.text("s-page-count");
    assert!(
        count.contains("100") && count.contains("后面可能还有"),
        "{count}"
    );
    assert_eq!(b.text("s-rows"), "第 1～100 行");
    searched_by(&mut b, |b| b.click("s-next"));
    assert!(
        b.wait_text("s-rows", "第 101～150 行", WAIT),
        "{}",
        b.text("s-rows")
    );
    let count = b.text("s-page-count");
    assert!(
        count.contains("50") && !count.contains("后面可能还有"),
        "{count}"
    );
}

#[test]
fn ui_search_empty_points_to_data() {
    let (_fx, s) = start(&[]);
    let m = now_us() / 1_000_000 * 1_000_000 - 3 * HOUR_US;
    ingest_at(&s, "old", m - MINUTE_US, json!({"a": 2}));
    ingest_at(&s, "old", m, json!({"a": 2}));
    let (hits, ok) = common::api::poll(
        WAIT,
        || {
            let now = now_us();
            query_ok(
                &s,
                "SELECT time_max FROM _ledger WHERE dataset = 'default/old'",
                (now - MINUTE_US, now + MINUTE_US),
            )
        },
        |h| h.first().is_some_and(|r| r["time_max"] == m),
    );
    assert!(ok, "前提：台账里 old 的 time_max 为 M：{hits:?}");
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "old");
    let text = b.text("s-result");
    // 时刻写短到秒，悬停见完整时刻（REQ-AMB-UI-CONSOLE-V15-TIME-SHORT）
    let full = utc_text(m);
    let want = format!("这个数据集最新的记录在 {}", &full[..19]);
    assert!(text.contains("无结果") && text.contains(&want), "{text}");
    let title = b
        .eval("document.querySelector('#s-empty-hint .time').title")
        .as_str()
        .unwrap_or_default()
        .to_owned();
    assert!(title.starts_with(&full), "悬停：{title}，应以 {full} 开头");
    add_query(&mut b, "a = 1");
    let text = b.text("s-result");
    assert!(
        text.contains("无结果") && text.contains("可以去掉一个条件，或放宽时间范围"),
        "{text}"
    );
}

#[test]
fn ui_search_sql_error_explained() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"level": "info"}));
    let mut b = open_in(&s, "UTC", |_| {});
    // 写法有误：按 reason 写一句说明与一句改法，技术原文收在「详情」里，标出 SQL 文本框（REQ-AMB-UI-SEARCH-V13-SQL-ERROR）
    search_sql(&mut b, "SELEC * FROM \"app\"");
    let text = b.text("s-result");
    assert!(
        text.contains("SQL 写法有误")
            && text.contains("检查拼写、括号与引号：字符串用单引号，字段名可用双引号"),
        "{text}"
    );
    assert!(
        !text.contains("invalid_sql"),
        "没点「详情」就显示了 reason：{text}"
    );
    assert!(!text.contains("查询写法有误"), "{text}");
    assert_eq!(
        b.eval("document.getElementById('s-sql').getAttribute('aria-invalid')"),
        json!("true"),
        "SQL 文本框没有被标出"
    );
    let sql = "SELECT nosuch FROM \"app\"";
    let expected = s
        .request(
            "POST",
            "/api/default/_search",
            &[("Authorization", common::BEARER), ("Content-Type", "application/json")],
            json!({"query": {"sql": sql, "start_time": now_us() - HOUR_US, "end_time": now_us(), "size": 1}})
                .to_string()
                .as_bytes(),
        )
        .json();
    assert_eq!(expected["reason"], "unknown_column", "前提：{expected}");
    b.fill("s-sql", sql);
    // 内容改过：不再标出
    assert_ne!(
        b.eval("document.getElementById('s-sql').getAttribute('aria-invalid')"),
        json!("true"),
        "改过 SQL 文本后仍标出"
    );
    query(&mut b);
    let text = b.text("s-result");
    assert!(
        text.contains("有不存在的字段") && text.contains("字段栏列出了这个数据集现有的字段"),
        "{text}"
    );
    assert!(!text.contains("unknown_column"), "{text}");
    b.click("s-sql-error-details");
    assert!(
        b.wait_text("s-result", "unknown_column", WAIT),
        "点「详情」后没有 reason：{}",
        b.text("s-result")
    );
    let message = expected["message"].as_str().unwrap();
    assert!(
        b.text("s-result").contains(message),
        "没有 message {message}：{}",
        b.text("s-result")
    );
}

#[test]
fn ui_search_dataset_missing_once() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    type_dataset(&mut b, "we");
    b.press("s-stream", "Enter");
    // 检索请求与字段列表请求都得到响应
    let r = wait_requests(&mut b, 1, is_search).remove(0);
    assert!(b.wait_finished(&r, WAIT), "检索请求未收到应答");
    let f = wait_fields_requests(&mut b, 1).remove(0);
    assert_eq!(f.path(), "/api/default/we/_fields");
    assert!(b.wait_finished(&f, WAIT), "字段列表请求未收到应答");
    wait_settled(&mut b, "s");
    std::thread::sleep(Duration::from_millis(300));
    // 只在结果头说一次（REQ-AMB-UI-SEARCH-V13-DATASET-MISSING、REQ-AMB-UI-CONSOLE-V15-NO-DATASET）
    let text = b.text("s-result");
    assert!(text.contains("没有名为 we 的数据集"), "{text}");
    for word in ["查询写法有误", "stream_not_found", "无结果"] {
        assert!(!text.contains(word), "结果区有 {word}：{text}");
    }
    assert!(
        !b.exists("#s-fields-error"),
        "字段栏报了错：{}",
        b.text("s-fields")
    );
    let fields = b.text("s-fields");
    assert!(
        !fields.contains("stream_not_found") && !fields.contains("400"),
        "{fields}"
    );
    assert_eq!(
        b.eval("document.getElementById('s-stream').getAttribute('aria-invalid')"),
        json!("true"),
        "数据集输入框没有被标出"
    );
}

// ---------------------------------------------------------------------------
// table — 结果表
// ---------------------------------------------------------------------------

#[test]
fn ui_search_table_columns() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"a":1},{"b":2}]"#);
    let now = now_us();
    wait_visible(
        &s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        2,
    );
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    let cols = columns(&mut b);
    assert_eq!(cols[0], "_timestamp", "{cols:?}");
    let mut rest = cols[1..].to_vec();
    rest.sort();
    assert_eq!(rest, vec!["a", "b"]);
    let ia = cols.iter().position(|c| c == "a").unwrap();
    let ib = cols.iter().position(|c| c == "b").unwrap();
    let rows = b.table("s-result");
    let cells: Vec<(String, String)> = rows[1..]
        .iter()
        .map(|r| (r[ia].clone(), r[ib].clone()))
        .collect();
    assert!(cells.contains(&("1".into(), "".into())), "{cells:?}");
    assert!(cells.contains(&("".into(), "2".into())), "{cells:?}");
}

/// 结果表第一行中列 `col` 的格的文字。
fn first_cell(b: &mut Browser, col: &str) -> String {
    let i = columns(b)
        .iter()
        .position(|c| c == col)
        .unwrap_or_else(|| panic!("没有 {col} 列"));
    b.table("s-result")[1][i].clone()
}

#[test]
fn ui_search_system_time_columns() {
    let fx = common::Fixture::new();
    let rx = common::webhook::Receiver::http();
    let clock = common::alerting::Clock::before_minute(Duration::from_secs(20));
    let rules = common::alerting::rules(&[common::alerting::RuleToml::new("r1", &rx.url("/hook"))]);
    let mut cmd = fx.serve(&[("alerts.rules", Some(rules.as_str()))]);
    clock.apply(&mut cmd);
    let s = Server::start(cmd);
    common::alerting::has_one(&s, clock);
    let t = clock.next_tick(MINUTE_US);
    common::alerting::wait_tick(&s, clock, "r1", t);
    let now = now_us();
    let wide = (now - 2 * HOUR_US, now + 2 * HOUR_US);
    let (_, ok) = common::api::poll(
        WAIT,
        || {
            query_ok(
                &s,
                "SELECT window_end FROM _reconciliation WHERE dataset = 'default/app'",
                wide,
            )
        },
        |h| !h.is_empty(),
    );
    assert!(ok, "对账表没有 default/app 的行");
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    search_range(&mut b, &utc_text(wide.0), &utc_text(wide.1));
    let time = |v: &str| {
        v.len() == 26
            && v.bytes().enumerate().all(|(i, c)| match i {
                4 | 7 => c == b'-',
                10 => c == b' ',
                13 | 16 => c == b':',
                19 => c == b'.',
                _ => c.is_ascii_digit(),
            })
    };
    search_sql(
        &mut b,
        "SELECT scheduled_at, attempts FROM _alert_evaluations",
    );
    let at = first_cell(&mut b, "scheduled_at");
    assert!(time(&at), "scheduled_at：{at}");
    let attempts = first_cell(&mut b, "attempts");
    assert!(
        !attempts.is_empty() && attempts.bytes().all(|c| c.is_ascii_digit()),
        "attempts：{attempts}"
    );
    search_sql(
        &mut b,
        "SELECT window_end FROM _reconciliation WHERE dataset = 'default/app'",
    );
    let end = first_cell(&mut b, "window_end");
    assert!(time(&end), "window_end：{end}");
}

#[test]
fn ui_search_sort_ascending() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"a": 1}));
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    let before = requests_where(&mut b, is_ancillary).len();
    b.click("s-sort");
    let r = wait_requests(&mut b, 2, is_search).remove(1);
    assert_eq!(sql_of(&r), "SELECT * FROM \"app\" ORDER BY _timestamp ASC");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(requests_where(&mut b, is_ancillary).len(), before);
}

/// 选了快捷项时，排序重发的检索请求沿用上一次检索请求的时间范围，不按点列头的时刻重取（REQ-AMB-UI-SEARCH-V13-TABLE-SORT）。
/// 等 65 秒，按发出时刻重取时两次的起止时刻至少差 1 分钟。
#[test]
fn ui_search_sort_keeps_range() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"a": 1}));
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    search_quick(&mut b, HOUR_US);
    search_stream(&mut b, "app");
    let first = wait_requests(&mut b, 1, is_search).remove(0);
    std::thread::sleep(Duration::from_secs(65));
    b.click("s-sort");
    let second = wait_requests(&mut b, 2, is_search).remove(1);
    assert_eq!(
        sql_of(&second),
        "SELECT * FROM \"app\" ORDER BY _timestamp ASC"
    );
    assert_eq!(range_of(&second), range_of(&first));
}

#[test]
fn ui_search_highlight_ascii_fold() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"m": "TimeOut at É and é"}));
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add_query(&mut b, "timeout");
    add_query(&mut b, "é");
    let v = b.eval("[...document.querySelectorAll('#s-result td mark')].map(m => m.innerText)");
    let marks: Vec<String> = serde_json::from_value(v).unwrap();
    assert_eq!(marks, vec!["TimeOut", "é"]);
}

#[test]
fn ui_search_paging() {
    let (_fx, s) = start(&[]);
    ingest_150(&s);
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    wait_requests(&mut b, 1, is_histogram);
    let before = data_requests(&mut b).len();
    b.click("s-next");
    let r = wait_requests(&mut b, 2, is_search).remove(1);
    assert_eq!(query_of(&r)["from"], 100);
    assert!(b.wait_finished(&r, WAIT));
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), before + 1);
    assert!(b.wait_until("document.getElementById('s-next').disabled === true", WAIT));
    assert!(!disabled(&mut b, "s-prev"));
}

/// 等结果表的列恰为 `want`。
fn wait_columns(b: &mut Browser, want: &[&str]) {
    let ok = b.wait_until(
        &format!(
            "JSON.stringify([...document.querySelectorAll('#s-result th')].map(t => t.dataset.col)) === {}",
            json!(json!(want).to_string())
        ),
        WAIT,
    );
    assert!(ok, "结果表的列：{:?}，要 {want:?}", columns(b));
}

/// 场景「有正文的数据集缺省只列时刻、一个区分字段与正文」的数据。
fn message_data(s: &Server) {
    ingest_ok(
        s,
        "app",
        r#"[{"message":"m1","level":"error","host":"h1","n":1},{"message":"m2","level":"warn","host":"h1","n":2}]"#,
    );
    let now = now_us();
    wait_visible(
        s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        2,
    );
}

#[test]
fn ui_search_default_columns() {
    let (_fx, s) = start(&[]);
    message_data(&s);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    wait_grouped(&mut b);
    wait_columns(&mut b, &["_timestamp", "level", "message"]);
    let cols = columns(&mut b);
    assert!(
        !cols.contains(&"host".into()) && !cols.contains(&"n".into()),
        "{cols:?}"
    );
}

#[test]
fn ui_search_columns_remembered() {
    let (_fx, s) = start(&[]);
    message_data(&s);
    ingest_ok(
        &s,
        "web",
        r#"[{"message":"w","level":"info","host":"h2"},{"message":"x","level":"warn","host":"h3"}]"#,
    );
    let now = now_us();
    wait_visible(
        &s,
        "SELECT * FROM \"web\"",
        (now - HOUR_US, now + MINUTE_US),
        2,
    );
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    wait_grouped(&mut b);
    wait_columns(&mut b, &["_timestamp", "level", "message"]);
    let n = b.requests().len();
    b.click_sel(&format!("{} [data-col-toggle]", field_sel("host")));
    wait_columns(&mut b, &["_timestamp", "level", "message", "host"]);
    b.click_sel("#s-result th[data-col='level'] .col-remove");
    wait_columns(&mut b, &["_timestamp", "message", "host"]);
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(b.requests().len(), n, "加列或移出列发出了请求");
    b.reopen(&search_url(&s));
    fill_token(&mut b, TOKEN);
    // 重新打开时界面恢复上次的数据集 `app` 并查询（REQ-AMB-UI-SEARCH-V13-LAST-VIEW），填好口令后重查
    reopened_with(&mut b, "app");
    wait_columns(&mut b, &["_timestamp", "message", "host"]);
    pick(&mut b, "web");
    wait_grouped(&mut b);
    wait_columns(&mut b, &["_timestamp", "host", "message"]);
}

// ---------------------------------------------------------------------------
// fields — 字段栏与取值提示（V2 I 组；元素 id：`#s-fields` 字段栏、`#s-fields-filter` 筛选框、`#s-fields-toggle` 收起、
// `#s-fields-show` 显示、`#s-fields-error` 字段列表请求失败；`.fgroup[data-group]` 组（「记录字段」组为空串）、
// `.fgroup-head`（`aria-expanded`）、`.fcount` 字段数、`.field[data-field]` 字段、`.ftype` 类型标记、`.fname` 字段名（点它
// 展开取值，不能展开时为 disabled）、`.fvalue` 取值行（`.fv-text`、`.fv-n`、`.fv-eq`「=」、`.fv-ne`「≠」）、
// `.fvalues-error` 取值请求失败）。字段列表请求按方法 `GET` 与路径以 `/_fields` 结尾区分。
// ---------------------------------------------------------------------------

/// 字段列表请求（REQ-AMB-UI-SEARCH-V13-FIELDS-REQUEST）。
fn is_fields(r: &Request) -> bool {
    r.method == "GET" && r.path().ends_with("/_fields")
}

/// 对字段 `f` 的取值请求（REQ-AMB-UI-SEARCH-V13-VALUES-REQUEST）。
fn is_values_of(r: &Request, f: &str) -> bool {
    sql_of(r).starts_with(&format!("SELECT \"{f}\", count(*)"))
}

fn is_values(r: &Request) -> bool {
    sql_of(r).contains(", count(*) AS n__ FROM ")
}

/// 到此刻为止的字段列表请求。
fn fields_requests(b: &mut Browser) -> Vec<Request> {
    b.requests().into_iter().filter(is_fields).collect()
}

/// 等字段列表请求累计达到 `n` 个，返回全部。
fn wait_fields_requests(b: &mut Browser, n: usize) -> Vec<Request> {
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let rs = fields_requests(b);
        if rs.len() >= n {
            return rs;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{WAIT:?} 内字段列表请求只有 {} 个，要 {n} 个",
            rs.len()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// 在数据集输入框选定 `stream`（填入即从候选中选定）。
fn choose(b: &mut Browser, stream: &str) {
    screen(b, "search");
    b.fill("s-stream", stream);
}

/// 等字段栏列出字段 `f`。
fn wait_field(b: &mut Browser, f: &str) {
    let ok = b.wait_until(
        &format!("document.querySelector({}) !== null", json!(field_sel(f))),
        WAIT,
    );
    assert!(ok, "字段栏未列出 {f}：{}", b.text("s-fields"));
}

fn field_sel(f: &str) -> String {
    format!("#s-fields .fitem[data-field={}]", json!(f))
}

/// 等字段栏按字段概况分好组（「有多个取值」组出现）。
fn wait_grouped(b: &mut Browser) {
    let ok = b.wait_until(
        "document.querySelector('#s-fields .fgroup[data-group=\"many\"]') !== null",
        WAIT,
    );
    assert!(ok, "字段栏没有分组：{}", b.text("s-fields"));
}

/// 字段栏列出的字段名（按显示的先后）。
fn field_names(b: &mut Browser) -> Vec<String> {
    let v = b.eval("[...document.querySelectorAll('#s-fields .fitem')].map(e => e.dataset.field)");
    serde_json::from_value(v).unwrap()
}

/// 字段 `f` 的类型标记。
fn type_mark(b: &mut Browser, f: &str) -> String {
    b.eval(&format!(
        "document.querySelector({}).querySelector('.ftype').innerText",
        json!(field_sel(f))
    ))
    .as_str()
    .unwrap()
    .to_owned()
}

/// 各组：组（`many`、`one`、`none`；不分组时为 `all`）、显示的字段数、是否列出字段、列出的字段名。
fn field_groups(b: &mut Browser) -> Vec<(String, String, bool, Vec<String>)> {
    let v = b.eval(
        "[...document.querySelectorAll('#s-fields .fgroup')].map(g => { const fs = [...g.querySelectorAll('.fitem')].map(e => e.dataset.field); \
         return [g.dataset.group, g.querySelector('.fcount')?.innerText ?? String(fs.length), fs.length > 0, fs]; })",
    );
    serde_json::from_value(v).unwrap()
}

/// 字段 `f` 此刻能不能展开取值。
fn expandable(b: &mut Browser, f: &str) -> bool {
    b.eval(&format!(
        "document.querySelector({}).querySelector('.fname').disabled === false",
        json!(field_sel(f))
    )) == json!(true)
}

/// 点字段 `f` 的名字（展开或收起取值）。
fn toggle_field(b: &mut Browser, f: &str) {
    b.eval(&format!(
        "document.querySelector({}).querySelector('.fname').click()",
        json!(field_sel(f))
    ));
}

/// 字段 `f` 下列出的取值与条数。
fn values_of(b: &mut Browser, f: &str) -> Vec<(String, String)> {
    let v = b.eval(&format!(
        "[...document.querySelector({}).querySelectorAll('.fvalue')].map(e => \
         [e.querySelector('.fv-text').innerText, e.querySelector('.fv-n').innerText])",
        json!(field_sel(f))
    ));
    serde_json::from_value(v).unwrap()
}

/// 等字段 `f` 下列出取值。
fn wait_values(b: &mut Browser, f: &str) {
    let ok = b.wait_until(
        &format!(
            "document.querySelector({}).querySelector('.fvalue') !== null",
            json!(field_sel(f))
        ),
        WAIT,
    );
    assert!(ok, "{f} 下未列出取值：{}", b.text("s-fields"));
}

/// 输入提示的各项。
fn hints(b: &mut Browser) -> Vec<String> {
    assert!(b.wait_until("document.querySelector('#s-hints') !== null", WAIT));
    let v = b.eval("[...document.querySelectorAll('#s-hints li')].map(l => l.innerText)");
    serde_json::from_value(v).unwrap()
}

/// 以 HTTP `status` 与 `reason` 的错误信封改答满足 `pred` 的字段列表请求。
fn answer_fields_error(b: &mut Browser, pred: fn(&Request) -> bool, status: u16, reason: &str) {
    let envelope =
        json!({"code": status, "reason": reason, "message": format!("injected {reason}")});
    b.answer_where(
        move |r| is_fields(r) && pred(r),
        status,
        &[("Content-Type", "application/json")],
        &envelope.to_string(),
    );
}

/// 场景「展开字段时按已生效的条件统计取值」的数据：`level`／`status` 为 error／502 的 3 条、warn／503 的 1 条、
/// info／200 的 2 条（接收时刻）；`host` 为真时每条另有 `host`。
fn level_data(s: &Server, host: bool) {
    let mut records = Vec::new();
    for (level, status, n) in [("error", 502, 3), ("warn", 503, 1), ("info", 200, 2)] {
        for i in 0..n {
            let mut r = json!({"level": level, "status": status});
            if host {
                r["host"] = json!(format!("h{i}"));
            }
            records.push(r);
        }
    }
    ingest_ok(s, "app", &Value::Array(records).to_string());
    let now = now_us();
    wait_visible(
        s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        6,
    );
}

/// 场景「展开字段时按已生效的条件统计取值」：以 `app` 与条件 `status >= 500` 查询，展开 `level`，等它列出取值。
/// 返回检索请求与取值请求。
fn values_shown(s: &Server) -> (Browser, Request, Request) {
    level_data(s, false);
    let mut b = open_in(s, "UTC", |_| {});
    pick(&mut b, "app");
    add_query(&mut b, "status >= 500");
    wait_grouped(&mut b);
    toggle_field(&mut b, "level");
    let v = wait_requests(&mut b, 1, |r| is_values_of(r, "level")).remove(0);
    wait_values(&mut b, "level");
    let r = requests_where(&mut b, is_search).pop().unwrap();
    (b, r, v)
}

#[test]
fn ui_search_fields_request_triggers() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"level": "error"}));
    ingest_now(&s, "web", json!({"path": "/x"}));
    let mut b = open_in(&s, "UTC", |_| {});
    choose(&mut b, "app");
    wait_field(&mut b, "level");
    choose(&mut b, "web");
    wait_field(&mut b, "path");
    choose(&mut b, "web");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(fields_requests(&mut b).len(), 2, "再选定 web 时发出了请求");
    // 选定 web 引起的检索可能得到 429（先前 app 的几个查询还占着服务端的执行名额），「查询」随即不可用；
    // click_query 等它可用再点（见其注释）
    let before_click = b.requests().len();
    click_query(&mut b);
    wait_settled(&mut b, "s");
    let rs = wait_fields_requests(&mut b, 3);
    let paths: Vec<&str> = rs.iter().map(Request::path).collect();
    assert_eq!(
        paths,
        [
            "/api/default/app/_fields",
            "/api/default/web/_fields",
            "/api/default/web/_fields"
        ]
    );
    for r in &rs {
        assert_eq!(r.header("Authorization"), Some("Bearer s3cret"));
    }
    // 第三个在点「查询」之后发出
    let all = b.requests();
    let at = |id: &str| all.iter().position(|r| r.id == id).unwrap();
    assert!(at(&rs[1].id) < before_click && at(&rs[2].id) >= before_click);
}

#[test]
fn ui_search_fields_retry_after_token() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"level": "error"}));
    let mut b = open_search(&s);
    wait_candidates(&mut b);
    choose(&mut b, "app");
    // 字段列表请求得到 401：只在口令处说，字段栏不另报（REQ-AMB-UI-CONSOLE-V15-TOKEN-SUB-401、REQ-AMB-UI-SEARCH-V13-FIELDS-FAIL）
    let first = wait_fields_requests(&mut b, 1).remove(0);
    assert!(b.wait_finished(&first, WAIT), "字段列表请求未收到应答");
    assert_eq!(b.status(&first), Some(401));
    assert!(!b.exists("#s-fields-error"), "{}", b.text("s-fields"));
    assert_eq!(fields_requests(&mut b).len(), 1);
    fill_token(&mut b, TOKEN);
    let r = wait_fields_requests(&mut b, 2).remove(1);
    assert_eq!(r.path(), "/api/default/app/_fields");
    wait_field(&mut b, "level");
}

#[test]
fn ui_search_field_type_hint() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"n": 1, "f": 0.5, "ok": true, "s": "a"}));
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    wait_field(&mut b, "s");
    // 类型标记带说明提示，用键盘聚焦也看得到（REQ-AMB-UI-SEARCH-V13-FIELDS-BAR、REQ-AMB-UI-CONSOLE-V15-EXPLAIN）
    for (f, want) in [
        ("_timestamp", "时刻"),
        ("n", "整数"),
        ("f", "小数"),
        ("ok", "真或假"),
        ("s", "文字"),
    ] {
        let sel = format!("{} .ftype", field_sel(f));
        assert_eq!(assert_explain_by_focus(&mut b, &sel), want, "{f}");
    }
}

#[test]
fn ui_search_fields_table_dataset_change() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"code": "404"}));
    ingest_now(&s, "web", json!({"code": "x"}));
    let mut b = open_in(&s, "UTC", |b| {
        answer_fields_error(
            b,
            |r| r.path() == "/api/default/web/_fields",
            500,
            "internal",
        )
    });
    choose(&mut b, "app");
    wait_field(&mut b, "code");
    choose(&mut b, "web");
    let r = wait_fields_requests(&mut b, 2).remove(1);
    assert!(b.wait_finished(&r, WAIT));
    add(&mut b, "code = 404");
    assert_eq!(to_sql(&mut b), r#"SELECT * FROM "web" WHERE "code" = 404"#);
}

#[test]
fn ui_search_fields_table_kept_on_query() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "typed", json!({"code": "404"}));
    let mut b = open_in(&s, "UTC", |_| {});
    choose(&mut b, "typed");
    wait_field(&mut b, "code");
    add(&mut b, "code = 404");
    let r = query_and_last(&mut b);
    assert_eq!(
        query_of(&r)["sql"],
        json!(r#"SELECT * FROM "typed" WHERE "code" = '404'"#)
    );
    assert_eq!(row_count(&mut b), 1, "{}", b.text("s-result"));
}

#[test]
fn ui_search_fields_bar_types() {
    let (_fx, s) = start(&[]);
    ingest_ok(
        &s,
        "app",
        &json!([{"level": "error", "status": 502, "lat": 0.5, "ok": true}]).to_string(),
    );
    ingest_ok(&s, "app", &json!([{"status": "bad"}]).to_string());
    let now = now_us();
    wait_visible(
        &s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        2,
    );
    let mut b = open_in(&s, "UTC", |_| {});
    choose(&mut b, "app");
    wait_field(&mut b, "status__utf8");
    assert_eq!(
        field_names(&mut b),
        ["_timestamp", "lat", "level", "ok", "status", "status__utf8"]
    );
    let marks: Vec<String> = ["_timestamp", "status", "lat", "ok", "level"]
        .iter()
        .map(|f| type_mark(&mut b, f))
        .collect();
    let distinct: std::collections::BTreeSet<&String> = marks.iter().collect();
    assert_eq!(distinct.len(), 5, "{marks:?}");
    assert_eq!(
        type_mark(&mut b, "status__utf8"),
        type_mark(&mut b, "level")
    );
}

/// 场景「字段栏按字段概况分三组」：`app` 的一条记录，台架把字段概况请求改答为五个字段的概况（`uncovered` 为各行的
/// `uncovered_record_count`）。选定 `app`，等字段栏分组。
fn grouped_fields(s: &Server, uncovered: i64) -> Browser {
    ingest_now(
        s,
        "app",
        json!({"level": "error", "message": "m", "plan": "pro", "rare": "x", "size": 1, "trace": "t"}),
    );
    let row = |field: &str, card: &str, n: i64, single: Value| {
        json!({"dataset": "default/app", "field": field, "type": "Utf8", "record_count": 100, "value_count": n,
               "cardinality": card, "single_value": single, "uncovered_record_count": uncovered})
    };
    let hits = json!([
        row("level", "many", 60, Value::Null),
        row("message", "many", 100, Value::Null),
        row("plan", "one", 100, json!("\"pro\"")),
        row("rare", "none", 0, Value::Null),
        row("trace", "unknown", 100, Value::Null),
    ]);
    let body = json!({"hits": hits, "total": 5, "from": 0, "size": 10000, "took": 1,
                      "scan_files": 0, "scan_bytes": 0, "scan_records": 0});
    let mut b = open_in(s, "UTC", |b| {
        b.answer_where(
            |r| r.method == "POST" && is_profile(r),
            200,
            &[("Content-Type", "application/json")],
            &body.to_string(),
        )
    });
    pick(&mut b, "app");
    wait_grouped(&mut b);
    b
}

#[test]
fn ui_search_fields_groups() {
    let (_fx, s) = start(&[]);
    let mut b = grouped_fields(&s, 0);
    let s5: Vec<String> = ["_timestamp", "level", "message", "size", "trace"]
        .map(String::from)
        .to_vec();
    assert_eq!(
        field_groups(&mut b),
        [
            ("many".into(), "5".into(), true, s5),
            ("one".into(), "1".into(), true, vec!["plan".into()]),
            ("none".into(), "1".into(), false, vec![])
        ]
    );
    let single = b.eval(&format!(
        "document.querySelector({}).querySelector('.fsingle').innerText",
        json!(field_sel("plan"))
    ));
    assert_eq!(single, json!("pro"));
    let ratio = |b: &mut Browser, f: &str| {
        b.eval(&format!(
            "document.querySelector({}).querySelector('.fratio')?.innerText ?? null",
            json!(field_sel(f))
        ))
    };
    assert_eq!(ratio(&mut b, "level"), json!("60%"));
    assert_eq!(ratio(&mut b, "message"), Value::Null);
    assert!(!b.exists(&field_sel("rare")));
    b.click_sel("#s-fields .fgroup[data-group=none] .fgroup-head");
    assert!(b.wait_until(
        &format!(
            "document.querySelector({}) !== null",
            json!(field_sel("rare"))
        ),
        WAIT
    ));
}

#[test]
fn ui_search_fields_filter() {
    let (_fx, s) = start(&[]);
    let mut b = grouped_fields(&s, 0);
    assert!(!b.exists(&field_sel("rare")), "「没有值」组没有收起");
    b.fill("s-fields-filter", "RA");
    assert!(b.wait_until(
        "document.querySelectorAll('#s-fields .fgroup').length === 2",
        WAIT
    ));
    assert_eq!(
        field_groups(&mut b),
        [
            ("many".into(), "1".into(), true, vec!["trace".into()]),
            ("none".into(), "1".into(), true, vec!["rare".into()])
        ]
    );
    assert_eq!(
        b.eval("document.querySelector('#s-fields .fgroup[data-group=none] .fgroup-head').getAttribute('aria-expanded')"),
        json!("true")
    );
    assert_filter_clear(&mut b, "s-fields-filter");
    // 清空后回到没有筛选时的样子：三组都在，「没有值」组收起
    assert!(b.wait_until(
        "document.querySelectorAll('#s-fields .fgroup').length === 3",
        WAIT
    ));
    assert!(
        !b.exists(&field_sel("rare")),
        "清空筛选后「没有值」组没有收起"
    );
}

/// 筛选框的清空按钮（REQ-AMB-UI-CONSOLE-V17-FREEDOM 下由实现给出）：框里有文字时才出现，不在 Tab 顺序里；
/// 点后框为空、按钮消失、焦点回到框里，不发请求。调用前框里已填了文字。
fn assert_filter_clear(b: &mut Browser, id: &str) {
    let clear = format!(
        "document.getElementById({}).parentElement.querySelector('.filter-clear')",
        json!(id)
    );
    assert!(
        b.wait_until(&format!("{clear} !== null"), WAIT),
        "{id}：有文字时没有清空按钮"
    );
    assert_eq!(
        b.eval(&format!(
            "[{clear}.getAttribute('aria-label'), {clear}.tabIndex]"
        )),
        json!(["清空筛选", -1])
    );
    let n = b.requests().len();
    b.eval(&format!("{clear}.click()"));
    assert!(
        b.wait_until(
            &format!(
                "document.getElementById({id}).value === '' && {clear} === null && document.activeElement?.id === {id}",
                id = json!(id)
            ),
            WAIT
        ),
        "{id}：点清空后框没有清空、按钮没有消失或焦点不在框里"
    );
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert_eq!(b.requests().len(), n, "{id}：清空筛选发了请求");
}

#[test]
fn ui_search_fields_collapse_remembered() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    assert!(b.exists("#s-fields"));
    b.click("s-fields-toggle");
    assert!(b.wait_until("document.getElementById('s-fields') === null", WAIT));
    b.reopen(&search_url(&s));
    screen(&mut b, "search");
    assert!(b.wait_until("document.getElementById('s-fields-show') !== null", WAIT));
    assert!(!b.exists("#s-fields"));
}

#[test]
fn ui_search_fields_fail_bar_only() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"level": "error"}));
    let mut b = open_in(&s, "UTC", |b| {
        answer_fields_error(b, |_| true, 503, "unavailable")
    });
    search_stream(&mut b, "app");
    let shown = b.wait_until(
        "document.getElementById('s-fields-error')?.innerText.includes('unavailable') === true",
        WAIT,
    );
    assert!(shown, "{}", b.text("s-fields"));
    let r = wait_requests(&mut b, 1, is_search).remove(0);
    assert!(b.wait_finished(&r, WAIT));
    let err = b.text("s-fields-error");
    assert!(
        err.contains("无法读取字段列表") && err.contains("503"),
        "{err}"
    );
    assert_eq!(row_count(&mut b), 1);
    // 结果区不显示这次失败：没有出错文字，也没有错误信封的 reason（不拿状态码的数字比，它会与记录时刻的微秒数撞上）
    let result = b.text("s-result");
    assert!(
        !result.contains("无法读取") && !result.contains("unavailable"),
        "{result}"
    );
    assert_eq!(
        b.eval("document.querySelector('#s-result .message') === null"),
        json!(true),
        "结果区有出错提示：{result}"
    );
    assert!(!disabled(&mut b, "s-query"));
}

#[test]
fn ui_search_values_request_sql() {
    let (_fx, s) = start(&[]);
    let (_b, r, v) = values_shown(&s);
    assert_eq!(
        query_of(&v)["sql"],
        json!(
            r#"SELECT "level", count(*) AS n__ FROM "app" WHERE "status" >= 500 AND "level" IS NOT NULL GROUP BY "level" ORDER BY n__ DESC LIMIT 10"#
        )
    );
    assert_eq!(range_of(&v), range_of(&r));
    assert_eq!(query_of(&v)["size"], 10);
}

#[test]
fn ui_search_values_request_no_conditions() {
    let (_fx, s) = start(&[]);
    level_data(&s, false);
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    wait_field(&mut b, "level");
    toggle_field(&mut b, "level");
    let v = wait_requests(&mut b, 1, |r| is_values_of(r, "level")).remove(0);
    assert_eq!(
        query_of(&v)["sql"],
        json!(
            r#"SELECT "level", count(*) AS n__ FROM "app" WHERE "level" IS NOT NULL GROUP BY "level" ORDER BY n__ DESC LIMIT 10"#
        )
    );
}

#[test]
fn ui_search_values_sql_mode_disabled() {
    let (_fx, s) = start(&[]);
    level_data(&s, false);
    let mut b = open_in(&s, "UTC", |_| {});
    choose(&mut b, "app");
    wait_field(&mut b, "level");
    search_sql(&mut b, "SELECT * FROM \"app\"");
    assert!(!expandable(&mut b, "level"));
    toggle_field(&mut b, "level");
    std::thread::sleep(Duration::from_millis(500));
    assert!(requests_where(&mut b, |r| is_values_of(r, "level")).is_empty());
}

#[test]
fn ui_search_values_one_at_a_time() {
    let fx = common::Fixture::new();
    let gate = Gate::new(&fx, "query.after_admission");
    gate.release();
    let s = start_gated(&fx, &[], &gate);
    level_data(&s, true);
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    wait_field(&mut b, "host");
    gate.hold();
    toggle_field(&mut b, "level");
    wait_requests(&mut b, 1, |r| is_values_of(r, "level"));
    gate.wait_held(1);
    assert!(!expandable(&mut b, "host"));
    toggle_field(&mut b, "host");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(requests_where(&mut b, is_values).len(), 1);
    gate.release();
    wait_values(&mut b, "level");
    assert!(expandable(&mut b, "host"));
}

#[test]
fn ui_search_values_show() {
    let (_fx, s) = start(&[]);
    let (mut b, _, _) = values_shown(&s);
    assert_eq!(
        values_of(&mut b, "level"),
        [("error".into(), "3".into()), ("warn".into(), "1".into())]
    );
}

#[test]
fn ui_search_values_memory_exceeded() {
    // 每条记录的 msg 各不相同：按 msg 分组要留住全部取值，检索请求与分布请求只留少量状态
    let fx = common::Fixture::new();
    // 40 万条分 20 批摄取：分组的计量用量随不同取值的个数增长，检索请求（前 100 行）的用量不随条数增长。
    // 实测：检索请求要 4～8 MiB，取值请求 20 万条时要 16～32 MiB、40 万条时要 32～64 MiB
    let bodies: Vec<String> = (0..20)
        .map(|k| {
            let records: Vec<Value> = (k * 20_000..(k + 1) * 20_000)
                .map(|i| json!({"msg": format!("m{i:07}-{:016x}", (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15))}))
                .collect();
            Value::Array(records).to_string()
        })
        .collect();
    let batches: Vec<(&str, &str)> = bodies.iter().map(|b| ("app", b.as_str())).collect();
    common::gov::committed(&fx, &batches);
    let now = now_us();
    let range = (now - HOUR_US, now + MINUTE_US);
    // 检索屏发出的检索请求、分布请求与计数请求，`size` 与界面相同
    let screen = [
        ("SELECT * FROM \"app\"", 100),
        (
            "SELECT histogram(_timestamp, '1m') AS t, count(*) AS n FROM \"app\" \
             GROUP BY histogram(_timestamp, '1m') ORDER BY t",
            1000,
        ),
        ("SELECT count(*) AS n FROM \"app\"", 1),
    ];
    let values = "SELECT \"msg\", count(*) AS n__ FROM \"app\" WHERE \"msg\" IS NOT NULL \
                  GROUP BY \"msg\" ORDER BY n__ DESC LIMIT 10";
    // 上限 X：2 的整数次幂中、使上面三种请求各单独作答 5 次都回 200 的最小者（逐次加倍求得）
    let mut x: u64 = 1 << 16;
    let s = loop {
        let limit = x.to_string();
        let s = fx.start(&[("query.max_memory_bytes", Some(&limit))]);
        let ok = (0..5).all(|_| {
            screen.iter().all(|&(q, size)| {
                let body = json!({"query": {"sql": q, "start_time": range.0,
                                            "end_time": range.1, "size": size}});
                let r = s.request(
                    "POST",
                    "/api/default/_search",
                    &[("Authorization", common::BEARER)],
                    body.to_string().as_bytes(),
                );
                assert!(
                    r.status == 200 || r.json()["reason"] == "query_memory_exceeded",
                    "{q}：{}",
                    r.text()
                );
                r.status == 200
            })
        });
        if ok {
            break s;
        }
        drop(s);
        x *= 2;
        assert!(x <= 1 << 30, "上限加到 1 GiB 检索请求或分布请求仍越限");
    };
    let r = common::gov::query(&s, values, range);
    assert_eq!(
        r.json()["reason"],
        "query_memory_exceeded",
        "前提：上限 {x} 下取值请求越限：{}",
        r.text()
    );
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    wait_field(&mut b, "msg");
    toggle_field(&mut b, "msg");
    let ok = b.wait_until(
        &format!(
            "document.querySelector({}).querySelector('.fvalues-error') !== null",
            json!(field_sel("msg"))
        ),
        WAIT,
    );
    assert!(ok, "{}", b.text("s-fields"));
    assert_eq!(
        b.eval(&format!(
            "document.querySelector({}).querySelector('.fvalues-error').innerText",
            json!(field_sel("msg"))
        )),
        json!("取值太多，无法统计")
    );
    let result = b.text("s-result");
    assert!(
        !result.contains("内存") && !result.contains("取值太多"),
        "{result}"
    );
    assert_eq!(row_count(&mut b), 100);
    assert!(!disabled(&mut b, "s-query"));
}

#[test]
fn ui_search_values_reset_on_query() {
    let (_fx, s) = start(&[]);
    let (mut b, _, _) = values_shown(&s);
    click_query(&mut b);
    wait_requests(&mut b, 2, is_search);
    wait_settled(&mut b, "s");
    assert!(!b.exists("#s-fields .fvalue"), "{}", b.text("s-fields"));
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(requests_where(&mut b, is_values).len(), 1);
}

#[test]
fn ui_search_input_hints_field_table() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"level": "error"}));
    let mut b = open_in(&s, "UTC", |_| {});
    choose(&mut b, "app");
    wait_field(&mut b, "level");
    b.fill("s-cond-input", "lev");
    let h = hints(&mut b);
    assert!(h.contains(&"level".into()), "{h:?}");
    pick_last_fulltext(&mut b, "lev");
}

#[test]
fn ui_search_input_hints_values() {
    let (_fx, s) = start(&[]);
    let (mut b, _, _) = values_shown(&s);
    b.fill("s-cond-input", "level = ");
    let h = hints(&mut b);
    assert!(
        h.contains(&"error".into()) && h.contains(&"warn".into()),
        "{h:?}"
    );
    // `level = ` 是不完整的输入，不提供全文项（REQ-AMB-UI-SEARCH-V13-INPUT-HINTS）
    assert!(!has_fulltext_hint(&mut b), "{h:?}");
}

#[test]
fn ui_search_literal_typed() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "typed", json!({"code": "404", "n": 7}));
    let mut b = open_in(&s, "UTC", |_| {});
    choose(&mut b, "typed");
    wait_field(&mut b, "code");
    for t in ["code = 404", "n = 7", "code != \"5\""] {
        add(&mut b, t);
    }
    assert_eq!(
        to_sql(&mut b),
        r#"SELECT * FROM "typed" WHERE "code" = '404' AND "n" = 7 AND "code" != '5'"#
    );
}

#[test]
fn ui_search_field_profile_request() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"level": "error"}));
    let mut b = open_in(&s, "UTC", |_| {});
    let r1 = pick(&mut b, "app");
    let p = wait_requests(&mut b, 1, is_profile).remove(0);
    assert_eq!(
        sql_of(&p),
        "SELECT * FROM _field_profile WHERE dataset = 'default/app'"
    );
    assert_eq!(range_of(&p), range_of(&r1));
    assert_eq!(query_of(&p)["size"], 10000);
    wait_field(&mut b, "level");
    add_query(&mut b, "level = error");
    query(&mut b);
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        requests_where(&mut b, is_profile).len(),
        1,
        "加减条件或点「查询」发出了字段概况请求"
    );
    let r4 = searched_by(&mut b, |b| search_quick(b, 24 * HOUR_US));
    let p2 = wait_requests(&mut b, 2, is_profile).remove(1);
    assert_eq!(range_of(&p2), range_of(&r4));
}

#[test]
fn ui_search_field_profile_uncovered() {
    let (_fx, s) = start(&[]);
    let mut b = grouped_fields(&s, 1200);
    let title =
        b.eval("document.querySelector('#s-fields .fgroup[data-group=many] .fgroup-head').title");
    assert_eq!(title, json!("有 1200 条记录没有计入"));
}

#[test]
fn ui_search_field_profile_stable_under_conditions() {
    let (_fx, s) = start(&[]);
    let mut recs = Vec::new();
    for (level, n) in [("error", 3), ("warn", 2)] {
        for _ in 0..n {
            recs.push(json!({"level": level, "plan": "pro"}));
        }
    }
    ingest_ok(&s, "app", &Value::Array(recs).to_string());
    let now = now_us();
    wait_visible(
        &s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        5,
    );
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    wait_grouped(&mut b);
    let check = |b: &mut Browser| {
        let g = field_groups(b);
        let of = |k: &str| {
            g.iter()
                .find(|x| x.0 == k)
                .map(|x| x.3.clone())
                .unwrap_or_default()
        };
        assert!(of("many").contains(&"level".into()), "{g:?}");
        assert!(of("one").contains(&"plan".into()), "{g:?}");
        let single = b.eval(&format!(
            "document.querySelector({}).querySelector('.fsingle').innerText",
            json!(field_sel("plan"))
        ));
        assert_eq!(single, json!("pro"));
    };
    check(&mut b);
    add_query(&mut b, "level = error");
    check(&mut b);
}

#[test]
fn ui_search_field_profile_fail_ungrouped() {
    let (_fx, s) = start(&[]);
    ingest_ok(
        &s,
        "app",
        r#"[{"level":"error","b":1},{"level":"warn","a":2}]"#,
    );
    let now = now_us();
    wait_visible(
        &s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        2,
    );
    let mut b = open_in(&s, "UTC", |b| {
        answer_error(b, is_profile, 503, "unavailable")
    });
    pick(&mut b, "app");
    let p = wait_requests(&mut b, 1, is_profile).remove(0);
    assert!(b.wait_finished(&p, WAIT));
    wait_field(&mut b, "level");
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        field_groups(&mut b),
        [(
            "all".into(),
            "4".into(),
            true,
            ["_timestamp", "a", "b", "level"].map(String::from).to_vec()
        )]
    );
    assert_eq!(row_count(&mut b), 2);
    assert!(
        !b.exists("#s-result .notice--error"),
        "{}",
        b.text("s-result")
    );
    assert!(!disabled(&mut b, "s-query"));
}

/// 点字段 `f` 下取值为 `text` 的那一行（`ne` 为真时点它的「≠」）。
fn click_value(b: &mut Browser, f: &str, text: &str, ne: bool) {
    b.eval(&format!(
        "[...document.querySelector({}).querySelectorAll('.fvalue')].find(e => e.querySelector('.fv-text').innerText === {}).querySelector({}).click()",
        json!(field_sel(f)),
        json!(text),
        json!(if ne { ".fv-ne" } else { ".fv-eq" })
    ));
}

/// 场景「点取值立即筛选并重新统计」：在 `values_shown` 之后点 `level` 下 `error` 那一行，等结果与重新统计的取值。
fn value_clicked(s: &Server) -> (Browser, Request, Request) {
    let (mut b, _, _) = values_shown(s);
    let nv = requests_where(&mut b, is_values).len();
    let r = searched_by(&mut b, |b| click_value(b, "level", "error", false));
    let v = wait_requests(&mut b, nv + 1, is_values).remove(nv);
    assert!(b.wait_finished(&v, WAIT));
    wait_values(&mut b, "level");
    (b, r, v)
}

#[test]
fn ui_search_values_click_filters() {
    let (_fx, s) = start(&[]);
    let (mut b, r, v) = value_clicked(&s);
    assert_eq!(
        sql_of(&r),
        r#"SELECT * FROM "app" WHERE "status" >= 500 AND "level" = 'error'"#
    );
    assert_eq!(
        sql_of(&v),
        r#"SELECT "level", count(*) AS n__ FROM "app" WHERE "status" >= 500 AND "level" = 'error' AND "level" IS NOT NULL GROUP BY "level" ORDER BY n__ DESC LIMIT 10"#
    );
    assert_eq!(values_of(&mut b, "level"), [("error".into(), "3".into())]);
    assert_eq!(
        b.eval(&format!(
            "document.querySelector({}).querySelector('.fvalue .fv-eq').getAttribute('aria-pressed')",
            json!(field_sel("level"))
        )),
        json!("true")
    );
}

#[test]
fn ui_search_values_add_applies_staged() {
    let (_fx, s) = start(&[]);
    let (mut b, _, _) = values_shown(&s);
    let n = data_requests(&mut b).len();
    add(&mut b, "status <= 502");
    std::thread::sleep(Duration::from_millis(1000));
    assert_eq!(data_requests(&mut b).len(), n, "回车发出了请求");
    assert!(b.exists("#s-staged"), "「查询」旁没有标记");
    let m = requests_where(&mut b, is_search).len();
    let r = searched_by(&mut b, |b| click_value(b, "level", "error", false));
    no_new_search(&mut b, m + 1, 500);
    assert_eq!(
        sql_of(&r),
        r#"SELECT * FROM "app" WHERE "status" >= 500 AND "status" <= 502 AND "level" = 'error'"#
    );
    assert!(!b.exists("#s-staged"), "标记未消失");
}

#[test]
fn ui_search_values_toggle_and_exclude() {
    let (_fx, s) = start(&[]);
    let (mut b, _, _) = value_clicked(&s);
    let nv = requests_where(&mut b, is_values).len();
    let r = searched_by(&mut b, |b| click_value(b, "level", "error", false));
    assert_eq!(sql_of(&r), r#"SELECT * FROM "app" WHERE "status" >= 500"#);
    let v = wait_requests(&mut b, nv + 1, is_values).remove(nv);
    assert!(b.wait_finished(&v, WAIT));
    assert!(
        b.wait_until(
            &format!(
                "[...document.querySelector({}).querySelectorAll('.fv-text')].some(e => e.innerText === 'warn')",
                json!(field_sel("level"))
            ),
            WAIT
        ),
        "{}",
        b.text("s-fields")
    );
    let r = searched_by(&mut b, |b| click_value(b, "level", "warn", true));
    assert_eq!(
        sql_of(&r),
        r#"SELECT * FROM "app" WHERE "status" >= 500 AND "level" != 'warn'"#
    );
}

// ---------------------------------------------------------------------------
// detail — 单条详情（元素 id：`#s-detail` 停靠在结果表右侧的一栏、`#s-detail-pos`「i / n」（该行在本页中的位置）、`#s-detail-time`
// 时刻（悬停的 `title` 带 UTC 写法）、`#s-detail-prev`「上一条」、`#s-detail-next`「下一条」、`#s-detail-tab-fields` 与 `#s-detail-tab-json` 两页、
// `#s-detail-filter` 筛选框、`#s-detail-fields tbody[data-group]` 各组（主组的组名为空串，只有一个取值的一组为 `one`）与其中的
// `tr[data-key]`、`.add-eq`「= 加入」、`.add-ne`「≠ 排除」、`.add-col`「加为列」、`#s-detail-json` 原始 JSON、`#s-detail-close`「关闭」）
// ---------------------------------------------------------------------------

/// 查询 `stream` 并等分布请求收到应答，返回此时的数据请求数（之后再数请求，不受它们干扰）。
fn searched(b: &mut Browser, stream: &str) -> usize {
    search_stream(b, stream);
    let h = wait_requests(b, 1, is_histogram).remove(0);
    assert!(b.wait_finished(&h, WAIT), "分布请求未收到应答");
    data_requests(b).len()
}

/// 点结果表第 `n` 行（从 1 起）打开详情。
fn open_detail(b: &mut Browser, n: usize) {
    b.click_sel(&format!("#s-result tbody tr:nth-child({n})"));
    assert!(
        b.wait_until("document.getElementById('s-detail') !== null", WAIT),
        "详情未打开"
    );
}

/// 详情字段页的各组：组名与组内的键。
fn detail_groups(b: &mut Browser) -> Vec<(String, Vec<String>)> {
    let v = b.eval(
        "[...document.querySelectorAll('#s-detail-fields tbody')].map(g => \
         [g.dataset.group, [...g.querySelectorAll('tr[data-key]')].map(t => t.dataset.key)])",
    );
    serde_json::from_value(v).unwrap()
}

/// 点详情中字段 `key` 的按钮（`add-eq` 或 `add-ne`）。
fn detail_add(b: &mut Browser, key: &str, class: &str) {
    b.click_sel(&format!("#s-detail tr[data-key={}] .{class}", json!(key)));
}

/// `app` 中三条记录（`n` 为 1、2、3）。
fn three_records(s: &Server) {
    let now = now_us();
    for n in 1..=3 {
        ingest_ok(s, "app", &json!([{"n": n}]).to_string());
    }
    wait_visible(
        s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        3,
    );
}

/// 场景「只有一个取值的字段排在最后，字段可筛选」的两条记录；`_timestamp` 取整分钟，界面上的时刻里不会出现筛选词
/// `502`。`message` 为 `m` 的那一条较晚，排在结果表第 1 行。
fn grouped_record(s: &Server) {
    let now = now_us();
    let t = now - now.rem_euclid(MINUTE_US) - MINUTE_US;
    ingest_at(
        s,
        "app",
        t,
        json!({"message":"m","level":"error","http.status":502,"plan":"pro"}),
    );
    ingest_at(
        s,
        "app",
        t - MINUTE_US,
        json!({"message":"n","level":"warn","http.status":200,"plan":"pro"}),
    );
    wait_visible(
        s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        2,
    );
}

#[test]
fn ui_search_detail_open() {
    let (_fx, s) = start(&[]);
    three_records(&s);
    let mut b = open_in(&s, "UTC", |_| {});
    let n = searched(&mut b, "app");
    assert_eq!(row_count(&mut b), 3);
    open_detail(&mut b, 2);
    assert_eq!(b.text("s-detail-pos"), "2 / 3");
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(data_requests(&mut b).len(), n, "打开详情发出了请求");
}

#[test]
fn ui_search_detail_header() {
    let (_fx, s) = start(&[]);
    let t = 1_792_137_600_000_000;
    ingest_at(&s, "app", t, json!({"k": "v"}));
    wait_visible(&s, "SELECT * FROM \"app\"", (t, t + MINUTE_US), 1);
    let mut b = open_in(&s, "Asia/Shanghai", |_| {});
    fill_range(&mut b, "app", "2026-10-16 15:00", "2026-10-16 17:00");
    open_detail(&mut b, 1);
    assert_eq!(b.text("s-detail-time"), "2026-10-16 16:00:00.000000");
    let title = b.eval("document.getElementById('s-detail-time').title");
    assert!(
        title
            .as_str()
            .unwrap_or_default()
            .contains("2026-10-16T08:00:00.000000Z"),
        "{title}"
    );
}

#[test]
fn ui_search_detail_groups() {
    let (_fx, s) = start(&[]);
    grouped_record(&s);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    wait_grouped(&mut b);
    open_detail(&mut b, 1);
    let groups = detail_groups(&mut b);
    let names: Vec<&str> = groups.iter().map(|(g, _)| g.as_str()).collect();
    assert_eq!(names, ["", "one"], "{groups:?}");
    assert_eq!(groups[0].1[0], "message", "{groups:?}");
    for k in ["level", "http.status"] {
        assert!(groups[0].1.contains(&k.to_owned()), "{k}：{groups:?}");
    }
    assert_eq!(groups[1].1, ["plan"]);
    // 分组标题在 `plan` 之前
    assert!(b.exists("#s-detail-fields tbody[data-group=one] tr.group-name + tr[data-key=plan]"));
    b.fill("s-detail-filter", "502");
    let shown: Vec<String> = detail_groups(&mut b)
        .into_iter()
        .flat_map(|(_, keys)| keys)
        .collect();
    assert_eq!(shown, ["http.status"]);
    assert_filter_clear(&mut b, "s-detail-filter");
    let groups = detail_groups(&mut b);
    let names: Vec<&str> = groups.iter().map(|(g, _)| g.as_str()).collect();
    assert_eq!(
        names,
        ["", "one"],
        "清空筛选后字段页没有回到全部字段：{groups:?}"
    );
}

#[test]
fn ui_search_detail_json() {
    let (_fx, s) = start(&[]);
    grouped_record(&s);
    let mut b = open_in(&s, "UTC", |_| {});
    searched(&mut b, "app");
    open_detail(&mut b, 1);
    assert!(b.text("s-detail").contains('m'));
    b.click("s-detail-tab-json");
    assert!(b.wait_until("document.getElementById('s-detail-json') !== null", WAIT));
    let shown: Value = serde_json::from_str(&b.text("s-detail-json")).expect("原始 JSON 页是 JSON");
    let r = requests_where(&mut b, is_search).pop().unwrap();
    let hits = query_ok(&s, query_of(&r)["sql"].as_str().unwrap(), range_of(&r));
    assert_eq!(shown, hits[0]);
}

#[test]
fn ui_search_detail_add() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"code": "404", "status": 502}));
    let mut b = open_in(&s, "UTC", |_| {});
    searched(&mut b, "app");
    open_detail(&mut b, 1);
    let r = searched_by(&mut b, |b| detail_add(b, "code", "add-eq"));
    assert_eq!(sql_of(&r), "SELECT * FROM \"app\" WHERE \"code\" = '404'");
    // 详情仍然开着，显示同一条记录（DETAIL-FOLLOW）
    assert!(b.exists("#s-detail"), "加入后详情关了");
    assert!(b.text("s-detail").contains("404"), "{}", b.text("s-detail"));
    let r = searched_by(&mut b, |b| detail_add(b, "status", "add-ne"));
    assert_eq!(
        sql_of(&r),
        "SELECT * FROM \"app\" WHERE \"code\" = '404' AND \"status\" != 502"
    );
    assert_eq!(row_count(&mut b), 0);
    assert!(
        b.wait_until("document.getElementById('s-detail') === null", WAIT),
        "结果为空时详情没有关闭"
    );
}

#[test]
fn ui_search_detail_add_sql_cursor() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"host": "h1"}));
    let mut b = open_in(&s, "UTC", |_| {});
    search_sql(&mut b, "SELECT * FROM \"app\"");
    let text = "SELECT * FROM \"app\" WHERE  LIMIT 5";
    b.fill("s-sql", text);
    let at = text.find("WHERE ").unwrap() + "WHERE ".len();
    b.eval(&format!(
        "(() => {{ const e = document.getElementById('s-sql'); e.focus(); e.setSelectionRange({}, {}); }})()",
        text.len(), text.len()
    ));
    // 用真实键盘事件移动光标，使浏览器触发输入框的选择事件。
    for _ in at..text.len() {
        for kind in ["keyDown", "keyUp"] {
            b.call(
                "Input.dispatchKeyEvent",
                json!({"type": kind, "key": "ArrowLeft", "code": "ArrowLeft", "windowsVirtualKeyCode": 37}),
            );
        }
    }
    open_detail(&mut b, 1);
    detail_add(&mut b, "host", "add-eq");
    assert_eq!(
        b.value("s-sql"),
        "SELECT * FROM \"app\" WHERE \"host\" = 'h1' LIMIT 5"
    );
}

#[test]
fn ui_search_detail_nav_stops() {
    let (_fx, s) = start(&[]);
    three_records(&s);
    let mut b = open_in(&s, "UTC", |_| {});
    let n = searched(&mut b, "app");
    assert_eq!(row_count(&mut b), 3);
    open_detail(&mut b, 3);
    b.press("s-detail", "ArrowDown");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(b.text("s-detail-pos"), "3 / 3");
    assert!(
        disabled(&mut b, "s-detail-next"),
        "最后一行时「下一条」可用"
    );
    assert!(!disabled(&mut b, "s-detail-prev"));
    // 本页不满，没有下一页：不提示翻页
    assert!(!b.exists("#s-detail-edge"), "{}", b.text("s-detail"));
    assert_eq!(data_requests(&mut b).len(), n, "按 ↓ 发出了请求");
    b.press("s-detail", "Escape");
    assert!(b.wait_until("document.getElementById('s-detail') === null", WAIT));
}

/// 场景「点一行打开详情且不发请求」：`app` 三条记录，查询后打开第 2 行的详情，返回此时的数据请求数。
fn detail_opened(s: &Server) -> (Browser, usize) {
    three_records(s);
    let mut b = open_in(s, "UTC", |_| {});
    let n = searched(&mut b, "app");
    open_detail(&mut b, 2);
    (b, n)
}

#[test]
fn ui_search_detail_docked() {
    let (_fx, s) = start(&[]);
    let (mut b, n) = detail_opened(&s);
    // 详情在结果表旁：不遮住表里的任何一行
    let overlap = b.eval(
        "(() => { const d = document.getElementById('s-detail').getBoundingClientRect(); \
         const c = document.querySelector('#s-result .s-table').getBoundingClientRect(); \
         return [...document.querySelectorAll('#s-result tbody tr')].map(r => r.getBoundingClientRect()) \
           .map(r => ({left: Math.max(r.left, c.left), right: Math.min(r.right, c.right), top: Math.max(r.top, c.top), bottom: Math.min(r.bottom, c.bottom)})) \
           .filter(r => r.left < r.right && r.top < r.bottom && r.left < d.right && d.left < r.right && r.top < d.bottom && d.top < r.bottom).length; })()",
    );
    assert_eq!(overlap, json!(0), "详情遮住了结果表的行");
    assert_eq!(row_count(&mut b), 3);
    b.click_sel("#s-result tbody tr:nth-child(3)");
    assert!(b.wait_until(
        "document.getElementById('s-detail-pos').innerText.includes('3 / 3')",
        WAIT
    ));
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), n, "点另一行发出了请求");
}

#[test]
fn ui_search_detail_open_paging() {
    let (_fx, s) = start(&[]);
    ingest_150(&s);
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    open_detail(&mut b, 100);
    assert!(
        b.text("s-detail-pos").contains("100 / 100"),
        "{}",
        b.text("s-detail-pos")
    );
    assert!(
        disabled(&mut b, "s-detail-next"),
        "第 100 行的「下一条」可用"
    );
    assert!(!disabled(&mut b, "s-next"), "「下一页」不可点");
    searched_by(&mut b, |b| b.click("s-next"));
    assert!(b.exists("#s-detail"), "翻页后详情关了");
    assert!(
        b.wait_until(
            "document.getElementById('s-detail-pos').innerText.includes('1 / 50')",
            WAIT
        ),
        "{}",
        b.text("s-detail-pos")
    );
}

#[test]
fn ui_search_detail_close() {
    let (_fx, s) = start(&[]);
    let (mut b, n) = detail_opened(&s);
    assert!(!b.text("s-detail").contains("关闭并查询"));
    assert!(!b.exists("#s-detail-close-query"));
    b.click("s-detail-close");
    assert!(b.wait_until("document.getElementById('s-detail') === null", WAIT));
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), n, "关闭详情发出了请求");
    assert_eq!(
        b.eval(
            "document.querySelector('#s-result tbody tr:nth-child(2)').classList.contains('viewed')"
        ),
        json!(true)
    );
}

/// 等详情里「已复制」一类的提示消失（下一次复制前；它显示一会儿后自己消失）。
fn wait_copied_gone(b: &mut Browser) {
    assert!(
        b.wait_until(
            "document.getElementById('s-detail-copied').innerText.trim() === ''",
            WAIT
        ),
        "复制的提示没有消失"
    );
}

/// 点 `selector` 复制，等界面说「已复制」，返回剪贴板里的文字。
fn copy_by(b: &mut Browser, selector: &str) -> String {
    wait_copied_gone(b);
    b.click_sel(selector);
    assert!(
        b.wait_until(
            "document.getElementById('s-detail-copied').innerText === '已复制'",
            WAIT
        ),
        "点 {selector} 后没有显示「已复制」：{}",
        b.text("s-detail-copied")
    );
    b.clipboard()
}

#[test]
fn ui_search_detail_copy() {
    let (_fx, s) = start(&[]);
    ingest_now(
        &s,
        "app",
        json!({"message": "m", "trace_id": "abc-123", "code": 404}),
    );
    let mut b = open_in(&s, "UTC", |_| {});
    b.grant_clipboard();
    let r = searched_by(&mut b, |b| search_pick(b, "app"));
    open_detail(&mut b, 1);
    let n = data_requests(&mut b).len();
    // 「复制」写原始值：字符串不带引号，其余为原始 JSON 文本（REQ-AMB-UI-SEARCH-V13-DETAIL-COPY）
    assert_eq!(
        copy_by(&mut b, "#s-detail tr[data-key='trace_id'] .copy"),
        "abc-123"
    );
    assert_eq!(
        copy_by(&mut b, "#s-detail tr[data-key='code'] .copy"),
        "404"
    );
    b.click("s-detail-tab-json");
    assert!(b.wait_until(
        "document.getElementById('s-detail-copy-all') !== null",
        WAIT
    ));
    let whole = copy_by(&mut b, "#s-detail-copy-all");
    let got: Value = serde_json::from_str(&whole)
        .unwrap_or_else(|e| panic!("复制整条不是 JSON（{e}）：{whole}"));
    // 同一请求由测试直接再发一次：该 hit 相同
    let resp = s.request(
        "POST",
        "/api/default/_search",
        &[("Authorization", common::BEARER)],
        r.body.as_deref().unwrap().as_bytes(),
    );
    assert_eq!(got, resp.json()["hits"][0]);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(data_requests(&mut b).len(), n, "复制发出了请求");
}

#[test]
fn ui_search_detail_long_value() {
    let (_fx, s) = start(&[]);
    let p = "x".repeat(2000);
    ingest_now(&s, "app", json!({"message": "m", "payload": p}));
    let mut b = open_in(&s, "UTC", |_| {});
    b.grant_clipboard();
    search_stream(&mut b, "app");
    open_detail(&mut b, 1);
    let shown = |b: &mut Browser| -> String {
        b.eval(
            "(() => { const td = document.querySelector(\"#s-detail tr[data-key='payload'] td.value\"); \
             return [...td.childNodes].filter(n => n.nodeName !== 'BUTTON').map(n => n.textContent).join(''); })()",
        )
        .as_str()
        .unwrap_or_default()
        .to_owned()
    };
    let toggle = |b: &mut Browser| -> String {
        b.eval("document.querySelector(\"#s-detail tr[data-key='payload'] td.value button\")?.innerText ?? null")
            .as_str()
            .unwrap_or_default()
            .to_owned()
    };
    // 长于 500 个字符：缺省只显示前 500 个字符接「…」，旁有「展开」（REQ-AMB-UI-SEARCH-V13-DETAIL-LONG）
    assert_eq!(shown(&mut b), format!("{}…", "x".repeat(500)));
    assert_eq!(toggle(&mut b), "展开");
    b.click_sel("#s-detail tr[data-key='payload'] td.value button");
    assert!(b.wait_until(
        "document.querySelector(\"#s-detail tr[data-key='payload'] td.value button\").innerText === '收起'",
        WAIT
    ));
    assert_eq!(shown(&mut b), p);
    assert_eq!(toggle(&mut b), "收起");
    // 复制总是全文
    assert_eq!(copy_by(&mut b, "#s-detail tr[data-key='payload'] .copy"), p);
}

// 详情刚打开就点「展开」也生效（不绑场景）：打开详情与点「展开」在同一段脚本里做，中间只让出微任务（界面在微任务里渲染），
// 不让浏览器绘制，于是点击一定落在详情首次绘制之前。展开状态若由绘制后才执行的 effect 清空，这一下就会被收回。
#[test]
fn ui_search_detail_expand_at_once() {
    let (_fx, s) = start(&[]);
    let p = "x".repeat(2000);
    ingest_now(&s, "app", json!({"message": "m", "payload": p}));
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    let btn = "#s-detail tr[data-key='payload'] td.value button";
    let clicked = b.eval(&format!(
        "(async () => {{ document.querySelector('#s-result tbody tr:nth-child(1)').click(); \
           let e = null; \
           for (let i = 0; i < 1000 && e === null; i++) {{ await Promise.resolve(); e = document.querySelector({sel}); }} \
           if (e === null) return '没有「展开」'; \
           const before = e.innerText; e.click(); return before; }})()",
        sel = json!(btn)
    ));
    assert_eq!(clicked, json!("展开"));
    assert!(
        b.wait_until(
            &format!(
                "document.querySelector({})?.innerText === '收起'",
                json!(btn)
            ),
            WAIT
        ),
        "点了「展开」没有变成「收起」"
    );
    // 详情绘制、effect 都执行过之后仍是展开的
    std::thread::sleep(std::time::Duration::from_millis(500));
    assert_eq!(
        b.eval(&format!(
            "document.querySelector({})?.innerText",
            json!(btn)
        )),
        json!("收起"),
        "展开之后又被收回了"
    );
}

// 数据集框输入之后紧接着按 ↓ 也生效（不绑场景）：输入与按键在同一段脚本里做，中间只让出微任务，按键落在绘制之前。
// 选中项若由绘制后才执行的 effect 归零，↓ 移到的第 2 项就会被拨回第 1 项。
#[test]
fn ui_search_dataset_arrow_at_once() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"a"}]"#);
    ingest_ok(&s, "app2", r#"[{"msg":"b"}]"#);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    wait_candidates(&mut b);
    b.eval(
        "(async () => { const e = document.getElementById('s-stream'); e.focus(); \
           e.value = 'ap'; e.dispatchEvent(new InputEvent('input', { bubbles: true, inputType: 'insertText', data: 'p' })); \
           for (let i = 0; i < 50; i++) await Promise.resolve(); \
           e.dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowDown', bubbles: true, cancelable: true })); \
           for (let i = 0; i < 50; i++) await Promise.resolve(); })()",
    );
    std::thread::sleep(std::time::Duration::from_millis(500));
    assert_eq!(
        b.eval("document.getElementById('s-stream').getAttribute('aria-activedescendant')"),
        json!("s-stream-option-1"),
        "按 ↓ 移到的第 2 项被拨回了"
    );
}

// ---------------------------------------------------------------------------
// context — 上下文浏览（REQ-AMB-UI-SEARCH-V13 J 组；元素 id：详情里的 `#s-detail-context`「看前后记录」与 `#s-detail-keep`
// 「保留当前条件」，结果表之外的 `#s-context`（显示 t）、`#s-context-back`「返回检索结果」、`#s-context-few`（前后不足 20 条）、
// `#s-context-center-missing`（标不出中心行），中心行为结果表中带 `center` 类的 `tr`）
// ---------------------------------------------------------------------------

/// 2026-10-16T08:00:00Z。
const CTX_T0: i64 = 1_792_137_600_000_000;

/// stream `stream` 中 `n` 条记录：第 k 条为 `{"seq":k}`、`_timestamp` 为 2026-10-16T08:00:00Z 之后第 k 秒。
fn seq_records(s: &Server, stream: &str, n: i64) {
    let records: Vec<Value> = (0..n)
        .map(|k| json!({"seq": k, "_timestamp": common::gov::rfc3339(CTX_T0 + k * 1_000_000)}))
        .collect();
    ingest_ok(s, stream, &json!(records).to_string());
    wait_visible(
        s,
        &format!("SELECT * FROM \"{stream}\""),
        (CTX_T0, CTX_T0 + MINUTE_US),
        n as usize,
    );
}

/// 以数据集 `stream`、起止 `2026-10-16 08:00` 至 `08:01` 在条件模式下查询（`cond` 为要加的条件），等分布请求收到应答。
fn ctx_searched(b: &mut Browser, stream: &str, cond: Option<&str>) {
    fill_range(b, stream, "2026-10-16 08:00", "2026-10-16 08:01");
    if let Some(c) = cond {
        add_query(b, c);
    }
    let h = wait_requests(b, 1, is_histogram).pop().unwrap();
    assert!(b.wait_finished(&h, WAIT), "分布请求未收到应答");
}

/// 结果表各行 `seq` 列的文字。
fn seqs(b: &mut Browser) -> Vec<String> {
    let i = columns(b)
        .iter()
        .position(|c| c == "seq")
        .expect("有 seq 列");
    let v = b.eval(&format!(
        "[...document.querySelectorAll('#s-result tbody tr')].map(tr => tr.children[{i}].innerText)"
    ));
    serde_json::from_value(v).unwrap()
}

/// `seq` 依次为 `from` 到 `to`（含两端，可降可升）的文字。
fn seq_range(from: i64, to: i64) -> Vec<String> {
    if from >= to {
        (to..=from).rev().map(|k| k.to_string()).collect()
    } else {
        (from..=to).map(|k| k.to_string()).collect()
    }
}

/// 打开 `seq` 为 `k` 的行的详情。
fn open_seq(b: &mut Browser, k: i64) {
    let at = seqs(b)
        .iter()
        .position(|x| *x == k.to_string())
        .unwrap_or_else(|| panic!("结果表没有 seq 为 {k} 的行"));
    open_detail(b, at + 1);
}

/// 前段请求与后段请求（按请求体 `size` 认：前段 20、后段 21）。
fn is_before(r: &Request) -> bool {
    r.method == "POST"
        && r.body
            .as_deref()
            .and_then(|b| serde_json::from_str::<Value>(b).ok())
            .is_some_and(|v| v["query"]["size"] == 20)
}

fn is_after(r: &Request) -> bool {
    r.method == "POST"
        && r.body
            .as_deref()
            .and_then(|b| serde_json::from_str::<Value>(b).ok())
            .is_some_and(|v| v["query"]["size"] == 21)
}

/// 点「看前后记录」，等上下文结果显示出来。
fn browse_context(b: &mut Browser) {
    b.click("s-detail-context");
    assert!(
        b.wait_until(
            "document.getElementById('s-context') !== null && document.querySelector('#s-result .stale') === null",
            WAIT
        ),
        "上下文结果未显示：{}",
        b.text("s-result")
    );
}

/// 场景「上下文结果按时间排列并标出中心行」：`ctx` 50 条，UTC，条件模式查询后对 `seq` 为 25 的行看前后记录。
fn center_view(s: &Server) -> Browser {
    seq_records(s, "ctx", 50);
    let mut b = open_in(s, "UTC", |_| {});
    ctx_searched(&mut b, "ctx", None);
    open_seq(&mut b, 25);
    browse_context(&mut b);
    b
}

#[test]
fn ui_search_context_entry_condition_mode() {
    let (_fx, s) = start(&[]);
    seq_records(&s, "ctx", 50);
    let mut b = open_in(&s, "UTC", |_| {});
    ctx_searched(&mut b, "ctx", None);
    open_seq(&mut b, 25);
    assert!(
        b.exists("#s-detail-context"),
        "条件模式的详情没有「看前后记录」"
    );
    assert_eq!(
        b.eval("document.getElementById('s-detail-keep').checked"),
        json!(false)
    );
    b.click("s-detail-close");
    assert!(b.wait_until("document.getElementById('s-detail') === null", WAIT));
    to_sql(&mut b);
    b.fill("s-sql", "SELECT * FROM \"ctx\"");
    query(&mut b);
    open_seq(&mut b, 25);
    assert!(
        !b.exists("#s-detail-context"),
        "SQL 模式的详情有「看前后记录」"
    );
}

#[test]
fn ui_search_context_requests_keep_conditions() {
    let (_fx, s) = start(&[]);
    seq_records(&s, "ctx", 50);
    let mut b = open_in(&s, "UTC", |_| {});
    ctx_searched(&mut b, "ctx", Some("seq >= 0"));
    let ancillary = requests_where(&mut b, |r| is_histogram(r) || is_count(r)).len();
    open_seq(&mut b, 25);
    b.click("s-detail-keep");
    b.click("s-detail-context");
    assert!(b.wait_until("document.getElementById('s-detail') === null", WAIT));
    let before = wait_requests(&mut b, 1, is_before).remove(0);
    let after = wait_requests(&mut b, 1, is_after).remove(0);
    let t = CTX_T0 + 25_000_000;
    assert_eq!(
        query_of(&before),
        json!({"sql": "SELECT * FROM \"ctx\" WHERE \"seq\" >= 0", "start_time": t - HOUR_US,
               "end_time": t, "size": 20, "from": 0, "timezone": "UTC"})
    );
    assert_eq!(
        query_of(&after),
        json!({"sql": "SELECT * FROM \"ctx\" WHERE \"seq\" >= 0 ORDER BY _timestamp ASC", "start_time": t,
               "end_time": t + HOUR_US, "size": 21, "from": 0, "timezone": "UTC"})
    );
    assert!(b.wait_finished(&before, WAIT) && b.wait_finished(&after, WAIT));
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        requests_where(&mut b, |r| is_histogram(r) || is_count(r)).len(),
        ancillary,
        "看前后记录发出了分布请求或计数请求"
    );
}

#[test]
fn ui_search_context_requests_default_no_conditions() {
    let (_fx, s) = start(&[]);
    seq_records(&s, "ctx", 50);
    let mut b = open_in(&s, "UTC", |_| {});
    ctx_searched(&mut b, "ctx", Some("seq >= 30"));
    open_seq(&mut b, 30);
    browse_context(&mut b);
    let before = requests_where(&mut b, is_before).pop().unwrap();
    let after = requests_where(&mut b, is_after).pop().unwrap();
    assert_eq!(query_of(&before)["sql"], json!("SELECT * FROM \"ctx\""));
    assert_eq!(
        query_of(&after)["sql"],
        json!("SELECT * FROM \"ctx\" ORDER BY _timestamp ASC")
    );
    assert_eq!(seqs(&mut b), seq_range(49, 10));
    assert_eq!(
        b.text("s-context-few"),
        "这条记录前后 1 小时内的记录不足 20 条"
    );
}

#[test]
fn ui_search_context_429_as_result() {
    let (_fx, s) = start(&[]);
    seq_records(&s, "ctx", 50);
    let mut b = open_in(&s, "UTC", |b| {
        answer_error(b, is_before, 429, "too_many_queries")
    });
    ctx_searched(&mut b, "ctx", None);
    open_seq(&mut b, 25);
    b.click("s-detail-context");
    assert!(
        b.wait_text("s-result", BUSY, WAIT),
        "{}",
        b.text("s-result")
    );
    assert!(b.text("s-result").contains(" 秒"), "{}", b.text("s-result"));
    assert!(disabled(&mut b, "s-query"));
}

#[test]
fn ui_search_context_cancel_keeps_results() {
    let fx = common::Fixture::new();
    let gate = Gate::new(&fx, "query.after_admission");
    gate.release();
    let s = start_gated(&fx, &[], &gate);
    seq_records(&s, "ctx", 50);
    let mut b = open_in(&s, "UTC", |_| {});
    ctx_searched(&mut b, "ctx", None);
    assert!(b.wait_until(
        "document.querySelectorAll('#s-hist .hbar').length > 0",
        WAIT
    ));
    let bars_before = bars(&mut b);
    assert_eq!(b.text("s-total"), "共 50 条");
    gate.hold();
    open_seq(&mut b, 25);
    let clicked = std::time::Instant::now();
    b.click("s-detail-context");
    gate.wait_held(2);
    std::thread::sleep(
        (clicked + Duration::from_secs(5)).saturating_duration_since(std::time::Instant::now()),
    );
    b.click("s-cancel");
    assert!(
        b.wait_text(
            "s-result",
            "已取消。服务端可能仍在执行这次查询，马上重查可能提示服务繁忙",
            WAIT
        ),
        "{}",
        b.text("s-result")
    );
    assert_eq!(row_count(&mut b), 50);
    assert_eq!(seqs(&mut b), seq_range(49, 0));
    assert_eq!(bars(&mut b), bars_before);
    assert_eq!(b.text("s-total"), "共 50 条");
    gate.release();
}

#[test]
fn ui_search_context_view_center() {
    let (_fx, s) = start(&[]);
    let mut b = center_view(&s);
    assert_eq!(seqs(&mut b), seq_range(45, 5));
    let center = b.eval(
        "[...document.querySelectorAll('#s-result tbody tr')].flatMap((tr, i) => tr.classList.contains('center') ? [i] : [])",
    );
    let at = seqs(&mut b).iter().position(|x| x == "25").unwrap();
    assert_eq!(center, json!([at]));
    assert!(
        b.text("s-context").contains("2026-10-16 08:00:25.000000"),
        "{}",
        b.text("s-context")
    );
    assert!(!b.exists("#s-context-few"));
    assert!(
        !b.text("search")
            .contains("这条记录前后 1 小时内的记录不足 20 条")
    );
}

#[test]
fn ui_search_context_view_insufficient() {
    let (_fx, s) = start(&[]);
    seq_records(&s, "few", 3);
    let mut b = open_in(&s, "UTC", |_| {});
    ctx_searched(&mut b, "few", None);
    open_seq(&mut b, 1);
    browse_context(&mut b);
    assert_eq!(seqs(&mut b), seq_range(2, 0));
    assert_eq!(
        b.text("s-context-few"),
        "这条记录前后 1 小时内的记录不足 20 条"
    );
}

#[test]
fn ui_search_context_fixed_no_paging() {
    let (_fx, s) = start(&[]);
    let mut b = center_view(&s);
    let n = data_requests(&mut b).len();
    b.click_sel("#s-result th[data-col='_timestamp']");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), n, "点列头发出了请求");
    assert!(disabled(&mut b, "s-prev") && disabled(&mut b, "s-next"));
    assert_eq!(b.text("s-total"), "共 50 条");
    let last = row_count(&mut b);
    open_detail(&mut b, last);
    b.press("s-detail", "ArrowDown");
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(b.text("s-detail-pos"), "41 / 41");
    assert!(
        disabled(&mut b, "s-detail-next"),
        "上下文结果最后一行时「下一条」可用"
    );
    assert!(!b.exists("#s-detail-edge"), "上下文结果显示了翻页提示");
}

#[test]
fn ui_search_context_back() {
    let (_fx, s) = start(&[]);
    let mut b = center_view(&s);
    let n = data_requests(&mut b).len();
    b.click("s-context-back");
    assert!(b.wait_until("document.getElementById('s-context') === null", WAIT));
    assert_eq!(seqs(&mut b), seq_range(49, 0));
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        data_requests(&mut b).len(),
        n,
        "点「返回检索结果」发出了请求"
    );
}

#[test]
fn ui_search_context_center_visible() {
    let (_fx, s) = start(&[]);
    seq_records(&s, "ctx", 50);
    let mut b = open_in(&s, "UTC", |b| {
        b.call(
            "Emulation.setDeviceMetricsOverride",
            json!({"width": 1440, "height": 900, "deviceScaleFactor": 1, "mobile": false}),
        );
    });
    ctx_searched(&mut b, "ctx", None);
    open_seq(&mut b, 25);
    browse_context(&mut b);
    std::thread::sleep(Duration::from_millis(300));
    // 中心行整行在结果表的可视区域之内（REQ-AMB-UI-SEARCH-V13-CONTEXT-VIEW）：与它的各层滚动容器、窗口都不相交之外的部分为零
    let v = b.eval(
        "(() => { const tr = document.querySelector('#s-result tbody tr.center'); if (tr === null) return null; \
         const r = tr.getBoundingClientRect(); let ok = r.top >= 0 && r.bottom <= innerHeight; \
         for (let e = tr.parentElement; e !== null; e = e.parentElement) { \
           const st = getComputedStyle(e); if (!/(auto|scroll|hidden)/.test(st.overflowY)) continue; \
           const c = e.getBoundingClientRect(); const head = e.querySelector('thead')?.getBoundingClientRect().height ?? 0; \
           if (r.top < c.top + (e.contains(tr.closest('table')) ? head : 0) - 1 || r.bottom > c.bottom + 1) ok = false; } \
         return { ok, seq: tr.innerText }; })()",
    );
    assert!(!v.is_null(), "没有中心行");
    assert_eq!(v["ok"], json!(true), "中心行不在可视区域之内：{v}");
    let at = seqs(&mut b).iter().position(|x| x == "25").unwrap();
    let center = b.eval(
        "[...document.querySelectorAll('#s-result tbody tr')].flatMap((tr, i) => tr.classList.contains('center') ? [i] : [])",
    );
    assert_eq!(center, json!([at]));
}

#[test]
fn ui_search_context_browser_back() {
    let (_fx, s) = start(&[]);
    seq_records(&s, "ctx", 50);
    let mut b = open_in(&s, "UTC", |_| {});
    ctx_searched(&mut b, "ctx", None);
    let u = b.eval("location.href");
    open_seq(&mut b, 25);
    let n = data_requests(&mut b).len();
    browse_context(&mut b);
    // 进入上下文结果：地址不变，浏览历史多一个条目（REQ-AMB-UI-SEARCH-V13-CONTEXT-HISTORY）
    assert_eq!(b.eval("location.href"), u);
    let n = n + 2;
    assert_eq!(data_requests(&mut b).len(), n, "上下文请求之外另发了请求");
    b.eval("history.back()");
    assert!(
        b.wait_until("document.getElementById('s-context') === null", WAIT),
        "后退之后仍是上下文结果"
    );
    assert_eq!(shown_screen(&mut b), "search");
    assert_eq!(b.eval("location.href"), u);
    assert_eq!(seqs(&mut b), seq_range(49, 0));
    b.eval("history.forward()");
    assert!(
        b.wait_until("document.getElementById('s-context') !== null", WAIT),
        "前进之后没有再显示上下文结果"
    );
    assert_eq!(seqs(&mut b), seq_range(45, 5));
    let at = seqs(&mut b).iter().position(|x| x == "25").unwrap();
    let center = b.eval(
        "[...document.querySelectorAll('#s-result tbody tr')].flatMap((tr, i) => tr.classList.contains('center') ? [i] : [])",
    );
    assert_eq!(center, json!([at]));
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), n, "后退或前进发出了请求");
}

// ---------------------------------------------------------------------------
// history — 本地查询历史（REQ-AMB-UI-SEARCH-V13 K 组）
// 元素：`#s-history-open`（打开列表）、`#s-history-list .history-item`（各项，从新到旧；`.time` 发起的时刻、
// `.history-stream` 数据集、`.history-cond` 各条件、`.history-sql` SQL 文本）、`#s-history-clear`（清空）、
// `#s-history-confirm` 与 `#s-history-confirm-restore`、`#s-history-confirm-keep`（恢复前的确认）。
// ---------------------------------------------------------------------------

/// 点「查询」，等这次的检索请求与随它发出的分布或计数请求都收到应答（连续查询时不撞并发上限）。
fn query_done(b: &mut Browser) {
    let n = requests_where(b, is_search).len();
    click_query(b);
    wait_requests(b, n + 1, is_search);
    std::thread::sleep(Duration::from_millis(100));
    for r in data_requests(b) {
        assert!(b.wait_finished(&r, WAIT), "{r:?} 未收到应答");
    }
    wait_settled(b, "s");
}

/// 打开查询历史的列表。
fn open_history(b: &mut Browser) {
    if !b.exists("#s-history") {
        b.click("s-history-open");
    }
    assert!(
        b.wait_until("document.getElementById('s-history') !== null", WAIT),
        "查询历史的列表未打开"
    );
}

/// 列表各项：发起的时刻、数据集、各条件、SQL 文本（没有的为 null 或空）。
fn history_items(b: &mut Browser) -> Vec<Value> {
    open_history(b);
    b.eval(
        "[...document.querySelectorAll('#s-history-list .history-item')].map(e => ({ \
           time: e.querySelector('.time').innerText, \
           stream: e.querySelector('.history-stream')?.innerText ?? null, \
           conds: [...e.querySelectorAll('.history-cond')].map(c => c.innerText), \
           sql: e.querySelector('.history-sql')?.innerText ?? null }))",
    )
    .as_array()
    .unwrap()
    .clone()
}

/// 在列表中选第 `i` 项（从 0 起，最新的为 0）。
fn pick_history(b: &mut Browser, i: usize) {
    open_history(b);
    b.eval(&format!(
        "document.querySelectorAll('#s-history-list .history-item')[{i}].click()"
    ));
}

#[test]
fn ui_search_history_save_20() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"n": 1}));
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    for n in 1..=25 {
        add_query(&mut b, &format!("n = {n}"));
    }
    query_done(&mut b);
    b.reopen(&search_url(&s));
    let items = history_items(&mut b);
    assert_eq!(items.len(), 20, "{items:?}");
    let conds =
        |k: i64| -> Value { json!((1..=k).map(|n| format!("n = {n}")).collect::<Vec<_>>()) };
    assert_eq!(items[0]["conds"], conds(25));
    assert_eq!(items[19]["conds"], conds(6));
}

#[test]
fn ui_search_local_storage_no_secrets() {
    // 示例记录的取值拆开写，免得被凭据扫描当成密钥
    let secret = concat!("zq-result-", "7731");
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({ "secretval": secret }));
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add(&mut b, "secretval IS NOT NULL");
    query_done(&mut b);
    assert!(b.text("s-result").contains(secret), "结果表未显示该记录");
    // 只有一条记录：字段栏在「只有一个取值」组里 `secretval` 旁写出它的取值
    wait_grouped(&mut b);
    assert!(
        b.wait_until(
            &format!(
                "document.querySelector({})?.querySelector('.fsingle')?.innerText === {}",
                json!(field_sel("secretval")),
                json!(secret)
            ),
            WAIT
        ),
        "{}",
        b.text("s-fields")
    );
    b.click_sel(&format!("{} [data-col-toggle]", field_sel("secretval")));
    let stored = b
        .eval("JSON.stringify(Object.entries(localStorage))")
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        stored.contains("amberlog.search.history") && stored.contains("secretval"),
        "前提：查询历史已记入：{stored}"
    );
    assert!(
        stored.contains("amberlog.search.columns"),
        "前提：用户选的列已记入：{stored}"
    );
    assert!(!stored.contains(TOKEN), "{stored}");
    assert!(!stored.contains(secret), "{stored}");
}

#[test]
fn ui_search_history_list() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add_query(&mut b, "status >= 500");
    query_done(&mut b);
    to_sql(&mut b);
    b.fill("s-sql", "SELECT host FROM \"web\"");
    let before = now_us();
    query_done(&mut b);
    let after = now_us();
    let items = history_items(&mut b);
    // 选定数据集、加入条件与 SQL 模式下点「查询」各记一项（REQ-AMB-UI-SEARCH-V13-HISTORY-SAVE：一改就查的每一步都记）
    assert!(items.len() >= 2, "{items:?}");
    assert_eq!(items[0]["sql"], json!("SELECT host FROM \"web\""));
    let t = items[0]["time"].as_str().unwrap();
    // 时刻写到秒（REQ-AMB-UI-CONSOLE-V15-TIME-SHORT），按秒比较
    let sec = |us: i64| utc_text(us)[..19].to_owned();
    assert!(
        sec(before - 1000).as_str() <= t && t <= sec(after).as_str(),
        "{t} 不在 {} 与 {} 之间",
        utc_text(before),
        utc_text(after)
    );
    assert_eq!(items[1]["stream"], json!("app"));
    assert_eq!(items[1]["conds"], json!(["status >= 500"]));
}

#[test]
fn ui_search_history_restore_sql() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    to_sql(&mut b);
    b.fill("s-sql", "SELECT host FROM \"web\"");
    query_done(&mut b);
    b.click("s-mode-cond");
    assert!(b.wait_until("document.getElementById('s-confirm') !== null", WAIT));
    b.click("s-confirm-discard");
    assert!(b.wait_until("document.getElementById('s-cond-input') !== null", WAIT));
    add(&mut b, "a = 1");
    pick_history(&mut b, 0);
    assert!(
        b.wait_until("document.getElementById('s-sql') !== null", WAIT),
        "选该项后不在 SQL 模式"
    );
    assert_eq!(b.value("s-sql"), "SELECT host FROM \"web\"");
    b.click("s-mode-cond");
    assert!(b.wait_until("document.getElementById('s-cond-input') !== null", WAIT));
    assert!(!b.exists("#s-confirm"), "切回条件模式时要求了确认");
    assert_eq!(chips(&mut b), Vec::<(String, bool)>::new());
}

#[test]
fn ui_search_history_restore_confirm() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add_query(&mut b, "a = 1");
    query_done(&mut b);
    to_sql(&mut b);
    b.fill("s-sql", "SELECT host FROM \"app\"");
    pick_history(&mut b, 0);
    assert!(
        b.wait_until(
            "document.getElementById('s-history-confirm') !== null",
            WAIT
        ),
        "没有显示确认"
    );
    // 确认里有「放弃修改并恢复」与「不恢复」两个入口
    assert!(
        b.exists("#s-history-confirm #s-history-confirm-restore")
            && b.exists("#s-history-confirm #s-history-confirm-keep")
    );
    b.click("s-history-confirm-keep");
    assert!(b.wait_until(
        "document.getElementById('s-history-confirm') === null",
        WAIT
    ));
    assert!(b.exists("#s-sql"), "已不在 SQL 模式");
    assert_eq!(b.value("s-sql"), "SELECT host FROM \"app\"");
}

#[test]
fn ui_search_history_clear() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add_query(&mut b, "a = 1");
    add_query(&mut b, "a = 2");
    assert_eq!(history_items(&mut b).len(), 3);
    b.click("s-history-clear");
    assert!(
        b.wait_until(
            "document.querySelectorAll('#s-history-list .history-item').length === 0",
            WAIT
        ),
        "点击后列表不为空"
    );
    b.reopen(&search_url(&s));
    assert_eq!(history_items(&mut b), Vec::<Value>::new());
}

#[test]
fn ui_search_history_restore_queries() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add_query(&mut b, "timeout");
    searched_by(&mut b, |b| search_quick(b, 7 * 24 * HOUR_US));
    pick(&mut b, "web");
    remove_chip(&mut b, "全文 timeout");
    searched_by(&mut b, click_query);
    searched_by(&mut b, |b| search_quick(b, HOUR_US));
    // 从新到旧第一个数据集为 `app` 的项：时间范围「7 天」、全文条件 `timeout`
    let items = history_items(&mut b);
    let i = items
        .iter()
        .position(|it| it["stream"] == json!("app"))
        .expect("列表里有数据集为 app 的项");
    assert_eq!(items[i]["conds"], json!(["全文 timeout"]), "{items:?}");
    let n = requests_where(&mut b, is_search).len();
    pick_history(&mut b, i);
    let rs = wait_searched(&mut b, n + 1);
    no_new_search(&mut b, n + 1, 500);
    assert_eq!(b.value("s-stream"), "app");
    assert_eq!(pressed_range(&mut b), vec![(7 * 24 * HOUR_US).to_string()]);
    assert_eq!(chips(&mut b), vec![("全文 timeout".into(), false)]);
    assert!(!b.exists("#s-narrow"), "恢复引起了收窄");
    assert_eq!(
        sql_of(&rs[n]),
        r#"SELECT * FROM "app" WHERE match_all('timeout')"#
    );
    let (start, end) = range_of(&rs[n]);
    assert_eq!(end - start, 604_800_000_000);
}

#[test]
fn ui_search_restore_last_view() {
    let (_fx, s) = start(&[("auth.enabled", Some("false"))]);
    ingest_now(&s, "app", json!({"level": "error"}));
    let mut b = open_search(&s);
    wait_candidates(&mut b);
    search_quick(&mut b, 7 * 24 * HOUR_US);
    pick(&mut b, "app");
    add_query(&mut b, "level = error");
    query_done(&mut b);
    let k = history_items(&mut b).len();
    // 关掉页面，在同一浏览器的新标签页打开不带参数的 /ui/search（REQ-AMB-UI-SEARCH-V13-LAST-VIEW）
    // 浏览器记下的请求跨标签页累计：先数原标签页里的
    let before = requests_where(&mut b, is_search).len();
    b.reopen(&search_url(&s));
    let r = wait_requests(&mut b, before + 1, is_search).remove(before);
    wait_settled(&mut b, "s");
    assert_eq!(sql_of(&r), r#"SELECT * FROM "app""#);
    let (start_us, end_us) = range_of(&r);
    assert_eq!(end_us - start_us, 604_800_000_000);
    assert_eq!(b.value("s-stream"), "app");
    assert_eq!(pressed_range(&mut b), vec![(7 * 24 * HOUR_US).to_string()]);
    assert!(
        chips(&mut b).is_empty(),
        "条件框里有条件：{:?}",
        chips(&mut b)
    );
    assert_eq!(
        b.eval("Object.fromEntries(new URLSearchParams(location.search))"),
        json!({"ds": "app", "range": "7d"})
    );
    // 该标签页里属于本实例的浏览历史条目只有一个（新标签页先有一个 about:blank 条目，不算）
    let nav = b.call("Page.getNavigationHistory", json!({}));
    let ours = nav["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| {
            e["url"]
                .as_str()
                .unwrap_or_default()
                .starts_with(&format!("http://{}/", s.addr))
        })
        .count();
    assert_eq!(ours, 1, "新增了浏览历史条目：{nav}");
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        requests_where(&mut b, is_search).len(),
        before + 1,
        "恢复之后查了不止一次"
    );
    assert_eq!(
        history_items(&mut b).len(),
        k,
        "恢复引起的查询记入了查询历史"
    );
}

/// 在条件框上按 Ctrl+Z（焦点在条件框中）。
fn ctrl_z(b: &mut Browser) {
    b.eval(
        "(() => { const e = document.getElementById('s-cond-input'); e.focus(); \
         e.dispatchEvent(new KeyboardEvent('keydown', {key: 'z', ctrlKey: true, bubbles: true, cancelable: true})); })()",
    );
}

/// 胶囊的文字，按先后。
fn chip_texts(b: &mut Browser) -> Vec<String> {
    chips(b).into_iter().map(|(t, _)| t).collect()
}

/// 等胶囊恰为 `want`。
fn wait_chips(b: &mut Browser, want: &[&str]) {
    let js = format!(
        "JSON.stringify([...document.querySelectorAll('#s-conds .chip .chip-text')].map(c => c.innerText)) === {}",
        json!(json!(want).to_string())
    );
    assert!(
        b.wait_until(&js, WAIT),
        "胶囊：{:?}，应为 {want:?}",
        chip_texts(b)
    );
}

#[test]
fn ui_search_undo_backspace() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"a": 1, "b": 2}));
    let mut b = open_in(&s, "UTC", |_| {});
    search_stream(&mut b, "app");
    add(&mut b, "a = 1");
    add_query(&mut b, "b = 2");
    let n = data_requests(&mut b).len();
    b.eval("document.getElementById('s-cond-input').focus()");
    b.press("s-cond-input", "Backspace");
    // 删掉的条件可以撤销（REQ-AMB-UI-SEARCH-V13-UNDO）
    wait_chips(&mut b, &["a = 1"]);
    assert!(b.exists("#s-undo-button"), "条件框旁没有「撤销」");
    assert_eq!(b.text("s-undo-button"), "撤销");
    b.click("s-undo-button");
    wait_chips(&mut b, &["a = 1", "b = 2"]);
    assert!(!b.exists("#s-staged"), "撤销之后「查询」旁仍有标记");
    assert!(!b.exists("#s-undo"), "撤销之后「撤销」仍在");
    // 空框按 Ctrl+Z 同点「撤销」
    b.press("s-cond-input", "Backspace");
    wait_chips(&mut b, &["a = 1"]);
    ctrl_z(&mut b);
    wait_chips(&mut b, &["a = 1", "b = 2"]);
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), n, "退格或撤销发出了请求");
}

#[test]
fn ui_search_undo_history_clear() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add_query(&mut b, "a = 1");
    add_query(&mut b, "a = 2");
    let before = history_items(&mut b);
    assert_eq!(before.len(), 3, "{before:?}");
    b.click("s-history-clear");
    assert!(
        b.wait_until(
            "document.querySelectorAll('#s-history-list .history-item').length === 0",
            WAIT
        ),
        "点击后列表不为空"
    );
    // 列表处给「撤销」（REQ-AMB-UI-SEARCH-V13-UNDO）
    assert!(b.exists("#s-history #s-history-undo"), "列表处没有「撤销」");
    b.click("s-history-undo");
    assert!(b.wait_until(
        "document.querySelectorAll('#s-history-list .history-item').length === 3",
        WAIT
    ));
    assert_eq!(history_items(&mut b), before, "撤销后先后变了");
    // 写回了本地存储：关掉页面再打开仍在
    b.reopen(&search_url(&s));
    assert_eq!(history_items(&mut b), before);
}

#[test]
fn ui_search_undo_history_restore() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"a": 1, "src": "from-app"}));
    ingest_now(&s, "web", json!({"src": "from-web"}));
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    add_query(&mut b, "a = 1");
    // 以数据集 web、不带条件查询
    remove_chip(&mut b, "a = 1");
    pick(&mut b, "web");
    assert!(
        b.wait_text("s-result", "from-web", WAIT),
        "{}",
        b.text("s-result")
    );
    for r in data_requests(&mut b) {
        assert!(b.wait_finished(&r, WAIT), "{r:?} 未收到应答");
    }
    // 没有点「查询」的条件与草稿
    add(&mut b, "b = 2");
    b.fill("s-cond-input", "c");
    let items = history_items(&mut b);
    let i = items
        .iter()
        .position(|it| it["stream"] == json!("app") && it["conds"] == json!(["a = 1"]))
        .unwrap_or_else(|| panic!("列表里没有 app、a = 1 的项：{items:?}"));
    let n = requests_where(&mut b, is_search).len();
    pick_history(&mut b, i);
    let rs = wait_searched(&mut b, n + 1);
    assert_eq!(sql_of(&rs[n]), r#"SELECT * FROM "app" WHERE "a" = 1"#);
    assert!(
        b.wait_text("s-result", "from-app", WAIT),
        "{}",
        b.text("s-result")
    );
    let m = data_requests(&mut b).len();
    // 撤销恢复：回到选那一项之前的样子，连同当时的结果（REQ-AMB-UI-SEARCH-V13-UNDO）
    assert!(b.exists("#s-undo-button"), "条件框旁没有「撤销」");
    b.click("s-undo-button");
    assert!(b.wait_until("document.getElementById('s-stream').value === 'web'", WAIT));
    assert_eq!(chip_texts(&mut b), vec!["b = 2".to_owned()]);
    assert_eq!(b.value("s-cond-input"), "c");
    assert!(b.exists("#s-staged"), "「查询」旁没有标记");
    let text = b.text("s-result");
    assert!(
        text.contains("from-web")
            && !text.contains("from-app")
            && text.contains("下面是上一次查询的结果"),
        "{text}"
    );
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), m, "点「撤销」发出了请求");
}

// ---------------------------------------------------------------------------
// view — 视图与页面地址（REQ-AMB-UI-SEARCH-V13 M 组；参数的写法在 REQ-AMB-UI-CONSOLE-V15-VIEW-PARAMS）
// ---------------------------------------------------------------------------

#[test]
fn ui_search_view_survives_reload() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "app", json!({"status": 503, "m": "timeout"}));
    let mut b = open_in(&s, "UTC", |_| {});
    pick(&mut b, "app");
    searched_by(&mut b, |b| search_quick(b, 7 * 24 * HOUR_US));
    add_query(&mut b, "status >= 500");
    add_query(&mut b, "timeout");
    searched_by(&mut b, |b| b.click("s-narrow-undo"));
    let href = b.eval("location.href").as_str().unwrap().to_owned();
    let n = requests_where(&mut b, is_search).len();
    b.reload(false);
    let rs = wait_searched(&mut b, n + 1);
    no_new_search(&mut b, n + 1, 1000);
    assert_eq!(b.eval("location.href"), json!(href));
    assert_eq!(shown_screen(&mut b), "search");
    assert_eq!(b.value("s-stream"), "app");
    assert_eq!(pressed_range(&mut b), vec![(7 * 24 * HOUR_US).to_string()]);
    assert_eq!(
        chips(&mut b),
        vec![
            ("status >= 500".into(), false),
            ("全文 timeout".into(), false)
        ]
    );
    assert!(!b.exists("#s-narrow"), "重新加载后有收窄的说明");
    assert_eq!(
        sql_of(&rs[n]),
        r#"SELECT * FROM "app" WHERE "status" >= 500 AND match_all('timeout')"#
    );
    let (start, end) = range_of(&rs[n]);
    assert_eq!(end - start, 604_800_000_000);
}

#[test]
fn ui_search_view_restore_waits_for_fields() {
    let (_fx, s) = start(&[]);
    ingest_now(&s, "typed", json!({"code": "404"}));
    let mut b = open_in(&s, "UTC", |_| {});
    let n = requests_where(&mut b, is_search).len();
    let f = fields_requests(&mut b).len();
    b.hold("*/api/default/typed/_fields");
    b.open(&format!(
        "{}?ds=typed&c=%5B%5B%22code%22%2C%22%3D%22%2C%22404%22%5D%5D",
        search_url(&s)
    ));
    let held = b.wait_held(1, WAIT).remove(0);
    assert!(held.request.path().ends_with("/typed/_fields"));
    assert_eq!(fields_requests(&mut b).len(), f + 1);
    // 字段列表请求还没有回音：不发检索请求
    no_new_search(&mut b, n, 1000);
    b.release(&held);
    let rs = wait_searched(&mut b, n + 1);
    assert_eq!(
        sql_of(&rs[n]),
        r#"SELECT * FROM "typed" WHERE "code" = '404'"#
    );
    assert_eq!(row_count(&mut b), 1, "{}", b.text("s-result"));
}

// ---------------------------------------------------------------------------
// guide — 使用指引（REQ-AMB-UI-SEARCH-V13 L 组；元素：顶栏「帮助」菜单 `#help`（一个问号图标）里的菜单项
// `.guide-entry`（「使用指引」）、
// 指引卡片 `.search-guide__card`，步数 `.search-guide__heading span`「i / n」，
// 关闭为 `.search-guide__heading button`，下一步 `.search-guide__next`）
// ---------------------------------------------------------------------------

/// 使用指引卡片上的步数文字（「i / n」）。
fn guide_step(b: &mut Browser) -> String {
    b.eval("document.querySelector('.search-guide__heading span')?.innerText ?? ''")
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

/// 点「使用指引」：先打开顶栏的「帮助」菜单，再点菜单里的「使用指引」。
fn open_guide(b: &mut Browser) {
    b.click("help");
    assert!(
        b.wait_until("document.querySelector('.guide-entry') !== null", WAIT),
        "「帮助」菜单里没有「使用指引」"
    );
    b.click_sel(".guide-entry");
}

/// 检索屏的数据集、时间范围控件（各项的选中状态）、条件与本地存储的键。
fn guide_snapshot(b: &mut Browser) -> (String, String, Vec<(String, bool)>, Value) {
    (
        b.value("s-stream"),
        b.eval("document.getElementById('s-range').innerHTML")
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        chips(b),
        b.eval("Object.keys(localStorage).sort()"),
    )
}

#[test]
fn ui_search_guide_on_demand() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    b.blur("s-stream");
    add(&mut b, "level = 'error'");
    // 等数据集确定后可能发出的字段请求落定，再记下请求数
    std::thread::sleep(Duration::from_secs(1));
    assert!(!b.exists(".search-guide__card"), "打开页面后显示了使用指引");
    let before = guide_snapshot(&mut b);
    let n = b.requests_besides_ui().len();

    open_guide(&mut b);
    assert!(
        b.wait_until(
            "document.querySelector('.search-guide__card') !== null",
            WAIT
        ),
        "点「使用指引」后没有显示"
    );
    let first = guide_step(&mut b);
    b.click_sel(".search-guide__next");
    assert!(
        b.wait_until(
            &format!(
                "(document.querySelector('.search-guide__heading span')?.innerText ?? '') !== {}",
                json!(first)
            ),
            WAIT
        ),
        "没有翻到下一步"
    );
    let second = guide_step(&mut b);
    b.eval(
        "[...document.querySelectorAll('.search-guide__actions button')]\
         .find(x => x.textContent === '上一步').click()",
    );
    assert!(
        b.wait_until(
            &format!(
                "(document.querySelector('.search-guide__heading span')?.innerText ?? '') === {}",
                json!(first)
            ),
            WAIT
        ),
        "没有翻回上一步（翻到下一步时为 {second}）"
    );
    b.click_sel(".search-guide__heading button");
    assert!(
        b.wait_until(
            "document.querySelector('.search-guide__card') === null",
            WAIT
        ),
        "关闭后仍显示使用指引"
    );

    std::thread::sleep(Duration::from_secs(1));
    let after = b.requests_besides_ui();
    assert_eq!(after.len(), n, "使用指引发出了请求：{:?}", &after[n..]);
    assert_eq!(guide_snapshot(&mut b), before);
}

// 使用指引逐步指出的控件都在页面上，其中含时间范围那一步（不绑场景；控件改了 id 而指引没跟着改时，这一步会被
// 悄悄跳过，这条测试防的就是它）。卡片的 `data-target` 是这一步所指元素的 id。
#[test]
fn ui_search_guide_steps_present() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "search");
    open_guide(&mut b);
    assert!(
        b.wait_until(
            "document.querySelector('.search-guide__card') !== null",
            WAIT
        ),
        "点「使用指引」后没有显示"
    );
    let mut seen: Vec<(String, String)> = Vec::new();
    loop {
        let step = b.eval(
            "(() => { const c = document.querySelector('.search-guide__card'); \
             const t = c.dataset.target; \
             return [t, document.getElementById(t) !== null, c.querySelector('h2').innerText, \
                     document.querySelector('.search-guide__heading span').innerText, \
                     document.querySelector('.search-guide__next').innerText]; })()",
        );
        let target = step[0].as_str().unwrap_or_default().to_owned();
        let title = step[2].as_str().unwrap_or_default().to_owned();
        assert_eq!(
            step[1],
            json!(true),
            "第 {} 步「{title}」所指的 #{target} 不在页面上",
            step[3]
        );
        seen.push((target, title));
        if step[4] == json!("完成") {
            break;
        }
        let at = step[3].clone();
        b.click_sel(".search-guide__next");
        assert!(
            b.wait_until(
                &format!(
                    "(document.querySelector('.search-guide__heading span')?.innerText ?? '') !== {at}"
                ),
                WAIT
            ),
            "没有翻到下一步"
        );
        assert!(seen.len() < 10, "指引翻不到最后一步：{seen:?}");
    }
    let targets: Vec<&str> = seen.iter().map(|x| x.0.as_str()).collect();
    assert_eq!(
        targets,
        ["token", "s-stream", "s-range", "s-conds", "s-query"],
        "{seen:?}"
    );
    assert!(
        seen.contains(&("s-range".to_owned(), "选择时间范围".to_owned())),
        "{seen:?}"
    );
}

// 等宽字体的范围（设计规范第 1.2 节，不绑场景）：要逐字对照、对齐字符或原样复制的用等宽——分布图的刻度、结果表的
// 时刻、详情标题行的时刻、查询历史里的 SQL、顶栏的口令框、对账屏时间带的刻度；嵌在一句话里的时刻随句子用界面字体
// （台账合计条的「数据跨度」）。
#[test]
fn ui_search_mono_scope() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    search_stream(&mut b, "app");
    assert!(
        b.wait_until(
            "document.querySelector('#search .hist-axis__tick') !== null",
            WAIT
        ),
        "分布图没有刻度"
    );
    for sel in [
        "#token",
        "#search .hist-axis__tick",
        "#search table.hits td.t",
    ] {
        assert!(is_mono(&mut b, sel), "{sel} 不是等宽字体");
    }
    open_detail(&mut b, 1);
    assert!(
        is_mono(&mut b, "#s-detail-time"),
        "详情标题行的时刻不是等宽字体"
    );
    b.press("s-detail-time", "Escape");

    search_sql(&mut b, r#"SELECT * FROM "app""#);
    open_history(&mut b);
    assert!(
        is_mono(&mut b, "#s-history .history-sql"),
        "查询历史里的 SQL 不是等宽字体"
    );
    b.press("s-history-open", "Escape");

    // 台账的合计要等写入计入之后才有数据跨度：没有时重查，至多等 WAIT
    let since = std::time::Instant::now();
    loop {
        query_ledger(&mut b);
        if b.exists("#ledger .strip .time") {
            break;
        }
        assert!(since.elapsed() < WAIT, "台账合计条没有时刻");
        std::thread::sleep(Duration::from_millis(500));
    }
    assert!(
        !is_mono(&mut b, "#ledger .strip .time"),
        "台账合计条里嵌在句子中的时刻用了等宽字体"
    );

    query_recon(&mut b, "app");
    assert!(
        is_mono(&mut b, "#recon .band__axis"),
        "对账屏时间带的刻度不是等宽字体"
    );
}

// ---------------------------------------------------------------------------
// 通用断言（不绑场景，common::ui）：焦点可见、按钮有名字、弹层 Esc 可关、三个宽度不横向滚动
// ---------------------------------------------------------------------------

#[test]
fn ui_search_common_search() {
    let (_fx, s) = start(&[]);
    let now = now_us();
    ingest_ok(&s, "app", r#"[{"message":"hello","level":"info"}]"#);
    wait_visible(
        &s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        1,
    );
    let mut b = open_in(&s, "UTC", |_| {});
    choose(&mut b, "app");
    assert!(
        b.wait_until(
            "document.querySelector('#s-result table.hits tbody tr') !== null && document.getElementById('s-info-toggle') !== null",
            WAIT
        ),
        "检索屏没有出结果"
    );
    // 浮层不透明（设计规范第 9 节）：分布图提示、时间范围弹层、输入提示、数据集候选、查询历史、耗时与扫描量
    assert!(
        b.wait_until("document.querySelector('#s-hist .hbar') !== null", WAIT),
        "没有分布图"
    );
    b.eval("document.querySelector('#s-hist .hbar').focus()");
    assert!(
        b.wait_until("document.getElementById('s-hist-tooltip') !== null", WAIT),
        "柱聚焦时没有提示"
    );
    assert_opaque(&mut b, "#s-hist-tooltip");
    b.eval("document.activeElement.blur()");
    for (open, sel) in [
        ("s-range-custom", ".pop"),
        ("s-history-open", ".pop"),
        ("s-info-toggle", ".pop"),
        ("s-stream-toggle", ".dataset-input__menu"),
    ] {
        b.eval(&format!("document.getElementById({}).click()", json!(open)));
        assert!(
            b.wait_until(
                &format!("document.querySelector({}) !== null", json!(sel)),
                WAIT
            ),
            "{open} 没有打开 {sel}"
        );
        assert_opaque(&mut b, sel);
        b.eval(&format!("document.getElementById({}).click()", json!(open)));
        assert!(
            b.wait_until(
                &format!("document.querySelector({}) === null", json!(sel)),
                WAIT
            ),
            "再点 {open} 没有关上 {sel}"
        );
    }
    b.eval("document.getElementById('s-cond-input').focus()");
    b.fill("s-cond-input", "le");
    assert!(
        b.wait_until("document.getElementById('s-hints') !== null", WAIT),
        "输入时没有提示"
    );
    assert_opaque(&mut b, "#s-hints");
    // 主按钮「查询」的字重是 600
    assert!(assert_primary_weight(&mut b) >= 1, "检索屏没有主按钮");
    // 条件胶囊的删除按钮也算只有图标的按钮
    b.fill("s-cond-input", "level = info");
    b.press("s-cond-input", "Enter");
    assert!(b.wait_until("document.querySelector('#s-conds .chip') !== null", WAIT));
    // 详情打开时也一样：详情里的按钮、复选框都算
    b.click_sel("#s-result table.hits tbody tr");
    assert!(b.wait_until("document.getElementById('s-detail') !== null", WAIT));
    assert_buttons_named(&mut b);
    assert!(assert_icon_buttons_tipped(&mut b) > 10);
    assert!(assert_focus_visible(&mut b) > 20);
    // 上一步末尾按的 Esc 可能已关掉详情
    if b.exists("#s-detail") {
        b.click("s-detail-close");
    }
    assert!(b.wait_until("document.getElementById('s-detail') === null", WAIT));
    assert_popover_escape(&mut b, "help", &["help"]);
    assert_popover_escape(&mut b, "help", &["help", "help-about"]);
    assert_popover_escape(&mut b, "s-range-custom", &["s-range-custom"]);
    assert_popover_escape(&mut b, "s-history-open", &["s-history-open"]);
    assert_popover_escape(&mut b, "s-info-toggle", &["s-info-toggle"]);
    // 查询栏最右边的按钮贴着内容区右缘，没有为已用秒数与「取消」常留的空位（条件模式与 SQL 模式）
    assert_bar_flush_right(&mut b, "#search .s-bar .query-bar");
    b.click("s-mode-sql");
    assert!(b.wait_until("document.getElementById('s-sql') !== null", WAIT));
    assert_bar_flush_right(&mut b, "#search .s-bar .query-bar");
    assert_no_page_scroll_x(&mut b);
}

#[test]
fn ui_search_common_sql_resize() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |b| {
        b.call(
            "Emulation.setDeviceMetricsOverride",
            json!({"width": 1440, "height": 900, "deviceScaleFactor": 1, "mobile": false}),
        );
    });
    screen(&mut b, "search");
    to_sql(&mut b);
    // SQL 框可上下拖动调节高度（不绑场景：样式修整时曾去掉这一功能）
    assert_eq!(
        b.eval("getComputedStyle(document.getElementById('s-sql')).resize"),
        json!("vertical")
    );
    let r = b.eval(
        "(() => { const e = document.getElementById('s-sql').getBoundingClientRect(); return [e.right - 3, e.bottom - 3, e.height]; })()",
    );
    let (x, y, h0) = (
        r[0].as_f64().unwrap(),
        r[1].as_f64().unwrap(),
        r[2].as_f64().unwrap(),
    );
    b.drag(x, y, x, y + 150.0);
    let h1 = b
        .eval("document.getElementById('s-sql').getBoundingClientRect().height")
        .as_f64()
        .unwrap();
    assert!(h1 > h0 + 50.0, "拖动后高度没有变：{h0} → {h1}");
    // 至多拖到 40% 屏高
    assert!(h1 <= 900.0 * 0.4 + 1.0, "拖到了 40% 屏高以上：{h1}");
}

/// 点了就消失的按钮（设计规范第 4.13 节，不绑场景）：「恢复」「撤销」「留在 SQL」「放弃修改并切回」、查询历史里的「撤销」、
/// 「重试」「取消」点完、随即消失以后，焦点落到下一步最可能用到的地方，不掉到页面最外层。
#[test]
fn ui_search_common_focus_vanish() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let (_fx, s) = start(&[]);
    let now = now_us();
    ingest_ok(&s, "app", r#"[{"message":"hello","level":"info"}]"#);
    wait_visible(
        &s,
        "SELECT * FROM \"app\"",
        (now - HOUR_US, now + MINUTE_US),
        1,
    );
    // 武装之后的下一个检索请求改答 500
    let armed = Arc::new(AtomicBool::new(false));
    let a = armed.clone();
    let mut b = open_in(&s, "UTC", move |b| {
        b.answer_where(
            move |r| is_search(r) && a.compare_exchange(true, false, SeqCst, SeqCst).is_ok(),
            500,
            &[("Content-Type", "application/json")],
            &json!({"code": 500, "reason": "internal", "message": "boom"}).to_string(),
        );
    });
    screen(&mut b, "search");
    search_quick(&mut b, 7 * 24 * HOUR_US);
    pick(&mut b, "app");
    // 收窄提示条的「恢复」→ 条件框的输入位置
    add(&mut b, "hello");
    assert!(b.exists("#s-narrow-undo"), "加全文条件后没有收窄的说明");
    assert_eq!(click_vanish(&mut b, "#s-narrow-undo"), "s-cond-input");
    // 条件框的「撤销」→ 条件框的输入位置
    b.eval("document.getElementById('s-cond-input').focus()");
    b.press("s-cond-input", "Backspace");
    assert!(
        b.wait_until("document.getElementById('s-undo-button') !== null", WAIT),
        "退格删除条件后没有「撤销」"
    );
    assert_eq!(click_vanish(&mut b, "#s-undo-button"), "s-cond-input");
    // 改过 SQL 再切回：「留在 SQL」→ SQL 文本框；「放弃修改并切回」→ 条件框的输入位置
    to_sql(&mut b);
    b.fill("s-sql", "SELECT * FROM \"app\" LIMIT 1");
    b.click("s-mode-cond");
    assert!(b.wait_until("document.getElementById('s-confirm-stay') !== null", WAIT));
    assert_eq!(click_vanish(&mut b, "#s-confirm-stay"), "s-sql");
    b.click("s-mode-cond");
    assert!(b.wait_until(
        "document.getElementById('s-confirm-discard') !== null",
        WAIT
    ));
    assert_eq!(click_vanish(&mut b, "#s-confirm-discard"), "s-cond-input");
    // 查询历史里的「撤销」→ 查询历史的触发按钮
    b.click("s-history-open");
    assert!(b.wait_until("document.getElementById('s-history-clear') !== null", WAIT));
    b.click("s-history-clear");
    assert!(b.wait_until("document.getElementById('s-history-undo') !== null", WAIT));
    assert_eq!(click_vanish(&mut b, "#s-history-undo"), "s-history-open");
    b.click("s-history-open");
    assert!(b.wait_until("document.getElementById('s-history') === null", WAIT));
    // 「重试」→ 结果区
    armed.store(true, SeqCst);
    click_query(&mut b);
    assert!(
        b.wait_until(
            "document.querySelector('#s-result [data-retry]') !== null",
            WAIT
        ),
        "检索屏没有出现「重试」：{}",
        b.text("s-result")
    );
    assert_eq!(click_vanish(&mut b, "#s-result [data-retry]"), "s-result");
    wait_settled(&mut b, "s");
    // 「取消」→ 结果区；已用秒数与「取消」的浮层不透明，叠在结果表区，不盖住结果头
    b.hold("*/api/default/_search*");
    click_query(&mut b);
    assert!(
        b.wait_until("document.getElementById('s-cancel') !== null", WAIT),
        "检索屏没有出现「取消」"
    );
    assert_opaque(&mut b, ".slow-inline");
    let below = b.eval(
        "(() => { const h = document.getElementById('s-head'); const c = document.querySelector('#s-result .slow-inline'); \
           return h === null || c.getBoundingClientRect().top >= h.getBoundingClientRect().bottom; })()",
    );
    assert_eq!(below, json!(true), "已用秒数盖住了结果头");
    assert_eq!(click_vanish(&mut b, "#s-cancel"), "s-result");
    for h in b.held() {
        b.release_nowait(&h);
    }
}
