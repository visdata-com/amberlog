//! REQ-AMB-UI-CONSOLE-V15 的系统测试：以子进程启动 `amberlog`（`auth.enabled` 为缺省的
//! true），以无头浏览器（`common::browser`，chrome-headless-shell，经 `tools/chrome.sh` 取得）打开 `/ui` 操作。
//! `/ui` 显示台账屏，它显示时自动发一次台账请求；台账屏没有「查询」，场景里「点时间范围控件的『7 天』」即 `query_ledger`。
//! 对象存储用 `file://` 临时目录。三屏的元素 id 见 `common::ui` 的文件头；本文件另用各屏时间范围按钮所在一行下方的
//! `#<屏>-tz-hint`（时区不认识的提示，如 `#s-tz-hint`）、时间范围弹层里的 `#tz`（时区选择），以及顶栏的 `#token-note`（口令框旁的说明）、
//! `#token-hint`（口令无效的提示）。
//! 停住查询的场景用可放行暂停点 `query.after_admission`（测试专用 feature `fault-injection`）。

mod common;

use std::time::{Duration, Instant};

use common::api::{HOUR_US, MINUTE_US, ingest_ok, now_us, poll};
use common::authz::{self, ServiceToken};
use common::browser::Browser;
use common::gov::{query_ok, write_counters};
use common::missed::{GRACE_1M, Instance, minute_ago, ts_entry};
use common::oidc;
use common::ui::*;
use common::{BEARER, Fixture, Server, TOKEN};
use serde_json::{Value, json};
use sha2::Digest;

/// 等 `_reconciliation` 中 `default/app` 有行（计数对象已写出）：对账屏的逐日表才有可点开的一行。
fn wait_counted(s: &Server) {
    let (hits, done) = poll(
        WAIT,
        || {
            let now = now_us();
            query_ok(
                s,
                "SELECT * FROM _reconciliation WHERE dataset = 'default/app'",
                (now - HOUR_US, now + 1_000_000),
            )
        },
        |hits| !hits.is_empty(),
    );
    assert!(done, "default/app 的计数对象未写出：{hits:?}");
}

/// 2026-10-16T08:00:00Z。
const T: i64 = 1_792_137_600_000_000;

const CANCELLED: &str = "已取消。服务端可能仍在执行这次查询，马上重查可能提示服务繁忙";

fn around_now() -> (i64, i64) {
    let now = now_us();
    (now - HOUR_US, now + 1_000_000)
}

/// 检索屏先在时间范围弹层填起止并「应用」（还没有当前数据集，不查），再选定数据集：界面随即以这段时间发起检索
/// （REQ-AMB-UI-SEARCH-V13-AUTO-QUERY）。等检索结果。
fn fill_search(b: &mut Browser, stream: &str, start: &str, end: &str) {
    screen(b, "search");
    let n = requests_where(b, is_search).len();
    search_range(b, start, end);
    search_pick(b, stream);
    wait_searched(b, n + 1);
}

/// 检索请求的 `(start_time, end_time)`。
fn range_of(r: &common::browser::Request) -> (i64, i64) {
    let q = r.json();
    (
        q["query"]["start_time"].as_i64().unwrap(),
        q["query"]["end_time"].as_i64().unwrap(),
    )
}

/// 检索屏结果表 `_timestamp` 列第一行的格（元素 `.time`）的文字与悬停文字。
fn first_time_cell(b: &mut Browser) -> (String, String) {
    let v = b.eval(
        "(() => { const e = document.querySelector('#s-result tbody tr td .time'); \
         return e === null ? null : [e.innerText, e.title]; })()",
    );
    let a = v.as_array().expect("结果表有时刻格");
    (
        a[0].as_str().unwrap().to_owned(),
        a[1].as_str().unwrap().to_owned(),
    )
}

/// 页面背景（body）的亮度是否低于文字的亮度（相对亮度，WCAG 2 的算法）。
fn is_dark(b: &mut Browser) -> bool {
    b.eval(
        "(() => { const lum = (c) => { const [r, g, bl] = c.match(/\\d+(\\.\\d+)?/g).slice(0, 3).map(Number) \
           .map(v => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; }); \
           return 0.2126 * r + 0.7152 * g + 0.0722 * bl; }; \
         const s = getComputedStyle(document.body); return lum(s.backgroundColor) < lum(s.color); })()",
    ) == json!(true)
}

// ---------------------------------------------------------------------------
// page — 页面与入口
// ---------------------------------------------------------------------------

#[test]
fn ui_console_page_requests() {
    let (_fx, s) = start(&[]);
    let r = s.get("/ui");
    assert_eq!(r.status, 200);
    assert_eq!(r.header("content-type"), Some("text/html; charset=utf-8"));
    assert_page_headers(&r);
    // 请求记录记不到 Worker 发出的请求：页面全文不得用到这几种发请求的手段
    let page = r.text();
    for word in ["WebSocket", "Worker", "sendBeacon", "EventSource"] {
        assert!(!page.contains(word), "页面含 {word}");
    }
    let mut b = open(&s);
    std::thread::sleep(Duration::from_secs(5));
    let others: Vec<String> = b
        .requests()
        .iter()
        .filter(|r| {
            !(r.method == "GET" && r.path() == "/ui")
                && !(r.method == "POST" && r.path() == "/api/default/_search")
                && !is_oidc_config(r)
        })
        .map(|r| format!("{} {}", r.method, r.url))
        .collect();
    assert_eq!(others, Vec::<String>::new());
    // 另有恰一次 `GET /ui/oidc/config`（REQ-AMB-UI-CONSOLE-V15-LOGIN-CONFIG-REQUEST）
    assert_eq!(oidc_config_requests(&mut b).len(), 1);
}

/// 页面路径的响应头（REQ-AMB-UI-CONSOLE-V15-PAGE）。
fn assert_page_headers(r: &common::Resp) {
    assert_eq!(r.header("x-frame-options"), Some("DENY"));
    assert_eq!(r.header("referrer-policy"), Some("no-referrer"));
    let csp = r.header("content-security-policy").unwrap_or_default();
    assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
    assert_eq!(r.header("cache-control"), Some("no-cache"));
}

/// 界面取登录配置的请求 `GET /ui/oidc/config`。
fn is_oidc_config(r: &common::browser::Request) -> bool {
    r.method == "GET" && r.path() == "/ui/oidc/config"
}

/// 到此刻为止页面发出的 `GET /ui/oidc/config`。
fn oidc_config_requests(b: &mut Browser) -> Vec<common::browser::Request> {
    b.requests().into_iter().filter(is_oidc_config).collect()
}

/// 四个页面路径（查询串不影响结果）返回同一页面；`/ui/` 与其他 `/ui` 之下的路径按 REQ-AMB-ERR-ENVELOPE 为未注册路径
/// （REQ-AMB-UI-CONSOLE-V15-PAGE；没配界面登录时登录路径也是，REQ-AMB-AUTH-OIDC-UI-OFF-404）。
#[test]
fn ui_console_page_path_exact() {
    let (_fx, s) = start(&[]);
    let page = s.get("/ui").text();
    for path in [
        "/ui",
        "/ui?x=1",
        "/ui/search",
        "/ui/ledger",
        "/ui/reconciliation?tab=1",
    ] {
        let r = s.get(path);
        assert_eq!(r.status, 200, "{path}");
        assert_eq!(
            r.header("content-type"),
            Some("text/html; charset=utf-8"),
            "{path}"
        );
        assert_page_headers(&r);
        assert_eq!(r.text(), page, "{path}");
    }
    for path in [
        "/ui/",
        "/ui/settings",
        "/ui/search/x",
        "/ui/index.html",
        "/ui/assets/app.js",
        "/ui/callback",
    ] {
        let r = s.get(path);
        assert_eq!(r.status, 404, "{path}");
        assert_eq!(r.json()["reason"], "not_found", "{path}");
    }
}

#[test]
fn ui_console_routes_open_and_reload() {
    let (_fx, s) = start(&[]);
    let mut b = Browser::launch();
    for (path, screen) in [
        ("/ui/ledger", "ledger"),
        ("/ui/reconciliation", "recon"),
        ("/ui/search", "search"),
        ("/ui", "ledger"),
    ] {
        b.open(&format!("http://{}{path}", s.addr));
        let visible = format!(
            "document.getElementById('{screen}') !== null && !document.getElementById('{screen}').hidden"
        );
        assert!(b.wait_until(&visible, WAIT), "直接打开 {path}");
        assert_eq!(shown_screen(&mut b), screen, "直接打开 {path}");
        assert_eq!(b.eval("location.pathname"), json!(path), "直接打开 {path}");
        b.eval("window.__beforeReload = true");
        b.reload(true);
        assert!(
            b.wait_until(
                &format!(
                    "document.readyState === 'complete' && window.__beforeReload !== true && ({visible})"
                ),
                WAIT
            ),
            "刷新 {path}"
        );
        assert_eq!(shown_screen(&mut b), screen, "刷新 {path}");
        assert_eq!(b.eval("location.pathname"), json!(path), "刷新 {path}");
    }
}

/// 等页面此前发出的全部请求（检索请求与随它的分布、字段概况、字段列表请求）都收到应答，结果头与字段栏不再变。
fn all_answered(b: &mut Browser) {
    for r in b.requests() {
        if r.path().starts_with("/api/") {
            assert!(b.wait_finished(&r, WAIT), "{r:?} 未收到应答");
        }
    }
    std::thread::sleep(Duration::from_millis(300));
}

/// 检索屏的条件、时间范围与结果（比对切换前后）。
fn search_snapshot(b: &mut Browser) -> Value {
    b.eval(
        "[document.getElementById('s-stream').value, document.getElementById('s-conds').innerText, \
          document.getElementById('s-range').innerHTML, \
          document.getElementById('s-result').innerHTML]",
    )
}

#[test]
fn ui_console_route_navigation_updates_history_without_queries() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    search_stream(&mut b, "app");
    all_answered(&mut b);
    let before = search_snapshot(&mut b);
    b.eval("window.__noReload = true");
    // 切到台账屏：它还没有得到过成功的台账应答，自动发一次台账请求（REQ-AMB-UI-GOVERNANCE-V12-LEDGER-QUERY）；
    // 等台账结果显示，此后不得再发请求
    screen(&mut b, "ledger");
    assert!(b.wait_until("location.pathname === '/ui/ledger'", WAIT));
    wait_ledger_authorized(&mut b);
    let n = b.requests().len();
    screen(&mut b, "recon");
    assert!(b.wait_until("location.pathname === '/ui/reconciliation'", WAIT));
    b.eval("history.back()");
    assert!(b.wait_until("location.pathname === '/ui/ledger'", WAIT));
    assert_eq!(shown_screen(&mut b), "ledger");
    b.eval("history.back()");
    assert!(b.wait_until("location.pathname === '/ui/search'", WAIT));
    assert_eq!(shown_screen(&mut b), "search");
    assert_eq!(search_snapshot(&mut b), before);
    b.eval("history.forward()");
    assert!(b.wait_until("location.pathname === '/ui/ledger'", WAIT));
    assert_eq!(shown_screen(&mut b), "ledger");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        b.requests().len(),
        n,
        "台账结果显示之后，切屏或前进后退发出了请求"
    );
    assert_eq!(b.eval("window.__noReload"), json!(true), "页面重新加载了");
}

#[test]
fn ui_console_no_external_requests() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"},{"msg":"world"}]"#);
    let mut b = open_with_token(&s);
    search_stream(&mut b, "app");
    // 打开一行的详情
    b.click_sel("#s-result tbody tr");
    assert!(
        b.wait_until("document.getElementById('s-detail') !== null", WAIT),
        "详情未打开"
    );
    wait_counted(&s);
    show_ledger(&mut b);
    recon_after(&mut b, |b| ledger_jump(b, "app", "recon"));
    // 点开逐日表的一行、打开「判定的含义」
    b.click_sel("#r-daily tr.day");
    wait_requests(&mut b, 1, is_recon_detail);
    b.click("r-legend");
    let others: Vec<String> = b
        .requests()
        .iter()
        .filter(|r| {
            !(r.method == "GET" && r.path() == "/ui")
                && !(r.method == "POST" && r.path() == "/api/default/_search")
                && !(r.method == "GET" && r.path() == "/api/default/app/_fields")
                && !is_oidc_config(r)
        })
        .map(|r| format!("{} {}", r.method, r.url))
        .collect();
    assert_eq!(others, Vec::<String>::new());
    // 另有恰一次 `GET /ui/oidc/config`
    assert_eq!(oidc_config_requests(&mut b).len(), 1);
}

#[test]
fn ui_console_three_screens() {
    let (_fx, s) = start(&[]);
    let mut b = open(&s);
    assert_eq!(shown_screen(&mut b), "ledger");
    for id in ["recon", "search", "ledger"] {
        screen(&mut b, id);
        assert_eq!(shown_screen(&mut b), id);
    }
}

/// 等标签页标题变成 `want`。
fn assert_title(b: &mut Browser, want: &str, when: &str) {
    let ok = b.wait_until(&format!("document.title === {}", json!(want)), WAIT);
    assert!(
        ok,
        "{when}：标签页标题为 {}，应为 {want}",
        b.eval("document.title")
    );
}

// 标签页标题写当前的视图：屏名、数据集（台账屏没有；没选数据集时省去）、时间范围（属自由范围，不绑场景；
// 设计规范第 2.6 节）。
#[test]
fn ui_console_tab_title() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_ledger(&s);
    assert_title(&mut b, "台账 · 7 天 · Amberlog", "打开台账屏");
    range_quick(&mut b, "l", 24 * HOUR_US);
    assert_title(&mut b, "台账 · 24 小时 · Amberlog", "台账屏换成 24 小时");

    screen(&mut b, "search");
    assert_title(&mut b, "检索 · 1 小时 · Amberlog", "检索屏还没有选数据集");
    wait_candidates(&mut b);
    search_stream(&mut b, "app");
    assert_title(&mut b, "检索 · app · 1 小时 · Amberlog", "检索屏查了 app");
    search_quick(&mut b, 24 * HOUR_US);
    assert_title(
        &mut b,
        "检索 · app · 24 小时 · Amberlog",
        "检索屏换成 24 小时",
    );
    search_range(&mut b, "2026-01-01 00:00", "2026-01-02 00:00");
    assert_title(
        &mut b,
        "检索 · app · 自定义 · Amberlog",
        "检索屏改用自定义起止",
    );

    screen(&mut b, "recon");
    assert_title(&mut b, "对账 · 7 天 · Amberlog", "对账屏还没有选数据集");
    recon_after(&mut b, |b| recon_dataset(b, "app"));
    assert_title(&mut b, "对账 · app · 7 天 · Amberlog", "对账屏查了 app");
    recon_after(&mut b, |b| range_quick(b, "r", 30 * 24 * HOUR_US));
    assert_title(&mut b, "对账 · app · 30 天 · Amberlog", "对账屏换成 30 天");

    // 后退回到检索屏：标题随视图回到检索屏的那一个
    screen(&mut b, "search");
    assert_title(&mut b, "检索 · app · 自定义 · Amberlog", "切回检索屏");
    b.eval("history.back()");
    assert_title(&mut b, "对账 · app · 30 天 · Amberlog", "后退到对账屏");
}

#[test]
fn ui_console_switch_keeps_state() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    // 台账屏已显示过结果（打开 `/ui` 时显示的就是它，填口令后重查得到结果）
    let mut b = open_ledger(&s);
    wait_candidates(&mut b);
    search_stream(&mut b, "app");
    all_answered(&mut b);
    let before = search_snapshot(&mut b);
    let n = data_requests(&mut b).len();
    b.eval("window.__noReload = true");
    screen(&mut b, "ledger");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), n, "切到台账屏发了请求");
    assert_eq!(b.eval("location.pathname"), json!("/ui/ledger"));
    screen(&mut b, "search");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), n, "切回检索屏发了请求");
    assert_eq!(b.eval("location.pathname"), json!("/ui/search"));
    assert_eq!(search_snapshot(&mut b), before);
    assert_eq!(b.eval("window.__noReload"), json!(true), "页面重新加载了");
}

#[test]
fn ui_console_requests_carry_timezone() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_with(&s, |b| b.set_timezone("Asia/Shanghai"));
    fill_token(&mut b, TOKEN);
    assert_eq!(timezone(&mut b), "Asia/Shanghai");
    wait_counted(&s);
    search_stream(&mut b, "app");
    show_ledger(&mut b);
    screen(&mut b, "recon");
    query_recon(&mut b, "default/app");
    // 点开逐日表的一行：明细请求也带所选时区
    b.click_sel("#r-daily tr.day");
    wait_requests(&mut b, 1, is_recon_detail);
    let rs = data_requests(&mut b);
    for p in [
        is_search,
        is_ledger,
        is_recon_summary,
        is_recon_attention,
        is_recon_detail,
    ] {
        assert!(rs.iter().any(p), "三屏的各种请求都要有：{rs:?}");
    }
    for r in &rs {
        assert_eq!(r.json()["query"]["timezone"], "Asia/Shanghai", "{r:?}");
    }
}

// ---------------------------------------------------------------------------
// token — 口令
// ---------------------------------------------------------------------------

#[test]
fn ui_console_token_note() {
    let (_fx, s) = start(&[]);
    let mut b = open(&s);
    // 打开页面后尚未聚焦口令框：不显示（台账屏结果区的口令入口同样不显示这句话）
    let shown = |b: &mut Browser| {
        b.eval("document.body.innerText")
            .as_str()
            .unwrap_or_default()
            .contains("只保存在本标签页，关闭即清除")
    };
    assert!(!b.exists("#token-note"), "未聚焦口令框时显示了说明");
    assert!(
        b.wait_until("document.getElementById('l-gate') !== null", WAIT),
        "台账屏结果区没有口令入口"
    );
    assert!(!shown(&mut b), "未聚焦口令框时界面显示了说明");
    b.eval("document.getElementById('token').focus()");
    assert!(
        b.wait_until("document.getElementById('token-note') !== null", WAIT),
        "口令框获得焦点后没有显示说明"
    );
    assert_eq!(b.text("token-note"), "只保存在本标签页，关闭即清除");
    // 说明紧挨着口令框（同在顶栏）
    assert!(b.exists("header #token") && b.exists("header #token-note"));
    b.blur("token");
    assert!(
        b.wait_until("document.getElementById('token-note') === null", WAIT),
        "焦点移出后说明仍在"
    );
    assert!(!shown(&mut b), "焦点移出后界面仍显示说明");
}

#[test]
fn ui_console_token_header() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open(&s);
    fill_token(&mut b, "s3cret");
    search_stream(&mut b, "app");
    fill_token(&mut b, "");
    click_query(&mut b);
    let rs = wait_requests(&mut b, 2, is_search);
    assert_eq!(rs[0].header("Authorization"), Some("Bearer s3cret"));
    assert_eq!(rs[1].header("Authorization"), None);
}

#[test]
fn ui_console_token_not_persisted() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open(&s);
    fill_token(&mut b, "s3cret");
    search_stream(&mut b, "app");
    let stored = b.eval(
        "[location.href, document.cookie, \
          JSON.stringify(Object.entries(localStorage))]",
    );
    for v in stored.as_array().unwrap() {
        assert!(!v.as_str().unwrap().contains("s3cret"), "{stored}");
    }
    b.new_tab(&url(&s));
    assert_eq!(b.value("token"), "");
}

#[test]
fn ui_console_token_401_marked() {
    let (_fx, s) = start(&[]);
    let mut b = open(&s);
    fill_token(&mut b, "wrong-token");
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    click_query(&mut b);
    // 结果请求得到 401：检索屏结果区显示口令入口，不显示「请求失败」与状态码（REQ-AMB-UI-CONSOLE-V15-TOKEN-GATE）
    assert!(
        b.wait_until("document.getElementById('s-gate') !== null", WAIT),
        "{}",
        b.text("s-result")
    );
    let text = b.text("s-result");
    assert!(
        !text.contains("请求失败") && !text.contains("401"),
        "{text}"
    );
    assert!(b.exists("#s-result #s-gate-token") && b.exists("#s-result #s-gate-enter"));
    // 顶栏的口令框只标出；这句话写在结果区口令入口的输入框旁，页面上只此一处（REQ-AMB-UI-CONSOLE-V15-TOKEN-401）
    assert_eq!(
        b.eval("document.getElementById('token').getAttribute('aria-invalid')"),
        json!("true")
    );
    assert!(
        !b.exists("#token-hint"),
        "顶栏口令框旁显示了提示：{:?}",
        token_hint(&mut b)
    );
    assert_eq!(b.text("s-gate-hint"), "口令无效或未填写");
    assert!(
        b.exists("#s-gate .gate__note #s-gate-hint"),
        "提示不在口令入口的输入框旁"
    );
    assert_eq!(invalid_hint_count(&mut b), 1);
    // 口令被修改（失去焦点时内容不同）后提示消失
    fill_token(&mut b, TOKEN);
    assert!(
        b.wait_until(
            "!document.body.innerText.includes('口令无效或未填写')",
            WAIT
        ),
        "改口令后提示仍在"
    );
}

/// 口令框旁的提示（`#token-hint`，任一时刻至多一种）；没有时为 None。页面的脚本内联在 body 里，不能按全文找提示文字。
fn token_hint(b: &mut Browser) -> Option<String> {
    b.exists("#token-hint").then(|| b.text("token-hint"))
}

/// 「口令无效或未填写」在页面上出现了几处（按渲染出的文字数，内联的脚本不算）。
fn invalid_hint_count(b: &mut Browser) -> usize {
    b.eval("document.body.innerText.split('口令无效或未填写').length - 1")
        .as_u64()
        .unwrap() as usize
}

/// 顶栏的口令输入框被标出，「口令无效或未填写」在页面上恰出现一处（REQ-AMB-UI-CONSOLE-V15-TOKEN-401：结果区有口令入口时
/// 写在入口旁，否则写在顶栏的口令框旁）。
fn assert_invalid_once(b: &mut Browser) {
    assert!(
        b.wait_until(
            "document.body.innerText.includes('口令无效或未填写') && \
             document.getElementById('token').getAttribute('aria-invalid') === 'true'",
            WAIT
        ),
        "口令框没有被标出或没有提示"
    );
    assert_eq!(invalid_hint_count(b), 1, "「口令无效或未填写」不止一处");
}

#[test]
fn ui_console_token_403_hint() {
    let fx = Fixture::new();
    let g = ServiceToken::generate();
    let entries = [authz::token_entry(
        "g",
        &g,
        r#"[{ role = "governance_viewer", streams = ["*"] }]"#,
    )];
    let s = authz::start(&fx, &entries, &[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open(&s);
    fill_token(&mut b, &g.token);
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    click_query(&mut b);
    assert!(
        b.wait_text("s-result", "请求失败", WAIT),
        "{}",
        b.text("s-result")
    );
    let text = b.text("s-result");
    assert!(text.contains("403") && text.contains("forbidden"), "{text}");
    assert_eq!(b.text("token-hint"), "当前身份没有这项操作的权限");
    assert_ne!(
        b.eval("document.getElementById('token').getAttribute('aria-invalid')"),
        json!("true"),
        "口令框被标出"
    );
    assert!(b.value("token") == g.token, "口令框的内容不再是令牌 G");
    // 口令被修改（失去焦点时内容不同）后提示消失
    fill_token(&mut b, TOKEN);
    assert_eq!(token_hint(&mut b), None);
}

/// 场景「没有口令时结果区给口令入口而不是出错」：口令为空时打开 `/ui`，等台账屏结果区出现口令入口。
fn token_gate() -> (Fixture, Server, Browser) {
    let (fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    let now = now_us();
    wait_visible(
        &s,
        "SELECT dataset FROM _ledger",
        (now - MINUTE_US, now + MINUTE_US),
        1,
    );
    let mut b = open(&s);
    assert!(
        b.wait_until("document.getElementById('l-gate') !== null", WAIT),
        "台账屏结果区没有口令入口：{}",
        b.text("l-result")
    );
    (fx, s, b)
}

#[test]
fn ui_console_token_gate() {
    let (_fx, _s, mut b) = token_gate();
    assert_eq!(shown_screen(&mut b), "ledger");
    // 一个访问口令输入框与「进入」
    assert_eq!(
        b.eval("document.querySelectorAll('#l-result input').length"),
        json!(1)
    );
    assert!(b.exists("#l-result #l-gate-token"));
    assert_eq!(b.text("l-gate-enter"), "进入");
    let text = b.text("l-result");
    assert!(
        !text.contains("请求失败") && !text.contains("401"),
        "{text}"
    );
    // 顶栏的口令框只标出，这句话在口令入口的输入框旁恰出现一处（REQ-AMB-UI-CONSOLE-V15-TOKEN-401）
    assert_eq!(
        b.eval("document.getElementById('token').getAttribute('aria-invalid')"),
        json!("true")
    );
    assert!(
        !b.exists("#token-hint"),
        "顶栏口令框旁显示了提示：{:?}",
        token_hint(&mut b)
    );
    assert!(
        b.wait_until("document.getElementById('l-gate-hint') !== null", WAIT),
        "口令入口旁没有提示"
    );
    assert_eq!(b.text("l-gate-hint"), "口令无效或未填写");
    assert_eq!(invalid_hint_count(&mut b), 1);
}

#[test]
fn ui_console_token_sub_401_once() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open(&s);
    fill_token(&mut b, "wrong-token");
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    click_query(&mut b);
    assert!(b.wait_until("document.getElementById('s-gate') !== null", WAIT));
    // 等各请求都得到响应
    std::thread::sleep(Duration::from_millis(300));
    for r in data_requests(&mut b) {
        assert!(b.wait_finished(&r, WAIT), "{r:?} 未收到应答");
    }
    std::thread::sleep(Duration::from_millis(300));
    // 附属请求的 401 只在口令处说：字段栏与分布图区都不另报（REQ-AMB-UI-CONSOLE-V15-TOKEN-SUB-401）
    let fields = b.text("s-fields");
    for word in ["401", "unauthorized", "无法读取字段列表"] {
        assert!(!fields.contains(word), "字段栏有 {word}：{fields}");
    }
    assert!(!b.exists("#s-fields-error"));
    let hist = b.eval("document.getElementById('s-hist')?.innerText ?? ''");
    let hist = hist.as_str().unwrap_or_default();
    assert!(
        !hist.contains("401") && !hist.contains("unauthorized"),
        "分布图区：{hist}"
    );
    assert_eq!(
        invalid_hint_count(&mut b),
        1,
        "「口令无效或未填写」不止一处"
    );
}

#[test]
fn ui_console_token_retry() {
    let (_fx, _s, mut b) = token_gate();
    let n = requests_where(&mut b, is_ledger).len();
    b.fill("l-gate-token", TOKEN);
    b.click("l-gate-enter");
    // 不经别的操作再发一个台账请求，带这个口令
    let r = wait_requests(&mut b, n + 1, is_ledger).pop().unwrap();
    assert_eq!(
        r.header("Authorization"),
        Some(format!("Bearer {TOKEN}").as_str())
    );
    assert!(b.wait_finished(&r, WAIT));
    assert!(
        b.wait_until(
            "document.getElementById('l-gate') === null && document.querySelector('#l-result table') !== null",
            WAIT
        ),
        "台账屏没有显示台账的结果：{}",
        b.text("l-result")
    );
    assert_ne!(
        b.eval("document.getElementById('token').getAttribute('aria-invalid')"),
        json!("true"),
        "顶栏的口令输入框仍被标出"
    );
    assert!(!b.exists("#token-hint"));
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(
        requests_where(&mut b, is_ledger).len(),
        n + 1,
        "填好口令后重查了不止一次"
    );
}

// ---------------------------------------------------------------------------
// timezone — 时区
// ---------------------------------------------------------------------------

#[test]
fn ui_console_timezone_choices() {
    let (_fx, s) = start(&[]);
    let mut b = open(&s);
    // 时区选择在时间范围弹层里
    open_time_panel(&mut b);
    b.click("tz");
    let v = b.eval(
        "[...document.querySelectorAll('#tz-listbox [role=\"option\"]')].map(o => o.dataset.value)",
    );
    let choices: Vec<String> = serde_json::from_value(v).unwrap();
    for z in ["UTC", "Asia/Shanghai", "America/New_York"] {
        assert!(
            choices.iter().any(|c| c == z),
            "{z}：{} 个候选",
            choices.len()
        );
    }
}

#[test]
fn ui_console_timezone_initial_browser() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_with(&s, |b| b.set_timezone("America/New_York"));
    fill_token(&mut b, TOKEN);
    assert_eq!(timezone(&mut b), "America/New_York");
    search_stream(&mut b, "app");
    let r = wait_requests(&mut b, 1, is_search).remove(0);
    assert_eq!(r.json()["query"]["timezone"], "America/New_York");
}

#[test]
fn ui_console_timezone_remembered() {
    let (_fx, s) = start(&[]);
    let mut b = open_with(&s, |b| b.set_timezone("Asia/Shanghai"));
    assert_eq!(timezone(&mut b), "Asia/Shanghai");
    select_timezone(&mut b, "UTC");
    b.reopen(&url(&s));
    assert_eq!(timezone(&mut b), "UTC");
}

#[test]
fn ui_console_timezone_redraw_no_request() {
    let (_fx, s) = start(&[]);
    ingest_at(&s, "app", T, json!({"msg": "x"}));
    let mut b = open_with(&s, |b| b.set_timezone("UTC"));
    fill_token(&mut b, TOKEN);
    fill_search(&mut b, "app", "2026-10-16 07:00", "2026-10-16 09:00");
    search_sql(&mut b, "SELECT * FROM \"app\"");
    assert_eq!(first_time_cell(&mut b).0, "2026-10-16 08:00:00.000000");
    let n = data_requests(&mut b).len();
    select_timezone(&mut b, "Asia/Shanghai");
    assert_eq!(first_time_cell(&mut b).0, "2026-10-16 16:00:00.000000");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(data_requests(&mut b).len(), n, "改时区后发了请求");
}

#[test]
fn ui_console_timezone_unknown_hint() {
    let (_fx, s) = start(&[]);
    let envelope = json!({"code": 400, "reason": "invalid_request", "message": "query.timezone: unknown time zone"});
    // 浏览器发出的 _search 请求一律改答：所选时区为 Asia/Shanghai 期间，每个请求都带它。只改答带它的请求，是为了
    // 改选 UTC 之后（检索屏会按新时区重发分布请求）请求照常到达服务端，提示不因改答而重现
    let mut b = open_with(&s, |b| {
        b.set_timezone("Asia/Shanghai");
        b.answer_where(
            |r| {
                r.path() == "/api/default/_search"
                    && r.body
                        .as_deref()
                        .is_some_and(|x| x.contains("\"timezone\":\"Asia/Shanghai\""))
            },
            400,
            &[("Content-Type", "application/json")],
            &envelope.to_string(),
        );
    });
    fill_token(&mut b, TOKEN);
    screen(&mut b, "search");
    search_pick(&mut b, "app");
    wait_requests(&mut b, 1, is_search);
    click_query(&mut b);
    assert!(
        b.wait_text("s-result", "查询写法有误", WAIT),
        "{}",
        b.text("s-result")
    );
    // reason 收在说明的「详情」里，点开才显示（REQ-AMB-UI-SEARCH-V13-SQL-ERROR）
    b.click("s-sql-error-details");
    assert!(
        b.wait_text("s-result", "invalid_request", WAIT),
        "{}",
        b.text("s-result")
    );
    // 提示在检索屏的时间范围控件旁（控件所在的查询栏里），控件被标出（REQ-AMB-UI-CONSOLE-V15-TZ-UNKNOWN）
    assert_eq!(b.text("s-tz-hint"), "服务端不认识所选时区，请改选其他时区");
    assert!(b.exists("#search .s-bar #s-tz-hint"));
    let marked = |b: &mut Browser| {
        b.eval("document.getElementById('s-range').classList.contains('is-invalid')") == json!(true)
    };
    assert!(marked(&mut b), "时间范围控件没有被标出");
    // 所选时区改变后提示消失
    select_timezone(&mut b, "UTC");
    assert!(!b.exists("#s-tz-hint"));
    assert!(!marked(&mut b), "改选 UTC 后时间范围控件仍被标出");
    std::thread::sleep(Duration::from_millis(500));
    assert!(!b.exists("#s-tz-hint"), "改选 UTC 后提示又出现");
}

// ---------------------------------------------------------------------------
// time — 时刻
// ---------------------------------------------------------------------------

/// 场景「时刻按所选时区显示」：`app` 含一条 T 的记录，所选时区 `Asia/Shanghai`，以覆盖它的范围查询。
fn time_format_local() -> (Fixture, Server, Browser) {
    let (fx, s) = start(&[]);
    ingest_at(&s, "app", T, json!({"msg": "x"}));
    let mut b = open_with(&s, |b| b.set_timezone("Asia/Shanghai"));
    fill_token(&mut b, TOKEN);
    fill_search(&mut b, "app", "2026-10-16 15:00", "2026-10-16 17:00");
    (fx, s, b)
}

#[test]
fn ui_console_time_format_local() {
    let (_fx, _s, mut b) = time_format_local();
    // 结果表里是完整写法中连续的一段（REQ-AMB-UI-CONSOLE-V15-TIME-SHORT），详情里是完整写法
    let full = "2026-10-16 16:00:00.000000";
    let shown = first_time_cell(&mut b).0;
    assert!(!shown.is_empty() && full.contains(&shown), "{shown}");
    b.click_sel("#s-result tbody tr");
    assert!(
        b.wait_until("document.getElementById('s-detail') !== null", WAIT),
        "详情未打开"
    );
    assert!(
        b.wait_text("s-detail", full, WAIT),
        "{}",
        b.text("s-detail")
    );
}

#[test]
fn ui_console_time_label_hover() {
    let (_fx, _s, mut b) = time_format_local();
    let h = header(&mut b, "s");
    assert!(h[0].contains("Asia/Shanghai"), "{h:?}");
    let (_, title) = first_time_cell(&mut b);
    assert!(
        title.contains("+08:00") && title.contains("2026-10-16T08:00:00.000000Z"),
        "{title}"
    );
}

/// 场景「台账表格里的时刻写短，悬停可见完整时刻」。
#[test]
fn ui_console_time_short() {
    let (_fx, s) = start(&[]);
    ingest_at(&s, "app", T, json!({"msg": "x"}));
    let now = now_us();
    let (hits, ok) = poll(
        WAIT,
        || {
            query_ok(
                &s,
                "SELECT time_max FROM _ledger WHERE dataset = 'default/app'",
                (now - MINUTE_US, now + MINUTE_US),
            )
        },
        |h| h.first().is_some_and(|r| r["time_max"] == T),
    );
    assert!(ok, "前提：台账里 app 的 time_max 为 T：{hits:?}");
    let mut b = open_with(&s, |b| b.set_timezone("Asia/Shanghai"));
    fill_token(&mut b, TOKEN);
    wait_ledger_authorized(&mut b);
    let full = "2026-10-16 16:00:00.000000";
    let shown = ledger_cell(&mut b, "app", "time_max");
    assert!(
        full.contains(&shown) && shown.contains("10-16 16:00"),
        "最新一格：{shown}"
    );
    assert!(shown.len() < full.len(), "时刻没有写短：{shown}");
    let title = b.eval(&format!(
        "document.querySelector({}).title",
        json!(format!(
            "{} td[data-k=time_max] [title]",
            ledger_row_sel("app")
        ))
    ));
    let title = title.as_str().unwrap_or_default();
    for part in [full, "+08:00", "2026-10-16T08:00:00.000000Z"] {
        assert!(title.contains(part), "{part}：{title}");
    }
}

#[test]
fn ui_console_time_input_zone() {
    let (_fx, s) = start(&[]);
    let mut b = open_with(&s, |b| b.set_timezone("Asia/Shanghai"));
    fill_token(&mut b, TOKEN);
    // 止点在检索屏弹层「绝对时间」的止点框里直接填带 `Z` 的 RFC 3339 时刻（REQ-AMB-UI-CONSOLE-V15-TIME-INPUT）
    fill_search(&mut b, "app", "2026-10-16 16:00", "2026-10-16T09:00:00Z");
    let r = wait_requests(&mut b, 1, is_search).remove(0);
    assert_eq!(range_of(&r), (1_792_137_600_000_000, 1_792_141_200_000_000));
}

#[test]
fn ui_console_time_input_dst() {
    let (_fx, s) = start(&[]);
    let mut b = open_with(&s, |b| b.set_timezone("America/New_York"));
    fill_token(&mut b, TOKEN);
    fill_search(&mut b, "app", "2026-03-08 02:30", "2026-11-01 01:30");
    let r = wait_requests(&mut b, 1, is_search).remove(0);
    assert_eq!(range_of(&r), (1_772_953_200_000_000, 1_793_511_000_000_000));
}

#[test]
fn ui_console_time_input_invalid() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    search_stream(&mut b, "app");
    let n = requests_where(&mut b, is_search).len();
    // 「时刻格式无效」显示在弹层里，弹层不关（REQ-AMB-UI-CONSOLE-V15-TIME-INPUT-INVALID）
    for (start, end) in [
        ("2026/10/16 8点", ""),
        ("2026-10-16 08:00", ""),
        ("2026-02-30 10:00", "2026-03-01 10:00"),
        ("2026-10-16 09:00", "2026-10-16 08:00"),
        ("2026-10-16 08:00", "2026-10-16 08:00"),
    ] {
        range_custom(&mut b, "s", start, end);
        assert!(
            b.wait_text("s-range-panel", "时刻格式无效", WAIT),
            "{start} / {end}：{}",
            b.text("s-range-panel")
        );
        assert!(b.exists("#s-range-panel"), "{start} / {end}：弹层关了");
    }
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(requests_where(&mut b, is_search).len(), n);
    close_search_range(&mut b);
    // 时间范围仍是缺省的「1 小时」
    assert_eq!(
        b.eval(&format!(
            "document.querySelector('#s-range button[data-us=\"{HOUR_US}\"]').getAttribute('aria-pressed')"
        )),
        json!("true")
    );
}

#[test]
fn ui_console_quick_range() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_search_with(&s, |b| b.set_timezone("UTC"));
    fill_token(&mut b, TOKEN);
    wait_candidates(&mut b);
    search_stream(&mut b, "app");
    search_quick(&mut b, 900_000_000);
    wait_searched(&mut b, 2);
    std::thread::sleep(Duration::from_millis(1100));
    let t0 = now_us();
    click_query(&mut b);
    let t1 = now_us();
    let r = wait_searched(&mut b, 3).remove(2);
    let (start, end) = range_of(&r);
    // 浏览器取的时刻精确到毫秒
    assert!(end >= t0 - 1000 && end <= t1, "{t0} ≤ {end} ≤ {t1}");
    assert_eq!(end - start, 900_000_000);
    // 时间范围的摘要在出处里（REQ-AMB-UI-SEARCH-V13-PROVENANCE）：显示这两个时刻的一段，悬停可见完整写法
    let (a, z) = (utc_text(start), utc_text(end));
    for (id, full) in [("s-prov-start", &a), ("s-prov-end", &z)] {
        assert!(
            b.wait_until(
                &format!(
                    "(e => e !== null && e.title.startsWith({}))(document.getElementById({}))",
                    json!(full),
                    json!(id)
                ),
                WAIT
            ),
            "{id}：{}",
            b.eval(&format!("document.getElementById({}).title", json!(id)))
        );
        let text = b.text(id);
        assert!(!text.is_empty() && full.contains(&text), "{id}：{text}");
    }
}

#[test]
fn ui_console_time_range_kept_on_tz_change() {
    let (_fx, s) = start(&[]);
    let mut b = open_with(&s, |b| b.set_timezone("Asia/Shanghai"));
    fill_token(&mut b, TOKEN);
    fill_search(&mut b, "app", "2026-10-16 16:00", "2026-10-16 17:00");
    select_timezone(&mut b, "UTC");
    click_query(&mut b);
    let rs = wait_searched(&mut b, 2);
    for r in &rs {
        assert_eq!(range_of(r), (1_792_137_600_000_000, 1_792_141_200_000_000));
    }
    // 弹层里的起止框按 UTC 写出同样的两个时刻（可带秒与小数秒，REQ-AMB-UI-CONSOLE-V15-TIME-INPUT）
    open_search_absolute(&mut b);
    let (x, y) = (b.value("s-range-start"), b.value("s-range-end"));
    for (v, want) in [(&x, "2026-10-16 08:00"), (&y, "2026-10-16 09:00")] {
        assert!(
            v.starts_with(want)
                && v[want.len()..]
                    .trim_start_matches([':', '.', '0'])
                    .is_empty(),
            "{v}"
        );
    }
    close_search_range(&mut b);
}

#[test]
fn ui_console_time_summary_hover() {
    let (_fx, s) = start(&[]);
    let mut b = open_with(&s, |b| b.set_timezone("UTC"));
    fill_token(&mut b, TOKEN);
    ingest_at(&s, "app", T + 1_000_000, json!({"msg": "x"}));
    fill_search(&mut b, "app", "2026-10-16 08:00", "2026-10-16 09:00");
    let (a, z) = ("2026-10-16 08:00:00.000000", "2026-10-16 09:00:00.000000");
    // 时间范围的摘要是出处里的起止：完整写法中连续的一段，悬停可见完整写法
    for (id, full) in [("s-prov-start", a), ("s-prov-end", z)] {
        let text = b.text(id);
        assert!(
            !text.is_empty() && full.contains(text.trim()),
            "{id}：{text}"
        );
        let title = b.eval(&format!("document.getElementById({}).title", json!(id)));
        assert!(
            title.as_str().unwrap_or_default().contains(full),
            "{id}：{title}"
        );
    }
}

// ---------------------------------------------------------------------------
// values — 取值
// ---------------------------------------------------------------------------

/// 场景「停用数据集的空值显示为横线」的数据：`app`、`old` 各已提交一条记录，`old` 的链尾快照为格式版本 3
/// （REQ-AMB-STO-HOT-LAYOUT 的格式版本不兼容），由台账查询读到。热层巡检推迟，排除其他读取路径。
fn disabled_old(extra: &[common::Kv]) -> (Fixture, Server) {
    let fx = Fixture::new();
    let mut overrides = DISABLED_OLD.to_vec();
    overrides.extend_from_slice(extra);
    let s = fx.start(&overrides);
    disable_old(&fx, &s);
    (fx, s)
}

/// [`disable_old`] 要的配置：每条记录即提交，热层巡检推迟。
const DISABLED_OLD: [common::Kv; 2] = [
    ("flush.max_records", Some("1")),
    ("hot_fsck.interval", Some("\"24h\"")),
];

/// 在以 [`DISABLED_OLD`] 起的实例上造 [`disabled_old`] 的数据。
fn disable_old(fx: &Fixture, s: &Server) {
    for st in ["app", "old"] {
        ingest_ok(s, st, r#"[{"a":1}]"#);
    }
    for st in ["app", "old"] {
        let ds = fx.dataset(st);
        let (_, done) = poll(
            Duration::from_secs(10),
            || {
                ds.current()
                    .map(|n| ds.snapshot(n)["summary"]["record_count"].clone())
            },
            |c| *c == Some(json!(1)),
        );
        assert!(done, "{st} 10 秒内未提交");
    }
    fx.dataset("old")
        .append_snapshot(|next| next["format_version"] = json!(3));
}

#[test]
fn ui_console_value_null_dash() {
    let (_fx, s) = disabled_old(&[]);
    let mut b = open_ledger(&s);
    let tags = ledger_tags(&mut b, "old");
    assert!(
        tags.iter().any(|t| t == "已停用 · 格式版本不兼容"),
        "数据集名旁的标签：{tags:?}"
    );
    ledger_toggle(&mut b, "old");
    assert_eq!(
        ledger_detail(&mut b, "old", "status").as_deref(),
        Some("已停用（格式版本不兼容）")
    );
    // 最早、最新、条数、存储与所在层
    for key in ["time_min", "time_max", "record_count", "size_bytes", "tier"] {
        assert_eq!(ledger_cell(&mut b, "old", key), "—", "{key}");
    }
}

#[test]
fn ui_console_value_raw() {
    let (_fx, s) = start(&[]);
    ingest_ok(
        &s,
        "app",
        r#"[{"big":12345678901234567,"f":0.1,"s":"a\"b"}]"#,
    );
    let mut b = open_with_token(&s);
    search_stream(&mut b, "app");
    let t = b.table("s-result");
    let h = header(&mut b, "s");
    let cell = |name: &str| {
        let i = h
            .iter()
            .position(|x| x == name)
            .unwrap_or_else(|| panic!("没有 {name} 列：{h:?}"));
        t[1][i].clone()
    };
    assert_eq!(cell("big"), "12345678901234567");
    assert_eq!(cell("f"), "0.1");
    assert_eq!(cell("s"), "a\"b");
}

#[test]
fn ui_console_empty_result() {
    let (_fx, s) = start(&[]);
    // 只有 3 小时前的一条，不在缺省的「最近 1 小时」里
    ingest_at(&s, "app", now_us() - 3 * HOUR_US, json!({"msg": "old"}));
    let mut b = open_with_token(&s);
    search_stream(&mut b, "app");
    // 「无结果」之下可另有说明文字（REQ-AMB-UI-CONSOLE-V15-EMPTY、FREEDOM）
    assert!(
        b.text("s-result").contains("无结果"),
        "{}",
        b.text("s-result")
    );
    assert!(!b.exists("#s-result table"));
}

/// `amberlog --version` 输出中的版本号（`amberlog <semver> (<commit>)` 的第二段）。
fn semver() -> String {
    let dir = common::TempDir::new();
    let out = common::amberlog(dir.path())
        .arg("--version")
        .output()
        .unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    text.split_whitespace().nth(1).unwrap().to_owned()
}

#[test]
fn ui_console_page_no_disclosure() {
    let fx = Fixture::new();
    let s = fx.start(&[("storage.prefix", Some("\"zqprefix7731\""))]);
    ingest_ok(&s, "zqds7731", r#"[{"msg":"hello"}]"#);
    let version = semver();
    assert!(!version.is_empty());
    let dir = fx.root().display().to_string();
    for path in ["/ui", "/ui/search", "/ui/ledger", "/ui/reconciliation"] {
        let r = s.get(path);
        assert_eq!(r.status, 200, "{path}");
        let page = r.text();
        for word in [version.as_str(), "zqds7731", "zqprefix7731", dir.as_str()] {
            assert!(!page.contains(word), "{path} 含 {word}");
        }
    }
}

/// 场景「台账结果达到本页上限时提示」：台账请求由台架改答为恰 1000 行（不实际建 1000 个数据集）。
#[test]
fn ui_console_page_limit_ledger() {
    let (_fx, s) = start(&[]);
    let hits: Vec<Value> = (0..1000)
        .map(|i| json!({"dataset": format!("default/d{i}"), "status": "active"}))
        .collect();
    let body = json!({"took": 1, "hits": hits, "total": 1000, "from": 0, "size": 1000,
                      "scan_files": 0, "scan_bytes": 0, "scan_records": 0})
    .to_string();
    let mut b = open_with(&s, move |b| {
        b.answer_where(
            is_ledger,
            200,
            &[("Content-Type", "application/json")],
            &body,
        );
    });
    fill_token(&mut b, TOKEN);
    query_ledger(&mut b);
    assert!(
        b.text("l-result").contains("结果已达本页上限 1000 行"),
        "{}",
        b.text("l-result")
    );
    // 提示在结果表上方
    assert_eq!(
        b.eval(
            "(() => { const r = document.getElementById('l-result'); const p = [...r.querySelectorAll('*')]\
             .find(e => e.children.length === 0 && e.textContent === '结果已达本页上限 1000 行'); \
             const t = r.querySelector('table'); \
             return !!(p && t && (p.compareDocumentPosition(t) & Node.DOCUMENT_POSITION_FOLLOWING)); })()"
        ),
        json!(true)
    );
}

/// 场景「检索屏满页时不提示本页上限」：检索屏有翻页，满页时显示本页行范围、「下一页」可用，不显示本页上限。
#[test]
fn ui_console_page_limit_not_on_search() {
    let (_fx, s) = start(&[]);
    let records: Vec<Value> = (0..150).map(|i| json!({"i": i})).collect();
    ingest_ok(&s, "app", &Value::Array(records).to_string());
    let mut b = open_with_token(&s);
    search_stream(&mut b, "app");
    // 查记录时写「条」（REQ-AMB-UI-SEARCH-V13-INFO）
    assert_eq!(b.text("s-rows"), "第 1～100 条");
    assert_eq!(
        b.eval("document.getElementById('s-next').disabled"),
        json!(false),
        "「下一页」不可用"
    );
    assert!(
        !b.eval("document.getElementById('search').innerText")
            .as_str()
            .unwrap_or_default()
            .contains("结果已达本页上限"),
        "检索屏显示了本页上限：{}",
        b.text("s-result")
    );
}

// ---------------------------------------------------------------------------
// slow — 慢查询与取消
// ---------------------------------------------------------------------------

/// 场景「超过 3 秒显示已用时间与取消」：查询停在 `query.after_admission`，检索屏查询 `app` 并等 5 秒。
fn slow_query() -> (Fixture, Server, Gate, Browser) {
    let fx = Fixture::new();
    let gate = Gate::new(&fx, "query.after_admission");
    let s = start_gated(&fx, &[], &gate);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    // 选定数据集即发起检索（REQ-AMB-UI-SEARCH-V13-AUTO-QUERY）
    let sent_at = Instant::now();
    search_pick(&mut b, "app");
    while sent_at.elapsed() < Duration::from_millis(1800) {
        assert!(
            !b.exists("#s-cancel"),
            "发出后 {:?} 就显示了「取消」",
            sent_at.elapsed()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    let until = sent_at + Duration::from_secs(5);
    std::thread::sleep(until.saturating_duration_since(Instant::now()));
    (fx, s, gate, b)
}

#[test]
fn ui_console_slow_shows_cancel() {
    let (_fx, _s, gate, mut b) = slow_query();
    assert!(b.exists("#s-cancel"));
    // 已用秒数与「取消」叠在结果区右上角，出现与消失不推动结果
    let text = b.text("search");
    let secs: Option<u64> = text
        .split("已用 ")
        .nth(1)
        .and_then(|t| t.split(' ').next())
        .and_then(|n| n.parse().ok());
    assert!(secs.is_some_and(|n| (4..=6).contains(&n)), "{text}");
    gate.release();
}

#[test]
fn ui_console_cancel_message() {
    let (_fx, _s, gate, mut b) = slow_query();
    let n = data_requests(&mut b).len();
    b.click("s-cancel");
    assert!(
        b.wait_text("s-result", CANCELLED, WAIT),
        "{}",
        b.text("s-result")
    );
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(data_requests(&mut b).len(), n, "点「取消」后发了请求");
    gate.release();
}

#[test]
fn ui_console_no_browser_timeout() {
    let fx = Fixture::new();
    let gate = Gate::new(&fx, "query.after_admission");
    let s = start_gated(&fx, &[], &gate);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    search_pick(&mut b, "app");
    let sent_at = Instant::now();
    while sent_at.elapsed() < Duration::from_secs(40) {
        let text = b.text("s-result");
        for word in [
            "无法连接服务",
            "请求失败",
            "查询写法有误",
            "服务繁忙",
            "暂时无法读取数据",
            "已取消",
        ] {
            assert!(
                !text.contains(word),
                "{:?} 时显示了出错文字：{text}",
                sent_at.elapsed()
            );
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    gate.release();
    assert!(
        b.wait_until("document.querySelector('#s-result table') !== null", WAIT),
        "{}",
        b.text("s-result")
    );
    assert!(b.text("s-result").contains("hello"));
}

// ---------------------------------------------------------------------------
// errors — 出错时
// ---------------------------------------------------------------------------

#[test]
fn ui_console_429_countdown() {
    let fx = Fixture::new();
    let gate = Gate::new(&fx, "query.after_admission");
    let s = start_gated(&fx, &[("query.max_concurrency", Some("1"))], &gate);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    // 另一个客户端的查询占着唯一的执行名额。它被暂停点拦到测试末尾才放行，其间界面要走完打开页面、倒计时
    // （本测试最长等 120 秒）等步骤，所以读超时放宽：缺省的 30 秒在执行器慢的时候不够，请求会先超时。
    let addr = s.addr;
    let other = std::thread::spawn(move || {
        let body = common::api::search_body("SELECT * FROM \"app\"");
        common::http_within(
            addr,
            "POST",
            "/api/default/_search",
            &[("Authorization", BEARER)],
            body.as_bytes(),
            Duration::from_secs(300),
        )
    });
    gate.wait_held(1);
    let mut b = open_with_token(&s);
    wait_candidates(&mut b);
    screen(&mut b, "search");
    b.click("s-mode-sql");
    b.fill("s-sql", "SELECT * FROM \"app\"");
    click_query(&mut b);
    assert!(
        b.wait_text("s-result", "服务繁忙：同时执行的查询已满", WAIT),
        "{}",
        b.text("s-result")
    );
    assert!(
        b.text("s-result").contains(" 秒"),
        "倒计时：{}",
        b.text("s-result")
    );
    let disabled =
        |b: &mut Browser| b.eval("document.getElementById('s-query').disabled") == json!(true);
    assert!(disabled(&mut b), "倒计时中「查询」可用");
    let shown = Instant::now();
    assert!(b.wait_until(
        "document.getElementById('s-query').disabled === false",
        Duration::from_secs(120)
    ));
    assert!(
        shown.elapsed() >= Duration::from_millis(500),
        "倒计时太短：{:?}",
        shown.elapsed()
    );
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(
        requests_where(&mut b, is_search).len(),
        1,
        "倒计时前后又发了检索请求"
    );
    gate.release();
    assert_eq!(other.join().unwrap().status, 200);
}

#[test]
fn ui_console_memory_exceeded() {
    let fx = Fixture::new();
    let records: Vec<Value> = (0..1000)
        .map(|i| json!({"host": format!("h{i}")}))
        .collect();
    common::gov::committed(&fx, &[("app", &Value::Array(records).to_string())]);
    let s = fx.start(&[("query.max_memory_bytes", Some("1"))]);
    let sql = "SELECT host, count(*) FROM \"app\" GROUP BY host";
    let r = common::gov::query(&s, sql, around_now());
    assert_eq!(
        r.json()["reason"],
        "query_memory_exceeded",
        "前提：这条 SQL 越限：{}",
        r.text()
    );
    let mut b = open_with_token(&s);
    search_sql(&mut b, sql);
    // 出错文字之后另有一行请求编号（REQ-AMB-UI-CONSOLE-V15-ERR-REQUEST-ID）
    let text = b.text("s-result");
    assert_eq!(
        text.trim().lines().next(),
        Some("这次查询需要的内存超过上限。请缩小时间范围，或去掉全文条件、改用字段条件"),
        "{text}"
    );
}

#[test]
fn ui_console_invalid_sql() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    // 对账屏的请求由界面自己写，写法有误只会是缺陷：照旧显示「查询写法有误」与原文（REQ-AMB-UI-CONSOLE-V15-ERR-400）
    let envelope = json!({"code": 400, "reason": "invalid_sql", "message": "bad sql"});
    let mut b = open_with(&s, move |b| {
        b.answer_where(
            is_recon_summary,
            400,
            &[("Content-Type", "application/json")],
            &envelope.to_string(),
        );
    });
    fill_token(&mut b, TOKEN);
    query_recon(&mut b, "default/app");
    let text = b.text("r-result");
    for part in ["查询写法有误", "invalid_sql", "bad sql"] {
        assert!(text.contains(part), "{part}：{text}");
    }
}

#[test]
fn ui_console_err_cleared_on_success() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let failing = Arc::new(AtomicBool::new(true));
    let f = failing.clone();
    let envelope = json!({"code": 503, "reason": "unavailable", "message": "injected"});
    let mut b = open_search_with(&s, move |b| {
        b.answer_where(
            move |r| r.method == "GET" && r.path() == "/api/default/app/_fields" && f.load(SeqCst),
            503,
            &[("Content-Type", "application/json")],
            &envelope.to_string(),
        );
    });
    wait_candidates(&mut b);
    fill_token(&mut b, TOKEN);
    search_stream(&mut b, "app");
    assert!(
        b.wait_until(
            "document.getElementById('s-fields-error')?.innerText.includes('无法读取字段列表') === true",
            WAIT
        ),
        "{}",
        b.text("s-fields")
    );
    // 此后不再改答：下一次读取成功，出错的文字消失（REQ-AMB-UI-CONSOLE-V15-ERR-CLEARED）
    failing.store(false, SeqCst);
    let is_fields =
        |r: &common::browser::Request| r.method == "GET" && r.path() == "/api/default/app/_fields";
    let n = b.requests().iter().filter(|r| is_fields(r)).count();
    click_query(&mut b);
    let deadline = Instant::now() + WAIT;
    let r = loop {
        let rs: Vec<_> = b.requests().into_iter().filter(|r| is_fields(r)).collect();
        if rs.len() > n {
            break rs[n].clone();
        }
        assert!(Instant::now() < deadline, "没有再发字段列表请求");
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(b.wait_finished(&r, WAIT), "字段列表请求未收到应答");
    assert_eq!(b.status(&r), Some(200));
    assert!(
        b.wait_until(
            "document.getElementById('s-fields-error') === null && \
             document.getElementById('s-fields').innerText.includes('msg')",
            WAIT
        ),
        "{}",
        b.text("s-fields")
    );
}

#[test]
fn ui_console_429_requery() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let armed = Arc::new(AtomicBool::new(false));
    let answered = Arc::new(AtomicBool::new(false));
    let (a, m) = (answered.clone(), armed.clone());
    let envelope = json!({"code": 429, "reason": "too_many_queries", "message": "busy"});
    let mut b = open_search_with(&s, move |b| {
        // 武装之后的下一个检索请求改答为 429，`Retry-After: 2`
        b.answer_where(
            move |r| {
                is_search(r)
                    && m.load(SeqCst)
                    && a.compare_exchange(false, true, SeqCst, SeqCst).is_ok()
            },
            429,
            &[("Content-Type", "application/json"), ("Retry-After", "2")],
            &envelope.to_string(),
        );
    });
    wait_candidates(&mut b);
    fill_token(&mut b, TOKEN);
    search_stream(&mut b, "app");
    armed.store(true, SeqCst);
    let n = requests_where(&mut b, is_search).len();
    click_query(&mut b);
    let busy = wait_requests(&mut b, n + 1, is_search).remove(n);
    assert!(b.wait_finished(&busy, WAIT));
    assert!(
        b.wait_text("s-result", "秒后可以重查", WAIT),
        "{}",
        b.text("s-result")
    );
    // 倒计时显示期间没有「重查」（REQ-AMB-UI-CONSOLE-V15-ERR-429）
    assert!(
        !b.exists("#s-result [data-requery]"),
        "倒计时期间出现了「重查」"
    );
    assert!(
        b.wait_until(
            "document.querySelector('#s-result [data-requery]') !== null",
            WAIT
        ),
        "倒计时结束后没有「重查」：{}",
        b.text("s-result")
    );
    assert!(!b.text("s-result").contains("秒后可以重查"));
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(
        requests_where(&mut b, is_search).len(),
        n + 1,
        "倒计时结束后自动重查了"
    );
    b.click_sel("#s-result [data-requery]");
    wait_searched(&mut b, n + 2);
    assert!(
        b.wait_until(
            "!document.getElementById('s-result').innerText.includes('服务繁忙')",
            WAIT
        ),
        "{}",
        b.text("s-result")
    );
}

#[test]
fn ui_console_unavailable() {
    let (fx, s) = start(&[("flush.max_records", Some("1"))]);
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    let (_, done) = poll(
        Duration::from_secs(10),
        || fx.dataset("app").current(),
        Option::is_some,
    );
    assert!(done, "app 10 秒内未提交");
    let mut b = open_with_token(&s);
    wait_candidates(&mut b);
    // 对象存储停止服务：file:// 存储的目录拒绝访问
    common::set_mode(&fx.store_dir(), 0o000);
    let expected = common::gov::query(&s, "SELECT * FROM _ledger", around_now());
    query_ledger(&mut b);
    common::set_mode(&fx.store_dir(), 0o755);
    assert_eq!(
        expected.json()["reason"],
        "unavailable",
        "前提：{}",
        expected.text()
    );
    let text = b.text("l-result");
    for part in [
        "暂时无法读取数据（对象存储不可访问或服务正在停止）",
        expected.json()["message"].as_str().unwrap(),
    ] {
        assert!(text.contains(part), "{part}：{text}");
    }
}

/// 场景「其他非 2xx 显示请求失败与状态码」：`_search` 请求由台架一律改答为 500 与 `reason` 为 `internal` 的错误信封
/// （401 不在此列：结果请求得到 401 时显示口令入口，REQ-AMB-UI-CONSOLE-V15-TOKEN-GATE）。
#[test]
fn ui_console_other_failure() {
    let (_fx, s) = start(&[]);
    let envelope = json!({"code": 500, "reason": "internal", "message": "boom in the engine"});
    let mut b = open_answering(&s, 500, "u-500", &envelope);
    query_ledger(&mut b);
    let text = b.text("l-result");
    for part in ["请求失败", "500", "internal", "boom in the engine"] {
        assert!(text.contains(part), "{part}：{text}");
    }
}

/// 改答全部 `_search` 请求为带 `x-request-id` 的错误信封后打开 `/ui` 并填入口令。
fn open_answering(s: &Server, status: u16, request_id: &str, envelope: &Value) -> Browser {
    let body = envelope.to_string();
    let mut b = open_with(s, |b| {
        b.answer_all(
            "/api/default/_search",
            status,
            &[
                ("Content-Type", "application/json"),
                ("x-request-id", request_id),
            ],
            &body,
        );
    });
    fill_token(&mut b, TOKEN);
    b
}

/// 结果区 `#<p>-result` 内文字恰为 `text` 的元素的计算样式 `user-select`；没有这样的元素时为 null。
fn user_select_of(b: &mut Browser, p: &str, text: &str) -> Value {
    b.eval(&format!(
        "(() => {{ const e = [...document.querySelectorAll('#{p}-result *')].find(x => x.children.length === 0 \
         && x.textContent.trim() === {text:?}); return e === undefined ? null : getComputedStyle(e).userSelect; }})()"
    ))
}

#[test]
fn ui_console_error_request_id_search() {
    let (_fx, s) = start(&[]);
    let envelope =
        json!({"code": 503, "reason": "unavailable", "message": "object store unreachable"});
    let mut b = open_answering(&s, 503, "u-503", &envelope);
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    click_query(&mut b);
    assert!(
        b.wait_text("s-result", "u-503", WAIT),
        "{}",
        b.text("s-result")
    );
    let text = b.text("s-result");
    for part in [
        "暂时无法读取数据（对象存储不可访问或服务正在停止）",
        "object store unreachable",
        "请求编号",
        "u-503",
    ] {
        assert!(text.contains(part), "{part}：{text}");
    }
    let us = user_select_of(&mut b, "s", "u-503");
    assert!(us.is_string(), "结果区没有文字恰为 u-503 的元素：{text}");
    assert_ne!(us, json!("none"));
}

#[test]
fn ui_console_error_request_id_ledger() {
    let (_fx, s) = start(&[]);
    let envelope = json!({"code": 400, "reason": "invalid_sql", "message": "near SELEC"});
    let mut b = open_answering(&s, 400, "u-400", &envelope);
    query_ledger(&mut b);
    assert!(
        b.wait_text("l-result", "u-400", WAIT),
        "{}",
        b.text("l-result")
    );
    let text = b.text("l-result");
    for part in [
        "查询写法有误",
        "invalid_sql",
        "near SELEC",
        "请求编号",
        "u-400",
    ] {
        assert!(text.contains(part), "{part}：{text}");
    }
}

#[test]
fn ui_console_backend_down() {
    let (_fx, mut s) = start(&[]);
    let mut b = open_with_token(&s);
    wait_candidates(&mut b);
    s.sigkill();
    screen(&mut b, "ledger");
    range_quick(&mut b, "l", DAYS_7);
    assert!(
        b.wait_text("l-result", "无法连接服务", Duration::from_secs(30)),
        "{}",
        b.text("l-result")
    );
}

// ---------------------------------------------------------------------------
// theme — 外观
// ---------------------------------------------------------------------------

/// 场景「缺省跟随系统、可改为浅色」：系统外观为深色、本地存储为空，打开后改为浅色。
fn theme_default_system() -> (Fixture, Server, Browser) {
    let (fx, s) = start(&[]);
    let mut b = open_with(&s, |b| b.set_color_scheme("dark"));
    assert!(is_dark(&mut b), "打开时不是深色外观");
    wait_candidates(&mut b);
    let n = b.requests().len();
    b.select("theme", "light");
    assert!(!is_dark(&mut b), "改为浅色后仍是深色外观");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(b.requests().len(), n, "改外观时发了请求");
    (fx, s, b)
}

#[test]
fn ui_console_theme_default_system() {
    theme_default_system();
}

#[test]
fn ui_console_theme_remembered() {
    let (_fx, s, mut b) = theme_default_system();
    b.reopen(&url(&s));
    assert!(!is_dark(&mut b), "重新打开后不是浅色外观");
}

// ---------------------------------------------------------------------------
// red-line — 红线
// ---------------------------------------------------------------------------

/// 三屏显示的文字，去掉检索屏中由响应得来的列名与取值、用户输入或加入的条件与 SQL 文本
/// （REQ-AMB-UI-CONSOLE-V15-REDLINE-CLAIMS、REDLINE-NUMBERS）：结果表格，以及页面标为 `data-verbatim`
/// 的元素（字段栏的字段名与取值、条件框中的条件、查询历史中的条件与 SQL 文本）。
fn text_besides_data(b: &mut Browser) -> String {
    b.eval(
        "(() => { const c = document.body.cloneNode(true); \
         c.querySelectorAll('#s-result table, [data-verbatim]').forEach(t => t.remove()); return c.textContent; })()",
    )
    .as_str()
    .unwrap_or_default()
    .to_owned()
}

#[test]
fn ui_console_no_integrity_claims() {
    // 某分钟窗口判为 missing：按时间戳上报 10 条、按时间戳确认 7 条（同 REQ-AMB-GOV-MISSED-COLLECTION 的造法）
    let i = Instance::start(&[GRACE_1M]);
    ingest_ok(&i.server, "app", r#"[{"msg":"hello"}]"#);
    let w = minute_ago(20);
    let e = ts_entry(
        w,
        0,
        0,
        json!({}),
        Some(json!({"a": 10})),
        Some((7, json!({"a": 7}))),
    );
    write_counters(&i.fx, "app", w - w.rem_euclid(HOUR_US), &[e]);
    i.wait_accepting(Duration::from_secs(60));
    let (hits, ok) = poll(
        WAIT,
        || {
            query_ok(
                &i.server,
                "SELECT verdict FROM _reconciliation WHERE dataset = 'default/app'",
                around_now(),
            )
        },
        |h| h.iter().any(|r| r["verdict"] == "missing"),
    );
    assert!(ok, "前提：有判为 missing 的窗口：{hits:?}");
    let mut b = open_with_token(&i.server);
    search_stream(&mut b, "app");
    query_ledger(&mut b);
    screen(&mut b, "recon");
    query_recon(&mut b, "default/app");
    let text = text_besides_data(&mut b);
    for word in [
        "自动发现漏采",
        "漏采告警",
        "数据完整性保障",
        "无漏采",
        "健康度",
        "完整率",
    ] {
        assert!(!text.contains(word), "{word}");
    }
}

#[test]
fn ui_console_no_unbuilt_entries() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_with_token(&s);
    query_ledger(&mut b);
    screen(&mut b, "recon");
    search_stream(&mut b, "app");
    b.click_sel("#s-result tbody tr");
    assert!(
        b.wait_until("document.getElementById('s-detail') !== null", WAIT),
        "详情未打开"
    );
    let text = all_text(&mut b);
    for word in ["保存查询", "导出", "告警规则", "即将推出"] {
        assert!(!text.contains(word), "{word}");
    }
}

#[test]
fn ui_console_no_capacity_or_speed_claims() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_with_token(&s);
    screen(&mut b, "recon");
    search_stream(&mut b, "app");
    query_ledger(&mut b);
    let text = text_besides_data(&mut b);
    for word in ["全文索引", "秒级", "冷层查询优化", "/秒", "TB", "PB"] {
        assert!(!text.contains(word), "{word}");
    }
}

/// 场景「台账不以好坏的颜色区分，只有需留意的值用强调色」：`app` 有来源上报的发送数且查询范围内恰有一个时间窗判为
/// `missing`，`web` 没有来源上报，`old` 已停用。值为 0 的格与没有值的格用淡一档的文字色（各行相同）。
#[test]
fn ui_console_ledger_not_colored() {
    let mut overrides = DISABLED_OLD.to_vec();
    overrides.push(GRACE_1M);
    let i = Instance::start(&overrides);
    disable_old(&i.fx, &i.server);
    ingest_ok(&i.server, "web", r#"[{"a":1}]"#);
    // 此前第 30 个小时的一个窗口：按时间戳上报 5 条、确认 3 条（同 REQ-AMB-GOV-MISSED-COLLECTION 的造法）。
    // 它要早于此刻 24 小时以上：`disable_old` 刚向 `app` 摄取过一条记录，那一分钟另有一个时间窗；来源 `fw-1` 若在它之前
    // 24 小时内上报过，这个时间窗过了宽限期就判为上报中断（先是待定），「上报中断」一格是不是 0 就随测试开始的秒数变
    let w = minute_ago(30 * 60);
    let e = ts_entry(
        w,
        3,
        3,
        json!({}),
        Some(json!({"fw-1": 5})),
        Some((3, json!({"fw-1": 3}))),
    );
    write_counters(&i.fx, "app", w - w.rem_euclid(HOUR_US), &[e]);
    i.wait_accepting(Duration::from_secs(65));
    let (hits, ok) = poll(
        WAIT,
        || {
            let now = now_us();
            query_ok(
                &i.server,
                "SELECT windows_missing FROM _ledger WHERE dataset = 'default/app'",
                (now - 48 * HOUR_US, now + 1_000_000),
            )
        },
        |h| h.first().is_some_and(|r| r["windows_missing"] == 1),
    );
    assert!(ok, "前提：app 恰有一个判为 missing 的时间窗：{hits:?}");
    let mut b = open_with_token(&i.server);
    query_ledger(&mut b);
    let cell = |b: &mut Browser, d: &str, sel: &str| {
        text_style(b, &format!("{} {sel}", ledger_row_sel(d)))
    };
    // 三行的背景色相同
    let names: Vec<Value> = ["app", "web", "old"]
        .iter()
        .map(|d| cell(&mut b, d, ".dataset-name"))
        .collect();
    assert!(
        names.iter().all(|x| x["bg"] == names[0]["bg"]),
        "三行背景色：{names:?}"
    );
    // 三行的数据集名与不为 0 的「一致」「待定」「不可判定」同一种文字颜色
    let normal = names[0]["color"].clone();
    assert!(
        names.iter().all(|x| x["color"] == normal),
        "数据集名：{names:?}"
    );
    let mut zero = None;
    let mut nonzero = 0;
    for d in ["app", "web"] {
        for key in [
            "windows_consistent",
            "windows_pending",
            "windows_undeterminable",
            "windows_duplicate",
            "windows_silent",
        ] {
            let text = ledger_cell(&mut b, d, key);
            let st = cell(&mut b, d, &format!("td[data-k={key}]"));
            assert_eq!(st["bg"], names[0]["bg"], "{d} {key}");
            assert_eq!(st["mark"], json!(false), "{d} {key}：{st}");
            if text == "0" {
                // 值为 0 的各格同一种淡色
                let z = zero.get_or_insert_with(|| st["color"].clone());
                assert_eq!(&st["color"], z, "{d} {key}（0）");
            } else {
                assert_eq!(st["color"], normal, "{d} {key}（{text}）");
                nonzero += 1;
            }
        }
    }
    let zero = zero.expect("台账里没有值为 0 的格");
    assert_ne!(zero, normal, "值为 0 的格没有变淡");
    assert!(nonzero > 0, "「一致」「待定」「不可判定」没有不为 0 的格");
    // 「缺失」一格：另一种颜色、字重更重、不带标记；不是出错文字的颜色
    assert_eq!(ledger_cell(&mut b, "app", "windows_missing"), "1");
    let missing = cell(&mut b, "app", "td[data-k=windows_missing]");
    assert!(
        missing["color"] != normal && missing["color"] != zero,
        "{missing}"
    );
    assert!(
        missing["weight"].as_f64() > names[0]["weight"].as_f64()
            && missing["weight"].as_f64()
                > cell(&mut b, "app", "td[data-k=windows_consistent]")["weight"].as_f64(),
        "{missing}"
    );
    assert_eq!(missing["mark"], json!(false), "{missing}");
    for c in [&normal, &zero, &missing["color"]] {
        assert!(
            !is_green_or_red(c.as_str().unwrap()),
            "文字颜色是绿色或红色：{c}"
        );
    }
    // 界面出错文字的颜色（砖红）：用一个带出错样式的探针取
    let danger = b.eval(
        "(() => { const p = document.createElement('p'); p.className = 'range-pop__error'; \
         document.getElementById('ledger').append(p); const c = getComputedStyle(p).color; p.remove(); return c; })()",
    );
    assert!(is_green_or_red(danger.as_str().unwrap()), "{danger}");
    assert_ne!(missing["color"], danger);
}

// ---------------------------------------------------------------------------
// login — 界面登录
// ---------------------------------------------------------------------------

#[test]
fn ui_console_login_hidden_without_oidc() {
    let (_fx, s) = start(&[]);
    let mut b = open_search(&s);
    std::thread::sleep(Duration::from_secs(5));
    let config = oidc_config_requests(&mut b);
    assert_eq!(config.len(), 1, "GET /ui/oidc/config 不是恰一次");
    assert_eq!(b.status(&config[0]), Some(404));
    assert!(!b.exists("#login"), "没配界面登录时显示了「登录」入口");
    assert!(b.exists("#token"));
    // 结果区只有查询前的占位（REQ-AMB-UI-CONSOLE-V15-FREEDOM），没有出错文字
    assert!(
        !b.exists("#s-result .message"),
        "检索屏结果区有出错文字：{}",
        b.text("s-result")
    );
}

/// 场景约定的「配了界面登录的实例」：`auth.token` 为 `s3cret`，`auth.oidc.*` 指向台架身份平台（含界面登录的
/// 三项），授权文件的 `idp_grants` 把 `alice` 映射为 `querier`、范围 [`*`]；等到说明文档已取得（`GET /ui/oidc/config` 得 200）。
fn login_instance() -> (Fixture, oidc::Idp, Server) {
    let fx = Fixture::new();
    let idp = oidc::Idp::start(&fx);
    let cfg = idp.login_config();
    let grant = oidc::idp_grant(
        &format!("subject = \"{}\"", oidc::ALICE_SUB),
        r#"[{ role = "querier", streams = ["*"] }]"#,
    );
    let s = authz::start(&fx, &[grant], &oidc::overrides(&cfg, &[]));
    let (_, ok) = poll(
        Duration::from_secs(20),
        || s.get("/ui/oidc/config").status,
        |st| *st == 200,
    );
    assert!(ok, "20 秒内 GET /ui/oidc/config 未得 200");
    (fx, idp, s)
}

/// 等「登录」入口出现。
fn wait_login_entry(b: &mut Browser) {
    assert!(
        b.wait_until("document.getElementById('login') !== null", WAIT),
        "没有「登录」入口"
    );
}

/// 让当前标签页导航到 `url`，等页面的路径为 `path` 且加载完成（回调页会抹掉查询串，不能按完整地址等）。
fn goto(b: &mut Browser, url: &str, path: &str) {
    b.call("Page.navigate", json!({"url": url}));
    assert!(
        b.wait_until(
            &format!(
                "location.pathname === {} && document.readyState === 'complete'",
                json!(path)
            ),
            Duration::from_secs(30)
        ),
        "{url}：{}",
        b.eval("location.href + ' ' + document.readyState")
    );
}

/// 当前页面会话存储、本地存储中的全部取值与 Cookie。
fn storage_values(b: &mut Browser) -> (Vec<String>, Vec<String>, String) {
    let v = b.eval("[Object.values(sessionStorage), Object.values(localStorage), document.cookie]");
    let a = v.as_array().unwrap();
    (
        serde_json::from_value(a[0].clone()).unwrap(),
        serde_json::from_value(a[1].clone()).unwrap(),
        a[2].as_str().unwrap_or_default().to_owned(),
    )
}

/// 查询串的各参数（百分号解码后）。
fn query_params(url: &str) -> std::collections::HashMap<String, String> {
    let q = url.split_once('?').map(|(_, q)| q).unwrap_or_default();
    let decode = |s: &str| {
        let bytes = s.replace('+', " ").into_bytes();
        let mut out = Vec::new();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 2 < bytes.len() {
                let h = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap();
                out.push(u8::from_str_radix(h, 16).unwrap());
                i += 3;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
        }
        String::from_utf8(out).unwrap()
    };
    q.split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (decode(k), decode(v))
        })
        .collect()
}

/// 浏览器发出的、地址在台架身份平台授权地址上的请求（整页导航）。
fn authorize_navigations(b: &mut Browser, idp: &oidc::Idp) -> Vec<common::browser::Request> {
    let prefix = idp.url("/authorize");
    b.requests()
        .into_iter()
        .filter(|r| r.url.starts_with(&prefix))
        .collect()
}

/// 「测试台架拦截浏览器对台架身份平台授权地址的导航，不予放行」：对它的导航一律以 204 改答，不到达身份平台，
/// 页面也不离开（导航得 204 时浏览器留在原页面）。
fn block_authorize(b: &mut Browser, endpoint: &str) {
    let prefix = endpoint.to_owned();
    b.answer_where(move |r| r.url.starts_with(&prefix), 204, &[], "");
}

/// 等对授权地址 `endpoint` 的导航累计达到 `n` 个（至多 [`WAIT`]），返回全部。
fn wait_authorize(b: &mut Browser, endpoint: &str, n: usize) -> Vec<common::browser::Request> {
    let deadline = Instant::now() + WAIT;
    loop {
        let rs: Vec<_> = b
            .requests()
            .into_iter()
            .filter(|r| r.url.starts_with(endpoint))
            .collect();
        if rs.len() >= n {
            return rs;
        }
        assert!(
            Instant::now() < deadline,
            "{WAIT:?} 内对授权地址的导航只有 {} 个",
            rs.len()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// 浏览器发出的 `POST /ui/oidc/token`。
fn token_posts(b: &mut Browser) -> Vec<common::browser::Request> {
    b.requests()
        .into_iter()
        .filter(|r| r.method == "POST" && r.path() == "/ui/oidc/token")
        .collect()
}

/// 当前标签页的访问口令（会话存储中口令框的内容）。
fn session_token(b: &mut Browser) -> String {
    b.eval("sessionStorage.getItem('amberlog.token') ?? ''")
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

/// 点「登录」，台架身份平台通过 `alice` 的登录后，等页面回到 `/ui` 且口令框已有登录换得的令牌；返回该令牌。
fn login_as_alice(b: &mut Browser, s: &Server) -> String {
    wait_login_entry(b);
    b.click("login");
    let target = json!(url(s));
    assert!(
        b.wait_until(
            &format!(
                "location.href === {target} && document.readyState === 'complete' \
                 && document.getElementById('token') !== null && document.getElementById('token').value !== ''"
            ),
            Duration::from_secs(30)
        ),
        "登录后没有回到 /ui：{}",
        b.eval("location.href + ' ' + document.body.innerText")
    );
    session_token(b)
}

#[test]
fn ui_console_login_entry_with_token_box() {
    let (_fx, idp, s) = login_instance();
    let mut b = open_search(&s);
    wait_login_entry(&mut b);
    fill_token(&mut b, "wrong-token");
    b.fill("s-stream", "app");
    click_query(&mut b);
    // 结果请求得到 401：结果区是口令入口（REQ-AMB-UI-CONSOLE-V15-TOKEN-GATE），顶栏的口令框被标出
    assert!(
        b.wait_until("document.getElementById('s-gate') !== null", WAIT),
        "{}",
        b.text("s-result")
    );
    assert!(b.exists("header #login"), "「登录」入口不在口令框旁");
    // 结果区是口令入口：提示写在入口旁，顶栏的口令框只标出（REQ-AMB-UI-CONSOLE-V15-TOKEN-401）
    assert_invalid_once(&mut b);
    assert_eq!(b.eval("location.pathname"), json!("/ui/search"));
    assert!(authorize_navigations(&mut b, &idp).is_empty());
    assert!(idp.requests_to("/authorize").is_empty());
}

#[test]
fn ui_console_login_redirect_state_pkce() {
    let (_fx, idp, s) = login_instance();
    let config = s.get("/ui/oidc/config").json();
    let endpoint = config["authorization_endpoint"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut b = open_with(&s, |b| block_authorize(b, &endpoint));
    wait_login_entry(&mut b);
    b.click("login");
    let nav = &wait_authorize(&mut b, &endpoint, 1)[0];
    assert_eq!(nav.url.split('?').next(), Some(endpoint.as_str()));
    let p = query_params(&nav.url);
    let origin = format!("http://{}", s.addr);
    assert_eq!(p.get("response_type").map(String::as_str), Some("code"));
    assert_eq!(
        p.get("client_id").map(String::as_str),
        Some(oidc::CLIENT_ID)
    );
    assert_eq!(
        p.get("redirect_uri"),
        Some(&format!("{origin}/ui/callback"))
    );
    assert!(p.get("scope").is_some_and(|x| !x.is_empty()), "{p:?}");
    assert_eq!(
        p.get("code_challenge_method").map(String::as_str),
        Some("S256")
    );
    let state = p.get("state").cloned().unwrap_or_default();
    assert!(!state.is_empty(), "{p:?}");
    let challenge = p.get("code_challenge").cloned().unwrap_or_default();
    let (session, local, cookie) = storage_values(&mut b);
    assert!(session.contains(&state), "会话存储中没有 state");
    let verifier = session
        .iter()
        .find(|v| authz::base64url(&sha2::Sha256::digest(v.as_bytes())) == challenge)
        .cloned();
    assert!(
        verifier.is_some(),
        "会话存储中没有摘要等于 code_challenge 的值"
    );
    let verifier = verifier.unwrap();
    for x in [&state, &verifier] {
        assert!(
            !local.iter().any(|v| v.contains(x.as_str())),
            "本地存储含 state 或校验值"
        );
        assert!(!cookie.contains(x.as_str()), "Cookie 含 state 或校验值");
    }
    assert!(
        idp.requests_to("/authorize").is_empty(),
        "授权地址的导航被放行了"
    );
}

#[test]
fn ui_console_login_token_becomes_password() {
    let (_fx, idp, s) = login_instance();
    ingest_ok(&s, "app", r#"[{"msg":"after-login"}]"#);
    let mut b = open(&s);
    let t = login_as_alice(&mut b, &s);
    assert!(!t.is_empty() && t != TOKEN);
    let posts = token_posts(&mut b);
    assert_eq!(posts.len(), 1, "POST /ui/oidc/token 不是恰一次");
    let body = posts[0].json();
    let keys: Vec<&String> = body.as_object().unwrap().keys().collect();
    assert_eq!(keys, ["code", "code_verifier", "redirect_uri"]);
    // 令牌端点恰被交换一次：口令框里的令牌就是这次 POST /ui/oidc/token 换得的那一枚
    assert_eq!(idp.requests_to("/token").len(), 1);
    assert_eq!(b.eval("location.href"), json!(url(&s)));
    let history = b.call("Page.getNavigationHistory", json!({}));
    for e in history["entries"].as_array().unwrap() {
        let u = e["url"].as_str().unwrap_or_default();
        assert!(!u.contains("code="), "浏览历史含授权码：{u}");
    }
    let state = query_params(&authorize_navigations(&mut b, &idp)[0].url)["state"].clone();
    let verifier = body["code_verifier"].as_str().unwrap().to_owned();
    let (session, local, cookie) = storage_values(&mut b);
    assert!(!local.iter().any(|v| v.contains(&t)) && !cookie.contains(&t));
    assert!(!session.contains(&state) && !session.contains(&verifier));
    search_stream(&mut b, "app");
    let r = wait_requests(&mut b, 1, is_search).pop().unwrap();
    assert_eq!(
        r.header("authorization").map(str::to_owned),
        Some(format!("Bearer {t}"))
    );
    assert!(
        b.text("s-result").contains("after-login"),
        "{}",
        b.text("s-result")
    );
}

#[test]
fn ui_console_login_callback_check_fails() {
    let (_fx, idp, s) = login_instance();
    let endpoint = idp.url("/authorize");
    let mut b = open_with(&s, |b| block_authorize(b, &endpoint));
    let origin = format!("http://{}", s.addr);
    for (i, make) in [
        (|_: &str| "/ui/callback?code=c1&state=wrong".to_owned()) as fn(&str) -> String,
        |_| "/ui/callback?code=c1".to_owned(),
        |st| format!("/ui/callback?error=access_denied&state={st}"),
    ]
    .into_iter()
    .enumerate()
    {
        if i > 0 {
            b.open(&url(&s));
        }
        wait_login_entry(&mut b);
        b.click("login");
        let navs = wait_authorize(&mut b, &endpoint, i + 1);
        let state = query_params(&navs[i].url)["state"].clone();
        let target = make(&state);
        goto(&mut b, &format!("{origin}{target}"), "/ui/callback");
        assert!(
            b.wait_until(
                "document.body !== null && document.body.innerText.includes('登录失败')",
                WAIT
            ),
            "{target}：{}",
            b.eval("document.body.innerText")
        );
        assert_eq!(b.eval("location.search"), json!(""), "{target}");
        assert_eq!(session_token(&mut b), "", "{target}");
    }
    std::thread::sleep(Duration::from_millis(500));
    assert!(token_posts(&mut b).is_empty(), "发出了 POST /ui/oidc/token");
}

#[test]
fn ui_console_login_exchange_rejected() {
    let (_fx, idp, s) = login_instance();
    let envelope = json!({"code": 400, "reason": "invalid_request", "message": "rejected"});
    let mut b = open_with(&s, |b| {
        b.answer_all(
            "/ui/oidc/token",
            400,
            &[("Content-Type", "application/json")],
            &envelope.to_string(),
        );
    });
    wait_login_entry(&mut b);
    b.click("login");
    assert!(
        b.wait_until(
            "location.pathname === '/ui/callback' && document.body !== null && document.body.innerText.includes('登录失败')",
            Duration::from_secs(30)
        ),
        "{}",
        b.eval("location.href + ' ' + document.body.innerText")
    );
    let text = b
        .eval("document.body.innerText")
        .as_str()
        .unwrap_or_default()
        .to_owned();
    assert!(text.contains("400"), "{text}");
    assert_eq!(session_token(&mut b), "");
    let state = query_params(&authorize_navigations(&mut b, &idp)[0].url)["state"].clone();
    let verifier = token_posts(&mut b)[0].json()["code_verifier"]
        .as_str()
        .unwrap()
        .to_owned();
    let (session, _, _) = storage_values(&mut b);
    assert!(
        !session.contains(&state) && !session.contains(&verifier),
        "{session:?}"
    );
}

#[test]
fn ui_console_login_callback_static() {
    let (_fx, _idp, s) = login_instance();
    let plain = s.get("/ui/callback");
    let with_query = s.get("/ui/callback?code=abc&state=xyz");
    for r in [&plain, &with_query] {
        assert_eq!(r.status, 200);
        assert_eq!(r.header("content-type"), Some("text/html; charset=utf-8"));
        assert_eq!(r.header("x-frame-options"), Some("DENY"));
        assert_eq!(r.header("referrer-policy"), Some("no-referrer"));
        let csp = r.header("content-security-policy").unwrap_or_default();
        assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
    }
    assert_eq!(plain.body, with_query.body);
    let target = format!("http://{}/ui/callback?code=abc&state=xyz", s.addr);
    let mut b = Browser::launch();
    goto(&mut b, &target, "/ui/callback");
    std::thread::sleep(Duration::from_secs(5));
    let urls: Vec<String> = b.requests().into_iter().map(|r| r.url).collect();
    assert_eq!(urls, [target]);
    assert!(
        b.eval("document.body.innerText")
            .as_str()
            .unwrap_or_default()
            .contains("登录失败")
    );
}

#[test]
fn ui_console_login_reauth_on_401() {
    let (_fx, idp, s) = login_instance();
    ingest_ok(&s, "app", r#"[{"msg":"after-login"}]"#);
    let answered = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let envelope = json!({"code": 401, "reason": "unauthorized", "message": "expired"});
    let (a, m) = (answered.clone(), armed.clone());
    let mut b = open_with(&s, move |b| {
        // 下一个 _search 请求（armed 之后的第一个）改答为 401
        b.answer_where(
            move |r| {
                use std::sync::atomic::Ordering::SeqCst;
                r.path() == "/api/default/_search"
                    && m.load(SeqCst)
                    && a.compare_exchange(false, true, SeqCst, SeqCst).is_ok()
            },
            401,
            &[("Content-Type", "application/json")],
            &envelope.to_string(),
        );
    });
    let first = login_as_alice(&mut b, &s);
    search_stream(&mut b, "app");
    assert!(b.text("s-result").contains("after-login"));
    armed.store(true, std::sync::atomic::Ordering::SeqCst);
    click_query(&mut b);
    // 整页跳转到授权地址，通过登录后回到 /ui，口令框里是新换得的令牌
    assert!(
        b.wait_until(
            &format!(
                "location.href === {} && document.readyState === 'complete' && document.getElementById('token') !== null \
                 && document.getElementById('token').value !== '' && document.getElementById('token').value !== {}",
                json!(url(&s)),
                json!(first)
            ),
            Duration::from_secs(30)
        ),
        "没有重新登录回到 /ui：{}",
        b.eval("location.href")
    );
    assert!(answered.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(authorize_navigations(&mut b, &idp).len(), 2);
    assert_eq!(idp.requests_to("/token").len(), 2);
    assert_ne!(
        b.eval("document.getElementById('token').getAttribute('aria-invalid')"),
        json!("true")
    );
    assert_ne!(token_hint(&mut b).as_deref(), Some("口令无效或未填写"));
    let second = session_token(&mut b);
    let n = requests_where(&mut b, is_search).len();
    search_stream(&mut b, "app");
    let r = wait_requests(&mut b, n + 1, is_search).pop().unwrap();
    assert_eq!(
        r.header("authorization").map(str::to_owned),
        Some(format!("Bearer {second}"))
    );
    assert!(
        b.text("s-result").contains("after-login"),
        "{}",
        b.text("s-result")
    );
}

#[test]
fn ui_console_login_reauth_stops_after_return() {
    let (_fx, idp, s) = login_instance();
    let envelope = json!({"code": 401, "reason": "unauthorized", "message": "not accepted"});
    let mut b = open_with(&s, |b| {
        b.answer_all(
            "/api/default/_search",
            401,
            &[("Content-Type", "application/json")],
            &envelope.to_string(),
        );
    });
    login_as_alice(&mut b, &s);
    let back = Instant::now();
    while back.elapsed() < Duration::from_secs(10) {
        b.eval("0");
        std::thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(b.eval("location.href"), json!(url(&s)));
    assert_eq!(
        authorize_navigations(&mut b, &idp).len(),
        1,
        "回到 /ui 后又导航到了身份平台"
    );
    assert_eq!(
        b.text("token-hint"),
        "登录得到的身份未通过服务端认证，已停止自动登录"
    );
    // REQ-AMB-UI-CONSOLE-V15-LOGIN-REAUTH 的现行读法：停止以后直到口令被修改或再点「登录」都不跳转——再点一次「查询」、
    // 页面重新载入后都照旧停止，提示留着
    let n = requests_where(&mut b, is_search).len();
    screen(&mut b, "search");
    b.fill("s-stream", "app");
    click_query(&mut b);
    wait_requests(&mut b, n + 1, is_search);
    std::thread::sleep(Duration::from_secs(2));
    b.open(&url(&s));
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(b.eval("location.href"), json!(url(&s)));
    assert_eq!(
        authorize_navigations(&mut b, &idp).len(),
        1,
        "停止以后又导航到了身份平台"
    );
    assert_eq!(
        token_hint(&mut b).as_deref(),
        Some("登录得到的身份未通过服务端认证，已停止自动登录")
    );
}

// ---------------------------------------------------------------------------
// about — 关于（REQ-AMB-UI-CONSOLE-V15 K 组；元素：顶栏「帮助」菜单 `#help` 里的菜单项 `#help-about`（「关于」）、
// 面板 `#about`，版本号与提交号在 `#about-version`，关闭为 `#about-close`）
// ---------------------------------------------------------------------------

/// `amberlog --version` 输出中的版本号与提交号。
fn cli_version(fx: &Fixture) -> (String, String) {
    let out = common::amberlog(fx.root())
        .arg("--version")
        .output()
        .expect("运行 amberlog --version");
    let line = String::from_utf8_lossy(&out.stdout).trim_end().to_owned();
    let rest = line
        .strip_prefix("amberlog ")
        .expect("--version 输出以 amberlog 开头");
    let (version, commit) = rest.split_once(" (").expect("--version 输出带提交号");
    (version.to_owned(), commit.trim_end_matches(')').to_owned())
}

fn is_version(r: &common::browser::Request) -> bool {
    r.method == "GET" && r.path() == "/api/version"
}

/// 点「关于」：先打开顶栏的「帮助」菜单，再点菜单里的「关于」。
fn open_about(b: &mut Browser) {
    b.click("help");
    assert!(
        b.wait_until("document.getElementById('help-about') !== null", WAIT),
        "「帮助」菜单里没有「关于」"
    );
    b.click("help-about");
    assert!(b.wait_until("document.getElementById('about') !== null", WAIT));
}

/// 等「关于」显示出结果（不再是加载中），返回显示的文字。
fn about_text(b: &mut Browser) -> String {
    assert!(
        b.wait_until(
            "(document.getElementById('about-version')?.innerText ?? '…').trim() !== '…'",
            WAIT
        ),
        "「关于」没有显示结果"
    );
    b.text("about-version")
}

#[test]
fn ui_console_about_shows_version() {
    let (fx, s) = start(&[]);
    let (version, commit) = cli_version(&fx);
    let mut b = open(&s);
    fill_token(&mut b, TOKEN);
    screen(&mut b, "ledger");
    assert!(b.wait_until("!document.getElementById('ledger').hidden", WAIT));
    std::thread::sleep(Duration::from_secs(1));
    assert!(
        !b.requests().iter().any(is_version),
        "点「关于」之前发出了版本请求"
    );
    open_about(&mut b);
    let first = about_text(&mut b);
    assert_eq!(b.requests().iter().filter(|r| is_version(r)).count(), 1);
    b.click("about-close");
    assert!(b.wait_until("document.getElementById('about') === null", WAIT));
    screen(&mut b, "search");
    assert!(b.wait_until("!document.getElementById('search').hidden", WAIT));
    open_about(&mut b);
    let second = about_text(&mut b);
    // 显示出结果时版本请求已发出；`wait_requests` 只认 `_search` 与 `_fields`，这里直接取全部请求
    let rs: Vec<_> = b.requests().into_iter().filter(is_version).collect();
    assert_eq!(rs.len(), 2, "每次点「关于」应恰发一个版本请求");
    for r in &rs {
        assert_eq!(r.header("Authorization"), Some(BEARER));
    }
    // 发版以外的构建没有写入提交号，`--version` 给的是一串 0：界面以「未记录」代替（REQ-AMB-UI-CONSOLE-V15-ABOUT-VERSION）
    let shown_commit = if commit.chars().all(|c| c == '0') {
        "未记录"
    } else {
        commit.as_str()
    };
    for text in [&first, &second] {
        assert!(
            text.contains(&version) && text.contains(shown_commit),
            "「关于」显示 {text:?}，应含 {version} 与 {shown_commit}（提交号 {commit}）"
        );
    }
}

#[test]
fn ui_console_about_failed() {
    let (fx, s) = start(&[]);
    let (version, _) = cli_version(&fx);
    let mut b = open(&s);
    open_about(&mut b);
    assert_eq!(about_text(&mut b), "无法取得版本号");
    let body = b
        .eval("document.body.innerText")
        .as_str()
        .unwrap_or_default()
        .to_owned();
    assert!(!body.contains(&version), "页面上出现了版本号");
    // 页面打开时台账屏结果区已是口令入口：提示写在入口旁，顶栏的口令框只标出（REQ-AMB-UI-CONSOLE-V15-TOKEN-401）
    assert_invalid_once(&mut b);
}

#[test]
fn ui_console_about_commit_unrecorded() {
    let (_fx, s) = start(&[]);
    let mut b = open_with(&s, |b| {
        b.answer_where(
            is_version,
            200,
            &[("Content-Type", "application/json")],
            r#"{"version":"0.1.0","commit":"0000000"}"#,
        );
    });
    fill_token(&mut b, TOKEN);
    open_about(&mut b);
    // 提交号全由 0 组成：写「未记录」（REQ-AMB-UI-CONSOLE-V15-ABOUT-VERSION）
    let text = about_text(&mut b);
    assert!(text.contains("0.1.0") && text.contains("未记录"), "{text}");
    assert!(!b.text("about").contains("0000000"), "{}", b.text("about"));
}

#[test]
fn ui_console_keys_list() {
    let (_fx, s) = start(&[]);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    let n = b.requests().len();
    // 「快捷键」与「关于」在同一处：顶栏的「帮助」菜单（REQ-AMB-UI-CONSOLE-V15-KEYS-LIST）
    b.click("help");
    assert!(
        b.wait_until("document.getElementById('help-keys') !== null", WAIT),
        "「帮助」菜单里没有「快捷键」"
    );
    assert!(b.exists("#help-about"), "「快捷键」与「关于」不在同一处");
    b.click("help-keys");
    assert!(b.wait_until("document.getElementById('keys') !== null", WAIT));
    let items: Vec<(String, String)> = serde_json::from_value(b.eval(
        "[...document.querySelectorAll('#keys-list .keys__item')].map(i => [i.querySelector('dt').innerText.trim(), i.querySelector('dd').innerText.trim()])",
    ))
    .unwrap();
    for key in [
        "/",
        "Backspace",
        "回车",
        "Ctrl+Enter",
        "Ctrl+Z",
        "↓",
        "↑",
        "Esc",
    ] {
        let it = items
            .iter()
            .find(|(k, _)| k == key)
            .unwrap_or_else(|| panic!("面板没有列出 {key}：{items:?}"));
        assert!(!it.1.is_empty(), "{key} 没有写作用");
    }
    b.press("keys", "Escape");
    assert!(
        b.wait_until("document.getElementById('keys') === null", WAIT),
        "按 Escape 后面板没有关闭"
    );
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(b.requests().len(), n, "打开或关闭面板发出了请求");
}

// ---------------------------------------------------------------------------
// V10：视图与页面地址（VIEW-PARAMS、VIEW-RESTORE、HISTORY-NAV）
// ---------------------------------------------------------------------------

/// 页面地址查询串的各参数（解码后）。
fn address_params(b: &mut Browser) -> Value {
    b.eval("Object.fromEntries(new URLSearchParams(location.search))")
}

/// 检索屏条件框中各条件的文字。
fn chip_texts(b: &mut Browser) -> Value {
    b.eval("[...document.querySelectorAll('#s-conds .chip .chip-text')].map(c => c.innerText)")
}

/// 某屏时间范围控件中带选中状态的各项（快捷项为 `data-us`，「自定义」为 `custom`）。
fn pressed_range(b: &mut Browser, p: &str) -> Value {
    b.eval(&format!(
        "[...document.querySelectorAll('#{p}-range button[aria-pressed=\"true\"]')].map(e => e.dataset.us ?? 'custom')"
    ))
}

/// 在检索屏条件框输入一段文字并回车，等它加入。
fn add_condition(b: &mut Browser, text: &str) {
    b.fill("s-cond-input", text);
    b.press("s-cond-input", "Enter");
    assert!(
        b.wait_until("document.getElementById('s-cond-input').value === ''", WAIT),
        "条件 {text} 未加入"
    );
}

#[test]
fn ui_console_history_back_restores_view() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"status":200},{"status":503}]"#);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    search_stream(&mut b, "app");
    add_condition(&mut b, "status >= 500");
    // 条件框里加入的条件点「查询」才生效、才进地址（REQ-AMB-UI-SEARCH-V13-STAGED、VIEW）
    click_query(&mut b);
    wait_searched(&mut b, 2);
    b.eval("window.__noReload = true");
    b.eval("history.back()");
    let rs = wait_searched(&mut b, 3);
    assert!(
        b.wait_until("!location.search.includes('c=')", WAIT),
        "{}",
        b.eval("location.href")
    );
    assert_eq!(chip_texts(&mut b), json!([]));
    assert_eq!(sql_of(&rs[2]), r#"SELECT * FROM "app""#);
    b.eval("history.forward()");
    let rs = wait_searched(&mut b, 4);
    assert_eq!(chip_texts(&mut b), json!(["status >= 500"]));
    assert_eq!(
        sql_of(&rs[3]),
        r#"SELECT * FROM "app" WHERE "status" >= 500"#
    );
    assert_eq!(b.eval("window.__noReload"), json!(true), "页面重新加载了");
}

#[test]
fn ui_console_view_in_address() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"status":503,"msg":"timeout"}]"#);
    let mut b = open_search(&s);
    fill_token(&mut b, "s3cret");
    wait_candidates(&mut b);
    b.eval("window.__noReload = true");
    let no_token = |b: &mut Browser| {
        let href = b.eval("location.href");
        assert!(!href.as_str().unwrap().contains("s3cret"), "{href}");
    };
    search_pick(&mut b, "app");
    wait_searched(&mut b, 1);
    no_token(&mut b);
    search_quick(&mut b, 24 * HOUR_US);
    wait_searched(&mut b, 2);
    no_token(&mut b);
    add_condition(&mut b, "status >= 500");
    add_condition(&mut b, "timeout");
    // 条件框里加入的条件点「查询」才生效、才进地址（REQ-AMB-UI-SEARCH-V13-STAGED、VIEW）
    click_query(&mut b);
    wait_searched(&mut b, 3);
    no_token(&mut b);
    assert_eq!(b.eval("location.pathname"), json!("/ui/search"));
    assert_eq!(
        address_params(&mut b),
        json!({"ds": "app", "range": "24h", "c": r#"[["status",">=","500"],["timeout"]]"#})
    );
    screen(&mut b, "recon");
    recon_dataset(&mut b, "app");
    b.click("r-only");
    assert!(b.wait_until("location.search.includes('only=attention')", WAIT));
    no_token(&mut b);
    assert_eq!(b.eval("location.pathname"), json!("/ui/reconciliation"));
    assert_eq!(
        address_params(&mut b),
        json!({"ds": "app", "only": "attention"})
    );
    assert_eq!(b.eval("window.__noReload"), json!(true), "页面重新加载了");
}

#[test]
fn ui_console_view_restore_on_open() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"status":503},{"status":200}]"#);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    let n = requests_where(&mut b, is_search).len();
    let c = r#"%5B%5B%22status%22%2C%22%3E%3D%22%2C%22500%22%5D%5D"#;
    let addr = format!("{}?ds=app&range=24h&c={c}", search_url(&s));
    b.open(&addr);
    let r = wait_searched(&mut b, n + 1).pop().unwrap();
    assert_eq!(shown_screen(&mut b), "search");
    assert_eq!(b.value("s-stream"), "app");
    assert_eq!(
        pressed_range(&mut b, "s"),
        json!([(24 * HOUR_US).to_string()])
    );
    assert_eq!(chip_texts(&mut b), json!(["status >= 500"]));
    assert_eq!(sql_of(&r), r#"SELECT * FROM "app" WHERE "status" >= 500"#);
    let (start, end) = range_of(&r);
    assert_eq!(end - start, 86_400_000_000);
    assert_eq!(b.eval("location.href"), json!(addr), "页面地址变了");
}

#[test]
fn ui_console_view_restore_ledger_recon() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    b.open(&format!("http://{}/ui/ledger?range=30d", s.addr));
    let r = wait_requests(&mut b, 1, is_ledger).pop().unwrap();
    assert!(b.wait_finished(&r, WAIT));
    wait_settled(&mut b, "l");
    assert_eq!(shown_screen(&mut b), "ledger");
    assert_eq!(
        pressed_range(&mut b, "l"),
        json!([(720 * HOUR_US).to_string()])
    );
    let (start, end) = range_of(&r);
    assert_eq!(end - start, 2_592_000_000_000);
    b.open(&format!(
        "http://{}/ui/reconciliation?ds=app&from=1792108800000000&to=1792112400000000&only=attention",
        s.addr
    ));
    let r = wait_requests(&mut b, 1, is_recon_summary).pop().unwrap();
    wait_recon(&mut b);
    assert_eq!(shown_screen(&mut b), "recon");
    assert_eq!(b.value("r-dataset"), "app");
    assert_eq!(pressed_range(&mut b, "r"), json!(["custom"]));
    assert_eq!(
        b.eval("document.getElementById('r-only').getAttribute('aria-pressed')"),
        json!("true")
    );
    assert_eq!(range_of(&r), (1_792_108_800_000_000, 1_792_112_400_000_000));
}

#[test]
fn ui_console_view_params_invalid_ignored() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    let n = requests_where(&mut b, is_search).len();
    b.open(&format!(
        "{}?ds=app&range=2h&from=abc&c=oops&x=1",
        search_url(&s)
    ));
    let r = wait_searched(&mut b, n + 1).pop().unwrap();
    assert_eq!(shown_screen(&mut b), "search");
    assert_eq!(b.value("s-stream"), "app");
    assert_eq!(pressed_range(&mut b, "s"), json!([HOUR_US.to_string()]));
    assert_eq!(chip_texts(&mut b), json!([]));
    assert!(!b.exists("#search .notice--error"), "{}", b.text("search"));
    assert_eq!(sql_of(&r), r#"SELECT * FROM "app""#);
    let (start, end) = range_of(&r);
    assert_eq!(end - start, 3_600_000_000);
}

// ---------------------------------------------------------------------------
// V10：时刻写短、空结果、出错与已过时（TIME-SHORT、EMPTY、ERR-429、RESULT-KEPT、ERR-RETRY、STALE、INPUT-CHANGED）
// ---------------------------------------------------------------------------

#[test]
fn ui_console_time_short_search() {
    let (_fx, s) = start(&[]);
    ingest_at(&s, "app", T + 123_456, json!({"msg": "x"}));
    let mut b = open_with(&s, |b| b.set_timezone("Asia/Shanghai"));
    fill_token(&mut b, TOKEN);
    fill_search(&mut b, "app", "2026-10-16 15:00", "2026-10-16 17:00");
    let full = "2026-10-16 16:00:00.123456";
    let (shown, title) = first_time_cell(&mut b);
    assert!(
        full.contains(&shown) && shown.contains("10-16 16:00:00.123"),
        "{shown}"
    );
    for part in [full, "+08:00", "2026-10-16T08:00:00.123456Z"] {
        assert!(title.contains(part), "{part}：{title}");
    }
}

#[test]
fn ui_console_empty_recon_hint() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_with(&s, |b| b.set_timezone("UTC"));
    fill_token(&mut b, TOKEN);
    query_recon_range(
        &mut b,
        "default/app",
        "2020-01-01 00:00",
        "2020-01-02 00:00",
    );
    let text = b.text("r-result");
    assert!(
        text.contains("无结果") && text.contains("可以放宽时间范围"),
        "{text}"
    );
}

#[test]
fn ui_console_429_blocks_auto_query() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    search_stream(&mut b, "app");
    let envelope = json!({"code": 429, "reason": "too_many_queries", "message": "injected"});
    b.answer_where(
        |r| r.method == "POST" && is_search(r),
        429,
        &[("Content-Type", "application/json"), ("Retry-After", "30")],
        &envelope.to_string(),
    );
    click_query(&mut b);
    assert!(
        b.wait_text("s-result", "服务繁忙：同时执行的查询已满", WAIT),
        "{}",
        b.text("s-result")
    );
    let n = requests_where(&mut b, is_search).len();
    // 倒计时期间：快捷项与条件都不引起检索（REQ-AMB-UI-CONSOLE-V15-ERR-429）
    b.click_sel(&format!("#s-range button[data-us='{}']", 24 * HOUR_US));
    b.fill("s-cond-input", "a = 1");
    b.press("s-cond-input", "Enter");
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(
        requests_where(&mut b, is_search).len(),
        n,
        "倒计时期间发出了检索请求"
    );
    assert!(
        b.eval("document.getElementById('s-query').disabled") == json!(true),
        "「查询」可用"
    );
    let text = b.text("s-result");
    assert!(text.contains("hello"), "先前的结果不在：{text}");
    assert!(text.contains("下面是上一次查询的结果"), "{text}");
    assert!(text.contains("秒后可以重查"), "{text}");
}

/// 场景「出错时上一次的结果留在原处并标为已过时」：台账屏已显示结果，之后 `_search` 一律改答 503（`failing` 为真期间），
/// 点「30 天」。
fn ledger_kept() -> (
    Fixture,
    Server,
    Browser,
    std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    let failing = std::sync::Arc::new(AtomicBool::new(false));
    let f = failing.clone();
    let envelope = json!({"code": 503, "reason": "unavailable", "message": "injected"});
    let mut b = open_with(&s, |b| {
        b.answer_where(
            move |r| {
                f.load(Ordering::SeqCst) && r.method == "POST" && r.path() == "/api/default/_search"
            },
            503,
            &[("Content-Type", "application/json")],
            &envelope.to_string(),
        );
    });
    fill_token(&mut b, TOKEN);
    wait_ledger_authorized(&mut b);
    let row = ledger_row_sel("app");
    assert!(
        b.wait_until(
            &format!("document.querySelector({}) !== null", json!(row)),
            WAIT
        ),
        "{}",
        b.text("l-result")
    );
    failing.store(true, Ordering::SeqCst);
    let n = requests_where(&mut b, is_ledger).len();
    range_quick(&mut b, "l", 720 * HOUR_US);
    let r = wait_requests(&mut b, n + 1, is_ledger).pop().unwrap();
    assert!(b.wait_finished(&r, WAIT));
    wait_settled(&mut b, "l");
    (fx, s, b, failing)
}

#[test]
fn ui_console_error_keeps_last_result() {
    let (_fx, _s, mut b, _f) = ledger_kept();
    let text = b.text("l-result");
    assert!(
        text.contains("暂时无法读取数据（对象存储不可访问或服务正在停止）"),
        "{text}"
    );
    assert!(!b.exists("#l-totals"), "仍显示合计");
    assert!(
        b.exists(&ledger_row_sel("app")),
        "表格里没有 default/app 一行"
    );
    assert!(text.contains("下面是上一次查询的结果"), "{text}");
    assert!(b.text("l-stale").contains("取于"), "{}", b.text("l-stale"));
    // 说明在原先合计的位置：表格之上
    assert_eq!(
        b.eval("!!(document.querySelector('#l-result .notice--error').compareDocumentPosition(document.querySelector('#l-result table')) & Node.DOCUMENT_POSITION_FOLLOWING)"),
        json!(true)
    );
}

#[test]
fn ui_console_error_retry() {
    let (_fx, _s, mut b, failing) = ledger_kept();
    failing.store(false, std::sync::atomic::Ordering::SeqCst);
    let n = requests_where(&mut b, is_ledger).len();
    b.click_sel("#l-result [data-retry]");
    let r = wait_requests(&mut b, n + 1, is_ledger).pop().unwrap();
    let (start, end) = range_of(&r);
    assert_eq!(end - start, 2_592_000_000_000);
    assert!(b.wait_finished(&r, WAIT));
    assert!(
        b.wait_until(
            "document.querySelector('#l-result .notice--error') === null && document.getElementById('l-stale') === null \
             && document.getElementById('l-totals') !== null",
            WAIT
        ),
        "{}",
        b.text("l-result")
    );
}

#[test]
fn ui_console_stale_marked() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"host":"h1"}]"#);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    search_sql(&mut b, r#"SELECT * FROM "app""#);
    assert!(!b.exists("#s-stale"));
    b.fill("s-sql", r#"SELECT host FROM "app""#);
    assert!(
        b.wait_text("s-result", "下面是上一次查询的结果", WAIT),
        "{}",
        b.text("s-result")
    );
    assert!(b.text("s-stale").contains("取于"), "{}", b.text("s-stale"));
    assert!(b.text("s-result").contains("h1"), "先前的结果不在");
    let n = requests_where(&mut b, is_search).len();
    click_query(&mut b);
    wait_searched(&mut b, n + 1);
    assert!(
        b.wait_until("document.getElementById('s-stale') === null", WAIT),
        "{}",
        b.text("s-result")
    );
}

#[test]
fn ui_console_stale_dataset_typing() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    wait_counted(&s);
    let mut b = open_with_token(&s);
    query_recon(&mut b, "default/app");
    assert!(b.exists("#r-daily"), "{}", b.text("r-result"));
    assert!(!b.exists("#r-stale"));
    let n = data_requests(&mut b).len();
    // 数据集框里打了一个别的名字，不回车，焦点留在框里（REQ-AMB-UI-CONSOLE-V15-STALE）
    b.eval("document.getElementById('r-dataset').focus()");
    b.fill("r-dataset", "we");
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(b.eval("document.activeElement?.id"), json!("r-dataset"));
    assert_eq!(data_requests(&mut b).len(), n, "打字发出了请求");
    assert!(b.exists("#r-daily"), "先前的结果不在");
    assert!(
        b.text("r-result").contains("下面是上一次查询的结果"),
        "{}",
        b.text("r-result")
    );
}

#[test]
fn ui_console_input_changed_notice() {
    let (_fx, s) = start(&[]);
    let mut b = open_search_with_token(&s);
    wait_candidates(&mut b);
    search_quick(&mut b, 7 * 24 * HOUR_US);
    search_stream(&mut b, "app");
    add_condition(&mut b, "timeout");
    assert!(
        b.wait_until("document.getElementById('s-narrow') !== null", WAIT),
        "没有收窄的说明"
    );
    let note = b.text("s-narrow");
    assert!(note.contains("7 天") && note.contains("24 小时"), "{note}");
    assert!(b.exists("#s-narrow #s-narrow-undo"));
    search_quick(&mut b, HOUR_US);
    assert!(
        b.wait_until("document.getElementById('s-narrow') === null", WAIT),
        "点「1 小时」后说明仍在"
    );
    assert_eq!(pressed_range(&mut b, "s"), json!([HOUR_US.to_string()]));
}

// ---------------------------------------------------------------------------
// 通用断言（不绑场景，common::ui）：台账屏的焦点可见、按钮有名字、弹层 Esc 可关、三个宽度不横向滚动
// ---------------------------------------------------------------------------

#[test]
fn ui_console_common_ledger() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    wait_counted(&s);
    let mut b = open(&s);
    fill_token(&mut b, TOKEN);
    assert!(
        b.wait_until(
            "document.querySelector('#l-result tr.ledger-row') !== null",
            WAIT
        ),
        "台账屏没有出结果"
    );
    // 点开一行：明细里的元素也算
    b.click_sel("#l-result tr.ledger-row");
    assert_buttons_named(&mut b);
    assert!(assert_icon_buttons_tipped(&mut b) > 5);
    assert!(assert_focus_visible(&mut b) > 10);
    assert_popover_escape(&mut b, "help", &["help"]);
    assert_popover_escape(&mut b, "help", &["help", "help-about"]);
    assert_popover_escape(&mut b, "l-range-custom", &["l-range-custom"]);
    // 浮层不透明；弹层里的「应用」不是主按钮（台账屏没有主按钮，有也得是 600）
    for open in ["l-range-custom", "l-legend"] {
        b.click(open);
        assert!(
            b.wait_until("document.querySelector('.pop') !== null", WAIT),
            "{open} 没有打开弹层"
        );
        assert_opaque(&mut b, ".pop");
        assert_primary_weight(&mut b);
        b.click(open);
        assert!(
            b.wait_until("document.querySelector('.pop') === null", WAIT),
            "再点 {open} 没有关上弹层"
        );
    }
    // 查询栏里没有为已用秒数与「取消」常留的空位
    assert_bar_no_blank(&mut b, "#ledger > .bar");
    assert_no_page_scroll_x(&mut b);
}

/// 点了就消失的按钮（设计规范第 4.13 节，不绑场景）：台账屏的「进入」「取消」「重试」「重查」点完、随即消失以后，
/// 焦点落在结果区，不掉到页面最外层；已用秒数与「取消」的浮层不透明。
#[test]
fn ui_console_common_focus_vanish() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU8, Ordering::SeqCst};
    let fx = Fixture::new();
    let gate = Gate::new(&fx, "query.after_admission");
    let s = start_gated(&fx, &[], &gate);
    // 1：下一个台账请求改答 500；2：下一个台账请求改答 429（`Retry-After: 1`）；0：不改答
    let mode = Arc::new(AtomicU8::new(0));
    let (m500, m429) = (mode.clone(), mode.clone());
    let mut b = open_with(&s, move |b| {
        b.answer_where(
            move |r| is_ledger(r) && m500.compare_exchange(1, 0, SeqCst, SeqCst).is_ok(),
            500,
            &[("Content-Type", "application/json")],
            &json!({"code": 500, "reason": "internal", "message": "boom"}).to_string(),
        );
        b.answer_where(
            move |r| is_ledger(r) && m429.compare_exchange(2, 0, SeqCst, SeqCst).is_ok(),
            429,
            &[("Content-Type", "application/json"), ("Retry-After", "1")],
            &json!({"code": 429, "reason": "too_many_queries", "message": "busy"}).to_string(),
        );
    });
    // 没填口令：结果区是口令入口。在入口里填口令、点「进入」，入口随即消失（重查被闸门停住）
    assert!(
        b.wait_until("document.getElementById('l-gate-enter') !== null", WAIT),
        "台账屏没有口令入口"
    );
    b.fill("l-gate-token", TOKEN);
    assert_eq!(click_vanish(&mut b, "#l-gate-enter"), "l-result");
    // 满 2 秒出现「取消」：浮层不透明；点了它消失，焦点在结果区
    assert!(
        b.wait_until("document.getElementById('l-cancel') !== null", WAIT),
        "台账屏没有出现「取消」"
    );
    assert_opaque(&mut b, ".slow-inline");
    assert_eq!(click_vanish(&mut b, "#l-cancel"), "l-result");
    gate.release();
    // 「重试」
    mode.store(1, SeqCst);
    range_quick(&mut b, "l", 24 * HOUR_US);
    assert!(
        b.wait_until(
            "document.querySelector('#l-result [data-retry]') !== null",
            WAIT
        ),
        "台账屏没有出现「重试」：{}",
        b.text("l-result")
    );
    assert_eq!(click_vanish(&mut b, "#l-result [data-retry]"), "l-result");
    wait_ledger_shown(&mut b);
    // 「重查」（服务繁忙，倒计时结束后出现）
    mode.store(2, SeqCst);
    range_quick(&mut b, "l", 7 * 24 * HOUR_US);
    assert!(
        b.wait_until(
            "document.querySelector('#l-result [data-requery]') !== null",
            WAIT
        ),
        "台账屏没有出现「重查」：{}",
        b.text("l-result")
    );
    assert_eq!(click_vanish(&mut b, "#l-result [data-requery]"), "l-result");
}
