//! REQ-AMB-UI-GOVERNANCE-V12 的系统测试：以子进程启动 `amberlog`（`auth.enabled` 为
//! 缺省的 true），以无头浏览器（`common::browser`）打开 `/ui` 操作台账屏与对账屏。对象存储用 `file://` 临时目录。
//! 三屏共用的元素 id 见 `common::ui` 的文件头。
//!
//! 台账屏（`/ui` 打开时显示的就是它，显示时自动发一次台账请求）：结论行 `#l-lead`（其中每个点名的数据集是一个
//! `.lead__item[data-dataset]`，名字是里面的按钮）；合计 `#l-totals`（`#l-total-datasets`、`#l-total-windows`、
//! `#l-total-records`、`#l-total-bytes`、`#l-total-span`）；表格的表头有两行：上一行是三组的组名，下一行是各列的列头
//! （可排序的列头是 `button[data-sort=<_ledger 的列名>]`，`common::ui::header` 取这一行）；数据行是
//! `tr.ledger-row[data-dataset]`，各格带 `data-k=<_ledger 的列名>`，数据集名在 `.dataset-name`、标签是它旁边的 `.tag`，
//! 行尾两个只有图标的按钮带 `data-jump=search|recon`；点开的明细是紧随其后的 `tr.ledger-detail[data-dataset]`，各值是
//! `dd[data-k]`；合计行在 `tfoot`。这些由 `common::ui` 的 `ledger_*` 取。
//!
//! 对账屏的元素见 `common::ui`「对账屏」一段的说明，由那里的 `recon_*` 取。
//!
//! 漏采判定的数据按 REQ-AMB-GOV-MISSED-COLLECTION 场景的共同前提造：`reconciliation.grace` 为 `1m`，实例开始受理
//! 请求超过 1 分钟后再查（此前全部判为待定），计数对象由测试台架直接写入此前第 3 个小时（被测进程不会计入）或摄取
//! 之后等计数写出。

mod common;

use std::time::Duration;

use common::api::{HOUR_US, MINUTE_US, create_stream, ingest_ok, ingest_with, now_us, poll, sent};
use common::browser::{Browser, Request};
use common::gov::{query_ok, rfc3339, write_counters};
use common::missed::{GRACE_1M, Instance, SOURCE, hour_ago, minute_ago, ts_entry};
use common::ui::*;
use common::{Server, TOKEN};
use serde_json::{Value, json};

/// 「判定的含义」面板里照写的两条说明（RECON-LEGEND）：第一条对应列头「写入确认」，第二条对应列头「判定」。
const NOTES: [&str; 2] = [
    "写入确认数在记录写入本机预写日志并确认时计入，不反映此后的丢失（旧的本地目录挂回时被丢弃的记录、节点磁盘损坏时尚未提交的记录）。",
    "判定按宽限期计算：时间窗结束后要等宽限期过去才下结论，在此之前、或来源可能仍在补发时显示「待定」，结论以后可能改变。",
];

/// 2026-10-16T08:00:00Z。
const T1016_0800: i64 = 1_792_137_600_000_000;

/// 开始受理请求后要等的时长：宽限期 1 分钟，再留余量。
const PAST_GRACE: Duration = Duration::from_secs(65);

// ---------------------------------------------------------------------------
// 部件
// ---------------------------------------------------------------------------

/// 「两方」标签的说明提示（REQ-AMB-UI-GOVERNANCE-V12-LEDGER-TAGS）
const TWO_WAY_TIP: &str = "这段时间没有来源上报发出的条数，只能对平台接收与写入确认两方；来源发出了、平台没收到的部分查不出来。";

/// 以时区 `tz` 打开 `/ui`（先做 `setup`）、填口令，等数据集候选查询（填口令后重发的那次）收到应答。
fn open_in(s: &Server, tz: &str, setup: impl FnOnce(&mut Browser)) -> Browser {
    let mut b = open_with(s, |b| {
        b.set_timezone(tz);
        setup(b);
    });
    let first = wait_requests(&mut b, 1, is_candidates).remove(0);
    assert!(b.wait_finished(&first, WAIT), "数据集候选查询未收到应答");
    fill_token(&mut b, TOKEN);
    let second = wait_requests(&mut b, 2, is_candidates).remove(1);
    assert!(b.wait_finished(&second, WAIT), "数据集候选查询未收到应答");
    b
}

/// 等 `_reconciliation` 中数据集 `d`（以此前 1 小时至此刻之后 1 秒查）有行：计数对象已写出。
fn wait_counted(s: &Server, d: &str) {
    let sql = format!("SELECT * FROM _reconciliation WHERE dataset = '{d}'");
    let (hits, done) = poll(
        WAIT,
        || {
            let now = now_us();
            query_ok(s, &sql, (now - HOUR_US, now + 1_000_000))
        },
        |hits| !hits.is_empty(),
    );
    assert!(done, "{d} 的计数对象未写出：{hits:?}");
}

/// 以时区 `tz` 打开 `/ui`（先做 `setup`）、填口令，等带口令的台账请求出结果：台账屏已显示结果。
fn open_ledger_in(s: &Server, tz: &str, setup: impl FnOnce(&mut Browser)) -> Browser {
    let mut b = open_in(s, tz, setup);
    wait_ledger_authorized(&mut b);
    b
}

/// 台架改答台账请求用的应答体：`hits` 为 `rows`。
fn ledger_body(rows: &[Value]) -> String {
    json!({"took": 1, "hits": rows, "total": rows.len(), "from": 0, "size": 1000,
           "scan_files": 0, "scan_bytes": 0, "scan_records": 0})
    .to_string()
}

/// 一个未停用、三方对账、六种判定的时间窗数都为 0 的台账行；`more` 的各项覆盖它。
fn ledger_row(stream: &str, more: Value) -> Value {
    let mut row = json!({
        "dataset": format!("default/{stream}"), "status": "active", "sources": "vector-1", "ts_sources": "vector-1",
        "silent_sources": 0, "time_min": T1016_0800, "time_max": T1016_0800 + HOUR_US,
        "record_count": 1, "size_bytes": 1, "tier": "hot", "pending_lake_record_count": 0,
        "retention": null, "expires_at": null, "reconciliation": "three_way",
        "windows_consistent": 0, "windows_missing": 0, "windows_duplicate": 0, "windows_silent": 0,
        "windows_pending": 0, "windows_undeterminable": 0
    });
    for (k, v) in more.as_object().unwrap() {
        row[k] = v.clone();
    }
    row
}

/// 以时区 UTC 打开 `/ui`、填口令，台账请求一律由台架改答为 `rows`；等台账屏显示结果（改答不看口令，打开时自动发的
/// 那一次就得到这些行）。
fn open_ledger_answering(s: &Server, rows: &[Value]) -> Browser {
    let body = ledger_body(rows);
    let mut b = open_in(s, "UTC", move |b| {
        b.answer_where(
            is_ledger,
            200,
            &[("Content-Type", "application/json")],
            &body,
        );
    });
    wait_ledger_shown(&mut b);
    b
}

/// 元素 `id` 是否带选中状态（`aria-pressed`）。
fn pressed(b: &mut Browser, id: &str) -> bool {
    b.eval(&format!(
        "document.getElementById('{id}').getAttribute('aria-pressed')"
    )) == json!("true")
}

/// 时间范围控件里时长为 `us` 微秒的快捷项是否带选中状态。
fn quick_pressed(b: &mut Browser, p: &str, us: i64) -> bool {
    b.eval(&format!(
        "document.querySelector(\"#{p}-range button[data-us='{us}']\").getAttribute('aria-pressed')"
    )) == json!("true")
}

/// 「自定义」是否带选中状态。
fn custom_pressed(b: &mut Browser, p: &str) -> bool {
    b.eval(&format!(
        "document.getElementById('{p}-range-custom').getAttribute('aria-pressed')"
    )) == json!("true")
}

/// 结论行的标题（「N 个数据集需要留意」）与逐个点名的数据集（`dataset` 原样，按显示的先后）；没有结论行时为 None。
fn lead(b: &mut Browser) -> Option<(String, Vec<String>)> {
    let v = b.eval(
        "(() => { const l = document.getElementById('l-lead'); if (l === null) return null; \
         return [l.querySelector('h2').innerText.trim(), [...l.querySelectorAll('.lead__item')].map(x => x.dataset.dataset)]; })()",
    );
    if v.is_null() {
        return None;
    }
    Some((
        v[0].as_str().unwrap().to_owned(),
        serde_json::from_value(v[1].clone()).unwrap(),
    ))
}

/// 请求体的 `query`。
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

/// 等 `_ledger` 中数据集 `d` 的一行（以此前 1 小时至此刻之后 1 秒查）满足 `ok`。
fn wait_ledger(s: &Server, d: &str, ok: impl Fn(&Value) -> bool) {
    let sql = format!("SELECT * FROM _ledger WHERE dataset = '{d}'");
    let (hits, done) = poll(
        WAIT,
        || {
            let now = now_us();
            query_ok(s, &sql, (now - HOUR_US, now + 1_000_000))
        },
        |hits| hits.first().is_some_and(&ok),
    );
    assert!(done, "{d}：{hits:?}");
}

/// 按各窗口所在小时分别写入计数对象。
fn write_by_hour(i: &Instance, stream: &str, windows: &[Value]) {
    let mut hours: Vec<i64> = windows
        .iter()
        .map(|w| w["window_start"].as_i64().unwrap())
        .map(|w| w - w.rem_euclid(HOUR_US))
        .collect();
    hours.dedup();
    for h in hours {
        let ws: Vec<Value> = windows
            .iter()
            .filter(|w| {
                let s = w["window_start"].as_i64().unwrap();
                s - s.rem_euclid(HOUR_US) == h
            })
            .cloned()
            .collect();
        write_counters(&i.fx, stream, h, &ws);
    }
}

/// 场景「检索、台账、对账三屏取到真实数据」的数据：`app` 此前第 59 至第 3 分钟每分钟一条带来源 `vector-1` 的记录，
/// `vector-1` 按记录时间戳上报这些分钟各 1 条；`web` 摄取一条记录、没有来源上报。等计数写出、记录与上报都过了
/// 宽限期且不再补发（此后各窗口的判定与上报中断的来源数不随时间改变）。
///
/// `vector-1` 另按送达上报同样的发送数：场景要台账的对账状态为「三方」，而 REQ-AMB-GOV-LEDGER-V3 的 `sources` 与
/// `reconciliation` 只看按送达的上报，只按时间戳上报时为 `two_way`。
fn real_data() -> Instance {
    let i = Instance::start(&[GRACE_1M]);
    let minutes: Vec<i64> = (3..=59).map(minute_ago).collect();
    let records: Vec<Value> = minutes
        .iter()
        .map(|w| json!({"_timestamp": rfc3339(w + 1_000_000), "a": 1}))
        .collect();
    let r = ingest_with(
        &i.server,
        "app",
        &[(SOURCE, "vector-1")],
        json!(records).to_string().as_bytes(),
    );
    assert_eq!(r.status, 200, "{}", r.text());
    let reports: Vec<Value> = minutes
        .iter()
        .flat_map(|w| {
            [
                json!({"source": "vector-1", "window_start": w, "window_end": w + MINUTE_US, "sent": 1, "basis": "timestamp"}),
                json!({"source": "vector-1", "window_start": w, "window_end": w + MINUTE_US, "sent": 1}),
            ]
        })
        .collect();
    let r = sent(&i.server, "app", &json!(reports).to_string());
    assert_eq!(r.status, 200, "{}", r.text());
    ingest_ok(&i.server, "web", r#"[{"a":1}]"#);
    let n = minutes.len() as u64;
    wait_ledger(&i.server, "default/app", |h| {
        h["reconciliation"] == "three_way"
            && h["ts_sources"] == "vector-1"
            && h["record_count"] == n
    });
    wait_ledger(&i.server, "default/web", |h| {
        h["reconciliation"] == "two_way"
    });
    // 迟到的摄取与上报之后，来源补发中持续一个宽限期（REQ-AMB-GOV-MISSED-COLLECTION-TERM-BACKFILL）。另外，摄取到达的
    // 那一分钟（按到达时间计数）在 `app` 里另有一个时间窗：它先是待定，过了宽限期判为上报中断（`vector-1` 此前报过、这一
    // 分钟没报）。等到 `app` 没有待定的时间窗再往下走，此后各判定的个数不再随时间变
    std::thread::sleep(PAST_GRACE);
    let (hits, settled) = poll(
        Duration::from_secs(150),
        || {
            let now = now_us();
            query_ok(
                &i.server,
                "SELECT verdict FROM _reconciliation WHERE dataset = 'default/app'",
                (now - 2 * HOUR_US, now + 1_000_000),
            )
        },
        |hits| !hits.is_empty() && hits.iter().all(|h| h["verdict"] != "pending"),
    );
    assert!(settled, "app 还有待定的时间窗：{hits:?}");
    i
}

/// 场景「对账屏显示判定列」的数据：此刻之前第 10 分钟的窗口 W 判为 `missing`、第 9 分钟判为 `consistent`。返回 W。
fn missing_then_consistent() -> (Instance, i64) {
    let i = Instance::start(&[GRACE_1M]);
    create_stream(&i.server, "app");
    let (w, w9) = (minute_ago(10), minute_ago(9));
    write_by_hour(
        &i,
        "app",
        &[
            ts_entry(
                w,
                3,
                3,
                json!({}),
                Some(json!({"fw-1": 5})),
                Some((3, json!({"fw-1": 3}))),
            ),
            ts_entry(
                w9,
                2,
                2,
                json!({}),
                Some(json!({"fw-1": 2})),
                Some((2, json!({"fw-1": 2}))),
            ),
        ],
    );
    i.wait_accepting(PAST_GRACE);
    assert_eq!(common::missed::verdict_of(&i.server, "app", w), "missing");
    assert_eq!(
        common::missed::verdict_of(&i.server, "app", w9),
        "consistent"
    );
    (i, w)
}

/// 场景「六种判定的文字」「需留意的值用强调样式而其余不用」的数据：此前第 3 个小时起的 6 个分钟窗口依次判为 `pending`、
/// `consistent`、`missing`、`duplicate`、`silent`、`undeterminable`。写入后等实例开始受理请求超过宽限期。第 1 个窗口要判为
/// `pending`，还要在查询之前由调用方为来源 `bf` 做一次迟到的发送数上报。返回各窗口起点。
///
/// - 第 1 个窗口：来源 `bf` 缺失，而 `bf` 刚做过一次迟到的发送数上报（补发中），按待定计。
/// - 第 2 个窗口：`bf`、`fw-1` 都一致。
/// - 第 3、4 个窗口：`fw-1` 缺失、重复。
/// - 第 5 个窗口：`fw-1` 此前有按时间戳的发送数、这个窗口没有，上报中断；`bf` 一致。
/// - 第 6 个窗口：`durable_ts_by_source` 已含 1000 个其他来源，`bf`、`fw-1` 都不是受判来源；两者都在 `sent_ts` 中，
///   也不算上报中断。
fn write_six_verdicts(i: &Instance) -> Vec<i64> {
    let h = hour_ago(3);
    let w: Vec<i64> = (0..6).map(|k| h + k * MINUTE_US).collect();
    let cap: serde_json::Map<String, Value> =
        (1..=1000).map(|n| (format!("s{n:04}"), json!(1))).collect();
    write_counters(
        &i.fx,
        "app",
        h,
        &[
            ts_entry(
                w[0],
                3,
                3,
                json!({}),
                Some(json!({"bf": 5})),
                Some((3, json!({"bf": 3}))),
            ),
            ts_entry(
                w[1],
                4,
                4,
                json!({}),
                Some(json!({"bf": 2, "fw-1": 2})),
                Some((4, json!({"bf": 2, "fw-1": 2}))),
            ),
            ts_entry(
                w[2],
                4,
                4,
                json!({}),
                Some(json!({"bf": 1, "fw-1": 5})),
                Some((4, json!({"bf": 1, "fw-1": 3}))),
            ),
            ts_entry(
                w[3],
                4,
                4,
                json!({}),
                Some(json!({"bf": 1, "fw-1": 2})),
                Some((4, json!({"bf": 1, "fw-1": 3}))),
            ),
            ts_entry(
                w[4],
                1,
                1,
                json!({}),
                Some(json!({"bf": 1})),
                Some((1, json!({"bf": 1}))),
            ),
            ts_entry(
                w[5],
                1000,
                1000,
                json!({}),
                Some(json!({"bf": 1, "fw-1": 1})),
                Some((1000, Value::Object(cap))),
            ),
        ],
    );
    i.wait_accepting(PAST_GRACE);
    w
}

// ---------------------------------------------------------------------------
// shared — 两屏共用：时间范围控件、出处、强调样式（本文件在台账屏上验；对账屏一侧见各测试的说明）
// ---------------------------------------------------------------------------

const HOURS_24: i64 = 86_400_000_000;
const DAYS_30: i64 = 2_592_000_000_000;

#[test]
fn ui_gov_range_quick_queries() {
    let (_fx, s) = start(&[]);
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    let n = requests_where(&mut b, is_ledger).len();
    let before = now_us();
    range_quick(&mut b, "l", DAYS_30);
    let r = wait_requests(&mut b, n + 1, is_ledger).pop().unwrap();
    let after = now_us();
    let (start, end) = range_of(&r);
    // 浏览器的此刻取 Date.now()，只到毫秒：`end_time` 可比测试记下的微秒时刻早不到 1 毫秒
    assert!(
        before - 1000 <= end && end <= after,
        "{before} ≤ {end} ≤ {after}"
    );
    assert_eq!(end - start, DAYS_30);
    assert!(quick_pressed(&mut b, "l", DAYS_30), "「30 天」没有选中状态");
    assert!(!quick_pressed(&mut b, "l", DAYS_7));
    assert!(b.wait_finished(&r, WAIT));
    wait_settled(&mut b, "l");
    // 再点一次已选中的快捷项：重查
    range_quick(&mut b, "l", DAYS_30);
    let again = wait_requests(&mut b, n + 2, is_ledger).pop().unwrap();
    let (start2, end2) = range_of(&again);
    assert_eq!(end2 - start2, DAYS_30);
    assert!(end2 >= end, "第二次请求的止点早于第一次");
    let labels =
        b.eval("[...document.querySelectorAll('#l-range button')].map(x => x.innerText.trim())");
    assert_eq!(labels, json!(["24 小时", "7 天", "30 天", "自定义"]));
}

#[test]
fn ui_gov_range_custom_apply() {
    let (_fx, s) = start(&[]);
    let mut b = open_ledger_in(&s, "Asia/Shanghai", |_| {});
    let n = data_requests(&mut b).len();
    b.click("l-range-custom");
    assert!(b.wait_until("document.getElementById('l-range-panel') !== null", WAIT));
    b.fill("l-range-start", "2026-10-16 08:00");
    b.fill("l-range-end", "2026-10-16 09:00");
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(data_requests(&mut b).len(), n, "点「应用」之前发出了请求");
    assert!(!custom_pressed(&mut b, "l"));
    b.click("l-range-apply");
    let r = wait_requests(&mut b, n + 1, |_| true).pop().unwrap();
    assert!(is_ledger(&r), "{}", sql_of(&r));
    assert_eq!(range_of(&r), (1_792_108_800_000_000, 1_792_112_400_000_000));
    assert!(
        b.wait_until("document.getElementById('l-range-panel') === null", WAIT),
        "点「应用」之后弹层没有关闭"
    );
    assert!(custom_pressed(&mut b, "l"), "「自定义」没有选中状态");
    assert!(!quick_pressed(&mut b, "l", DAYS_7));
}

#[test]
fn ui_gov_range_custom_invalid() {
    let (_fx, s) = start(&[]);
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    let n = data_requests(&mut b).len();
    let prov = b.text("l-prov");
    b.click("l-range-custom");
    assert!(b.wait_until("document.getElementById('l-range-panel') !== null", WAIT));
    b.fill("l-range-start", "2026-10-16 9点");
    b.click("l-range-apply");
    assert!(
        b.wait_until("document.getElementById('l-range-error') !== null", WAIT),
        "没有显示出错文字"
    );
    assert_eq!(b.text("l-range-error"), "时刻格式无效");
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(data_requests(&mut b).len(), n, "写法不对时发出了请求");
    assert!(b.exists("#l-range-panel"), "写法不对时弹层关闭了");
    b.press("l-range-start", "Escape");
    assert!(
        b.wait_until("document.getElementById('l-range-panel') === null", WAIT),
        "按 Escape 之后弹层没有关闭"
    );
    assert_eq!(
        b.eval("document.activeElement?.id ?? null"),
        json!("l-range-custom"),
        "焦点不在「自定义」上"
    );
    // 时间范围没有改变：仍是「7 天」，出处所写的起止照旧
    assert!(quick_pressed(&mut b, "l", DAYS_7));
    assert!(!custom_pressed(&mut b, "l"));
    assert_eq!(b.text("l-prov"), prov);
    assert_eq!(data_requests(&mut b).len(), n);
}

#[test]
fn ui_gov_provenance() {
    let (_fx, s) = start(&[]);
    let mut b = open_ledger_in(&s, "Asia/Shanghai", |_| {});
    let n = requests_where(&mut b, is_ledger).len();
    range_quick(&mut b, "l", HOURS_24);
    let r = wait_requests(&mut b, n + 1, is_ledger).pop().unwrap();
    assert!(b.wait_finished(&r, WAIT));
    wait_settled(&mut b, "l");
    let (start, end) = range_of(&r);
    assert_eq!(end - start, HOURS_24);
    // 所选时区 Asia/Shanghai（+08:00，没有夏令时）里的完整写法
    let full = |us: i64| utc_text(us + 8 * HOUR_US);
    for (part, us) in [("start", start), ("end", end)] {
        let id = format!("l-prov-{part}");
        let shown = b.text(&id);
        assert!(
            shown.len() >= 16 && full(us).contains(shown.trim()),
            "{part}：{shown}（完整写法 {}）",
            full(us)
        );
        let title = b.eval(&format!("document.getElementById({}).title", json!(id)));
        assert!(
            title.as_str().unwrap_or_default().contains(&full(us)),
            "{part} 的悬停：{title}"
        );
    }
    let prov = b.text("l-prov");
    assert!(prov.contains("Asia/Shanghai"), "{prov}");
    // 出处在时间范围控件旁：同在台账屏的查询栏里
    assert_eq!(
        b.eval(
            "document.getElementById('l-prov').closest('.bar') === document.getElementById('l-range').closest('.bar') \
             && document.getElementById('l-range').closest('.bar') !== null"
        ),
        json!(true)
    );
}

#[test]
fn ui_gov_attention_excludes_pending() {
    let (_fx, s) = start(&[]);
    let mut b = open_ledger_answering(
        &s,
        &[
            ledger_row(
                "app",
                json!({"windows_pending": 3, "windows_undeterminable": 2}),
            ),
            ledger_row(
                "web",
                json!({"windows_missing": 1, "windows_consistent": 9}),
            ),
        ],
    );
    let (title, items) = lead(&mut b).expect("没有结论行");
    assert_eq!(title, "1 个数据集需要留意");
    assert_eq!(items, ["default/web"]);
    assert!(!b.text("l-lead").contains("app"), "{}", b.text("l-lead"));
}

/// 场景「需留意的值用强调样式而其余不用」的台账屏一侧：六种判定的时间窗各一个（真实的计数对象），台账屏以恰好覆盖
/// 它们的范围查询。对账屏逐分钟明细一侧的断言在对账屏重做时补上。
#[test]
fn ui_gov_emphasis_style() {
    let i = Instance::start(&[GRACE_1M]);
    create_stream(&i.server, "app");
    let mut b = open_ledger_in(&i.server, "UTC", |_| {});
    let w = write_six_verdicts(&i);
    // 迟到的发送数上报：`bf` 此后一个宽限期内补发中（窗口取此前第 5 个小时，不在查询范围内）
    common::missed::report(&i.server, "app", "bf", hour_ago(5), 1);
    let local = |us| utc_text(us)[..19].to_owned();
    let n = requests_where(&mut b, is_ledger).len();
    range_custom(&mut b, "l", &local(w[0]), &local(w[5] + MINUTE_US));
    let r = wait_requests(&mut b, n + 1, is_ledger).pop().unwrap();
    assert_eq!(range_of(&r), (w[0], w[5] + MINUTE_US));
    assert!(b.wait_finished(&r, WAIT));
    wait_settled(&mut b, "l");
    let keys = [
        "windows_missing",
        "windows_duplicate",
        "windows_silent",
        "windows_consistent",
        "windows_pending",
        "windows_undeterminable",
    ];
    let mut st = Vec::new();
    for key in keys {
        assert_eq!(ledger_cell(&mut b, "app", key), "1", "{key}");
        st.push(text_style(
            &mut b,
            &format!("{} td[data-k={key}]", ledger_row_sel("app")),
        ));
    }
    let (attn, plain) = st.split_at(3);
    let consistent = &plain[0];
    for (key, x) in keys.iter().zip(attn) {
        assert!(
            x["weight"].as_f64() > consistent["weight"].as_f64(),
            "{key} 的字重不比「一致」重：{x} {consistent}"
        );
        assert_eq!(x["mark"], json!(false), "{key} 带了前置的标记");
        assert_eq!(x["color"], attn[0]["color"], "{key}");
    }
    for (key, x) in keys[3..].iter().zip(plain) {
        assert_eq!(x["color"], consistent["color"], "{key}");
        assert_eq!(x["mark"], json!(false), "{key} 带了标记");
        assert_ne!(x["color"], attn[0]["color"], "{key}");
    }
    for x in &st {
        assert!(
            !is_green_or_red(x["color"].as_str().unwrap()),
            "文字颜色是绿色或红色：{x}"
        );
        assert_eq!(x["bg"], st[0]["bg"], "各格背景色不同：{st:?}");
    }
    // 结论行的个数与已停用的标签用加重的字重与强调色，不带标记：这里验个数
    let title = text_style(&mut b, "#l-lead h2");
    assert_eq!(title["color"], attn[0]["color"], "{title}");
    assert!(
        title["weight"].as_f64() > consistent["weight"].as_f64(),
        "{title}"
    );
    assert_eq!(title["mark"], json!(false), "{title}");
    // 结论行点名的时间窗数（如「缺失 1」）在表格之外：带前置的标记（REQ-AMB-UI-GOVERNANCE-V12-EMPHASIS）
    let named = text_style(&mut b, "#l-lead .lead__item .attn:not(.tag)");
    assert_eq!(named["mark"], json!(true), "{named}");
    assert_eq!(named["color"], attn[0]["color"], "{named}");

    // 对账屏：点开含这些时间窗的那一天。明细请求不取判定为一致的时间窗（RECON-DAY-DETAIL），「一致」的文字取汇总里的
    recon_after(&mut b, |b| ledger_jump(b, "app", "recon"));
    let day = utc_day(w[0]);
    assert_eq!(recon_open_day(&mut b, &day), "ok");
    let sub = recon_day_sub(&day);
    let cell = |b: &mut Browser, k: usize| {
        text_style(
            b,
            &format!("{sub} tr[data-start='{}'] td[data-k=verdict]", w[k]),
        )
    };
    let neutral = text_style(&mut b, "#r-summary .summary__count[data-k=consistent]");
    let ledger_attn = &attn[0];
    let mut rows = Vec::new();
    for k in [2, 3, 4] {
        let x = cell(&mut b, k);
        assert_eq!(x["color"], ledger_attn["color"], "对账屏第 {k} 个时间窗");
        assert_eq!(x["weight"], ledger_attn["weight"], "对账屏第 {k} 个时间窗");
        assert_eq!(x["mark"], json!(false), "对账屏第 {k} 个时间窗带了标记");
        rows.push(x);
    }
    for k in [0, 5] {
        let x = cell(&mut b, k);
        assert_eq!(x["color"], neutral["color"], "对账屏第 {k} 个时间窗");
        assert_eq!(x["mark"], json!(false), "对账屏第 {k} 个时间窗带了标记");
        rows.push(x);
    }
    assert_ne!(neutral["color"], ledger_attn["color"]);
    for x in &rows {
        assert!(
            !is_green_or_red(x["color"].as_str().unwrap()),
            "文字颜色是绿色或红色：{x}"
        );
        assert_eq!(x["bg"], rows[0]["bg"], "各行背景色不同：{rows:?}");
    }
    // 段列表在表格之外：需留意的判定文字带前置的标记（REQ-AMB-UI-GOVERNANCE-V12-EMPHASIS）
    for v in ["missing", "duplicate", "silent"] {
        let x = text_style(
            &mut b,
            &format!("#r-segments .seg-row[data-verdict={v}] [data-k=verdict]"),
        );
        assert_eq!(x["mark"], json!(true), "段 {v} 的判定文字没有标记：{x}");
        assert_eq!(x["color"], ledger_attn["color"], "段 {v}");
    }
    // 「N 段需要留意」同结论行的个数：加重的字重与强调色，不带标记
    let lead = text_style(&mut b, "#r-sum-lead");
    assert_eq!(lead["color"], ledger_attn["color"], "{lead}");
    assert!(
        lead["weight"].as_f64() > neutral["weight"].as_f64(),
        "{lead}"
    );
    assert_eq!(lead["mark"], json!(false), "{lead}");
}

/// 场景「没有需留意的内容时不写没有问题的话」。
#[test]
fn ui_gov_no_all_clear() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    wait_ledger(&s, "default/app", |h| h["record_count"] == 1);
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    assert_eq!(ledger_names(&mut b), ["app"]);
    for key in ["windows_missing", "windows_duplicate", "windows_silent"] {
        assert_eq!(ledger_cell(&mut b, "app", key), "0", "前提：{key}");
    }
    assert!(lead(&mut b).is_none(), "没有需留意的数据集却有结论行");
    recon_after(&mut b, |b| ledger_jump(b, "app", "recon"));
    assert_eq!(shown_screen(&mut b), "recon");
    assert!(b.exists("#r-summary"), "对账屏没有汇总");
    assert_eq!(recon_summary(&mut b).0, None, "没有段却写了结论");
    for id in ["ledger", "recon"] {
        let text = b.eval(&format!("document.getElementById('{id}').textContent"));
        let text = text.as_str().unwrap_or_default();
        for word in ["没有需要留意", "一切正常", "需要留意"] {
            assert!(!text.contains(word), "{id} 屏含「{word}」：{text}");
        }
    }
}

// ---------------------------------------------------------------------------
// ledger — 台账屏
// ---------------------------------------------------------------------------

#[test]
fn ui_gov_ledger_auto_query() {
    let (_fx, s) = start(&[]);
    // 口令已填：先在检索屏的屏地址填好（台账屏不显示，不发台账请求），再在同一标签页打开 `/ui/ledger`
    let mut b = open_search_with(&s, |b| b.set_timezone("UTC"));
    fill_token(&mut b, TOKEN);
    wait_candidates(&mut b);
    assert!(requests_where(&mut b, is_ledger).is_empty());
    let before = now_us();
    b.open(&format!("http://{}/ui/ledger", s.addr));
    let r = wait_requests(&mut b, 1, is_ledger).remove(0);
    let after = now_us();
    assert_eq!(
        r.header("Authorization"),
        Some(format!("Bearer {TOKEN}").as_str())
    );
    let q = query_of(&r);
    assert_eq!(
        (&q["sql"], &q["size"]),
        (&json!("SELECT * FROM _ledger"), &json!(1000))
    );
    let (start, end) = range_of(&r);
    assert!(
        before - 1000 <= end && end <= after,
        "{before} ≤ {end} ≤ {after}"
    );
    assert_eq!(end - start, DAYS_7);
    assert!(b.wait_finished(&r, WAIT));
    wait_settled(&mut b, "l");
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(
        requests_where(&mut b, is_ledger).len(),
        1,
        "自动发出的台账请求不止一个"
    );
    // 没有「查询」按钮
    assert!(!b.exists("#l-query"));
    let buttons =
        b.eval("[...document.querySelectorAll('#ledger button')].map(x => x.innerText.trim())");
    assert!(
        !buttons.as_array().unwrap().contains(&json!("查询")),
        "{buttons}"
    );
}

#[test]
fn ui_gov_ledger_no_requery_on_return() {
    let (_fx, s) = start(&[]);
    create_stream(&s, "app");
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    let shown = b.eval("document.getElementById('l-result').innerHTML");
    let n = requests_where(&mut b, is_ledger).len();
    screen(&mut b, "search");
    assert_eq!(shown_screen(&mut b), "search");
    screen(&mut b, "ledger");
    assert_eq!(shown_screen(&mut b), "ledger");
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(
        requests_where(&mut b, is_ledger).len(),
        n,
        "切屏发出了台账请求"
    );
    assert_eq!(ledger_names(&mut b), ["app"]);
    assert_eq!(
        b.eval("document.getElementById('l-result').innerHTML"),
        shown,
        "台账屏显示的不是上一次的结果"
    );
}

#[test]
fn ui_gov_ledger_default_range() {
    let (_fx, s) = start(&[]);
    let mut b = open_search_with_token(&s);
    screen(&mut b, "ledger");
    assert!(quick_pressed(&mut b, "l", DAYS_7), "「7 天」没有选中状态");
    assert!(!quick_pressed(&mut b, "l", HOURS_24));
    assert!(!quick_pressed(&mut b, "l", DAYS_30));
    assert!(!custom_pressed(&mut b, "l"));
    let r = wait_requests(&mut b, 1, is_ledger).remove(0);
    let (start, end) = range_of(&r);
    assert_eq!(end - start, DAYS_7);
}

/// 场景「结论行点名需留意的数据集」的数据：`app` 此前第 10 分钟的时间窗判为 `missing`（另有一个 `consistent`），
/// `web` 只有刚摄取的记录。
fn lead_data() -> Instance {
    let (i, _) = missing_then_consistent();
    ingest_ok(&i.server, "web", r#"[{"a":1}]"#);
    wait_ledger(&i.server, "default/web", |h| h["record_count"] == 1);
    wait_ledger(&i.server, "default/app", |h| h["windows_missing"] == 1);
    i
}

#[test]
fn ui_gov_ledger_lead() {
    let i = lead_data();
    let mut b = open_ledger_in(&i.server, "UTC", |_| {});
    let (title, items) = lead(&mut b).expect("没有结论行");
    assert_eq!(title, "1 个数据集需要留意");
    assert_eq!(items, ["default/app"]);
    let text = b.text("l-lead");
    assert!(text.contains("app") && text.contains("缺失 1"), "{text}");
    assert!(!text.contains("web"), "{text}");
    // 「app」在标题之后、「缺失 1」在「app」之后
    let (t, a, m) = (
        text.find("1 个数据集需要留意").unwrap(),
        text.find("app").unwrap(),
        text.find("缺失 1").unwrap(),
    );
    assert!(t < a && a < m, "{text}");
    // 结论行在表格之上
    assert_eq!(
        b.eval(
            "!!(document.getElementById('l-lead').compareDocumentPosition(document.querySelector('#l-result table')) \
             & Node.DOCUMENT_POSITION_FOLLOWING)"
        ),
        json!(true)
    );
}

#[test]
fn ui_gov_ledger_lead_jump() {
    let i = lead_data();
    let mut b = open_ledger_in(&i.server, "UTC", |_| {});
    let ledger = requests_where(&mut b, is_ledger).pop().unwrap();
    assert!(requests_where(&mut b, is_recon).is_empty());
    recon_after(&mut b, |b| {
        b.click_sel("#l-lead .lead__item[data-dataset='default/app'] button");
    });
    assert_eq!(shown_screen(&mut b), "recon");
    assert_eq!(b.value("r-dataset"), "app");
    assert!(pressed(&mut b, "r-only"), "从结论行跳来没有只看需留意的");
    assert!(!pressed(&mut b, "r-all"));
    let summary = requests_where(&mut b, is_recon_summary);
    let attention = requests_where(&mut b, is_recon_attention);
    assert_eq!((summary.len(), attention.len()), (1, 1));
    assert_eq!(range_of(&summary[0]), range_of(&ledger));
    assert_eq!(range_of(&attention[0]), range_of(&ledger));
}

#[test]
fn ui_gov_provenance_filter() {
    let i = lead_data();
    let mut b = open_ledger_in(&i.server, "UTC", |_| {});
    recon_after(&mut b, |b| {
        b.click_sel("#l-lead .lead__item[data-dataset='default/app'] button");
    });
    assert!(pressed(&mut b, "r-only"));
    // 出处写出「只看需留意」，随切换即改，不重发请求（REQ-AMB-UI-GOVERNANCE-V12-PROVENANCE）
    let prov = b.text("r-prov");
    assert!(
        prov.contains("app") && prov.contains("只看需留意"),
        "{prov}"
    );
    let n = data_requests(&mut b).len();
    b.click("r-all");
    assert!(
        b.wait_until(
            "!document.getElementById('r-prov').innerText.includes('只看需留意')",
            WAIT
        ),
        "{}",
        b.text("r-prov")
    );
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(data_requests(&mut b).len(), n, "切换发出了请求");
}

#[test]
fn ui_gov_ledger_totals() {
    let (_fx, s) = start(&[]);
    let mut b = open_ledger_answering(
        &s,
        &[
            ledger_row(
                "app",
                json!({"record_count": 1000, "size_bytes": 2048, "windows_consistent": 100, "windows_missing": 1,
                       "windows_duplicate": 2, "windows_silent": 3, "windows_pending": 4, "windows_undeterminable": 5}),
            ),
            ledger_row(
                "web",
                json!({"record_count": 234, "size_bytes": 1024, "windows_consistent": 1100, "windows_missing": 10,
                       "windows_duplicate": 20, "windows_silent": 30, "windows_pending": 40, "windows_undeterminable": 50}),
            ),
        ],
    );
    assert_eq!(
        b.text("l-total-datasets").replace(char::is_whitespace, ""),
        "2个"
    );
    assert_eq!(
        b.text("l-total-records").replace(char::is_whitespace, ""),
        "1,234条"
    );
    assert!(
        b.text("l-total-bytes").contains("3.0 KiB"),
        "{}",
        b.text("l-total-bytes")
    );
    let foot = |b: &mut Browser, key: &str| {
        b.eval(&format!(
            "document.querySelector('#l-result tfoot td[data-k={key}]').innerText.trim()"
        ))
    };
    assert_eq!(foot(&mut b, "record_count"), json!("1,234"));
    assert_eq!(foot(&mut b, "size_bytes"), json!("3.0 KiB"));
    for (key, sum) in [
        ("windows_consistent", "1,200"),
        ("windows_missing", "11"),
        ("windows_duplicate", "22"),
        ("windows_silent", "33"),
        ("windows_pending", "44"),
        ("windows_undeterminable", "55"),
    ] {
        assert_eq!(foot(&mut b, key), json!(sum), "{key}");
    }
}

#[test]
fn ui_gov_three_screens_real_data() {
    let i = real_data();
    let mut b = open_with(&i.server, |b| b.set_timezone("UTC"));
    assert_eq!(shown_screen(&mut b), "ledger", "打开 /ui 显示的不是台账屏");
    fill_token(&mut b, TOKEN);
    wait_ledger_authorized(&mut b);
    assert_eq!(
        b.eval(
            "document.querySelector(\"#l-result tr.ledger-row[data-dataset='default/app'] .dataset-name\").innerText"
        ),
        json!("app")
    );
    // 「所选范围内各判定的时间窗数」一组六列
    let group = b.eval(
        "(() => { const th = [...document.querySelectorAll('#l-result thead tr:first-child th')]\
         .find(t => t.innerText.includes('所选范围内各判定的时间窗数')); return th ? th.colSpan : 0; })()",
    );
    assert_eq!(group, json!(6));
    let h = header(&mut b, "l");
    assert_eq!(
        h[1..7],
        ["缺失", "重复", "上报中断", "一致", "待定", "不可判定"],
        "{h:?}"
    );
    for name in ["数据集", "条数", "存储", "最早", "最新", "所在层", "保留期"] {
        col(&mut b, "l", name);
    }
    for key in [
        "windows_missing",
        "windows_duplicate",
        "windows_silent",
        "windows_consistent",
        "windows_pending",
        "windows_undeterminable",
        "record_count",
        "size_bytes",
        "time_min",
        "time_max",
        "tier",
        "retention",
    ] {
        let v = ledger_cell(&mut b, "app", key);
        assert!(!v.is_empty(), "{key} 为空");
    }
    assert_eq!(ledger_cell(&mut b, "app", "record_count"), "57");
    assert_eq!(ledger_cell(&mut b, "app", "tier"), "热层");
    assert!(ledger_tags(&mut b, "app").is_empty());

    ledger_jump(&mut b, "app", "search");
    assert_eq!(shown_screen(&mut b), "search");
    click_query(&mut b);
    wait_settled(&mut b, "s");
    let t = b.table("s-result");
    let a = col(&mut b, "s", "a");
    assert!(t.len() > 1, "{t:?}");
    assert!(t[1..].iter().all(|r| r[a] == "1"), "{t:?}");

    screen(&mut b, "ledger");
    recon_after(&mut b, |b| ledger_jump(b, "app", "recon"));
    assert_eq!(shown_screen(&mut b), "recon");
    assert_eq!(b.value("r-dataset"), "app");
    assert_eq!(b.text("r-prov-dataset"), "app");
    let (_, total, counts) = recon_summary(&mut b);
    // 57 个有记录的分钟都判为一致；摄取到达的那一分钟另有时间窗（摄取与上报跨了整分钟时是两个），已判为上报中断
    assert_eq!(counts[0], "57", "57 个时间窗都一致：{counts:?}");
    assert_eq!(counts[1..3], ["0", "0"], "没有缺失与重复：{counts:?}");
    assert_eq!(counts[4..6], ["0", "0"], "没有待定与不可判定：{counts:?}");
    let silent: u32 = counts[3].parse().unwrap();
    assert!((1..=2).contains(&silent), "{counts:?}");
    assert_eq!(
        total.parse::<u32>().unwrap(),
        57 + silent,
        "汇总的时间窗总数"
    );
    // 逐日表有今天的一行（记录最晚在此刻之前第 3 分钟，取它所在的日期：零点刚过时它还在昨天）
    let days = recon_days(&mut b);
    let today = utc_day(minute_ago(3));
    assert!(days.iter().any(|d| d["day"] == json!(today)), "{days:?}");
}

#[test]
fn ui_gov_ledger_tags() {
    let i = real_data();
    let mut b = open_ledger_in(&i.server, "UTC", |_| {});
    assert_eq!(ledger_tags(&mut b, "web"), ["两方"]);
    // 悬停可见「两方」的说明：说明提示（REQ-AMB-UI-GOVERNANCE-V12-LEDGER-TAGS）
    let sel = format!("{} td.name .tag", ledger_row_sel("web"));
    b.hover(&sel);
    let mut shown = None;
    for _ in 0..50 {
        shown = explain_shown(&mut b, &sel);
        if shown.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(shown.as_deref(), Some(TWO_WAY_TIP));
    b.unhover();
    assert!(ledger_tags(&mut b, "app").is_empty());
}

#[test]
fn ui_gov_two_way_hint_keyboard() {
    let i = real_data();
    let mut b = open_ledger_in(&i.server, "UTC", |_| {});
    let sel = format!("{} td.name .tag", ledger_row_sel("web"));
    // 用 Tab 键把焦点移到「两方」标签上（REQ-AMB-UI-GOVERNANCE-V12-LEDGER-TAGS）
    b.eval("document.activeElement?.blur()");
    let mut reached = false;
    for _ in 0..400 {
        b.tab_key(false);
        if b.eval(&format!(
            "document.activeElement === document.querySelector({})",
            json!(sel)
        )) == json!(true)
        {
            reached = true;
            break;
        }
    }
    assert!(reached, "Tab 键到不了「两方」标签");
    let mut shown = None;
    for _ in 0..50 {
        shown = explain_shown(&mut b, &sel);
        if shown.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(shown.as_deref(), Some(TWO_WAY_TIP));
    assert!(
        b.ax_description(&sel).contains(TWO_WAY_TIP),
        "可访问描述：{}",
        b.ax_description(&sel)
    );
}

#[test]
fn ui_gov_ledger_retention_chinese() {
    let (_fx, s) = start(&[("retention.period", Some("\"90d\""))]);
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    wait_ledger(&s, "default/app", |h| h["retention"] == "90d");
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    // 保留期写中文单位，悬停可见原文（REQ-AMB-UI-GOVERNANCE-V12-LEDGER-LABELS）
    assert_eq!(ledger_cell(&mut b, "app", "retention"), "90 天");
    let title = b.eval(&format!(
        "document.querySelector({} + ' td[data-k=retention] [title]').title",
        json!(ledger_row_sel("app"))
    ));
    assert_eq!(title, json!("90d"));
}

#[test]
fn ui_gov_ledger_legend() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    let n = data_requests(&mut b).len();
    // 台账屏显示结果时也有「判定的含义」，与对账屏同一个面板（REQ-AMB-UI-GOVERNANCE-V12-RECON-LEGEND）
    b.click("l-legend");
    assert!(b.wait_until("document.getElementById('l-legend-panel') !== null", WAIT));
    let text = b.text("l-legend-panel");
    for word in ["待定", "一致", "缺失", "重复", "上报中断", "不可判定"] {
        assert!(text.contains(word), "面板没有 {word}：{text}");
    }
    for note in [
        "写入确认数在记录写入本机预写日志并确认时计入，不反映此后的丢失（旧的本地目录挂回时被丢弃的记录、节点磁盘损坏时尚未提交的记录）。",
        "判定按宽限期计算：时间窗结束后要等宽限期过去才下结论，在此之前、或来源可能仍在补发时显示「待定」，结论以后可能改变。",
    ] {
        assert!(text.contains(note), "面板没有说明：{note}\n{text}");
    }
    b.press("l-legend-panel", "Escape");
    assert!(b.wait_until("document.getElementById('l-legend-panel') === null", WAIT));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(data_requests(&mut b).len(), n, "打开或关闭面板发出了请求");
}

#[test]
fn ui_gov_ledger_detail() {
    let i = real_data();
    let mut b = open_ledger_in(&i.server, "UTC", |_| {});
    assert_eq!(
        ledger_detail(&mut b, "app", "status"),
        None,
        "明细未点开就显示了"
    );
    let n = b.requests().len();
    ledger_toggle(&mut b, "app");
    let labels = b.eval(
        "[...document.querySelectorAll(\"#l-result tr.ledger-detail[data-dataset='default/app'] dt\")].map(x => x.innerText.trim())",
    );
    let labels: Vec<String> = serde_json::from_value(labels).unwrap();
    for name in [
        "来源",
        "按时间戳上报的来源",
        "上报中断的来源数",
        "待入湖条数",
        "最早数据到期",
        "状态",
        "对账状态",
    ] {
        assert!(
            labels
                .iter()
                .any(|l| l == name || l.starts_with(&format!("{name}（"))),
            "明细没有「{name}」：{labels:?}"
        );
    }
    let at = |b: &mut Browser, key: &str| ledger_detail(b, "app", key).unwrap_or_default();
    assert!(at(&mut b, "sources").contains("vector-1"));
    assert!(at(&mut b, "ts_sources").contains("vector-1"));
    let ledger = requests_where(&mut b, is_ledger).pop().unwrap();
    let api = query_ok(
        &i.server,
        "SELECT silent_sources FROM _ledger WHERE dataset = 'default/app'",
        range_of(&ledger),
    );
    assert_eq!(
        at(&mut b, "silent_sources"),
        api[0]["silent_sources"].to_string()
    );
    assert!(!at(&mut b, "pending_lake_record_count").is_empty());
    assert!(!at(&mut b, "expires_at").is_empty());
    assert_eq!(at(&mut b, "status"), "未停用");
    assert_eq!(at(&mut b, "reconciliation"), "三方");
    // 明细紧接在该行之下
    assert_eq!(
        b.eval(
            "document.querySelector(\"#l-result tr.ledger-row[data-dataset='default/app']\").nextElementSibling\
             .matches(\"tr.ledger-detail[data-dataset='default/app']\")"
        ),
        json!(true)
    );
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(b.requests().len(), n, "点开明细发出了请求");
    // 再点一次收起
    ledger_toggle(&mut b, "app");
    assert_eq!(ledger_detail(&mut b, "app", "status"), None);
}

#[test]
fn ui_gov_ledger_labels() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "web", r#"[{"a":1}]"#);
    wait_ledger(&s, "default/web", |h| h["reconciliation"] == "two_way");
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    assert_eq!(ledger_cell(&mut b, "web", "retention"), "未设期限");
    ledger_toggle(&mut b, "web");
    let at = |b: &mut Browser, key: &str| ledger_detail(b, "web", key).unwrap_or_default();
    assert_eq!(at(&mut b, "status"), "未停用");
    assert_eq!(at(&mut b, "sources"), "没有来源上报");
    assert_eq!(at(&mut b, "ts_sources"), "无");
    assert_eq!(at(&mut b, "expires_at"), "未设期限");
    assert_eq!(at(&mut b, "reconciliation"), "两方");
}

#[test]
fn ui_gov_ledger_sort() {
    let (_fx, s) = start(&[]);
    let mut b = open_ledger_answering(
        &s,
        &[
            ledger_row("aaa", json!({"record_count": 30})),
            ledger_row("bbb", json!({"record_count": 10})),
            ledger_row("ccc", json!({"record_count": 20, "windows_missing": 1})),
        ],
    );
    assert_eq!(ledger_names(&mut b), ["ccc", "aaa", "bbb"]);
    let n = b.requests().len();
    let sort = "#l-result button[data-sort=record_count]";
    b.click_sel(sort);
    assert_eq!(ledger_names(&mut b), ["bbb", "ccc", "aaa"]);
    let mark = |b: &mut Browser| {
        b.eval(&format!(
            "(() => {{ const x = document.querySelector({}); const th = x.closest('th'); const i = x.querySelector('svg'); \
             return [th.getAttribute('aria-sort'), i !== null && getComputedStyle(i).visibility === 'visible']; }})()",
            json!(sort)
        ))
    };
    assert_eq!(mark(&mut b), json!(["ascending", true]));
    b.click_sel(sort);
    assert_eq!(ledger_names(&mut b), ["aaa", "ccc", "bbb"]);
    assert_eq!(mark(&mut b), json!(["descending", true]));
    // 只有「条数」列头带方向标记
    assert_eq!(
        b.eval("document.querySelectorAll('#l-result th[aria-sort]').length"),
        json!(1)
    );
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(b.requests().len(), n, "点列头发出了请求");
}

#[test]
fn ui_gov_jump_to_reconciliation() {
    let (_fx, s) = start(&[]);
    create_stream(&s, "app");
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    let n = requests_where(&mut b, is_ledger).len();
    range_custom(&mut b, "l", "2026-10-16 08:00", "2026-10-16 09:00");
    let ledger = wait_requests(&mut b, n + 1, is_ledger).pop().unwrap();
    assert_eq!(range_of(&ledger), (T1016_0800, T1016_0800 + HOUR_US));
    assert!(b.wait_finished(&ledger, WAIT));
    wait_settled(&mut b, "l");
    recon_after(&mut b, |b| ledger_jump(b, "app", "recon"));
    assert_eq!(shown_screen(&mut b), "recon");
    assert_eq!(b.value("r-dataset"), "app");
    let recon = requests_where(&mut b, is_recon_summary);
    assert_eq!(recon.len(), 1, "{recon:?}");
    assert!(
        sql_of(&recon[0]).starts_with(
            "SELECT histogram(window_start, '5m') AS t, verdict, count(*) AS n, sum(ts_sent) AS should, \
             sum(ts_durable) AS have FROM _reconciliation WHERE dataset = 'default/app'"
        ),
        "{}",
        sql_of(&recon[0])
    );
    assert_eq!(range_of(&recon[0]), range_of(&ledger));
    assert!(pressed(&mut b, "r-all"), "从行尾跳来「全部」没有选中状态");
    assert!(!pressed(&mut b, "r-only"));
}

#[test]
fn ui_gov_jump_to_search() {
    let (_fx, s) = start(&[]);
    create_stream(&s, "app");
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    assert!(requests_where(&mut b, is_search).is_empty());
    ledger_jump(&mut b, "app", "search");
    assert_eq!(shown_screen(&mut b), "search");
    assert_eq!(b.value("s-stream"), "app");
    // 检索屏在条件模式：不经别的操作就发出一个检索请求
    let r = wait_requests(&mut b, 1, is_search).remove(0);
    assert!(sql_of(&r).contains("\"app\""), "{}", sql_of(&r));
    assert!(b.wait_finished(&r, WAIT));
    wait_settled(&mut b, "s");
    assert_eq!(requests_where(&mut b, is_search).len(), 1);
}

#[test]
fn ui_gov_ledger_no_edit() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    wait_ledger(&s, "default/app", |h| h["record_count"] == 1);
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    ledger_toggle(&mut b, "app");
    assert!(ledger_detail(&mut b, "app", "status").is_some());
    let editable = b.eval(
        "document.querySelectorAll('#ledger input, #ledger textarea, #ledger select, \
         #ledger [contenteditable]:not([contenteditable=\"false\"])').length",
    );
    assert_eq!(editable, json!(0));
    // 台账屏上的按钮只有：时间范围控件、列头排序、展开或收起明细、行尾到检索与对账的跳转、判定数的跳转与「判定的含义」
    // （V11：REQ-AMB-UI-GOVERNANCE-V12-VERDICT-LINKS、RECON-LEGEND），都不改台账内容
    let others = b.eval(
        "[...document.querySelectorAll('#ledger button')].filter(x => !x.closest('#l-range') && !x.closest('#l-prov') \
         && !x.matches('.sort, .expander, [data-jump], .verdict-link, #l-legend')).map(x => x.outerHTML)",
    );
    assert_eq!(others, json!([]));
    let words = b.eval(
        "[...document.querySelectorAll('#ledger button')].map(x => x.innerText + ' ' + (x.getAttribute('aria-label') ?? '') + ' ' + x.title)",
    );
    for w in words.as_array().unwrap() {
        let w = w.as_str().unwrap();
        for bad in ["编辑", "新增", "删除", "修改", "保存"] {
            assert!(!w.contains(bad), "台账屏有「{bad}」的控件：{w}");
        }
    }
}

// ---------------------------------------------------------------------------
// reconciliation — 对账屏
// ---------------------------------------------------------------------------

/// 2026-10-16T15:58:00Z 与 2026-10-16T16:02:00Z：所选时区为 `Asia/Shanghai` 时分属 10-16 与 10-17 两天。
const T1016_1558: i64 = T1016_0800 + 7 * HOUR_US + 58 * MINUTE_US;
const T1016_1602: i64 = T1016_0800 + 8 * HOUR_US + 2 * MINUTE_US;

/// 来源 `fw-1` 在窗口 `w` 按时间戳报了 `sent` 条、存下 `durable` 条的计数条目。
fn fw_entry(w: i64, sent: u64, durable: u64) -> Value {
    ts_entry(
        w,
        durable,
        durable,
        json!({}),
        Some(json!({"fw-1": sent})),
        Some((durable, json!({"fw-1": durable}))),
    )
}

/// 场景「连续的需留意时间窗合成一段」的数据：此前第 3 个小时里，W0（第 0 分钟）判为 `duplicate`，相邻的 W1、W2、W3
/// （第 10、11、12 分钟）判为 `missing`（`ts_sent` 都为 10、`ts_durable` 都为 6）。返回 `[W0, W1, W2, W3]`。
fn segments_data() -> (Instance, Vec<i64>) {
    let i = Instance::start(&[GRACE_1M]);
    create_stream(&i.server, "app");
    let h = hour_ago(3);
    let w = vec![
        h,
        h + 10 * MINUTE_US,
        h + 11 * MINUTE_US,
        h + 12 * MINUTE_US,
    ];
    write_counters(
        &i.fx,
        "app",
        h,
        &[
            fw_entry(w[0], 2, 3),
            fw_entry(w[1], 10, 6),
            fw_entry(w[2], 10, 6),
            fw_entry(w[3], 10, 6),
        ],
    );
    i.wait_accepting(PAST_GRACE);
    assert_eq!(
        common::missed::verdict_of(&i.server, "app", w[0]),
        "duplicate"
    );
    for x in &w[1..] {
        assert_eq!(common::missed::verdict_of(&i.server, "app", *x), "missing");
    }
    (i, w)
}

/// 场景「逐日表按所选时区的日期归并」的数据：2026-10-16T15:58:00Z 的时间窗判为 `missing`（`ts_sent` 为 10、
/// `ts_durable` 为 6），2026-10-16T16:02:00Z 的判为 `consistent`（都为 5）。界面以时区 `Asia/Shanghai` 打开，对账屏以
/// 「自定义」的起止 `2026-10-16 23:00` 至 `2026-10-17 01:00` 查询 `default/app`。
fn daily_data() -> (Instance, Browser) {
    let i = Instance::start(&[GRACE_1M]);
    create_stream(&i.server, "app");
    write_by_hour(
        &i,
        "app",
        &[fw_entry(T1016_1558, 10, 6), fw_entry(T1016_1602, 5, 5)],
    );
    i.wait_accepting(PAST_GRACE);
    assert_eq!(
        common::missed::verdict_of(&i.server, "app", T1016_1558),
        "missing"
    );
    assert_eq!(
        common::missed::verdict_of(&i.server, "app", T1016_1602),
        "consistent"
    );
    let mut b = open_in(&i.server, "Asia/Shanghai", |_| {});
    query_recon_range(
        &mut b,
        "default/app",
        "2026-10-16 23:00",
        "2026-10-17 01:00",
    );
    (i, b)
}

/// 首个时间窗起点为 `start` 的段。
fn segment_at(b: &mut Browser, start: i64) -> Value {
    let segs = recon_segments(b);
    segs.iter()
        .find(|s| s["start"] == json!(start.to_string()))
        .unwrap_or_else(|| panic!("没有从 {start} 起的段：{segs:?}"))
        .clone()
}

/// 首个时间窗起点为 `start` 的段之下明细的选择器。
fn segment_sub(start: i64) -> String {
    format!("#r-segments .seg-sub[data-start='{start}']")
}

/// 对账屏的当前数据集由页面地址设定（REQ-AMB-UI-GOVERNANCE-V12-RECON-INPUTS 的最后一种确定方式；地址参数的写法见
/// REQ-AMB-UI-CONSOLE-V15-VIEW-PARAMS）。该块没有为它单写场景，这个测试不绑场景。
#[test]
fn ui_gov_recon_dataset_from_address() {
    let (_fx, s) = start(&[]);
    create_stream(&s, "app");
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    let n = requests_where(&mut b, is_recon_summary).len();
    let before = now_us();
    b.open(&format!("http://{}/ui/reconciliation?ds=app", s.addr));
    let r = wait_requests(&mut b, n + 1, is_recon_summary).remove(n);
    let after = now_us();
    wait_recon(&mut b);
    assert_eq!(shown_screen(&mut b), "recon");
    assert_eq!(b.value("r-dataset"), "app");
    assert!(
        sql_of(&r).contains("dataset = 'default/app'"),
        "{}",
        sql_of(&r)
    );
    // 地址只带 `ds`：时间范围取缺省的「7 天」，「全部」
    let (start_us, end_us) = range_of(&r);
    assert!(before - 1000 <= end_us && end_us <= after + 1000);
    assert_eq!(end_us - start_us, DAYS_7);
    assert!(quick_pressed(&mut b, "r", DAYS_7));
    assert_eq!(
        b.eval("document.getElementById('r-all').getAttribute('aria-pressed')"),
        json!("true")
    );
    // 按地址还原不改写地址
    assert_eq!(b.eval("location.search"), json!("?ds=app"));
}

#[test]
fn ui_gov_recon_dataset_queries() {
    let (_fx, s) = start(&[]);
    create_stream(&s, "app");
    let mut b = open_ledger_in(&s, "UTC", |_| {});
    screen(&mut b, "recon");
    assert_eq!(shown_screen(&mut b), "recon");
    std::thread::sleep(Duration::from_secs(1));
    assert!(
        requests_where(&mut b, is_recon).is_empty(),
        "切到对账屏就发了请求"
    );
    // 时间范围控件与「查询」按钮
    let labels =
        b.eval("[...document.querySelectorAll('#r-range button')].map(x => x.innerText.trim())");
    assert_eq!(labels, json!(["24 小时", "7 天", "30 天", "自定义"]));
    assert!(quick_pressed(&mut b, "r", DAYS_7), "「7 天」没有选中状态");
    assert_eq!(
        b.eval("[...document.querySelectorAll('#recon button')].filter(x => x.innerText.trim() === '查询').length"),
        json!(0),
        "对账屏上有「查询」按钮"
    );
    // 在数据集输入框选 app：输入后候选里的 app 是活动项，回车选定它
    let before = now_us();
    b.fill("r-dataset", "app");
    b.press("r-dataset", "Enter");
    let r = wait_requests(&mut b, 1, is_recon_summary).remove(0);
    let after = now_us();
    let (start_us, end_us) = range_of(&r);
    // 浏览器的此刻取 Date.now()，只到毫秒
    assert!(
        before - 1000 <= end_us && end_us <= after,
        "{before} ≤ {end_us} ≤ {after}"
    );
    assert_eq!(end_us - start_us, DAYS_7);
    assert!(
        sql_of(&r).contains("WHERE dataset = 'default/app'"),
        "{}",
        sql_of(&r)
    );
    assert_eq!(b.value("r-dataset"), "app");
}

#[test]
fn ui_gov_recon_quote_dataset() {
    let (_fx, s) = start(&[]);
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "recon");
    recon_dataset(&mut b, "default/o'x");
    let summary = wait_requests(&mut b, 1, is_recon_summary).remove(0);
    let attention = wait_requests(&mut b, 1, is_recon_attention).remove(0);
    for r in [&summary, &attention] {
        let q = query_of(r);
        let sql = q["sql"].as_str().unwrap();
        assert!(sql.contains("WHERE dataset = 'default/o''x'"), "{sql}");
        assert_eq!(q["timezone"], json!("UTC"), "{q}");
    }
}

#[test]
fn ui_gov_recon_dataset_missing() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"msg":"hello"}]"#);
    wait_counted(&s, "default/app");
    let mut b = open_in(&s, "UTC", |_| {});
    query_recon(&mut b, "default/app");
    assert!(b.exists("#r-daily tr.day"), "{}", b.text("r-result"));
    let n = requests_where(&mut b, is_recon_summary).len();
    recon_dataset(&mut b, "we");
    // 汇总请求得到空的 hits 之后，另发存在请求问台账（REQ-AMB-UI-GOVERNANCE-V12-RECON-MISSING）
    let summary = wait_requests(&mut b, n + 1, is_recon_summary).remove(n);
    assert!(b.wait_finished(&summary, WAIT), "汇总请求未收到应答");
    let exists = wait_requests(&mut b, 1, is_recon_exists).remove(0);
    assert_eq!(
        sql_of(&exists),
        "SELECT dataset FROM _ledger WHERE dataset = 'default/we'"
    );
    let all = data_requests(&mut b);
    let at = |id: &str| all.iter().position(|r| r.id == id).unwrap();
    assert!(at(&exists.id) > at(&summary.id), "存在请求先于汇总请求发出");
    assert!(b.wait_finished(&exists, WAIT), "存在请求未收到应答");
    assert!(
        b.wait_text("r-result", "没有名为 we 的数据集", WAIT),
        "{}",
        b.text("r-result")
    );
    let text = b.text("r-result");
    for word in ["无结果", "可以放宽时间范围"] {
        assert!(!text.contains(word), "结果区有 {word}：{text}");
    }
    assert_eq!(
        b.eval("document.getElementById('r-dataset').getAttribute('aria-invalid')"),
        json!("true"),
        "数据集输入框没有被标出"
    );
    // `app` 的逐日表留在原处，标为已过时（REQ-AMB-UI-CONSOLE-V15-NO-DATASET）
    assert!(b.exists("#r-daily tr.day"), "{text}");
    assert!(text.contains("下面是上一次查询的结果"), "{text}");
}

#[test]
fn ui_gov_recon_requests() {
    let (_fx, s) = start(&[]);
    create_stream(&s, "app");
    let mut b = open_in(&s, "UTC", |_| {});
    query_recon(&mut b, "default/app");
    recon_after(&mut b, |b| range_quick(b, "r", HOURS_24));
    recon_after(&mut b, |b| range_quick(b, "r", DAYS_30));
    let summary = requests_where(&mut b, is_recon_summary);
    let attention = requests_where(&mut b, is_recon_attention);
    assert_eq!((summary.len(), attention.len()), (3, 3));
    let sql = |interval: &str| {
        format!(
            "SELECT histogram(window_start, '{interval}') AS t, verdict, count(*) AS n, sum(ts_sent) AS should, \
             sum(ts_durable) AS have FROM _reconciliation WHERE dataset = 'default/app' GROUP BY t, verdict ORDER BY t"
        )
    };
    for (k, (interval, length)) in [("1h", DAYS_7), ("5m", HOURS_24), ("1h", DAYS_30)]
        .into_iter()
        .enumerate()
    {
        let (q, a) = (query_of(&summary[k]), query_of(&attention[k]));
        assert_eq!(q["sql"], json!(sql(interval)), "第 {k} 次");
        assert_eq!(q["size"], json!(10000));
        let (from, to) = range_of(&summary[k]);
        assert_eq!(to - from, length, "第 {k} 次");
        assert_eq!(
            a["sql"],
            json!(
                "SELECT * FROM _reconciliation WHERE dataset = 'default/app' AND verdict IN ('missing', 'duplicate', 'silent')"
            )
        );
        assert_eq!(a["size"], json!(10000));
        assert_eq!(range_of(&attention[k]), (from, to), "第 {k} 次");
    }
}

#[test]
fn ui_gov_recon_summary() {
    let (i, _w) = missing_then_consistent();
    let mut b = open_in(&i.server, "UTC", |_| {});
    query_recon(&mut b, "default/app");
    let (lead, total, counts) = recon_summary(&mut b);
    assert_eq!(lead.as_deref(), Some("1 段需要留意"));
    assert_eq!(total, "2");
    assert_eq!(counts, ["1", "1", "0", "0", "0", "0"]);
    let text = b.text("r-summary");
    assert!(text.trim_start().starts_with("1 段需要留意"), "{text}");
}

#[test]
fn ui_gov_recon_band() {
    let (i, w) = missing_then_consistent();
    let mut b = open_in(&i.server, "UTC", |_| {});
    query_recon(&mut b, "default/app");
    // 7 天的范围按 1 小时分桶：含 W 的分桶从 W 所在的整点起
    let t = w - w.rem_euclid(HOUR_US);
    let band = b.eval(
        "[...document.querySelectorAll('#r-band rect')].map(r => [r.dataset.t, r.classList.contains('h'), \
         getComputedStyle(r).fill, r.querySelector('title').textContent])",
    );
    let band = band.as_array().unwrap();
    let hot: Vec<&Value> = band.iter().filter(|x| x[1] == json!(true)).collect();
    assert_eq!(hot.len(), 1, "{band:?}");
    assert_eq!(hot[0][0], json!(t.to_string()));
    let tip = hot[0][3].as_str().unwrap();
    assert!(
        tip.contains(&utc_text(t)[5..16]) && tip.contains("缺失 1"),
        "{tip}"
    );
    // 强调色与判定文字的强调色相同；不含需留意时间窗的分桶不用它
    let attn = text_style(&mut b, "#r-segments .seg-row [data-k=verdict]");
    for x in band.iter().filter(|x| x[1] == json!(false)) {
        assert_ne!(x[2], hot[0][2], "{band:?}");
        assert_ne!(x[2], attn["color"], "{band:?}");
    }
    // 先收起那一段（最新的一段缺省是点开的），再点时间带
    let seg = format!("#r-segments .seg-row[data-start='{w}']");
    b.click_sel(&seg);
    assert!(b.wait_until(
        &format!(
            "document.querySelector({}).getAttribute('aria-expanded') === 'false'",
            json!(seg)
        ),
        WAIT
    ));
    let n = data_requests(&mut b).len();
    b.eval(&format!(
        "document.querySelector(\"#r-band rect[data-t='{t}']\").dispatchEvent(new MouseEvent('click', {{bubbles: true}}))"
    ));
    assert!(
        b.wait_until(
            &format!(
                "document.querySelector({}).getAttribute('aria-expanded') === 'true'",
                json!(seg)
            ),
            WAIT
        ),
        "点时间带没有点开那一段"
    );
    assert!(b.exists(&segment_sub(w)));
    let visible = b.eval(&format!(
        "(() => {{ const r = document.querySelector({}).getBoundingClientRect(); \
         const o = document.querySelector('#recon .recon-body').getBoundingClientRect(); \
         return r.top >= o.top - 1 && r.bottom <= o.bottom + 1 && r.height > 0; }})()",
        json!(seg)
    ));
    assert_eq!(visible, json!(true), "那一段不在可见范围里");
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(data_requests(&mut b).len(), n, "点时间带发出了请求");
}

#[test]
fn ui_gov_recon_segments() {
    let (i, w) = segments_data();
    let mut b = open_in(&i.server, "UTC", |_| {});
    query_recon(&mut b, "default/app");
    let (lead, _, _) = recon_summary(&mut b);
    assert_eq!(lead.as_deref(), Some("2 段需要留意"));
    let segs = recon_segments(&mut b);
    let verdicts: Vec<&str> = segs
        .iter()
        .map(|s| s["verdict"].as_str().unwrap())
        .collect();
    assert_eq!(verdicts, ["缺失", "重复"], "{segs:?}");
    // 段在汇总之下
    assert_eq!(
        b.eval(
            "!!(document.getElementById('r-summary').compareDocumentPosition(document.getElementById('r-segments')) \
             & Node.DOCUMENT_POSITION_FOLLOWING)"
        ),
        json!(true)
    );
    let m = &segs[0];
    assert_eq!(m["start"], json!(w[1].to_string()));
    let (from, to) = (m["from"].as_str().unwrap(), m["to"].as_str().unwrap());
    assert!(from.starts_with(&utc_text(w[1])), "{from}");
    assert!(to.starts_with(&utc_text(w[3] + MINUTE_US)), "{to}");
    assert_eq!(
        (&m["windows"], &m["should"], &m["have"], &m["diff"]),
        (&json!("3"), &json!("30"), &json!("18"), &json!("−12")),
        "{m}"
    );
    assert_eq!(segs[1]["start"], json!(w[0].to_string()));
}

/// 首个时间窗起点为 `start` 的段点开着，且整行在它所在的滚动区与窗口的可视范围之内。
fn segment_open_and_visible(b: &mut Browser, start: i64) -> bool {
    b.eval(&format!(
        "(() => {{ const r = document.querySelector(\"#r-segments .seg-row[data-start='{start}']\"); \
         if (r === null || r.getAttribute('aria-expanded') !== 'true') return false; \
         const a = r.getBoundingClientRect(); const c = r.closest('.recon-body').getBoundingClientRect(); \
         return a.top >= c.top - 1 && a.bottom <= c.bottom + 1 && a.top >= 0 && a.bottom <= innerHeight; }})()"
    )) == json!(true)
}

fn segment_open(b: &mut Browser, start: i64) -> bool {
    b.eval(&format!(
        "document.querySelector(\"#r-segments .seg-row[data-start='{start}']\")?.getAttribute('aria-expanded') === 'true'"
    )) == json!(true)
}

#[test]
fn ui_gov_recon_summary_verdict_link() {
    let (i, w) = segments_data();
    let mut b = open_in(&i.server, "UTC", |_| {});
    query_recon(&mut b, "default/app");
    assert!(!segment_open(&mut b, w[0]), "「重复」一段一开始就点开着");
    let n = data_requests(&mut b).len();
    // 点汇总里「重复」的时间窗数：点开最新的「重复」一段，不发请求（REQ-AMB-UI-GOVERNANCE-V12-VERDICT-LINKS）
    b.click_sel("#r-summary .summary__link[data-verdict='duplicate']");
    assert!(
        b.wait_until(
            &format!("document.querySelector(\"#r-segments .seg-row[data-start='{}']\").getAttribute('aria-expanded') === 'true'", w[0]),
            WAIT
        ),
        "「重复」一段没有点开"
    );
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        segment_open_and_visible(&mut b, w[0]),
        "「重复」一段不在可视区域之内"
    );
    assert_eq!(data_requests(&mut b).len(), n, "点判定数发出了请求");
}

#[test]
fn ui_gov_ledger_verdict_link() {
    let (i, w) = segments_data();
    let mut b = open_ledger_in(&i.server, "UTC", |_| {});
    let ledger = requests_where(&mut b, is_ledger).pop().unwrap();
    // 点 `default/app` 一行「重复」的数（REQ-AMB-UI-GOVERNANCE-V12-VERDICT-LINKS）
    recon_after(&mut b, |b| {
        b.click_sel(&format!(
            "{} td[data-k=windows_duplicate] .verdict-link",
            ledger_row_sel("app")
        ));
    });
    assert_eq!(shown_screen(&mut b), "recon");
    assert_eq!(b.value("r-dataset"), "app");
    assert!(pressed(&mut b, "r-only"), "没有置为只看需留意");
    let summary = requests_where(&mut b, is_recon_summary);
    let attention = requests_where(&mut b, is_recon_attention);
    assert_eq!((summary.len(), attention.len()), (1, 1));
    assert_eq!(range_of(&summary[0]), range_of(&ledger));
    assert_eq!(range_of(&attention[0]), range_of(&ledger));
    assert!(
        b.wait_until(
            &format!("document.querySelector(\"#r-segments .seg-row[data-start='{}']\")?.getAttribute('aria-expanded') === 'true'", w[0]),
            WAIT
        ),
        "「重复」一段没有点开"
    );
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        segment_open_and_visible(&mut b, w[0]),
        "「重复」一段不在可视区域之内"
    );
    assert!(!segment_open(&mut b, w[1]), "「缺失」一段也点开了");
    // 回到台账屏：那一行没有被点开
    screen(&mut b, "ledger");
    assert!(
        !b.exists("tr.ledger-detail[data-dataset='default/app']"),
        "点判定数同时点开了台账的那一行"
    );
}

#[test]
fn ui_gov_glossary_hints() {
    let (i, w) = segments_data();
    let mut b = open_ledger_in(&i.server, "UTC", |_| {});
    // 台账屏：组名、所在层与保留期的列头（REQ-AMB-UI-GOVERNANCE-V12-GLOSSARY）
    for sel in ["#l-gloss-windows", "#l-gloss-tier", "#l-gloss-retention"] {
        assert_explain_by_focus(&mut b, sel);
    }
    // 对账屏：点开「缺失」一段，逐分钟明细的两个组名与七个列头
    query_recon(&mut b, "default/app");
    recon_open_segment(&mut b, &w[1].to_string());
    let scope = segment_sub(w[1]);
    let n = b
        .eval(&format!(
            "document.querySelectorAll({} + ' table.minutes thead [data-explain]').length",
            json!(scope)
        ))
        .as_u64()
        .unwrap();
    assert_eq!(n, 9, "两个组名与七个列头");
    for k in 0..n {
        let id = format!("gloss-{k}");
        b.eval(&format!(
            "document.querySelectorAll({} + ' table.minutes thead [data-explain]')[{k}].id = {}",
            json!(scope),
            json!(id)
        ));
        assert_explain_by_focus(&mut b, &format!("#{id}"));
    }
}

/// 场景「上报中断的段写出停报的来源」的数据：此前第 3 个小时里，来源 `c-a` 与 `c-b` 在 W0 都有按时间戳的发送数与相同的确认数，
/// 相邻的 W1、W2、W3 只有 `c-a` 有，使 W1～W3 的判定都为 `silent`、`silent_source_names` 都为 `c-b`。返回 `[W0, W1, W2, W3]`。
fn silent_data() -> (Instance, Vec<i64>) {
    let i = Instance::start(&[GRACE_1M]);
    create_stream(&i.server, "app");
    let h = hour_ago(3);
    let w: Vec<i64> = (0..4).map(|k| h + k * MINUTE_US).collect();
    let both = |w: i64| {
        ts_entry(
            w,
            2,
            2,
            json!({}),
            Some(json!({"c-a": 1, "c-b": 1})),
            Some((2, json!({"c-a": 1, "c-b": 1}))),
        )
    };
    let only_a = |w: i64| {
        ts_entry(
            w,
            1,
            1,
            json!({}),
            Some(json!({"c-a": 1})),
            Some((1, json!({"c-a": 1}))),
        )
    };
    write_counters(
        &i.fx,
        "app",
        h,
        &[both(w[0]), only_a(w[1]), only_a(w[2]), only_a(w[3])],
    );
    i.wait_accepting(PAST_GRACE);
    let hits = query_ok(
        &i.server,
        "SELECT window_start, verdict, silent_source_names FROM _reconciliation WHERE dataset = 'default/app'",
        (h, h + HOUR_US),
    );
    for x in &w[1..] {
        let row = hits
            .iter()
            .find(|r| r["window_start"] == json!(x))
            .unwrap_or_else(|| panic!("前提：没有 {x} 的时间窗：{hits:?}"));
        assert_eq!(row["verdict"], "silent", "前提：{row}");
        assert_eq!(row["silent_source_names"], "c-b", "前提：{row}");
    }
    (i, w)
}

#[test]
fn ui_gov_recon_silent_sources() {
    let (i, w) = silent_data();
    let mut b = open_in(&i.server, "UTC", |_| {});
    let end = w[3] + MINUTE_US;
    query_recon_range(
        &mut b,
        "default/app",
        &utc_text(w[0])[..16],
        &utc_text(end + MINUTE_US)[..16],
    );
    // 判定为上报中断的段写出停报的来源（REQ-AMB-UI-GOVERNANCE-V12-RECON-SEGMENTS）
    let segs = recon_segments(&mut b);
    assert_eq!(segs.len(), 1, "{segs:?}");
    let seg = &segs[0];
    assert_eq!(seg["verdict"], "上报中断", "{seg}");
    assert_eq!(seg["start"], json!(w[1].to_string()), "{seg}");
    assert!(
        seg["from"].as_str().unwrap().starts_with(&utc_text(w[1]))
            && seg["to"].as_str().unwrap().starts_with(&utc_text(end)),
        "{seg}"
    );
    assert_eq!(seg["silent"], "停报的来源 c-b", "{seg}");
    // 逐分钟明细三行都在判定之后写出（REQ-AMB-UI-GOVERNANCE-V12-RECON-MINUTES）
    recon_open_segment(&mut b, &w[1].to_string());
    let rows = recon_minutes(&mut b, &segment_sub(w[1]));
    assert_eq!(rows.len(), 3, "{rows:?}");
    for r in &rows {
        assert_eq!(r["verdict"], "上报中断", "{r}");
        assert_eq!(r["silent"], "停报的来源 c-b", "{r}");
    }
}

#[test]
fn ui_gov_recon_segment_detail() {
    let (i, w) = segments_data();
    let mut b = open_in(&i.server, "UTC", |_| {});
    query_recon(&mut b, "default/app");
    // 最新的一段缺省是点开的：先收起，再点开
    assert!(segment_at(&mut b, w[1])["open"] == json!(true));
    b.click_sel(&format!("#r-segments .seg-row[data-start='{}']", w[1]));
    assert!(b.wait_until(
        &format!(
            "document.querySelector({}) === null",
            json!(segment_sub(w[1]))
        ),
        WAIT
    ));
    let n = data_requests(&mut b).len();
    recon_open_segment(&mut b, &w[1].to_string());
    let rows = recon_minutes(&mut b, &segment_sub(w[1]));
    let starts: Vec<&str> = rows.iter().map(|r| r["start"].as_str().unwrap()).collect();
    assert_eq!(
        starts,
        [w[3].to_string(), w[2].to_string(), w[1].to_string()],
        "{rows:?}"
    );
    assert!(
        rows.iter().all(|r| r["verdict"] == json!("缺失")),
        "{rows:?}"
    );
    recon_open_segment(&mut b, &w[0].to_string());
    assert_eq!(recon_minutes(&mut b, &segment_sub(w[0])).len(), 1);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(data_requests(&mut b).len(), n, "点开一段发出了请求");
}

#[test]
fn ui_gov_recon_daily() {
    let (_i, mut b) = daily_data();
    let days = recon_days(&mut b);
    assert_eq!(days.len(), 2, "{days:?}");
    let (d17, d16) = (&days[0], &days[1]);
    assert_eq!(
        (&d17["day"], &d16["day"]),
        (&json!("2026-10-17"), &json!("2026-10-16"))
    );
    assert!(d17["date"].as_str().unwrap().starts_with("10-17"), "{d17}");
    assert!(d16["date"].as_str().unwrap().starts_with("10-16"), "{d16}");
    let of = |d: &Value, keys: &[&str]| -> Vec<String> {
        keys.iter()
            .map(|k| d[*k].as_str().unwrap().to_owned())
            .collect()
    };
    let keys = ["consistent", "missing", "should", "have", "diff"];
    assert_eq!(of(d17, &keys), ["1", "0", "5", "5", "0"]);
    assert_eq!(of(d16, &keys), ["0", "1", "10", "6", "−4"]);
    let totals = recon_day_totals(&mut b);
    assert_eq!(of(&totals, &keys), ["1", "1", "15", "11", "−4"]);
    for k in ["duplicate", "silent", "pending", "undeterminable"] {
        assert_eq!(totals[k], json!("0"), "{k}");
    }
    // 切换为「只看需留意」：只剩含需留意时间窗的日期，不重发汇总请求
    let n = data_requests(&mut b).len();
    b.click("r-only");
    assert!(
        b.wait_until(
            "document.querySelectorAll('#r-daily tr.day').length === 1",
            WAIT
        ),
        "切换后逐日表不是一行"
    );
    assert_eq!(recon_days(&mut b)[0]["day"], json!("2026-10-16"));
    assert!(pressed(&mut b, "r-only"));
    // 合计行是表里显示的各行之和（「各列之和」）：只剩 10-16 一行时只加这一行，写「合计 · 1 天」（设计规范第 5.2 节）
    assert_eq!(
        of(&recon_day_totals(&mut b), &keys),
        ["0", "1", "10", "6", "−4"]
    );
    assert!(
        b.text("r-daily").contains("合计 · 1 天"),
        "{}",
        b.text("r-daily")
    );
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(data_requests(&mut b).len(), n, "切换发出了请求");
    // 「只看需留意」而所选范围里没有含需留意时间窗的日期（只剩 10-17 00:02 一致的那个时间窗）：逐日表只留表头与合计行，
    // 不写「没有含需留意时间窗的日期」一类的话（REQ-AMB-UI-GOVERNANCE-V12-NO-ALL-CLEAR）
    recon_after(&mut b, |b| {
        range_custom(b, "r", "2026-10-17 00:00", "2026-10-17 01:00")
    });
    assert!(pressed(&mut b, "r-only"));
    assert!(b.exists("#r-daily"), "没有逐日表：{}", b.text("r-result"));
    assert_eq!(
        b.eval("document.querySelectorAll('#r-daily tbody tr').length"),
        json!(0),
        "逐日表还有行：{}",
        b.text("r-daily")
    );
    assert_eq!(
        b.eval("document.querySelector('#r-daily tbody').innerText.trim()"),
        json!("")
    );
    let daily = b.text("r-daily");
    assert!(daily.contains("合计 · 0 天"), "{daily}");
    assert!(
        !daily.contains("没有"),
        "逐日表写了没有问题一类的话：{daily}"
    );
}

#[test]
fn ui_gov_recon_day_detail() {
    let (_i, mut b) = daily_data();
    assert!(pressed(&mut b, "r-all"));
    assert!(requests_where(&mut b, is_recon_detail).is_empty());
    assert_eq!(recon_open_day(&mut b, "2026-10-16"), "ok");
    let detail = requests_where(&mut b, is_recon_detail);
    assert_eq!(detail.len(), 1, "{detail:?}");
    let q = query_of(&detail[0]);
    assert_eq!(
        q["sql"],
        json!(
            "SELECT * FROM _reconciliation WHERE dataset = 'default/app' AND verdict != 'consistent'"
        )
    );
    assert_eq!(q["size"], json!(10000));
    // 本地 2026-10-16 23:00 至 2026-10-17 00:00：这一天与对账屏时间范围的交
    assert_eq!(
        range_of(&detail[0]),
        (1_792_162_800_000_000, 1_792_166_400_000_000)
    );
    let rows = recon_minutes(&mut b, &recon_day_sub("2026-10-16"));
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["verdict"], json!("缺失"));
    assert_eq!(rows[0]["start"], json!(T1016_1558.to_string()));
    assert_eq!(recon_open_day(&mut b, "2026-10-17"), "ok");
    let text = b.eval(&format!(
        "document.querySelector({}).innerText",
        json!(recon_day_sub("2026-10-17"))
    ));
    assert_eq!(text.as_str().unwrap().trim(), "这一天没有非一致的时间窗");
    // 第一天的明细还在
    assert_eq!(recon_minutes(&mut b, &recon_day_sub("2026-10-16")).len(), 1);
}

#[test]
fn ui_gov_recon_minutes() {
    let i = Instance::start(&[GRACE_1M]);
    create_stream(&i.server, "app");
    let h = hour_ago(3);
    let (w1, w3) = (h + 10 * MINUTE_US, h + 12 * MINUTE_US);
    // 按送达与按时间戳的数不一样，各列才分得清
    let item = |w: i64, sent_ts: u64| {
        ts_entry(
            w,
            7,
            6,
            json!({"fw-1": 9}),
            Some(json!({"fw-1": sent_ts})),
            Some((4, json!({"fw-1": 4}))),
        )
    };
    write_counters(&i.fx, "app", h, &[item(w1, 5), item(w3, 8)]);
    i.wait_accepting(PAST_GRACE);
    let mut b = open_in(&i.server, "UTC", |_| {});
    query_recon(&mut b, "default/app");
    let segs = recon_segments(&mut b);
    assert_eq!(segs.len(), 2, "{segs:?}");
    let mut rows = Vec::new();
    for w in [w3, w1] {
        recon_open_segment(&mut b, &w.to_string());
        rows.extend(recon_minutes(&mut b, &segment_sub(w)));
    }
    let starts: Vec<&str> = rows.iter().map(|r| r["start"].as_str().unwrap()).collect();
    assert_eq!(starts, [w3.to_string(), w1.to_string()], "{rows:?}");
    let (groups, head) = recon_minutes_header(&mut b, &segment_sub(w1));
    assert_eq!(groups, ["判定依据 · 按记录时间", "参考 · 按到达时间"]);
    assert_eq!(head.len(), 9, "{head:?}");
    assert!(
        head[0].starts_with("时间窗") && head[1].starts_with("判定"),
        "{head:?}"
    );
    assert_eq!(
        head[2..8],
        ["应有", "实有", "差", "来源发出", "上报的来源", "平台接收"]
    );
    assert!(head[8].starts_with("写入确认"), "{head:?}");
    // 两个组名各盖住的列数：判定依据三列，参考四列
    let spans = b.eval(&format!(
        "[...document.querySelector({} + ' table.minutes').tHead.rows[0].cells].map(c => c.colSpan)",
        json!(segment_sub(w1))
    ));
    assert_eq!(spans, json!([1, 1, 3, 4, 1]));
    // W1 一行与 _reconciliation 的值相同
    let hits = query_ok(
        &i.server,
        "SELECT * FROM _reconciliation WHERE dataset = 'default/app'",
        (w1, w1 + MINUTE_US),
    );
    assert_eq!(hits.len(), 1, "{hits:?}");
    let r1 = &rows[1];
    for k in ["ts_sent", "ts_durable", "sent", "received", "durable"] {
        assert_eq!(
            r1[k],
            json!(hits[0][k].to_string()),
            "{k}：{r1} {}",
            hits[0]
        );
    }
    assert_eq!(
        (
            &r1["ts_sent"],
            &r1["ts_durable"],
            &r1["sent"],
            &r1["received"],
            &r1["durable"]
        ),
        (
            &json!("5"),
            &json!("4"),
            &json!("9"),
            &json!("7"),
            &json!("6")
        )
    );
    assert_eq!(r1["diff"], json!("−1"));
    assert_eq!(r1["sent_sources"], json!("fw-1"));
}

#[test]
fn ui_gov_recon_sent_missing_label() {
    let (_fx, s) = start(&[]);
    // 摄取到达的那一分钟所在的日期（在摄取之前取：测试跨零点时「今天」已经是下一天）
    let today = utc_day(now_us());
    ingest_ok(&s, "web", r#"[{"a":1}]"#);
    wait_counted(&s, "default/web");
    let mut b = open_in(&s, "UTC", |_| {});
    query_recon(&mut b, "default/web");
    assert_eq!(recon_open_day(&mut b, &today), "ok");
    let rows = recon_minutes(&mut b, &recon_day_sub(&today));
    assert!(!rows.is_empty());
    // `sent_sources` 一列叫「上报的来源」（REQ-AMB-UI-GOVERNANCE-V12-RECON-MINUTES）
    let (_, head) = recon_minutes_header(&mut b, &recon_day_sub(&today));
    assert_eq!(head[5..7], ["来源发出", "上报的来源"], "{head:?}");
    for r in &rows {
        assert_eq!(
            (&r["sent"], &r["ts_sent"], &r["sent_sources"], &r["diff"]),
            (&json!("未上报"), &json!("未上报"), &json!("—"), &json!("—")),
            "{rows:?}"
        );
    }
}

#[test]
fn ui_gov_recon_jump_to_search() {
    let (i, w) = segments_data();
    let mut b = open_in(&i.server, "UTC", |_| {});
    // 检索屏先有一个已加入的条件
    screen(&mut b, "search");
    b.fill("s-stream", "web");
    b.fill("s-cond-input", "level = error");
    b.press("s-cond-input", "Enter");
    assert!(
        b.wait_until(
            "document.querySelectorAll('#s-conds .chip').length === 1",
            WAIT
        ),
        "条件没有加入"
    );
    let chip = b.eval("document.querySelector('#s-conds .chip').innerText");
    query_recon(&mut b, "default/app");
    let n = requests_where(&mut b, is_search).len();
    b.click_sel(&format!(
        "#r-segments .seg-row[data-start='{}'] button[data-jump=search]",
        w[1]
    ));
    assert!(b.wait_until(
        "[...document.querySelectorAll('main > section')].filter(s => !s.hidden)[0].id === 'search'",
        WAIT
    ));
    assert_eq!(b.value("s-stream"), "app");
    assert_eq!(
        b.eval("[...document.querySelectorAll('#s-conds .chip')].map(c => c.innerText)"),
        json!([chip]),
        "原有的条件变了"
    );
    // 不经别的操作就发出一个检索请求，时间范围是这一段
    let r = wait_requests(&mut b, n + 1, is_search).pop().unwrap();
    assert_eq!(range_of(&r), (w[1], w[3] + MINUTE_US));
    assert!(sql_of(&r).contains("\"app\""), "{}", sql_of(&r));
    assert!(b.wait_finished(&r, WAIT));
    assert_eq!(requests_where(&mut b, is_search).len(), n + 1);
    // 检索屏的时间范围：W1 的起点至 W3 的终点（时间范围弹层的起止框里是这两个时刻）
    open_search_absolute(&mut b);
    for (id, us) in [("s-range-start", w[1]), ("s-range-end", w[3] + MINUTE_US)] {
        let v = b.value(id);
        assert!(v.starts_with(&utc_text(us)[..16]), "{id}：{v}");
    }
    close_search_range(&mut b);
}

#[test]
fn ui_gov_recon_legend() {
    let (_fx, s) = start(&[]);
    // 摄取到达的那一分钟所在的日期（在摄取之前取：测试跨零点时「今天」已经是下一天）
    let today = utc_day(now_us());
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    wait_counted(&s, "default/app");
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "recon");
    assert!(!b.exists("#r-legend"), "查询之前就有「判定的含义」入口");
    recon_after(&mut b, |b| recon_dataset(b, "default/app"));
    assert_eq!(
        b.eval("document.getElementById('r-legend').getAttribute('aria-label')"),
        json!("判定的含义")
    );
    assert!(!b.exists("#r-legend-panel"));
    let n = data_requests(&mut b).len();
    b.click("r-legend");
    assert!(b.wait_until("document.getElementById('r-legend-panel') !== null", WAIT));
    let text = b.text("r-legend-panel");
    for word in ["待定", "一致", "缺失", "重复", "上报中断", "不可判定"] {
        assert!(text.contains(word), "面板没有「{word}」：{text}");
    }
    let names =
        b.eval("[...document.querySelectorAll('#r-legend-panel dt')].map(x => x.dataset.verdict)");
    assert_eq!(names.as_array().unwrap().len(), 6, "{names}");
    let notes = b.eval(
        "[...document.querySelectorAll('#r-legend-panel .legend__note')].map(p => \
         [p.querySelector('sup').innerText.trim(), p.querySelector('span').innerText.trim()])",
    );
    let notes: Vec<(String, String)> = serde_json::from_value(notes).unwrap();
    assert_eq!(notes.len(), 2, "{notes:?}");
    assert_eq!([notes[0].1.as_str(), notes[1].1.as_str()], NOTES);
    assert_ne!(notes[0].0, notes[1].0, "两条说明的记号相同");
    assert!(notes.iter().all(|n| !n.0.is_empty()), "{notes:?}");
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(data_requests(&mut b).len(), n, "打开面板发出了请求");
    b.eval("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape', bubbles: true}))");
    assert!(
        b.wait_until("document.getElementById('r-legend-panel') === null", WAIT),
        "按 Escape 后面板没有关闭"
    );
    // 逐分钟明细的两个列头带与所对应那条说明相同的记号
    assert_eq!(recon_open_day(&mut b, &today), "ok");
    let marks = b.eval(&format!(
        "['durable', 'verdict'].map(k => document.querySelector({} + ' table.minutes th[data-k=' + k + '] sup').innerText.trim())",
        json!(recon_day_sub(&today))
    ));
    assert_eq!(marks, json!([notes[0].0, notes[1].0]));
}

#[test]
fn ui_gov_recon_subrequest_fail() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    wait_counted(&s, "default/app");
    let mut b = open_in(&s, "UTC", |b| {
        b.answer_where(
            |r| r.method == "POST" && sql_of(r).contains("verdict IN"),
            503,
            &[("Content-Type", "application/json")],
            &json!({"code": 503, "reason": "unavailable", "message": "injected unavailable"})
                .to_string(),
        );
    });
    query_recon(&mut b, "default/app");
    let (lead, total, _) = recon_summary(&mut b);
    assert_eq!(lead, None, "需留意请求失败却写了段数");
    assert_ne!(total, "0");
    assert!(!b.text("r-summary").contains("段需要留意"));
    assert_eq!(
        b.eval("document.querySelectorAll('#r-band rect').length > 0"),
        json!(true),
        "没有时间带"
    );
    assert!(!recon_days(&mut b).is_empty(), "没有逐日表");
    assert!(!b.exists("#r-segments"));
    let text = b.text("r-segments-error");
    assert!(
        text.contains("暂时无法读取数据（对象存储不可访问或服务正在停止）"),
        "{text}"
    );
    // 出错文字在汇总之下、逐日表之上
    assert_eq!(
        b.eval(
            "(() => { const e = document.getElementById('r-segments-error'); const f = Node.DOCUMENT_POSITION_FOLLOWING; \
             return !!(document.getElementById('r-summary').compareDocumentPosition(e) & f) \
               && !!(e.compareDocumentPosition(document.getElementById('r-daily')) & f); })()"
        ),
        json!(true)
    );
}

// ---------------------------------------------------------------------------
// shared 一组里只在对账屏上验的
// ---------------------------------------------------------------------------

/// 场景「六种判定的文字」。点开一天的明细请求不取判定为一致的时间窗（RECON-DAY-DETAIL），明细里需留意的在前：这里按
/// 时间窗核对其余五种的文字，「一致」的文字取汇总与逐日表的列头。
#[test]
fn ui_gov_verdict_labels() {
    let i = Instance::start(&[GRACE_1M]);
    create_stream(&i.server, "app");
    let mut b = open_in(&i.server, "UTC", |_| {});
    let w = write_six_verdicts(&i);
    // 迟到的发送数上报：`bf` 此后一个宽限期内补发中（窗口取此前第 5 个小时，不在这六个时间窗里）
    common::missed::report(&i.server, "app", "bf", hour_ago(5), 1);
    query_recon(&mut b, "default/app");
    let day = utc_day(w[0]);
    assert_eq!(recon_open_day(&mut b, &day), "ok");
    let rows = recon_minutes(&mut b, &recon_day_sub(&day));
    let mut got: Vec<(i64, &str)> = rows
        .iter()
        .map(|r| {
            (
                r["start"].as_str().unwrap().parse().unwrap(),
                r["verdict"].as_str().unwrap(),
            )
        })
        .filter(|(start, _)| w.contains(start))
        .collect();
    got.sort_unstable();
    assert_eq!(
        got,
        [
            (w[0], "待定"),
            (w[2], "缺失"),
            (w[3], "重复"),
            (w[4], "上报中断"),
            (w[5], "不可判定")
        ]
    );
    // 明细里需留意的在前
    let order: Vec<&str> = rows
        .iter()
        .map(|r| r["verdict"].as_str().unwrap())
        .collect();
    let last_attention = order
        .iter()
        .rposition(|v| ["缺失", "重复", "上报中断"].contains(v));
    let first_other = order.iter().position(|v| ["待定", "不可判定"].contains(v));
    assert!(last_attention < first_other, "{order:?}");
    // 「一致」
    let consistent = b.eval(
        "document.querySelector('#r-summary .summary__count[data-k=consistent]').innerText.trim()",
    );
    assert_eq!(consistent, json!("一致 1"));
    let head = b.eval(
        "[...document.querySelector('#r-daily table').tHead.rows[1].cells].map(c => c.innerText.trim()).filter(t => t !== '')",
    );
    let head: Vec<String> = serde_json::from_value(head).unwrap();
    assert_eq!(
        head[1..7],
        ["缺失", "重复", "上报中断", "一致", "待定", "不可判定"],
        "{head:?}"
    );
}

#[test]
fn ui_gov_time_columns_timezone() {
    let i = Instance::start(&[GRACE_1M]);
    create_stream(&i.server, "app");
    write_counters(&i.fx, "app", T1016_0800, &[fw_entry(T1016_0800, 5, 3)]);
    i.wait_accepting(PAST_GRACE);
    assert_eq!(
        common::missed::verdict_of(&i.server, "app", T1016_0800),
        "missing"
    );
    let mut b = open_in(&i.server, "Asia/Shanghai", |_| {});
    query_recon_range(
        &mut b,
        "default/app",
        "2026-10-16 16:00",
        "2026-10-16 16:05",
    );
    let segs = recon_segments(&mut b);
    assert_eq!(segs.len(), 1, "{segs:?}");
    recon_open_segment(&mut b, &T1016_0800.to_string());
    let rows = recon_minutes(&mut b, &segment_sub(T1016_0800));
    assert_eq!(rows.len(), 1, "{rows:?}");
    let shown = rows[0]["window"].as_str().unwrap();
    assert!(shown.contains("10-16 16:00"), "{shown}");
    let full = rows[0]["full"].as_str().unwrap();
    assert!(full.starts_with("2026-10-16 16:00:00.000000"), "{full}");
    let (_, head) = recon_minutes_header(&mut b, &segment_sub(T1016_0800));
    assert!(head[0].contains("Asia/Shanghai"), "{head:?}");
}

/// 一行 `_reconciliation`（台架改答用）。
fn recon_hit(w: i64, verdict: &str, ts_sent: u64, ts_durable: u64) -> Value {
    json!({"dataset": "default/app", "window_start": w, "window_end": w + MINUTE_US, "verdict": verdict,
           "sent": ts_sent, "sent_sources": 1, "received": ts_durable, "durable": ts_durable,
           "gap_sent_received": 0, "gap_received_durable": 0, "ts_sent": ts_sent, "ts_durable": ts_durable})
}

/// 台架改答用的应答体：`hits` 为 `rows`。
fn hits_body(rows: &[Value]) -> String {
    json!({"took": 1, "hits": rows, "total": rows.len(), "from": 0, "size": 10000,
           "scan_files": 0, "scan_bytes": 0, "scan_records": 0})
    .to_string()
}

#[test]
fn ui_gov_number_format() {
    let (_fx, s) = start(&[]);
    let mut b = open_ledger_answering(
        &s,
        &[ledger_row(
            "app",
            json!({"record_count": 1_234_567, "size_bytes": 1_288_490_189u64}),
        )],
    );
    assert_eq!(ledger_cell(&mut b, "app", "record_count"), "1,234,567");
    assert_eq!(ledger_cell(&mut b, "app", "size_bytes"), "1.2 GiB");
    let titles = b.eval(&format!(
        "['record_count', 'size_bytes'].map(k => document.querySelector({} + ' td[data-k=' + k + '] [title]').title)",
        json!(ledger_row_sel("app"))
    ));
    assert_eq!(titles, json!(["1234567", "1288490189"]));

    // 对账屏：时间窗 W 的 ts_sent 为 1200、ts_durable 为 1188（台架改答汇总请求与需留意请求）
    let w = hour_ago(3);
    let json_type = [("Content-Type", "application/json")];
    b.answer_where(
        is_recon_summary,
        200,
        &json_type,
        &hits_body(&[json!({"t": w, "verdict": "missing", "n": 1, "should": 1200, "have": 1188})]),
    );
    b.answer_where(
        is_recon_attention,
        200,
        &json_type,
        &hits_body(&[recon_hit(w, "missing", 1200, 1188)]),
    );
    query_recon(&mut b, "default/app");
    recon_open_segment(&mut b, &w.to_string());
    let rows = recon_minutes(&mut b, &segment_sub(w));
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(
        (
            &rows[0]["ts_sent"],
            &rows[0]["ts_durable"],
            &rows[0]["diff"]
        ),
        (&json!("1,200"), &json!("1,188"), &json!("−12"))
    );
    let seg = segment_at(&mut b, w);
    assert_eq!(
        (&seg["should"], &seg["have"], &seg["diff"]),
        (&json!("1,200"), &json!("1,188"), &json!("−12"))
    );
    // 悬停可见原始的数
    let raw = b.eval(&format!(
        "['ts_sent', 'ts_durable'].map(k => document.querySelector({} + ' td[data-k=' + k + '] [title]').title)",
        json!(segment_sub(w))
    ));
    assert_eq!(raw, json!(["1200", "1188"]));
}

// ---------------------------------------------------------------------------
// 通用断言（不绑场景，common::ui）：对账屏的焦点可见、按钮有名字、弹层 Esc 可关、三个宽度不横向滚动
// ---------------------------------------------------------------------------

#[test]
fn ui_governance_common_recon() {
    let (_fx, s) = start(&[]);
    ingest_ok(&s, "app", r#"[{"a":1}]"#);
    wait_counted(&s, "default/app");
    let mut b = open_in(&s, "UTC", |_| {});
    screen(&mut b, "recon");
    recon_after(&mut b, |b| recon_dataset(b, "default/app"));
    assert!(b.wait_until("document.getElementById('r-legend') !== null", WAIT));
    assert_buttons_named(&mut b);
    assert!(assert_icon_buttons_tipped(&mut b) > 5);
    assert!(assert_focus_visible(&mut b) > 10);
    assert_popover_escape(&mut b, "help", &["help"]);
    assert_popover_escape(&mut b, "help", &["help", "help-about"]);
    assert_popover_escape(&mut b, "r-range-custom", &["r-range-custom"]);
    // 浮层不透明：「判定的含义」与数据集候选
    for (open, sel) in [
        ("r-legend", ".pop"),
        ("r-dataset-toggle", ".dataset-input__menu"),
    ] {
        b.click(open);
        assert!(
            b.wait_until(
                &format!("document.querySelector({}) !== null", json!(sel)),
                WAIT
            ),
            "{open} 没有打开 {sel}"
        );
        assert_opaque(&mut b, sel);
        b.click(open);
        assert!(
            b.wait_until(
                &format!("document.querySelector({}) === null", json!(sel)),
                WAIT
            ),
            "再点 {open} 没有关上 {sel}"
        );
    }
    assert_popover_escape(&mut b, "r-legend", &["r-legend"]);
    // 查询栏里没有为已用秒数与「取消」常留的空位
    assert_bar_no_blank(&mut b, "#recon > .bar");
    assert_no_page_scroll_x(&mut b);
}
