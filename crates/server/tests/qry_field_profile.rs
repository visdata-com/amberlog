//! REQ-AMB-QRY-FIELD-PROFILE 的系统测试：以子进程启动已构建的 `amberlog`，经 `_json` 摄取、经 `_search` 查询系统表
//! `_field_profile`。对象存储用 `file://` 临时目录；「对象存储停止」用 MinIO 台架加本进程里的 TCP 转发（见 `common::s3`）。
//!
//! 「已提交一个数据文件」的做法：以 `flush.interval` 为 `1s` 启动，一个摄取请求的记录成为一代、写成一批数据文件，等当前
//! 快照的记录数到位。断言只依赖各文件合计的条数与取值，不依赖热层文件有没有被合并。

mod common;
mod qry_common;

use std::time::{Duration, Instant};

use common::api::{FLUSH_1H, now_us};
use common::authz::{self, ServiceToken, token_entry};
use common::s3::S3Instance;
use common::store::{Ds, FLUSH_1S, HOUR, bucket_label, hour_of, stop};
use common::{Fixture, Resp, Server};
use qry_common::{hits, query};
use serde_json::{Value, json};

const MINUTE: i64 = 60_000_000;
const APP: &str = "SELECT * FROM _field_profile WHERE dataset = 'default/app'";

/// 以 `flush.interval` 为 `1s` 启动。
fn start() -> (Fixture, Server) {
    let f = Fixture::new();
    let s = f.start(&[FLUSH_1S]);
    (f, s)
}

/// 最近 1 小时：`[此刻 − 1 小时, 此刻]`（上界取此刻之后 1 微秒，范围左闭右开）。
fn last_hour() -> (i64, i64) {
    let now = now_us();
    (now - HOUR, now + 1)
}

/// 给各条记录补上 `_timestamp`：自 `first` 起每条加 1 微秒。
fn stamped(first: i64, records: Vec<Value>) -> Value {
    Value::Array(
        records
            .into_iter()
            .enumerate()
            .map(|(i, mut r)| {
                r["_timestamp"] = json!(first + i as i64);
                r
            })
            .collect(),
    )
}

/// 摄取 `records`（`_timestamp` 自此刻前 10 秒起），等当前快照的记录数达到 `total`：这些记录已写成数据文件。
fn commit_recent(f: &Fixture, s: &Server, records: Vec<Value>, total: u64) {
    s.ingest_ok("app", &stamped(now_us() - 10_000_000, records));
    f.dataset("app")
        .wait_records(total, Duration::from_secs(30));
}

/// 以查询范围 `range` 提交 `sql`。
fn search(s: &Server, sql: &str, range: (i64, i64)) -> Resp {
    s.search(&query(sql, range, &json!({})))
}

/// 同 [`search`]，断言 200，返回响应体。
fn ok(s: &Server, sql: &str, range: (i64, i64)) -> Value {
    let r = search(s, sql, range);
    assert_eq!(r.status, 200, "{sql}：{}", r.text());
    r.json()
}

/// `default/app` 中字段 `field` 的那一行（断言恰有一行）。
fn row(s: &Server, field: &str, range: (i64, i64)) -> Value {
    let sql = format!("{APP} AND field = '{field}'");
    let h = hits(&ok(s, &sql, range));
    assert_eq!(h.len(), 1, "{sql}：{h:?}");
    h[0].clone()
}

/// `rows` 中 `field` 为 `field` 的那一行。
fn by_field<'a>(rows: &'a [Value], field: &str) -> &'a Value {
    rows.iter()
        .find(|r| r["field"] == field)
        .unwrap_or_else(|| panic!("没有 {field} 一行：{rows:?}"))
}

fn has_key(row: &Value, key: &str) -> bool {
    row.as_object().unwrap().contains_key(key)
}

/// 10 条记录：都带 `level`（`info` 与 `error` 两种），其中 4 条带各不相同的 `user`；`extra` 的各键加在每条上。
fn ten_records(extra: &Value) -> Vec<Value> {
    (0..10)
        .map(|i| {
            let mut r = json!({"level": if i % 2 == 0 { "info" } else { "error" }});
            if i < 4 {
                r["user"] = json!(format!("u{i}"));
            }
            for (k, v) in extra.as_object().unwrap() {
                r[k] = v.clone();
            }
            r
        })
        .collect()
}

// ---------------------------------------------------------------------------
// table — 表、列与行
// ---------------------------------------------------------------------------

#[test]
fn field_profile_row_per_field() {
    let f = Fixture::new();
    let s = f.start(&[
        FLUSH_1S,
        ("auth.enabled", Some("false")),
        ("auth.token", None),
    ]);
    commit_recent(&f, &s, ten_records(&json!({})), 10);
    let body = ok(&s, APP, last_hour());
    let rows = hits(&body);
    assert_eq!(rows.len(), 2, "{rows:?}");
    let (level, user) = (by_field(&rows, "level"), by_field(&rows, "user"));
    for r in [level, user] {
        assert_eq!(r["dataset"], "default/app", "{r}");
        assert_eq!(r["type"], "Utf8", "{r}");
        assert_eq!(r["record_count"], 10, "{r}");
        assert_eq!(r["uncovered_record_count"], 0, "{r}");
        assert_eq!(r["cardinality"], "many", "{r}");
        assert!(!has_key(r, "single_value"), "{r}");
    }
    assert_eq!(level["value_count"], 10);
    assert_eq!(user["value_count"], 4);
    for k in ["scan_records", "scan_files", "scan_bytes"] {
        assert_eq!(body[k], 0, "{k}");
    }
}

#[test]
fn field_profile_requires_named_dataset() {
    let (f, s) = start();
    commit_recent(&f, &s, vec![json!({"level": "info"})], 1);
    for sql in [
        "SELECT * FROM _field_profile",
        "SELECT * FROM _field_profile WHERE field = 'level'",
        "SELECT * FROM _field_profile WHERE dataset = 'default/app' OR field = 'level'",
    ] {
        search(&s, sql, last_hour()).assert_envelope(400, "sql_unsupported");
    }
    // 报告位置在按表的列集合绑定之前：同时引用不存在的列，仍报 `sql_unsupported`
    search(&s, "SELECT nosuch FROM _field_profile", last_hour())
        .assert_envelope(400, "sql_unsupported");
    search(
        &s,
        "SELECT nosuch FROM _field_profile WHERE dataset = 'default/app'",
        last_hour(),
    )
    .assert_envelope(400, "unknown_column");
}

#[test]
fn field_profile_unknown_dataset_empty() {
    let (_f, s) = start();
    let body = ok(
        &s,
        "SELECT * FROM _field_profile WHERE dataset = 'default/nope'",
        last_hour(),
    );
    assert_eq!(body["hits"], json!([]));
    assert_eq!(body["total"], 0);
}

/// 此刻前第 5 小时所在小时桶里的时间戳。
fn five_hours_ago() -> i64 {
    hour_of(now_us()) - 5 * HOUR + MINUTE
}

#[test]
fn field_profile_field_without_values() {
    let (f, s) = start();
    s.ingest_ok(
        "app",
        &stamped(
            five_hours_ago(),
            vec![json!({"legacy": "x", "level": "info"}); 3],
        ),
    );
    f.dataset("app").wait_records(3, Duration::from_secs(30));
    commit_recent(&f, &s, vec![json!({"level": "info"}); 4], 7);
    let r = row(&s, "legacy", last_hour());
    assert_eq!(r["value_count"], 0, "{r}");
    assert_eq!(r["cardinality"], "none", "{r}");
    assert!(!has_key(&r, "single_value"), "{r}");
    assert_eq!(r["record_count"], 4, "{r}");
}

#[test]
fn field_profile_visible_to_querier_only() {
    let fx = Fixture::new();
    let (jia, yi) = (ServiceToken::generate(), ServiceToken::generate());
    let s = authz::start(
        &fx,
        &[
            token_entry(
                "jia",
                &jia,
                r#"[{ role = "governance_viewer", streams = ["*"] }]"#,
            ),
            token_entry("yi", &yi, r#"[{ role = "querier", streams = ["web"] }]"#),
        ],
        &[FLUSH_1S],
    );
    commit_recent(&fx, &s, vec![json!({"level": "info"}); 2], 2);
    let range = last_hour();
    let as_bearer = |bearer: &str| {
        s.request(
            "POST",
            "/api/default/_search",
            &[("Authorization", bearer)],
            query(APP, range, &json!({})).to_string().as_bytes(),
        )
    };
    for bearer in [jia.bearer(), yi.bearer()] {
        let r = as_bearer(&bearer);
        assert_eq!(r.status, 200, "{}", r.text());
        assert_eq!(r.json()["hits"], json!([]));
    }
    // 对照：管理员看得到这个数据集的行
    let r = as_bearer(common::BEARER);
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(hits(&r.json()).len(), 1, "{}", r.text());
}

#[test]
fn field_profile_default_order() {
    let (f, s) = start();
    commit_recent(&f, &s, ten_records(&json!({"Zone": "a", "app.id": 1})), 10);
    let body = ok(
        &s,
        "SELECT field FROM _field_profile WHERE dataset = 'default/app'",
        last_hour(),
    );
    assert_eq!(
        hits(&body),
        [
            json!({"field": "Zone"}),
            json!({"field": "app.id"}),
            json!({"field": "level"}),
            json!({"field": "user"}),
        ]
    );
}

// ---------------------------------------------------------------------------
// sources — 计入的记录
// ---------------------------------------------------------------------------

#[test]
fn field_profile_out_of_range_files_excluded() {
    let (f, s) = start();
    s.ingest_ok(
        "app",
        &stamped(five_hours_ago(), vec![json!({"level": "info"}); 7]),
    );
    f.dataset("app").wait_records(7, Duration::from_secs(30));
    commit_recent(&f, &s, vec![json!({"level": "warn"}); 3], 10);
    let r = row(&s, "level", last_hour());
    assert_eq!(
        (&r["record_count"], &r["value_count"]),
        (&json!(3), &json!(3))
    );
}

/// 此刻所在小时桶内、整点之后 1 分钟的时刻：同一批记录的时间戳自此排开，都落在同一个桶。
fn this_hour() -> i64 {
    hour_of(now_us()) + MINUTE
}

#[test]
fn field_profile_boundary_file_counted_whole() {
    let (f, s) = start();
    let base = this_hour();
    // 4 条在 T 之前、6 条在 T 之后，同一个请求、同一个桶：写成一个数据文件
    let t = base + 1_000_000;
    let mut records: Vec<Value> = (0..4)
        .map(|i| json!({"_timestamp": base + i, "level": "info"}))
        .collect();
    records.extend((0..6).map(|i| json!({"_timestamp": t + i, "level": "error"})));
    s.ingest_ok("app", &Value::Array(records));
    let ds = f.dataset("app");
    let snapshot = ds.wait_records(10, Duration::from_secs(30));
    assert_eq!(ds.file_entries(&snapshot).len(), 1);
    let r = row(&s, "level", (t, t + HOUR));
    assert_eq!(
        (&r["record_count"], &r["value_count"]),
        (&json!(10), &json!(10))
    );
}

#[test]
fn field_profile_memory_records_by_time() {
    let f = Fixture::new();
    let s = f.start(&[FLUSH_1H]);
    let base = this_hour();
    let t = base + 1_000_000;
    let mut records: Vec<Value> = (0..2)
        .map(|i| json!({"_timestamp": base + i, "plan": "free"}))
        .collect();
    records.extend((0..3).map(|i| json!({"_timestamp": t + i, "plan": "pro"})));
    s.ingest_ok("app", &Value::Array(records));
    let r = row(&s, "plan", (t, t + HOUR));
    assert_eq!(
        (&r["record_count"], &r["value_count"]),
        (&json!(3), &json!(3))
    );
    assert_eq!(r["cardinality"], "one", "{r}");
    assert_eq!(r["single_value"], "\"pro\"", "{r}");
    // 没有写成数据文件
    assert!(f.dataset("app").current().is_none_or(|id| {
        let ds = f.dataset("app");
        ds.file_entries(&ds.snapshot(id)).is_empty()
    }));
}

/// 入湖完成的等待上限（封口宽限 1 秒、入湖水位 2 秒，生命周期编排每几秒一轮）。
const LAKE_WAIT: Duration = Duration::from_secs(150);

/// 当前快照中 `_timestamp` 不早于 `since` 的热层数据文件的记录数之和。
fn hot_records_since(ds: &Ds, since: i64) -> u64 {
    let Some(id) = ds.current() else {
        return 0;
    };
    ds.file_entries(&ds.snapshot(id))
        .iter()
        .filter(|e| e["min_timestamp"].as_i64().unwrap() >= since)
        .map(|e| e["record_count"].as_u64().unwrap())
        .sum()
}

#[test]
fn field_profile_cold_files_uncovered() {
    let f = Fixture::new();
    let s = f.start(&[
        FLUSH_1S,
        ("lifecycle.seal_grace", Some("\"1s\"")),
        ("lifecycle.lake_watermark", Some("\"2s\"")),
    ]);
    let ds = f.dataset("app");
    // 此刻前第 3 小时的 100 条：等该桶入湖完成（桶 manifest 记下交接）
    let b = hour_of(now_us()) - 3 * HOUR;
    let cold: Vec<Value> = (0..100)
        .map(|i| json!({"_timestamp": b + 1 + i * 1_000_000, "level": "info"}))
        .collect();
    s.ingest_ok("app", &Value::Array(cold));
    ds.wait_handovers(&bucket_label(b), 1, LAKE_WAIT);

    // 最近的 20 条留在热层：避开整点前后，免得它们所在的桶在查询之前也被封口、入湖
    loop {
        let in_hour = now_us().rem_euclid(HOUR);
        if (10_000_000..HOUR - 30_000_000).contains(&in_hour) {
            break;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    let since = now_us() - 5_000_000;
    s.ingest_ok("app", &stamped(since, vec![json!({"level": "error"}); 20]));
    let deadline = Instant::now() + Duration::from_secs(30);
    while hot_records_since(&ds, since) != 20 {
        assert!(Instant::now() < deadline, "最近的 20 条未写成热层数据文件");
        std::thread::sleep(Duration::from_millis(100));
    }

    let now = now_us();
    let r = row(&s, "level", (now - 6 * HOUR, now + 1));
    assert_eq!(
        (&r["record_count"], &r["value_count"]),
        (&json!(20), &json!(20)),
        "{r}"
    );
    assert_eq!(r["uncovered_record_count"], 100, "{r}");
}

#[test]
fn field_profile_absent_column_counts_zero() {
    let (f, s) = start();
    commit_recent(&f, &s, vec![json!({"err": "boom", "level": "error"}); 6], 6);
    commit_recent(&f, &s, vec![json!({"level": "info"}); 4], 10);
    let r = row(&s, "err", last_hour());
    assert_eq!(
        (&r["record_count"], &r["value_count"]),
        (&json!(10), &json!(6))
    );
}

// ---------------------------------------------------------------------------
// cardinality — 取值情况
// ---------------------------------------------------------------------------

#[test]
fn field_profile_one_and_many() {
    let (f, s) = start();
    commit_recent(
        &f,
        &s,
        vec![json!({"provider": "aws", "region": "cn"}); 3],
        3,
    );
    commit_recent(
        &f,
        &s,
        vec![json!({"provider": "aws", "region": "us"}); 3],
        6,
    );
    let rows = hits(&ok(
        &s,
        "SELECT field, cardinality, single_value FROM _field_profile WHERE dataset = 'default/app'",
        last_hour(),
    ));
    assert_eq!(
        by_field(&rows, "provider"),
        &json!({"field": "provider", "cardinality": "one", "single_value": "\"aws\""})
    );
    assert_eq!(
        by_field(&rows, "region"),
        &json!({"field": "region", "cardinality": "many"})
    );
}

#[test]
fn field_profile_long_text_unknown() {
    let (f, s) = start();
    let body = "x".repeat(300);
    commit_recent(&f, &s, vec![json!({"body": body}); 5], 5);
    let r = row(&s, "body", last_hour());
    assert_eq!(r["value_count"], 5, "{r}");
    assert_eq!(r["cardinality"], "unknown", "{r}");
    assert!(!has_key(&r, "single_value"), "{r}");
}

#[test]
fn field_profile_single_value_json_text() {
    let (f, s) = start();
    commit_recent(
        &f,
        &s,
        vec![json!({"code": 3, "ok": true, "note": "a\"b"}); 4],
        4,
    );
    let rows = hits(&ok(
        &s,
        "SELECT field, single_value FROM _field_profile WHERE dataset = 'default/app'",
        last_hour(),
    ));
    assert_eq!(by_field(&rows, "code")["single_value"], "3");
    assert_eq!(by_field(&rows, "ok")["single_value"], "true");
    assert_eq!(by_field(&rows, "note")["single_value"], r#""a\"b""#);
}

#[test]
fn field_profile_file_and_memory_differ() {
    let f = Fixture::new();
    let mut s = f.start(&[FLUSH_1S]);
    commit_recent(&f, &s, vec![json!({"plan": "pro"}); 3], 3);
    stop(&mut s);
    // 重启后不再 flush：此后摄取的记录对查询可见而留在内存里
    let s = f.start(&[FLUSH_1H]);
    s.ingest_ok(
        "app",
        &stamped(now_us() - 1_000_000, vec![json!({"plan": "free"})]),
    );
    let ds = f.dataset("app");
    assert_eq!(ds.head()["summary"]["record_count"], 3);
    let r = row(&s, "plan", last_hour());
    assert_eq!(r["cardinality"], "many", "{r}");
    assert_eq!(
        (&r["record_count"], &r["value_count"]),
        (&json!(4), &json!(4))
    );
    assert!(!has_key(&r, "single_value"), "{r}");
}

// ---------------------------------------------------------------------------
// cost — 代价与出错
// ---------------------------------------------------------------------------

#[test]
fn field_profile_no_data_file_reads() {
    let (f, s) = start();
    commit_recent(&f, &s, ten_records(&json!({})), 10);
    let ds = f.dataset("app");
    let files = ds.file_entries(&ds.head());
    assert!(!files.is_empty());
    for e in &files {
        ds.remove(e["path"].as_str().unwrap());
    }
    let range = last_hour();
    let rows = hits(&ok(&s, APP, range));
    assert_eq!(rows.len(), 2, "{rows:?}");
    for r in &rows {
        assert_eq!(r["record_count"], 10, "{r}");
    }
    // 对照：数据文件确实读不出了，要读它的检索作答不了
    let r = search(&s, "SELECT * FROM app", range);
    assert_ne!(r.status, 200, "{}", r.text());
}

#[test]
fn field_profile_unavailable() {
    let inst = S3Instance::new();
    let s = inst.start(&[FLUSH_1S]);
    s.ingest_ok(
        "app",
        &stamped(now_us() - 10_000_000, vec![json!({"level": "info"}); 2]),
    );
    inst.wait_committed("app", 2);
    inst.relay.stop();
    search(&s, APP, last_hour()).assert_envelope(503, "unavailable");
}
