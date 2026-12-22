//! 系统表 `_field_profile`（REQ-AMB-QRY-FIELD-PROFILE）在 query 这一层的测试：快照链、可见集与冷层读取都用替身，
//! 数据文件的替身记下读过的路径（作答不得读任何数据文件）。块场景由 `crates/server/tests/qry_field_profile.rs` 的系统
//! 测试验证；这里另核对块场景没有覆盖到的来源组合：没有合规列统计的热层文件、处于交接窗口的冷层提交、已绑定的代、
//! 各类型的取值比较。

use amberlog_storage::registry::Persistence;

use super::cold::{B0, LAKE_H, SeqCold, cold_file, lake, table};
use super::*;
use crate::testing::ScopedViewer;
use crate::viewer::Viewer;

const APP: &str = "SELECT * FROM _field_profile WHERE dataset = 'default/app'";
const HOUR: i64 = 3_600_000_000;

impl Fx {
    /// 存在的 stream（登记进数据集目录），列为 `cols`。
    fn existing(&mut self, name: &str, cols: &[(&str, ColumnType)]) {
        self.stream(name, cols);
        self.engine
            .governance
            .registry
            .record(&ds(name), Persistence::Stored);
    }

    async fn profile_as(
        &self,
        viewer: &dyn Viewer,
        sql: &str,
        (start, end): (i64, i64),
    ) -> Result<Value, Reason> {
        let body = json!({"query": {"sql": sql, "start_time": start, "end_time": end}});
        self.engine
            .search("default", body.to_string().as_bytes(), viewer)
            .await
            .map(|r| r.to_json())
            .map_err(|e| e.reason)
    }

    /// 以系统身份、查询范围 `range` 提交 `sql`，返回 `hits`。
    async fn profile(&self, sql: &str, range: (i64, i64)) -> Vec<Value> {
        match self.profile_as(&crate::viewer::System, sql, range).await {
            Ok(v) => hits(&v).clone(),
            Err(r) => panic!("{sql}: {r:?}"),
        }
    }
}

/// 带列统计的 `files` 条目。
fn stats_entry(path: &str, (min, max): (i64, i64), records: usize, stats: Value) -> FileEntry {
    FileEntry {
        column_stats: Some(stats),
        ..file_entry(path, min, max, records)
    }
}

fn by_field<'a>(rows: &'a [Value], field: &str) -> &'a Value {
    rows.iter()
        .find(|r| r["field"] == field)
        .unwrap_or_else(|| panic!("没有 {field} 一行：{rows:?}"))
}

/// `(value_count, cardinality, single_value)`；`single_value` 为 NULL（hit 不写该键）记作 `None`。
fn verdict(row: &Value) -> (i64, &str, Option<&str>) {
    (
        row["value_count"].as_i64().unwrap(),
        row["cardinality"].as_str().unwrap(),
        row.get("single_value").map(|v| v.as_str().unwrap()),
    )
}

/// TABLE、ROWS、ORDER、RECORD-COUNT、VALUE-COUNT、CARDINALITY、SINGLE-VALUE：两个有统计的文件合起来的各列取值。
#[tokio::test]
async fn rows_from_file_statistics() {
    let mut fx = Fx::new();
    fx.existing(
        "app",
        &[
            ("level", S),
            ("code", I),
            ("ratio", F),
            ("ok", B),
            ("body", S),
            ("gone", S),
        ],
    );
    fx.commit_entries(
        "app",
        3,
        vec![
            stats_entry(
                "data/f1.parquet",
                (100, 200),
                10,
                json!({
                    "level": {"null_count": 0, "min": "a", "max": "b"},
                    "code": {"null_count": 4, "min": 3, "max": 3},
                    "ratio": {"null_count": 0, "min": 0.0, "max": 0.0},
                    "ok": {"null_count": 0, "min": true, "max": true},
                    "body": {"null_count": 0, "min": null, "max": null},
                }),
            ),
            stats_entry(
                "data/f2.parquet",
                (300, 400),
                5,
                json!({
                    "level": {"null_count": 5, "min": null, "max": null},
                    "code": {"null_count": 0, "min": 3, "max": 3},
                    "ok": {"null_count": 0, "min": true, "max": true},
                }),
            ),
        ],
    );
    let rows = fx.profile(APP, (0, END)).await;
    let fields: Vec<&str> = rows.iter().map(|r| r["field"].as_str().unwrap()).collect();
    assert_eq!(fields, ["body", "code", "gone", "level", "ok", "ratio"]);
    for r in &rows {
        assert_eq!(r["dataset"], "default/app");
        assert_eq!(r["record_count"], 15, "{r}");
        assert_eq!(r["uncovered_record_count"], 0, "{r}");
    }
    let types: Vec<&str> = rows.iter().map(|r| r["type"].as_str().unwrap()).collect();
    assert_eq!(
        types,
        ["Utf8", "Int64", "Utf8", "Utf8", "Boolean", "Float64"]
    );
    assert_eq!(verdict(by_field(&rows, "level")), (10, "many", None));
    assert_eq!(verdict(by_field(&rows, "code")), (11, "one", Some("3")));
    assert_eq!(verdict(by_field(&rows, "ratio")), (10, "one", Some("0.0")));
    assert_eq!(verdict(by_field(&rows, "ok")), (15, "one", Some("true")));
    assert_eq!(verdict(by_field(&rows, "body")), (10, "unknown", None));
    assert_eq!(verdict(by_field(&rows, "gone")), (0, "none", None));
    assert!(fx.files.reads().is_empty(), "不读数据文件");

    // 表的其余部分走系统表的通则：WHERE、聚合、ORDER BY 接缺省排序、扫描统计为 0
    let body = fx
        .profile_as(
            &crate::viewer::System,
            "SELECT cardinality, count(*) AS n FROM _field_profile WHERE dataset = 'default/app' \
             GROUP BY cardinality ORDER BY cardinality",
            (0, END),
        )
        .await
        .unwrap();
    assert_eq!(
        hits(&body),
        &[
            json!({"cardinality": "many", "n": 1}),
            json!({"cardinality": "none", "n": 1}),
            json!({"cardinality": "one", "n": 3}),
            json!({"cardinality": "unknown", "n": 1}),
        ]
    );
    assert_eq!(
        (
            &body["scan_records"],
            &body["scan_files"],
            &body["scan_bytes"]
        ),
        (&json!(0), &json!(0), &json!(0))
    );
    let rows = fx
        .profile(
            "SELECT field FROM _field_profile WHERE dataset = 'default/app' ORDER BY cardinality DESC",
            (0, END),
        )
        .await;
    assert_eq!(
        col(&json!({"hits": rows}), "field")[..2],
        [json!("body"), json!("code")]
    );
}

/// TERM-SOURCES：时间区间与查询范围不相交的文件不计入；跨在范围边上的整个计入。
#[tokio::test]
async fn files_count_whole_or_not_at_all() {
    let mut fx = Fx::new();
    fx.existing("app", &[("level", S)]);
    let level = |n: u64| json!({"level": {"null_count": n, "min": "a", "max": "a"}});
    fx.commit_entries(
        "app",
        3,
        vec![
            stats_entry("data/before.parquet", (0, 99), 7, level(0)),
            stats_entry("data/edge.parquet", (50, 150), 10, level(1)),
            stats_entry("data/after.parquet", (200, 300), 4, level(0)),
        ],
    );
    let row = |rows: Vec<Value>| {
        let r = by_field(&rows, "level").clone();
        (
            r["record_count"].as_i64().unwrap(),
            r["value_count"].as_i64().unwrap(),
        )
    };
    assert_eq!(row(fx.profile(APP, (100, 200)).await), (10, 9));
    assert_eq!(row(fx.profile(APP, (100, 201)).await), (14, 13));
    assert_eq!(row(fx.profile(APP, (0, END)).await), (21, 20));
    assert_eq!(row(fx.profile(APP, (301, END)).await), (0, 0));
}

/// CARDINALITY、CONSERVATIVE：各单值来源的取值不全相同即 `many`，不论来源是文件还是内存；Float64 的 `-0.0` 与 `0.0`
/// 视为相同。
#[tokio::test]
async fn single_sources_must_agree() {
    let mut fx = Fx::new();
    fx.existing(
        "app",
        &[
            ("code", I),
            ("ok", B),
            ("ratio", F),
            ("plan", S),
            ("zone", S),
        ],
    );
    fx.commit_entries(
        "app",
        3,
        vec![
            stats_entry(
                "data/f1.parquet",
                (100, 200),
                2,
                json!({
                    "code": {"null_count": 0, "min": 3, "max": 3},
                    "ok": {"null_count": 0, "min": true, "max": true},
                    "ratio": {"null_count": 0, "min": 0.0, "max": 0.0},
                    "plan": {"null_count": 0, "min": "pro", "max": "pro"},
                    "zone": {"null_count": 0, "min": "a", "max": "a"},
                }),
            ),
            stats_entry(
                "data/f2.parquet",
                (300, 400),
                2,
                json!({
                    "code": {"null_count": 0, "min": 4, "max": 4},
                    "ok": {"null_count": 0, "min": true, "max": true},
                    "zone": {"null_count": 1, "min": "a", "max": "a"},
                }),
            ),
        ],
    );
    fx.memtable_rows(
        "app",
        &[
            (500, json!({"ok": false, "ratio": -0.0, "plan": "pro"})),
            (501, json!({"ratio": 0.0, "plan": "pro"})),
        ],
    );
    let rows = fx.profile(APP, (0, END)).await;
    assert_eq!(rows[0]["record_count"], 6);
    assert_eq!(verdict(by_field(&rows, "code")), (4, "many", None));
    assert_eq!(verdict(by_field(&rows, "ok")), (5, "many", None));
    assert_eq!(verdict(by_field(&rows, "ratio")), (4, "one", Some("0.0")));
    assert_eq!(
        verdict(by_field(&rows, "plan")),
        (4, "one", Some("\"pro\""))
    );
    assert_eq!(verdict(by_field(&rows, "zone")), (3, "one", Some("\"a\"")));
}

/// TERM-SOURCES、RECORD-COUNT：内存记录逐条按 `_timestamp` 落在查询范围内计入；已绑定到不大于当前快照号的代不参与
/// （它的记录已在数据文件里，不重复计入）。
#[tokio::test]
async fn memory_records_count_by_timestamp() {
    let mut fx = Fx::new();
    fx.existing("app", &[("plan", S), ("n", I)]);
    fx.commit_entries(
        "app",
        3,
        vec![stats_entry(
            "data/f1.parquet",
            (10, 20),
            2,
            json!({"plan": {"null_count": 0, "min": "pro", "max": "pro"}}),
        )],
    );
    // 已提交的代：绑定号 3 不大于当前快照号 3
    let flushed = batch(
        &fx.columns["app"],
        &[(10, json!({"plan": "pro"})), (20, json!({"plan": "pro"}))],
    );
    let g = fx.memtable.push_generation(&ds("app"), vec![flushed]);
    fx.memtable.bind(&ds("app"), g, SnapshotId(3));
    fx.memtable_rows(
        "app",
        &[
            (98, json!({"plan": "free", "n": 1})),
            (99, json!({"plan": "free"})),
            (100, json!({"plan": "pro", "n": 7})),
            (150, json!({"plan": "pro", "n": 7})),
            (199, json!({"plan": "pro"})),
            (200, json!({"plan": "free", "n": 8})),
        ],
    );
    let rows = fx.profile(APP, (100, 200)).await;
    assert_eq!(rows[0]["record_count"], 3);
    assert_eq!(
        verdict(by_field(&rows, "plan")),
        (3, "one", Some("\"pro\""))
    );
    assert_eq!(verdict(by_field(&rows, "n")), (2, "one", Some("7")));
    // 范围放开：文件 2 条加内存 6 条
    let rows = fx.profile(APP, (0, END)).await;
    assert_eq!(rows[0]["record_count"], 8);
    assert_eq!(verdict(by_field(&rows, "plan")), (8, "many", None));
    assert_eq!(verdict(by_field(&rows, "n")), (4, "many", None));
}

/// 尚无快照的数据集只以内存记录作答，不读对象存储上的清单。
#[tokio::test]
async fn dataset_without_snapshot_answers_from_memory() {
    let mut fx = Fx::new();
    fx.existing("app", &[("plan", S)]);
    fx.memtable_rows("app", &[(5, json!({"plan": "pro"})), (6, json!({}))]);
    let rows = fx.profile(APP, (0, END)).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["record_count"], 2);
    assert_eq!(rows[0]["uncovered_record_count"], 0);
    assert_eq!(verdict(&rows[0]), (1, "one", Some("\"pro\"")));
}

/// UNCOVERED、TERM-SOURCES、NO-DATA-FILES：没有合规列统计的热层文件与冷层文件只计进 `uncovered_record_count`；处于交接
/// 窗口的冷层提交新增的文件不在范围内的数据文件之列（同一段数据此时由热层文件计入，不两层各计一次）；查询范围以外的
/// 冷层文件不计。
#[tokio::test]
async fn files_without_statistics_and_cold_files_are_uncovered() {
    let mut fx = Fx::new();
    fx.existing("app", &[("level", S)]);
    // 桶 B0：h1 是入湖输入（`added_in` 不大于 H，交接尚未完成），h2、h3 是迟到的文件
    let mut h1 = stats_entry(
        "data/h1.parquet",
        (10, 20),
        2,
        json!({"level": {"null_count": 0, "min": "a", "max": "a"}}),
    );
    h1.added_in = SnapshotId(LAKE_H);
    let mut h2 = file_entry("data/h2.parquet", 30, 40, 3);
    h2.added_in = SnapshotId(LAKE_H + 1);
    // 形状不合规的 `column_stats`：视为没有列统计
    let mut h3 = stats_entry(
        "data/h3.parquet",
        (50, 60),
        4,
        json!({"level": {"null_count": "x"}}),
    );
    h3.added_in = SnapshotId(LAKE_H + 1);
    let bucket = fx.bucket("app", B0, vec![h1, h2, h3]);
    let cold_summary = ColdSummary {
        record_count: 9,
        ..ColdSummary::EMPTY
    };
    fx.put_snapshot_with("app", 9, vec![bucket], cold_summary);
    let cold = SeqCold::with_table(table(
        vec![lake(7, B0, LAKE_H), lake(8, "1970010101", LAKE_H)],
        vec![
            // 提交 7 处于交接窗口：它新增的文件与 h1 是同一段数据
            cold_file("data/_timestamp_day=1970-01-01/c7.parquet", 7, 10, 20, 2),
            cold_file(
                "data/_timestamp_day=1970-01-01/c8.parquet",
                8,
                HOUR + 10,
                HOUR + 20,
                7,
            ),
            cold_file(
                "data/_timestamp_day=1970-01-06/far.parquet",
                8,
                5 * 24 * HOUR,
                5 * 24 * HOUR + 1,
                50,
            ),
        ],
    ));
    fx.use_cold(cold.clone());
    let rows = fx.profile(APP, (0, 2 * HOUR)).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["record_count"], 2, "{rows:?}");
    assert_eq!(rows[0]["uncovered_record_count"], 3 + 4 + 7, "{rows:?}");
    assert_eq!(verdict(&rows[0]), (2, "one", Some("\"a\"")));
    assert!(fx.files.reads().is_empty(), "不读热层数据文件");
    assert!(cold.files_read().is_empty(), "不读冷层数据文件");
}

/// NAMED-REQUIRED：没有点名数据集即 `sql_unsupported`，先于 `unknown_column`；告警规则的启动时检查同此。
#[tokio::test]
async fn named_dataset_is_required_before_binding() {
    let mut fx = Fx::new();
    fx.existing("app", &[("level", S)]);
    for sql in [
        "SELECT * FROM _field_profile",
        "SELECT nosuch FROM _field_profile",
        "SELECT * FROM _field_profile WHERE field = 'level'",
        "SELECT * FROM _field_profile WHERE dataset = 'default/app' OR field = 'level'",
        "SELECT * FROM _field_profile WHERE NOT (dataset = 'default/app')",
        "SELECT * FROM _field_profile WHERE dataset IN ('default/app')",
    ] {
        assert_eq!(
            fx.sql(sql).await.err(),
            Some(Reason::SqlUnsupported),
            "{sql}"
        );
        assert_eq!(
            check_static(sql).map_err(|e| e.reason),
            Err(Reason::SqlUnsupported),
            "{sql}"
        );
    }
    assert_eq!(
        fx.sql("SELECT nosuch FROM _field_profile WHERE 'default/app' = dataset")
            .await
            .err(),
        Some(Reason::UnknownColumn)
    );
    for sql in [
        "SELECT * FROM _field_profile WHERE 'default/app' = dataset",
        "SELECT field FROM _field_profile WHERE (field = 'level' AND (dataset = 'default/app'))",
    ] {
        assert_eq!(fx.ok(sql).await["total"], 1, "{sql}");
        assert!(check_static(sql).is_ok(), "{sql}");
    }
}

/// ROWS、VISIBILITY、UNAVAILABLE：行只对查询者范围内的数据集可见，治理查看者的范围不算；不存在、已停用（含本次读取
/// 时读到停用）、不可见都没有行、不报错，也不为不可见的数据集读清单；对象存储不可访问照常报 503。
#[tokio::test]
async fn rows_follow_querier_scope_and_dataset_state() {
    let mut fx = Fx::new();
    fx.existing("app", &[("level", S)]);
    fx.memtable_rows("app", &[(5, json!({"level": "info"}))]);
    let all = (0, END);
    let n = |r: Result<Value, Reason>| r.map(|v| hits(&v).len());

    let querier = ScopedViewer::querier(&["app"]);
    assert_eq!(n(fx.profile_as(&querier, APP, all).await), Ok(1));
    assert_eq!(
        n(fx.profile_as(&ScopedViewer::all(), APP, all).await),
        Ok(1)
    );
    assert_eq!(
        n(fx.profile_as(
            &crate::viewer::System,
            "SELECT * FROM _field_profile WHERE dataset = 'default/nope'",
            all
        )
        .await),
        Ok(0)
    );
    // 别的组织下同名的数据集不是它
    assert_eq!(
        n(fx.profile_as(
            &crate::viewer::System,
            "SELECT * FROM _field_profile WHERE dataset = 'other/app'",
            all
        )
        .await),
        Ok(0)
    );

    // 链尾读不出：可见的主体得到 503，不可见的主体不为它读、照常得到空结果
    fx.chain
        .set_current(&ds("app"), Err(ChainError::Unavailable("down".into())));
    assert_eq!(
        n(fx.profile_as(&querier, APP, all).await),
        Err(Reason::Unavailable)
    );
    let reads = fx.chain.reads();
    for viewer in [
        ScopedViewer::governance(&["app"]),
        ScopedViewer::querier(&["web"]),
    ] {
        assert_eq!(n(fx.profile_as(&viewer, APP, all).await), Ok(0));
    }
    assert_eq!(fx.chain.reads(), reads, "不为不可见的数据集读快照链");

    // 本次读取时读到停用情形：数据集随之停用，没有它的行；此后不再读
    fx.gates.enter(&ds("app"), DatasetState::ManifestUnreadable);
    fx.chain.set_current(
        &ds("app"),
        Err(ChainError::Disabled(DatasetState::ManifestUnreadable)),
    );
    assert_eq!(n(fx.profile_as(&querier, APP, all).await), Ok(0));
    assert_eq!(fx.chain.reads(), reads, "已停用的数据集不读快照链");
}
