//! 系统表 `_field_profile`（REQ-AMB-QRY-FIELD-PROFILE）：被点名的数据集在查询范围内各字段的有值条数与取值情况。
//!
//! 每个被点名、存在、未停用、在主体查询者范围内的数据集，为其当前 schema 中除 `_timestamp` 以外的每个字段给出一行。
//! 数从两处合起来，不读任何数据文件的内容（-NO-DATA-FILES）：
//! - **范围内的数据文件**（-TERM-SOURCES）：与同一查询范围的 `SELECT *` 检索所读的文件集合相同——热层取
//!   [`crate::search::hot_files`]（不做列统计剪枝），冷层取 [`cold::plan`] 的结果（已剔除处于交接窗口的冷层提交新增的
//!   文件，同一段数据不会两层各计一次）。清单条目带合规 `column_stats` 的热层数据文件是**有统计的文件**，整个文件计入
//!   （-RECORD-COUNT）；其余——冷层数据文件与没有合规列统计的热层数据文件——只把记录数计进 `uncovered_record_count`
//!   （-UNCOVERED）。
//! - **范围内的内存记录**：与检索相同的可见批次（[`Candidates::participating`]），逐条按 `_timestamp` 落在
//!   `[start_time, end_time)` 计入。
//!
//! 读取的次序与检索相同（候选视图 → 当前快照 → 冷层当前版本 → 桶 manifest → 冷层清单），在用快照的登记持有到读完。
//! 数据集处于停用状态（此前已读到，或本次读取时读到）时没有它的行、不报错（-ROWS）；其余读取失败按检索的分类作答：
//! 对象存储不可访问 503 `unavailable`（-UNAVAILABLE），不存在或内容无法解析 500 `internal`。
//!
//! [`Candidates::participating`]: amberlog_storage::memtable::Candidates::participating

use std::collections::HashMap;
use std::sync::Arc;

use amberlog_common::dataset::Dataset;
use amberlog_common::schema::{ColumnType, TIMESTAMP_COLUMN};
use amberlog_storage::gate::DatasetState;
use amberlog_storage::schema::StreamColumns;
use arrow::array::{Array, ArrayRef, AsArray, Int64Builder, StringBuilder};
use arrow::datatypes::{DataType, Float64Type, Int64Type, TimeUnit, TimestampMicrosecondType};
use arrow::record_batch::RecordBatch;
use serde_json::Value;

use super::{Context, SystemTable, int64, named_datasets};
use crate::cold;
use crate::error::QueryError;
use crate::prune::{self, Stat};
use crate::search::hot_files;
use crate::sql::Query;

pub(super) const COLUMNS: &[(&str, ColumnType)] = &[
    ("dataset", ColumnType::Utf8),
    ("field", ColumnType::Utf8),
    ("type", ColumnType::Utf8),
    ("record_count", ColumnType::Int64),
    ("value_count", ColumnType::Int64),
    ("cardinality", ColumnType::Utf8),
    ("single_value", ColumnType::Utf8),
    ("uncovered_record_count", ColumnType::Int64),
];

/// 查询须有点名数据集（-NAMED-REQUIRED）；没有即 `sql_unsupported`，与子集校验同一位，先于按表的列集合绑定。
pub(super) fn check(query: &Query) -> Result<(), QueryError> {
    if named_datasets(query).is_some() {
        return Ok(());
    }
    Err(QueryError::unsupported(
        "a query on _field_profile must name a dataset: add `dataset = '<org>/<stream>'` to the top-level AND conditions of WHERE",
    ))
}

/// 一个取值（按字段的类型）。
#[derive(Debug, Clone, PartialEq)]
enum Scalar {
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(String),
}

impl Scalar {
    /// 列统计里的一个 `min` 或 `max`（该列类型在 `hits` 中的 JSON 呈现）；与列类型对不上为 `None`。
    fn of_stat(t: ColumnType, v: &Value) -> Option<Scalar> {
        Some(match t {
            ColumnType::Int64 => Scalar::Int(v.as_i64()?),
            ColumnType::Float64 => Scalar::Float(v.as_f64()?),
            ColumnType::Boolean => Scalar::Bool(v.as_bool()?),
            ColumnType::Utf8 => Scalar::Text(v.as_str()?.to_owned()),
        })
    }

    /// JSON 文本（-SINGLE-VALUE）：Utf8 带双引号并按 JSON 转义，数值为 JSON 数字（Float64 的写法同 `hits`，零写作
    /// `0.0`），Boolean 为 `true` 或 `false`。
    fn json_text(&self) -> String {
        let bytes = match self {
            Scalar::Int(v) => amberlog_common::json::to_vec(v),
            // `-0.0` 与 `0.0` 视为相同，统一写作 `0.0`
            Scalar::Float(v) => amberlog_common::json::to_vec(&(*v + 0.0)),
            Scalar::Bool(v) => amberlog_common::json::to_vec(v),
            Scalar::Text(v) => amberlog_common::json::to_vec(v.as_str()),
        };
        String::from_utf8(bytes).expect("JSON 文本是 UTF-8")
    }
}

/// 一个字段在计入的记录上的累计（-VALUE-COUNT、-CARDINALITY）。
#[derive(Debug, Default)]
struct Profile {
    value_count: u64,
    /// 有来源显示两个不同的取值，或各单值来源的取值不全相同。
    many: bool,
    /// 有来源有非 NULL 的记录而给不出取值范围。
    unknown: bool,
    /// 各单值来源至今给出的同一个取值。
    single: Option<Scalar>,
}

impl Profile {
    /// 一个单值来源给出取值 `v`（按字段的类型比较；Float64 按数值相等，`-0.0` 与 `0.0` 相同）。
    fn single_source(&mut self, v: Scalar) {
        match &self.single {
            None => self.single = Some(v),
            Some(s) if *s == v => {}
            Some(_) => self.many = true,
        }
    }

    /// 计入一个有统计的文件：`records` 为其记录数，`stat` 为该列在其 `column_stats` 中的统计（不在其中为 `None`，
    /// 该文件计 0）。
    fn file(&mut self, t: ColumnType, records: u64, stat: Option<&Stat<'_>>) {
        let Some(stat) = stat else {
            return;
        };
        let non_null = records.saturating_sub(stat.null_count);
        self.value_count = self.value_count.saturating_add(non_null);
        // `min`、`max` 与列类型对不上时同没有取值范围
        let range = stat
            .range
            .and_then(|(min, max)| Some((Scalar::of_stat(t, min)?, Scalar::of_stat(t, max)?)));
        match range {
            Some((min, max)) if min != max => self.many = true,
            Some((min, _)) => self.single_source(min),
            None if non_null > 0 => self.unknown = true,
            None => {}
        }
    }

    /// 计入范围内的内存记录中的一个非 NULL 取值。内存记录合起来是一个来源：出现两个不同的取值即 `many`，
    /// 只有一个取值时它是单值来源，两种情形都等于逐值并入。
    fn value(&mut self, same: impl FnOnce(&Scalar) -> bool, make: impl FnOnce() -> Scalar) {
        self.value_count = self.value_count.saturating_add(1);
        if self.many {
            return;
        }
        match &self.single {
            None => self.single = Some(make()),
            Some(s) if same(s) => {}
            Some(_) => self.many = true,
        }
    }

    /// `cardinality` 与 `single_value`：按 `none`、`many`、`unknown`、`one` 的先后取第一个成立者。
    fn verdict(&self) -> (&'static str, Option<String>) {
        if self.value_count == 0 {
            return ("none", None);
        }
        if self.many {
            return ("many", None);
        }
        match &self.single {
            Some(v) if !self.unknown => ("one", Some(v.json_text())),
            // 有值而没有任何来源给出取值：同给不出取值范围
            _ => ("unknown", None),
        }
    }
}

struct Row {
    dataset: String,
    field: String,
    column_type: ColumnType,
    record_count: i64,
    value_count: i64,
    cardinality: &'static str,
    single_value: Option<String>,
    uncovered_record_count: i64,
}

fn too_large(dataset: &Dataset, what: &str) -> QueryError {
    QueryError::internal(format!("{what} of {dataset} exceeds the Int64 range"))
}

/// 批次 `batch` 的 `_timestamp` 列中落在 `[start, end)` 内的各行的行号。
fn rows_in_range(batch: &RecordBatch, start: i64, end: i64) -> Result<Vec<usize>, QueryError> {
    let col = batch
        .column_by_name(TIMESTAMP_COLUMN)
        .ok_or_else(|| QueryError::internal("batch lacks the _timestamp column"))?;
    let keep = |t: Option<i64>| t.is_some_and(|t| t >= start && t < end);
    let rows = match col.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => col
            .as_primitive::<TimestampMicrosecondType>()
            .iter()
            .enumerate()
            .filter_map(|(i, t)| keep(t).then_some(i))
            .collect(),
        DataType::Int64 => col
            .as_primitive::<Int64Type>()
            .iter()
            .enumerate()
            .filter_map(|(i, t)| keep(t).then_some(i))
            .collect(),
        other => {
            return Err(QueryError::internal(format!(
                "column `_timestamp` has type {other} in memory"
            )));
        }
    };
    Ok(rows)
}

/// 把内存批次中列 `col` 在 `rows` 各行的非 NULL 取值计入 `profile`。列类型与字段的类型不符说明内存表与当前 schema
/// 不一致，按内部错误作答。
fn observe(
    profile: &mut Profile,
    name: &str,
    t: ColumnType,
    col: &ArrayRef,
    rows: &[usize],
) -> Result<(), QueryError> {
    let valid = rows.iter().copied().filter(|&i| col.is_valid(i));
    match (t, col.data_type()) {
        (ColumnType::Int64, DataType::Int64) => {
            let a = col.as_primitive::<Int64Type>();
            for i in valid {
                let v = a.value(i);
                profile.value(|s| *s == Scalar::Int(v), || Scalar::Int(v));
            }
        }
        (ColumnType::Float64, DataType::Float64) => {
            let a = col.as_primitive::<Float64Type>();
            for i in valid {
                let v = a.value(i);
                if !v.is_finite() {
                    // 非有限值没有 JSON 呈现（文件的列统计遇到它也不记取值范围）：有值而给不出取值
                    profile.value_count = profile.value_count.saturating_add(1);
                    profile.unknown = true;
                    continue;
                }
                profile.value(|s| *s == Scalar::Float(v), || Scalar::Float(v));
            }
        }
        (ColumnType::Boolean, DataType::Boolean) => {
            let a = col.as_boolean();
            for i in valid {
                let v = a.value(i);
                profile.value(|s| *s == Scalar::Bool(v), || Scalar::Bool(v));
            }
        }
        (ColumnType::Utf8, DataType::Utf8) => {
            let a = col.as_string::<i32>();
            for i in valid {
                let v = a.value(i);
                profile.value(
                    |s| matches!(s, Scalar::Text(t) if t == v),
                    || Scalar::Text(v.to_owned()),
                );
            }
        }
        (t, other) => {
            return Err(QueryError::internal(format!(
                "column `{name}` has type {other} in memory but {} in the stream schema",
                t.as_str()
            )));
        }
    }
    Ok(())
}

/// 数据集 `dataset`（当前 schema 为 `schema`）的各行，按 `field` 的码点升序。
async fn profile(
    cx: &Context<'_>,
    dataset: &Dataset,
    schema: &StreamColumns,
) -> Result<Vec<Row>, QueryError> {
    let (start, end) = (cx.start_time, cx.end_time);
    // 一致对：候选视图先于当前快照（ADR-0021 第 3 条①②）；在用快照登记持有到读完桶 manifest 与冷层清单
    let candidates = cx.memtable.candidates(dataset);
    let mut pin = cx.chain.reading(dataset);
    let q = cx.chain.current(dataset).await?;
    if let Some(id) = q {
        pin.settle(id);
    }
    let snapshot = match q {
        Some(id) => Some(cx.chain.snapshot(dataset, id).await?),
        None => None,
    };
    // 先热后冷（REQ-AMB-QRY-CROSS-TIER-ORDER）
    let cold_version = match &snapshot {
        Some(s) => cold::version(cx.cold, cx.gates, dataset, s).await?,
        None => None,
    };

    let mut fields: Vec<(&str, ColumnType)> = schema
        .columns()
        .iter()
        .filter(|c| c.name != TIMESTAMP_COLUMN)
        .map(|c| (c.name.as_str(), c.column_type))
        .collect();
    // UTF-8 字符串按字节比较即按码点比较
    fields.sort_by(|a, b| a.0.cmp(b.0));
    let mut profiles: HashMap<&str, (ColumnType, Profile)> = fields
        .iter()
        .map(|(name, t)| (*name, (*t, Profile::default())))
        .collect();
    let mut record_count = 0u64;
    let mut uncovered = 0u64;
    let add = |total: &mut u64, n: u64, what: &str| {
        *total = total
            .checked_add(n)
            .ok_or_else(|| too_large(dataset, what))?;
        Ok::<_, QueryError>(())
    };

    if let Some(snapshot) = &snapshot {
        for (_, file) in hot_files(cx.chain, dataset, snapshot, start, end, |_| true).await? {
            let Some(stats) = prune::stats(&file) else {
                add(&mut uncovered, file.record_count, "uncovered_record_count")?;
                continue;
            };
            add(&mut record_count, file.record_count, "record_count")?;
            for (name, (t, p)) in &mut profiles {
                p.file(*t, file.record_count, stats.get(name));
            }
        }
        if let Some(version) = cold_version {
            let part = cold::plan(
                cx.cold, cx.chain, cx.gates, dataset, snapshot, version, start, end,
            )
            .await?;
            for file in &part.files {
                add(&mut uncovered, file.record_count, "uncovered_record_count")?;
            }
        }
    }

    for batch in candidates.participating(q) {
        let rows = rows_in_range(&batch, start, end)?;
        add(&mut record_count, rows.len() as u64, "record_count")?;
        if rows.is_empty() {
            continue;
        }
        for (field, col) in batch.schema().fields().iter().zip(batch.columns()) {
            if let Some((t, p)) = profiles.get_mut(field.name().as_str()) {
                observe(p, field.name(), *t, col, &rows)?;
            }
        }
    }

    let record_count = int64(record_count).ok_or_else(|| too_large(dataset, "record_count"))?;
    let uncovered = int64(uncovered).ok_or_else(|| too_large(dataset, "uncovered_record_count"))?;
    let id = dataset.to_string();
    fields
        .iter()
        .map(|(name, t)| {
            let (_, p) = &profiles[name];
            let (cardinality, single_value) = p.verdict();
            Ok(Row {
                dataset: id.clone(),
                field: (*name).to_owned(),
                column_type: *t,
                record_count,
                value_count: int64(p.value_count)
                    .ok_or_else(|| too_large(dataset, "value_count"))?,
                cardinality,
                single_value,
                uncovered_record_count: uncovered,
            })
        })
        .collect()
}

pub(super) async fn table(cx: &Context<'_>, query: &Query) -> Result<RecordBatch, QueryError> {
    // 被点名、存在、在主体查询者范围内的数据集，按标识的码点升序；范围外的不为它读任何对象（-VISIBILITY）
    let named = named_datasets(query).unwrap_or_default();
    let datasets = cx
        .governance
        .registry
        .datasets()
        .into_iter()
        .filter(|d| d.org == cx.org)
        .filter(|d| named.contains(&d.to_string()))
        .filter(|d| cx.viewer.queries(d));

    let mut rows = Vec::new();
    for d in datasets {
        // 已停用的数据集没有行（-ROWS）；不在进程内目录中的数据集没有当前 schema，字段列表端点按不存在作答，这里同
        if cx.gates.first_state(&d) != DatasetState::Normal {
            continue;
        }
        let Some(schema) = cx.memtable.schema(&d) else {
            continue;
        };
        match profile(cx, &d, &schema).await {
            Ok(r) => rows.extend(r),
            // 本次读取时读到停用情形（数据集随之进入停用状态）：同已停用，没有它的行、不报错
            Err(_) if cx.gates.first_state(&d) != DatasetState::Normal => {}
            Err(e) => return Err(e),
        }
    }

    let mut dataset = StringBuilder::new();
    let mut field = StringBuilder::new();
    let mut column_type = StringBuilder::new();
    let mut record_count = Int64Builder::new();
    let mut value_count = Int64Builder::new();
    let mut cardinality = StringBuilder::new();
    let mut single_value = StringBuilder::new();
    let mut uncovered = Int64Builder::new();
    for r in &rows {
        dataset.append_value(&r.dataset);
        field.append_value(&r.field);
        column_type.append_value(r.column_type.as_str());
        record_count.append_value(r.record_count);
        value_count.append_value(r.value_count);
        cardinality.append_value(r.cardinality);
        single_value.append_option(r.single_value.as_deref());
        uncovered.append_value(r.uncovered_record_count);
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(dataset.finish()),
        Arc::new(field.finish()),
        Arc::new(column_type.finish()),
        Arc::new(record_count.finish()),
        Arc::new(value_count.finish()),
        Arc::new(cardinality.finish()),
        Arc::new(single_value.finish()),
        Arc::new(uncovered.finish()),
    ];
    RecordBatch::try_new(SystemTable::FieldProfile.arrow_schema(), columns)
        .map_err(|e| QueryError::internal(e.to_string()))
}
