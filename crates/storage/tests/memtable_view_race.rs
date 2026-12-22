//! 查询的内存候选视图与刷写并发：取候选视图时记录还在活动代，随后被冻结、绑定到快照 P 并提交，查询读到的正是 P。
//! 这些记录已在 P 引用的数据文件里，候选视图不得再算一遍（ADR-0021 第 3 条「与快照 Q 引用的文件互补、不重不漏」）。

use amberlog_common::dataset::Dataset;
use amberlog_common::record::Record;
use amberlog_storage::chain::SnapshotId;
use amberlog_storage::memtable::{Memtable, MemtableGenerations, MemtableView, MemtableWriter};
use amberlog_storage::schema::StreamColumns;
use amberlog_storage::wal::WalPosition;

fn records(n: i64) -> Vec<Record> {
    (0..n)
        .map(|i| Record {
            timestamp_us: 1_700_002_800_000_000 + i,
            fields: Default::default(),
        })
        .collect()
}

fn rows(batches: &[arrow::record_batch::RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

/// 活动代有 5 条，取候选视图后冻结其中至多 `max` 条、绑定到 7 号快照；返回读到 7 号与 6 号快照的查询各从内存取到几条。
fn taken_before_freeze(max: u64) -> (usize, usize) {
    let (m, d) = (Memtable::new(), Dataset::new("default", "app"));
    m.register(&d, StreamColumns::genesis());
    m.write(&d, WalPosition(1), records(5));
    let (at_p, before_p) = (m.candidates(&d), m.candidates(&d));
    let g = m.freeze(&d, max).unwrap();
    m.bind(&d, &[g.id], SnapshotId(7));
    m.retire(&d, &[g.id]);
    (
        rows(&at_p.participating(Some(SnapshotId(7)))),
        rows(&before_p.participating(Some(SnapshotId(6)))),
    )
}

#[test]
fn view_taken_before_freeze_excludes_committed_records() {
    assert_eq!(taken_before_freeze(100), (0, 5));
}

/// 只冻结了一批的前 2 条：其余 3 条不在 7 号快照里，仍要从内存取。
#[test]
fn view_taken_before_partial_freeze_keeps_the_rest() {
    assert_eq!(taken_before_freeze(2), (3, 5));
}

/// 一批被切成两代先后提交，中间退回过一次：先取的视图按读到的快照号，恰好补上还不在快照里的记录。
#[test]
fn view_follows_a_batch_split_across_generations() {
    let (m, d) = (Memtable::new(), Dataset::new("default", "app"));
    m.register(&d, StreamColumns::genesis());
    m.write(&d, WalPosition(1), records(5));
    let before = m.candidates(&d);
    let withdrawn = m.freeze(&d, 4).unwrap();
    m.thaw(&d, withdrawn.id);
    let first = m.freeze(&d, 2).unwrap();
    m.bind(&d, &[first.id], SnapshotId(7));
    let between = m.candidates(&d);
    m.retire(&d, &[first.id]);
    let rest = m.freeze(&d, 100).unwrap();
    assert_eq!(rest.records, 3);
    m.bind(&d, &[rest.id], SnapshotId(8));
    m.retire(&d, &[rest.id]);
    for view in [before, between] {
        let left = |q| rows(&view.clone().participating(Some(SnapshotId(q))));
        assert_eq!((left(6), left(7), left(8)), (5, 3, 0));
    }
}
