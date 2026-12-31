//! SQL エンジンのベンチマーク用のデータセットとクエリ。
//!
//! 実行時間とピークメモリの計測で同じデータとクエリを使う。

use std::collections::BTreeMap;
use std::ops::Range;

use ake_sql::batch::{Batch, Column};
use ake_sql::binder::bind_catalog;
use ake_sql::executor::QueryInput;
use ake_sql::optimize::OptimizedPlan;
use ake_sql::parser::parse;
use ake_sql::plan::QueryPlan;
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

/// ベンチマークの 1 クエリ。
#[derive(Debug, Clone, Copy)]
pub struct QueryCase {
    /// クエリの名前。
    pub name: &'static str,
    /// 実行する SQL。
    pub sql: &'static str,
}

/// 計測するクエリ。
pub const QUERIES: &[QueryCase] = &[
    QueryCase {
        name: "count_star",
        sql: "SELECT count(*) AS n FROM events",
    },
    QueryCase {
        name: "join_projection",
        sql: "SELECT events.id, labels.label FROM events JOIN labels ON events.id = labels.id WHERE events.id < 20000",
    },
    QueryCase {
        name: "join_selective",
        sql: "SELECT events.id, labels.label FROM events JOIN labels ON events.id = labels.id WHERE events.id BETWEEN 50000 AND 51000",
    },
    QueryCase {
        name: "join_swapped",
        sql: "SELECT labels.id, events.kind FROM labels JOIN events ON labels.id = events.id WHERE labels.id < 1000",
    },
    QueryCase {
        name: "join_swapped_full",
        sql: "SELECT labels.id, events.kind FROM labels JOIN events ON labels.id = events.id",
    },
    QueryCase {
        name: "union",
        sql: "SELECT id FROM events UNION SELECT id FROM labels",
    },
    QueryCase {
        name: "subquery_in",
        sql: "SELECT id FROM events WHERE id IN (SELECT id FROM labels) AND id < 20000",
    },
    QueryCase {
        name: "cte",
        sql: "WITH recent AS (SELECT id, kind FROM events WHERE id < 20000) SELECT id FROM recent",
    },
    QueryCase {
        name: "window",
        sql: "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM events WHERE id < 20000",
    },
    QueryCase {
        name: "window_sum",
        sql: "SELECT id, sum(value) OVER (ORDER BY id) AS total FROM events WHERE id < 20000",
    },
    QueryCase {
        name: "order_by_limit",
        sql: "SELECT id, value FROM events ORDER BY value DESC LIMIT 10",
    },
    QueryCase {
        name: "aggregate_simple",
        sql: "SELECT kind, count(*) AS n FROM events GROUP BY kind ORDER BY kind",
    },
];

/// イベントの種類。
const KINDS: [&str; 3] = ["audio", "video", "data"];

/// イベントテーブルのスキーマ。
fn events_schema() -> TableSchema {
    let mut columns = vec![
        ColumnDef {
            name: String::from("id"),
            data_type: Type::Int64,
            nullable: false,
        },
        ColumnDef {
            name: String::from("kind"),
            data_type: Type::Varchar,
            nullable: false,
        },
        ColumnDef {
            name: String::from("value"),
            data_type: Type::Int32,
            nullable: true,
        },
        ColumnDef {
            name: String::from("score"),
            data_type: Type::Float32,
            nullable: true,
        },
    ];
    for index in 0..12 {
        columns.push(ColumnDef {
            name: format!("c{index}"),
            data_type: Type::Int64,
            nullable: true,
        });
    }
    TableSchema {
        name: String::from("events"),
        columns,
    }
}

/// ラベルテーブルのスキーマ。
fn labels_schema() -> TableSchema {
    let mut columns = vec![
        ColumnDef {
            name: String::from("id"),
            data_type: Type::Int64,
            nullable: false,
        },
        ColumnDef {
            name: String::from("label"),
            data_type: Type::Varchar,
            nullable: true,
        },
    ];
    for index in 0..8 {
        columns.push(ColumnDef {
            name: format!("l{index}"),
            data_type: Type::Int64,
            nullable: true,
        });
    }
    TableSchema {
        name: String::from("labels"),
        columns,
    }
}

/// 行を指定した数のバッチに分ける。
fn ranges(rows: usize, batches: usize) -> Vec<Range<usize>> {
    let batches = batches.max(1);
    let base = rows / batches;
    let remainder = rows % batches;
    let mut ranges = Vec::new();
    let mut start = 0;
    for index in 0..batches {
        let length = base + usize::from(index < remainder);
        let end = start + length;
        if length > 0 || ranges.is_empty() {
            ranges.push(start..end);
        }
        start = end;
    }
    ranges
}

/// イベントテーブルのバッチを作る。
fn events_batch(range: Range<usize>) -> Batch {
    let count = range.end - range.start;
    let mut columns = vec![
        Column {
            data_type: Type::Int64,
            values: range
                .clone()
                .map(|index| Value::Int64(index as i64))
                .collect(),
        },
        Column {
            data_type: Type::Varchar,
            values: range
                .clone()
                .map(|index| Value::Varchar(String::from(KINDS[index % KINDS.len()])))
                .collect(),
        },
        Column {
            data_type: Type::Int32,
            values: range
                .clone()
                .map(|index| {
                    if index % 7 == 0 {
                        Value::Null
                    } else {
                        Value::Int32((index % 1000) as i32)
                    }
                })
                .collect(),
        },
        Column {
            data_type: Type::Float32,
            values: range
                .clone()
                .map(|index| Value::Float32(index as f32 * 0.5))
                .collect(),
        },
    ];
    for column_index in 0..12 {
        columns.push(Column {
            data_type: Type::Int64,
            values: range
                .clone()
                .map(|index| Value::Int64((index + column_index) as i64))
                .collect(),
        });
    }
    Batch::new(columns, count).expect("events batch must be valid")
}

/// ラベルテーブルのバッチを作る。
fn labels_batch(range: Range<usize>) -> Batch {
    let count = range.end - range.start;
    let mut columns = vec![
        Column {
            data_type: Type::Int64,
            values: range
                .clone()
                .map(|index| Value::Int64((index * 5) as i64))
                .collect(),
        },
        Column {
            data_type: Type::Varchar,
            values: range
                .clone()
                .map(|index| Value::Varchar(format!("label-{}", index % 100)))
                .collect(),
        },
    ];
    for column_index in 0..8 {
        columns.push(Column {
            data_type: Type::Int64,
            values: range
                .clone()
                .map(|index| Value::Int64((index + column_index) as i64))
                .collect(),
        });
    }
    Batch::new(columns, count).expect("labels batch must be valid")
}

/// ベンチマーク用のデータセットを作る。
pub fn dataset(
    events_rows: usize,
    labels_rows: usize,
    events_batches: usize,
    labels_batches: usize,
) -> BTreeMap<String, Vec<Batch>> {
    let mut tables = BTreeMap::new();
    tables.insert(
        String::from("events"),
        ranges(events_rows, events_batches)
            .into_iter()
            .map(events_batch)
            .collect(),
    );
    tables.insert(
        String::from("labels"),
        ranges(labels_rows, labels_batches)
            .into_iter()
            .map(labels_batch)
            .collect(),
    );
    tables
}

/// SQL を束縛したプランを返す。
pub fn bound_plan(sql: &str) -> QueryPlan {
    let catalog = [events_schema(), labels_schema()];
    let statement = parse(sql).expect("SQL must parse");
    bind_catalog(&catalog, &statement).expect("SQL must bind")
}

/// 最適化前の入力を作る。
pub fn input_for_unoptimized(tables: &BTreeMap<String, Vec<Batch>>) -> QueryInput {
    QueryInput::new(tables.clone())
}

/// 最適化後の入力を作る。バッチはテーブルの射影に合わせておく。
pub fn input_for_optimized(
    tables: &BTreeMap<String, Vec<Batch>>,
    optimized: &OptimizedPlan,
) -> QueryInput {
    let mut projected_tables = BTreeMap::new();
    for (table, batches) in tables {
        let projected_batches = match optimized.table_projections.get(table) {
            Some(projection) => batches
                .iter()
                .map(|batch| {
                    batch
                        .select_columns(projection)
                        .expect("projection must be valid")
                })
                .collect(),
            None => batches.clone(),
        };
        projected_tables.insert(table.clone(), projected_batches);
    }
    QueryInput::with_projections(projected_tables, optimized.table_projections.clone())
}
