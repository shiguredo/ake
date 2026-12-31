//! `ake-sql` の最適化と実行の Property-Based Testing。
//!
//! 構造を持ったスキーマ、行、問い合わせを生成し、最適化する前のプランと最適化した
//! プランの実行結果が一致することを確かめる。最適化は問い合わせに必要なカラムだけを
//! スキャンに残し、式のカラム位置を詰め直すため、その前後で意味が変わってはならない。
//! あわせて、最適化を 2 回呼んでも結果が変わらないことを確かめる。
//! 入力バッチの分割とストリーミング実行でも結果が変わらないことを確かめる。

use std::cell::Cell as Counter;
use std::collections::BTreeMap;
use std::fmt::Write as _;

use ake_sql::batch::Batch;
use ake_sql::binder::bind;
use ake_sql::decimal::Decimal;
use ake_sql::exec_error::ExecError;
use ake_sql::executor::{
    QueryInput, QueryResult, StreamingQuery, execute, execute_with_tables, is_streamable_plan,
};
use ake_sql::interval::Interval;
use ake_sql::optimize::{optimize, optimize_plan};
use ake_sql::parser::parse;
use ake_sql::plan::{LogicalPlan, QueryPlan};
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

/// カラムの型の候補。
///
/// DECIMAL は結果型として扱えないため、直接選択されるカラムには使わない。
const TYPES: [Type; 9] = [
    Type::Boolean,
    Type::Int32,
    Type::Int64,
    Type::Int128,
    Type::Float32,
    Type::Float64,
    Type::Varchar,
    Type::Binary,
    Type::Interval,
];

/// プランをたどって最初のスキャンが読むカラムの位置を返す。
fn scan_columns(plan: &LogicalPlan) -> Option<&[usize]> {
    match plan {
        LogicalPlan::Scan { columns, .. } => Some(columns),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Unnest { input, .. } => scan_columns(input),
        LogicalPlan::Join { .. } => None,
        LogicalPlan::SetOperation { left, right, .. } => {
            match (scan_columns(left), scan_columns(right)) {
                (Some(left), Some(right)) if left == right => Some(left),
                _ => None,
            }
        }
        LogicalPlan::Subquery { input } => scan_columns(input),
        LogicalPlan::Window { input, .. } => scan_columns(input),
        LogicalPlan::Values { .. } => None,
    }
}

/// 有限の f32 を生成する。
///
/// 実行結果の比較に `PartialEq` を使うため、NaN と無限大は生成しない。
fn sample_finite_f32(ctx: &mut noprop::TestCaseContext) -> f32 {
    let value = noprop::sample_with_boundaries(
        ctx,
        &[0.0, -0.0, 1.5, f32::MIN_POSITIVE, f32::MAX, f32::MIN, 1e-45],
        noprop::Ratio::one_nth(3),
        |ctx| f32::from_bits(noprop::sample_u32(ctx)),
    );
    if value.is_finite() { value } else { 0.25 }
}

/// 有限の f64 を生成する。
///
/// 実行結果の比較に `PartialEq` を使うため、NaN と無限大は生成しない。
fn sample_finite_f64(ctx: &mut noprop::TestCaseContext) -> f64 {
    let value = noprop::sample_with_boundaries(
        ctx,
        &[
            0.0,
            -0.0,
            1.5,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::MIN,
            5e-324,
        ],
        noprop::Ratio::one_nth(3),
        |ctx| f64::from_bits(noprop::sample_u64(ctx)),
    );
    if value.is_finite() { value } else { 0.25 }
}

/// 型に一致する値を 1 つ生成する。
fn sample_value(ctx: &mut noprop::TestCaseContext, data_type: Type) -> Value {
    match data_type {
        Type::Boolean => Value::Boolean(noprop::sample_bool(ctx)),
        Type::Int32 => Value::Int32(noprop::sample_i32(ctx)),
        Type::Int64 => Value::Int64(noprop::sample_i64(ctx)),
        Type::Int128 => Value::Int128(noprop::sample_i128(ctx)),
        Type::Float32 => Value::Float32(sample_finite_f32(ctx)),
        Type::Float64 => Value::Float64(sample_finite_f64(ctx)),
        Type::Decimal { precision, scale } => {
            // 桁数に収まるよう、値を桁数の範囲へ収める
            let limit = 10usize.pow(u32::from(precision)) - 1;
            let magnitude = noprop::sample_usize_in(ctx, 0..=limit) as i128;
            let value = if noprop::sample_bool(ctx) {
                magnitude
            } else {
                -magnitude
            };
            Value::Decimal(Decimal::new(value, precision, scale).expect("桁数の範囲に収めている"))
        }
        Type::Varchar => {
            let len = noprop::sample_usize_in(ctx, 0..=8);
            Value::Varchar(noprop::sample_string(ctx, len))
        }
        Type::Binary => {
            let len = noprop::sample_usize_in(ctx, 0..=8);
            Value::Binary(noprop::sample_bytes_vec(ctx, len))
        }
        Type::Timestamp => Value::Timestamp(noprop::sample_i64(ctx)),
        Type::Timestamptz => Value::Timestamptz(noprop::sample_i64(ctx)),
        Type::Date => Value::Date(noprop::sample_i32(ctx)),
        Type::Time => {
            // TIME は 24:00:00 までの範囲だけを生成する。
            Value::Time(noprop::sample_u64_in(ctx, 0..=86_400_000_000) as i64)
        }
        Type::Interval => {
            // 演算で桁あふれしにくい範囲の、正規化されていない値を作る。
            let months = noprop::sample_i32(ctx);
            let days = noprop::sample_i32(ctx);
            let micros = noprop::sample_i64(ctx) % 86_400_000_000;
            Value::Interval(Interval::new(months, days, micros))
        }
        Type::Null => Value::Null,
        Type::List(_) => Value::Null,
    }
}

/// スキーマを 1 つ生成する。
///
/// カラムは 1 個から 4 個までとし、名前は `c0` のように連番にする。
fn sample_schema(ctx: &mut noprop::TestCaseContext) -> TableSchema {
    let column_count = noprop::sample_usize_in(ctx, 1..=4);
    let columns = (0..column_count)
        .map(|index| {
            let type_index = noprop::sample_usize_in(ctx, 0..TYPES.len());
            ColumnDef {
                name: format!("c{index}"),
                data_type: TYPES[type_index],
                nullable: noprop::sample_bool(ctx),
            }
        })
        .collect();
    TableSchema {
        name: String::from("t"),
        columns,
    }
}

/// スキーマに一致する行を生成する。
///
/// NULL を許容するカラムには、4 分の 1 程度の割合で NULL を入れる。NULL を許容しない
/// カラムには NULL を入れない。
fn sample_rows(ctx: &mut noprop::TestCaseContext, schema: &TableSchema) -> Vec<Vec<Value>> {
    let row_count = noprop::sample_usize_in(ctx, 0..=8);
    (0..row_count)
        .map(|_| {
            schema
                .columns
                .iter()
                .map(|column| {
                    if column.nullable && noprop::sample_ratio(ctx, noprop::Ratio::one_nth(4)) {
                        Value::Null
                    } else {
                        sample_value(ctx, column.data_type)
                    }
                })
                .collect()
        })
        .collect()
}

/// WHERE の条件を生成して書き出す。
///
/// 型に関係なく束縛できるよう、`IS NULL` と `IS NOT NULL` だけを使う。
fn sample_filter(ctx: &mut noprop::TestCaseContext, column_count: usize, sql: &mut String) {
    if !noprop::sample_bool(ctx) {
        return;
    }
    let column = noprop::sample_usize_in(ctx, 0..column_count);
    if noprop::sample_bool(ctx) {
        write!(sql, " WHERE c{column} IS NOT NULL").expect("String への書き込みは失敗しない");
    } else {
        write!(sql, " WHERE c{column} IS NULL").expect("String への書き込みは失敗しない");
    }
}

/// HAVING の条件を生成して書き出す。
///
/// 集計の結果と整数を比べる条件だけを使う。型に関係なく束縛できる。
fn sample_having(ctx: &mut noprop::TestCaseContext, column_count: usize, sql: &mut String) {
    if !noprop::sample_bool(ctx) {
        return;
    }
    let threshold = noprop::sample_u64_in(ctx, 0..=8);
    if noprop::sample_bool(ctx) {
        write!(sql, " HAVING count(*) > {threshold}").expect("String への書き込みは失敗しない");
    } else {
        let column = noprop::sample_usize_in(ctx, 0..column_count);
        write!(sql, " HAVING count(c{column}) > {threshold}")
            .expect("String への書き込みは失敗しない");
    }
}

/// ORDER BY を生成して書き出す。
///
/// 並び替えるカラムの一覧は呼び出し側が渡す。出力カラムをすべて指定すると、
/// 行の並びが一意に決まる。同じ値の行は同じ内容なので、残った同順位の行の
/// 入れ替わりは結果を変えない。
fn sample_order_by(ctx: &mut noprop::TestCaseContext, sql: &mut String, columns: &[usize]) {
    if columns.is_empty() {
        return;
    }
    sql.push_str(" ORDER BY ");
    for (position, column) in columns.iter().enumerate() {
        if position > 0 {
            sql.push_str(", ");
        }
        write!(sql, "c{column}").expect("String への書き込みは失敗しない");
        if noprop::sample_bool(ctx) {
            sql.push_str(" DESC");
        }
        match noprop::sample_usize_in(ctx, 0..3) {
            0 => sql.push_str(" NULLS FIRST"),
            1 => sql.push_str(" NULLS LAST"),
            _ => {}
        }
    }
}

/// LIMIT と OFFSET を生成して書き出す。
fn sample_limit_offset(ctx: &mut noprop::TestCaseContext, sql: &mut String) {
    if noprop::sample_bool(ctx) {
        let limit = noprop::sample_usize_in(ctx, 0..=8);
        write!(sql, " LIMIT {limit}").expect("String への書き込みは失敗しない");
    }
    if noprop::sample_bool(ctx) {
        let offset = noprop::sample_usize_in(ctx, 0..=8);
        write!(sql, " OFFSET {offset}").expect("String への書き込みは失敗しない");
    }
}

/// 行をランダムな境界で複数のバッチに分ける。
///
/// 境界を重複させることで空バッチも混ぜる。行が 0 件の場合も空バッチが 1 つ以上できる。
fn sample_split_batches(
    ctx: &mut noprop::TestCaseContext,
    rows: &[Vec<Value>],
    data_types: &[Type],
) -> Vec<Batch> {
    let split_count = noprop::sample_usize_in(ctx, 1..=4);
    let mut boundaries = Vec::new();
    boundaries.push(0);
    for _ in 0..split_count {
        boundaries.push(noprop::sample_usize_in(ctx, 0..=rows.len()));
    }
    boundaries.push(rows.len());
    boundaries.sort_unstable();
    let mut batches = Vec::new();
    for pair in boundaries.windows(2) {
        let part = rows[pair[0]..pair[1]].to_vec();
        batches.push(Batch::from_rows(part, data_types).expect("生成した行はスキーマに一致する"));
    }
    if noprop::sample_bool(ctx) {
        batches.insert(
            0,
            Batch::from_rows(Vec::new(), data_types).expect("空のバッチを作れる"),
        );
    }
    if noprop::sample_bool(ctx) {
        batches.push(Batch::from_rows(Vec::new(), data_types).expect("空のバッチを作れる"));
    }
    batches
}

/// 任意のスキーマと行に対して必ず束縛できる問い合わせを 1 つ生成する。
///
/// 比較や算術演算子は型の組み合わせによって束縛に失敗しうるため使わず、カラム参照、
/// IS NULL、集計、GROUP BY、HAVING、ORDER BY、LIMIT、OFFSET だけを使う。
fn sample_query(ctx: &mut noprop::TestCaseContext, column_count: usize) -> String {
    let kind = noprop::sample_weighted_index(ctx, &[3, 2, 1]);
    let distinct = noprop::sample_bool(ctx);
    let group_column = noprop::sample_usize_in(ctx, 0..column_count);
    // ORDER BY に使うカラム。出力カラムをすべて指定して行の並びを一意にする
    let mut order_columns = Vec::new();

    let mut sql = String::from("SELECT ");
    if distinct {
        sql.push_str("DISTINCT ");
    }
    match kind {
        0 => {
            // 射影。選択するカラムを個別に選び、1 つも選ばなければ * にする
            let mut selected = Vec::new();
            for index in 0..column_count {
                if noprop::sample_bool(ctx) {
                    selected.push(index);
                }
            }
            if selected.is_empty() {
                // * は全カラムを含むため、どのカラムでも ORDER BY できる
                sql.push('*');
                order_columns.extend(0..column_count);
            } else {
                for (position, index) in selected.iter().enumerate() {
                    if position > 0 {
                        sql.push_str(", ");
                    }
                    write!(sql, "c{index}").expect("String への書き込みは失敗しない");
                }
                // DISTINCT でも ORDER BY できるよう、選択したカラムをすべて並べる
                order_columns = selected;
            }
        }
        1 => {
            // GROUP BY と集計。集計の引数と GROUP BY のカラムを分け、スキャンの
            // カラムを間引く余地を作る
            write!(sql, "c{group_column}, count(c{group_column}), count(*)")
                .expect("String への書き込みは失敗しない");
            // GROUP BY のカラムはグループごとに一意なので、これだけで並びが決まる
            order_columns.push(group_column);
        }
        _ => {
            // GROUP BY なしの集計
            write!(sql, "count(c{group_column}), count(*)")
                .expect("String への書き込みは失敗しない");
        }
    }

    sql.push_str(" FROM t");
    sample_filter(ctx, column_count, &mut sql);
    match kind {
        1 => {
            write!(sql, " GROUP BY c{group_column}").expect("String への書き込みは失敗しない");
            sample_having(ctx, column_count, &mut sql);
        }
        2 => {
            sample_having(ctx, column_count, &mut sql);
        }
        _ => {}
    }
    sample_order_by(ctx, &mut sql, &order_columns);
    sample_limit_offset(ctx, &mut sql);
    sql
}

/// 最適化の前後で実行結果が変わらないことと、最適化が冪等であることを確かめる。
///
/// 生成する問い合わせは型に関係なく束縛できるものだけにしてある。そのため、
/// 束縛の失敗はテストの失敗として扱う。
#[test]
fn prop_optimize_preserves_execution_results() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let distinct_queries = Counter::new(0usize);
    let grouped_queries = Counter::new(0usize);
    let ordered_queries = Counter::new(0usize);
    let filtered_queries = Counter::new(0usize);
    let pruned_scans = Counter::new(0usize);

    runner.run(512, |ctx| {
        let schema = sample_schema(ctx);
        let rows = sample_rows(ctx, &schema);
        let data_types: Vec<Type> = schema
            .columns
            .iter()
            .map(|column| column.data_type)
            .collect();
        let batch = Batch::from_rows(rows, &data_types).expect("生成した行はスキーマに一致する");

        let sql = sample_query(ctx, schema.columns.len());
        let statement = parse(&sql).expect("生成した SQL は解析できる");
        let plan = bind(&schema, &statement).expect("生成した SQL は束縛できる");

        // 最適化する前のプランは、スキーマの全カラムを持つバッチを入力に取る
        let before = execute(&plan, vec![batch.clone()]);
        let optimized = optimize(&plan);
        // 最適化後のプランは、スキャンが読むカラムだけを並べたバッチを入力に取る
        let columns = scan_columns(&optimized.plan).expect("束縛したプランにはスキャンが含まれる");
        if columns.len() < schema.columns.len() {
            pruned_scans.set(pruned_scans.get() + 1);
        }
        let projected = batch
            .select_columns(columns)
            .expect("スキャンのカラムはスキーマの範囲に収まる");
        let after = execute(&optimized, vec![projected]);

        match (before, after) {
            (Ok(before), Ok(after)) => {
                assert_eq!(
                    before, after,
                    "最適化の前後で実行結果が一致する\nSQL: {sql}"
                );
            }
            (Err(before), Err(after)) => {
                assert_eq!(
                    before.kind, after.kind,
                    "最適化の前後で実行エラーの種類が一致する\nSQL: {sql}"
                );
                assert_eq!(
                    before.message, after.message,
                    "最適化の前後で実行エラーの説明が一致する\nSQL: {sql}"
                );
            }
            (before, after) => {
                panic!(
                    "最適化の前後で実行の成否が変わった\nSQL: {sql}\nbefore={before:?}\nafter={after:?}"
                );
            }
        }

        // 最適化は 2 回呼んでも結果が変わらない
        let twice: QueryPlan = optimize(&optimized);
        assert_eq!(
            optimized, twice,
            "最適化を 2 回呼んでも結果が変わらない\nSQL: {sql}"
        );

        if sql.contains("DISTINCT") {
            distinct_queries.set(distinct_queries.get() + 1);
        }
        if sql.contains("GROUP BY") {
            grouped_queries.set(grouped_queries.get() + 1);
        }
        if sql.contains("ORDER BY") {
            ordered_queries.set(ordered_queries.get() + 1);
        }
        if sql.contains("WHERE") {
            filtered_queries.set(filtered_queries.get() + 1);
        }
        Ok(())
    })?;

    for (name, count) in [
        ("DISTINCT を含む問い合わせ", &distinct_queries),
        ("GROUP BY を含む問い合わせ", &grouped_queries),
        ("ORDER BY を含む問い合わせ", &ordered_queries),
        ("WHERE を含む問い合わせ", &filtered_queries),
        ("カラムを間引いたスキャン", &pruned_scans),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}

/// 2 つの実行結果が同じであることを確かめる。
fn assert_same(
    expected: &Result<QueryResult, ExecError>,
    actual: &Result<QueryResult, ExecError>,
    sql: &str,
) {
    match (expected, actual) {
        (Ok(expected), Ok(actual)) => {
            assert_eq!(actual, expected, "実行結果が一致する\nSQL: {sql}");
        }
        (Err(expected), Err(actual)) => {
            assert_eq!(
                actual.kind, expected.kind,
                "実行エラーの種類が一致する\nSQL: {sql}"
            );
            assert_eq!(
                actual.message, expected.message,
                "実行エラーの説明が一致する\nSQL: {sql}"
            );
        }
        (expected, actual) => {
            panic!("実行の成否が変わった\nSQL: {sql}\nexpected={expected:?}\nactual={actual:?}");
        }
    }
}

/// 入力バッチを分割しても実行結果が変わらないことと、ストリーミング実行でも同じ結果になることを確かめる。
///
/// スキャン層はデータファイルごとにバッチを渡す。同じ行を複数のバッチに分けて渡した
/// 場合でも、1 バッチで渡した場合と同じ結果になることを確かめる。単一テーブルの
/// ストリーミング対象のプランは `StreamingQuery` でも同じ結果になることを確かめる。
#[test]
fn prop_batch_splits_preserve_execution_results() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let split_queries = Counter::new(0usize);
    let empty_batches = Counter::new(0usize);
    let streaming_queries = Counter::new(0usize);

    runner.run(512, |ctx| {
        let schema = sample_schema(ctx);
        let rows = sample_rows(ctx, &schema);
        let data_types: Vec<Type> = schema
            .columns
            .iter()
            .map(|column| column.data_type)
            .collect();
        let batch =
            Batch::from_rows(rows.clone(), &data_types).expect("生成した行はスキーマに一致する");
        let sql = sample_query(ctx, schema.columns.len());
        let statement = parse(&sql).expect("生成した SQL は解析できる");
        let plan = bind(&schema, &statement).expect("生成した SQL は束縛できる");

        // 1 バッチで実行した結果を基準にする
        let expected = execute(&plan, vec![batch]);

        // 行を複数のバッチに分けて、空バッチも混ぜて実行する
        let batches = sample_split_batches(ctx, &rows, &data_types);
        if batches.iter().any(|batch| batch.num_rows == 0) {
            empty_batches.set(empty_batches.get() + 1);
        }
        let actual = execute(&plan, batches.clone());
        assert_same(&expected, &actual, &sql);
        split_queries.set(split_queries.get() + 1);

        // 単一テーブルのストリーミング対象のプランは StreamingQuery でも同じ結果になる
        if is_streamable_plan(&plan.plan) {
            let optimized = optimize_plan(&plan);
            let projection = optimized
                .table_projections
                .get("t")
                .expect("ストリーミング対象のテーブルには投影がある")
                .clone();
            // スキャン層と同じように、最適化したプランが読むカラムだけを射影する
            let projected: Vec<Batch> = batches
                .iter()
                .map(|batch| {
                    batch
                        .select_columns(&projection)
                        .expect("スキャンのカラムを射影できる")
                })
                .collect();
            let mut query =
                StreamingQuery::new(&optimized.plan, projection).expect("ストリーミングを作れる");
            for batch in projected {
                query.push(batch).expect("バッチを追加できる");
            }
            let actual = query.finish();
            assert_same(&expected, &actual, &sql);
            streaming_queries.set(streaming_queries.get() + 1);
        }
        Ok(())
    })?;

    for (name, count) in [
        ("分割した問い合わせ", &split_queries),
        ("空バッチを含む分割", &empty_batches),
        ("ストリーミングの問い合わせ", &streaming_queries),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}

/// 射影の出力カラム 1 つ分の式。
#[derive(Debug, Clone, Copy)]
enum ProjectionItem {
    /// カラムの参照そのもの。
    Column(usize),
    /// カラムが NULL かどうか。行ごとに評価する式の代表として使う。
    IsNull(usize),
}

/// 射影の結果が、入力の行から直接求めた値と一致することを確かめる。
///
/// 射影は、カラムの参照そのものである式を行ごとに評価せず、入力のカラムを出力へ移す。
/// 同じカラムを複数回選んだ場合や、行ごとに評価する式と混ざった場合でも、行ごとに
/// 評価した場合と同じ値が、入力と同じ行の順で並ぶことを確かめる。期待値は実行器を
/// 使わずに入力の行から求めるため、実行の経路どうしを比べるだけでは見つからない、
/// すべての経路に共通する誤りも検出できる。
#[test]
fn prop_projection_matches_input_rows() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let repeated_columns = Counter::new(0usize);
    let column_only_projections = Counter::new(0usize);
    let mixed_projections = Counter::new(0usize);
    let streaming_queries = Counter::new(0usize);

    runner.run(512, |ctx| {
        let schema = sample_schema(ctx);
        let rows = sample_rows(ctx, &schema);
        let column_count = schema.columns.len();
        let data_types: Vec<Type> = schema
            .columns
            .iter()
            .map(|column| column.data_type)
            .collect();

        // 出力カラムを、重複を許して入力のカラムから選ぶ。並びも入力の順とは限らない
        let item_count = noprop::sample_usize_in(ctx, 1..=6);
        let items: Vec<ProjectionItem> = (0..item_count)
            .map(|_| {
                let column = noprop::sample_usize_in(ctx, 0..column_count);
                if noprop::sample_weighted_index(ctx, &[3, 1]) == 0 {
                    ProjectionItem::Column(column)
                } else {
                    ProjectionItem::IsNull(column)
                }
            })
            .collect();

        // 同じカラムを複数回選ぶと出力カラムの名前が重なるため、別名を付ける
        let mut sql = String::from("SELECT ");
        for (position, item) in items.iter().enumerate() {
            if position > 0 {
                sql.push_str(", ");
            }
            match item {
                ProjectionItem::Column(column) => write!(sql, "c{column} AS o{position}"),
                ProjectionItem::IsNull(column) => write!(sql, "c{column} IS NULL AS o{position}"),
            }
            .expect("String への書き込みは失敗しない");
        }
        sql.push_str(" FROM t");
        let statement = parse(&sql).expect("生成した SQL は解析できる");
        let plan = bind(&schema, &statement).expect("生成した SQL は束縛できる");

        // 期待値は、実行器を使わずに入力の行から求める
        let expected: Vec<Vec<Value>> = items
            .iter()
            .map(|item| {
                rows.iter()
                    .map(|row| match item {
                        ProjectionItem::Column(column) => row[*column].clone(),
                        ProjectionItem::IsNull(column) => {
                            Value::Boolean(row[*column] == Value::Null)
                        }
                    })
                    .collect()
            })
            .collect();
        let assert_expected = |result: &QueryResult, path: &str| {
            assert_eq!(
                result.row_count,
                rows.len(),
                "{path}: 行数が入力と一致する\nSQL: {sql}"
            );
            let actual: Vec<&Vec<Value>> =
                result.columns.iter().map(|column| &column.values).collect();
            let expected: Vec<&Vec<Value>> = expected.iter().collect();
            assert_eq!(
                actual, expected,
                "{path}: 射影の結果が入力の行から求めた値と一致する\nSQL: {sql}"
            );
        };

        // 最適化する前のプランを、1 バッチの入力で実行する
        let batch =
            Batch::from_rows(rows.clone(), &data_types).expect("生成した行はスキーマに一致する");
        let result = execute(&plan, vec![batch]).expect("射影を実行できる");
        assert_expected(&result, "1 バッチの実行");

        // 最適化したプランを、複数のバッチに分けた入力でストリーミング実行する
        if is_streamable_plan(&plan.plan) {
            let optimized = optimize_plan(&plan);
            let projection = optimized
                .table_projections
                .get("t")
                .expect("ストリーミング対象のテーブルには投影がある")
                .clone();
            let mut query = StreamingQuery::new(&optimized.plan, projection.clone())
                .expect("ストリーミングを作れる");
            for batch in sample_split_batches(ctx, &rows, &data_types) {
                // スキャン層と同じように、最適化したプランが読むカラムだけを射影する
                let projected = batch
                    .select_columns(&projection)
                    .expect("スキャンのカラムを射影できる");
                query.push(projected).expect("バッチを追加できる");
            }
            let result = query.finish().expect("射影をストリーミング実行できる");
            assert_expected(&result, "ストリーミング実行");
            streaming_queries.set(streaming_queries.get() + 1);
        }

        // カラムの参照として 2 回以上選ばれたカラムがあるかどうかを数える
        let direct: Vec<usize> = items
            .iter()
            .filter_map(|item| match item {
                ProjectionItem::Column(column) => Some(*column),
                ProjectionItem::IsNull(_) => None,
            })
            .collect();
        let repeated = direct
            .iter()
            .enumerate()
            .any(|(position, column)| direct[position + 1..].contains(column));
        // 空の入力ではカラムの値を移す処理を確かめられないため、行がある場合だけ数える
        if !rows.is_empty() {
            if repeated {
                repeated_columns.set(repeated_columns.get() + 1);
            }
            if direct.len() == items.len() {
                column_only_projections.set(column_only_projections.get() + 1);
            } else if !direct.is_empty() {
                mixed_projections.set(mixed_projections.get() + 1);
            }
        }
        Ok(())
    })?;

    for (name, count) in [
        ("同じカラムを複数回選ぶ射影", &repeated_columns),
        ("カラムの参照だけの射影", &column_only_projections),
        ("カラムの参照と式が混ざった射影", &mixed_projections),
        ("ストリーミングの問い合わせ", &streaming_queries),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}

/// 条件の押し下げが、派生テーブル・CTE・並び替え・DISTINCT・集合演算・外部結合で
/// 実行結果を変えないことを確かめる。
///
/// 最適化の前後で実行結果が一致することと、最適化が冪等であることを確かめる。
/// どの節を通しても、条件がスキャンの枝刈りに届くことをあわせて確かめる。
#[test]
fn prop_pushdown_preserves_execution_results() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let cases: [Counter<usize>; 7] = core::array::from_fn(|_| Counter::new(0usize));
    let pushed_predicates = Counter::new(0usize);
    let case_names = [
        "派生テーブル",
        "CTE",
        "並び替え",
        "DISTINCT",
        "UNION ALL",
        "UNION",
        "LEFT JOIN",
    ];

    runner.run(512, |ctx| {
        // NULL と小さな値だけを持つ 2 カラムの表を使い、結合でも一致する行を作る
        let schema = TableSchema {
            name: String::from("t"),
            columns: vec![
                ColumnDef {
                    name: String::from("c0"),
                    data_type: Type::Int64,
                    nullable: true,
                },
                ColumnDef {
                    name: String::from("c1"),
                    data_type: Type::Int64,
                    nullable: true,
                },
            ],
        };
        let data_types = [Type::Int64, Type::Int64];
        let row_count = noprop::sample_usize_in(ctx, 0..=8);
        let rows: Vec<Vec<Value>> = (0..row_count)
            .map(|_| {
                (0..2)
                    .map(|_| {
                        if noprop::sample_ratio(ctx, noprop::Ratio::one_nth(4)) {
                            Value::Null
                        } else {
                            Value::Int64(noprop::sample_i64(ctx) % 4)
                        }
                    })
                    .collect()
            })
            .collect();
        let batch =
            Batch::from_rows(rows, &data_types).expect("生成した行はスキーマに一致する");

        // 条件は NULL の判定か数値の比較から選ぶ
        let column = noprop::sample_usize_in(ctx, 0..2);
        let predicate = if noprop::sample_bool(ctx) {
            if noprop::sample_bool(ctx) {
                format!("c{column} IS NULL")
            } else {
                format!("c{column} IS NOT NULL")
            }
        } else {
            let operator = ["=", "<>", "<", ">"][noprop::sample_usize_in(ctx, 0..4)];
            let literal = noprop::sample_i64(ctx) % 3;
            format!("c{column} {operator} {literal}")
        };

        let case = noprop::sample_usize_in(ctx, 0..case_names.len());
        let sql = match case {
            0 => format!(
                "SELECT c0, c1 FROM (SELECT c0, c1 FROM t) AS d WHERE d.{predicate} ORDER BY c0, c1"
            ),
            1 => format!(
                "WITH w AS (SELECT c0, c1 FROM t) SELECT c0, c1 FROM w WHERE w.{predicate} ORDER BY c0, c1"
            ),
            2 => format!(
                "SELECT c0, c1 FROM (SELECT c0, c1 FROM t ORDER BY c0) AS d WHERE d.{predicate} ORDER BY c0, c1"
            ),
            3 => format!(
                "SELECT c0, c1 FROM (SELECT DISTINCT c0, c1 FROM t) AS d WHERE d.{predicate} ORDER BY c0, c1"
            ),
            4 => format!(
                "SELECT c0, c1 FROM (SELECT c0, c1 FROM t UNION ALL SELECT c0, c1 FROM t) AS d WHERE d.{predicate} ORDER BY c0, c1"
            ),
            5 => format!(
                "SELECT c0, c1 FROM (SELECT c0, c1 FROM t UNION SELECT c0, c1 FROM t) AS d WHERE d.{predicate} ORDER BY c0, c1"
            ),
            _ => format!(
                "SELECT a.c0, a.c1, b.c1 FROM t AS a LEFT JOIN t AS b ON a.c0 = b.c0 WHERE a.{predicate} ORDER BY a.c0, a.c1, b.c1"
            ),
        };
        let statement = parse(&sql).expect("生成した SQL は解析できる");
        let plan = bind(&schema, &statement).expect("生成した SQL は束縛できる");

        // 最適化する前のプランを、全カラムを持つバッチで実行する
        let mut tables = BTreeMap::new();
        tables.insert(String::from("t"), vec![batch.clone()]);
        let expected = execute_with_tables(&plan, QueryInput::new(tables));

        // 最適化したプランを、スキャンが読むカラムだけを持つバッチで実行する
        let optimized = optimize_plan(&plan);
        let projection = optimized
            .table_projections
            .get("t")
            .expect("テーブルの射影がある")
            .clone();
        if optimized
            .table_predicates
            .get("t")
            .is_some_and(Option::is_some)
        {
            pushed_predicates.set(pushed_predicates.get() + 1);
        }
        let projected = batch
            .select_columns(&projection)
            .expect("スキャンのカラムを射影できる");
        let mut projected_tables = BTreeMap::new();
        projected_tables.insert(String::from("t"), vec![projected]);
        let actual = execute_with_tables(
            &optimized.plan,
            QueryInput::with_projections(projected_tables, optimized.table_projections.clone()),
        );
        assert_same(&expected, &actual, &sql);

        // 最適化は 2 回呼んでも結果が変わらない
        let twice = optimize_plan(&optimized.plan);
        assert_eq!(
            optimized, twice,
            "最適化を 2 回呼んでも結果が変わらない\nSQL: {sql}"
        );
        cases[case].set(cases[case].get() + 1);
        Ok(())
    })?;

    for (name, count) in case_names.iter().zip(&cases) {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    assert!(
        pushed_predicates.get() > 0,
        "条件がスキャンの枝刈りに届いていない\n{runner}"
    );
    Ok(())
}

/// LIKE の文字列とパターンに使う文字の候補。
///
/// `%` と `_` はパターンではワイルドカードになり、文字列ではただの文字になる。
/// 文字をスカラー値で数えることを確かめるために、複数バイトの文字を含める。
/// 大文字と小文字の違いを確かめるために、同じ文字の大文字も含める。
const LIKE_CHARS: [char; 6] = ['a', 'b', 'A', 'あ', '%', '_'];

/// LIKE の文字列またはパターンを生成する。
///
/// 文字の種類を少なくして、一致する組が十分な割合で現れるようにする。
fn sample_like_string(ctx: &mut noprop::TestCaseContext, max_len: usize) -> String {
    let len = noprop::sample_usize_in(ctx, 0..=max_len);
    (0..len)
        .map(|_| LIKE_CHARS[noprop::sample_usize_in(ctx, 0..LIKE_CHARS.len())])
        .collect()
}

/// LIKE の照合の参照実装。
///
/// 文字列の先頭の何文字かとパターンの先頭の何文字かが一致するかどうかを、表を埋めて
/// 求める。実装とは別の方法で求めることで、実装の誤りを検出する。
fn reference_like(text: &str, pattern: &str) -> bool {
    let text: Vec<char> = text.chars().collect();
    // previous[i] は、文字列の先頭 i 文字が、ここまでのパターンに一致するかどうかを表す
    let mut previous = vec![false; text.len() + 1];
    previous[0] = true;
    for pattern_char in pattern.chars() {
        let mut current = vec![false; text.len() + 1];
        if pattern_char == '%' {
            current[0] = previous[0];
        }
        for (index, text_char) in text.iter().enumerate() {
            current[index + 1] = match pattern_char {
                '%' => previous[index + 1] || current[index],
                '_' => previous[index],
                character => previous[index] && character == *text_char,
            };
        }
        previous = current;
    }
    previous[text.len()]
}

/// LIKE と ILIKE の結果が、参照実装と一致することを確かめる。
///
/// 文字列をカラムの値として、パターンをリテラルとして渡し、LIKE、NOT LIKE、ILIKE の
/// 結果を参照実装の結果と比べる。
#[test]
fn prop_like_matches_reference() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let matched_rows = Counter::new(0usize);
    let unmatched_rows = Counter::new(0usize);
    let retried_matches = Counter::new(0usize);

    let schema = TableSchema {
        name: String::from("t"),
        columns: vec![ColumnDef {
            name: String::from("c0"),
            data_type: Type::Varchar,
            nullable: false,
        }],
    };

    runner.run(2048, |ctx| {
        let row_count = noprop::sample_usize_in(ctx, 1..=4);
        let texts: Vec<String> = (0..row_count).map(|_| sample_like_string(ctx, 8)).collect();
        let pattern = sample_like_string(ctx, 6);
        // 文字の候補に引用符は含まれないため、パターンをそのままリテラルにできる
        let sql = format!(
            "SELECT c0 LIKE '{pattern}' AS a, c0 NOT LIKE '{pattern}' AS b, \
             c0 ILIKE '{pattern}' AS c FROM t"
        );
        let statement = parse(&sql).expect("生成した SQL は解析できる");
        let plan = bind(&schema, &statement).expect("生成した SQL は束縛できる");
        let rows: Vec<Vec<Value>> = texts
            .iter()
            .map(|text| vec![Value::Varchar(text.clone())])
            .collect();
        let batch =
            Batch::from_rows(rows, &[Type::Varchar]).expect("生成した行はスキーマに一致する");
        let result = execute(&plan, vec![batch]).expect("LIKE を実行できる");

        let mut expected_like = Vec::new();
        let mut expected_not_like = Vec::new();
        let mut expected_ilike = Vec::new();
        for text in &texts {
            let matched = reference_like(text, &pattern);
            if matched {
                matched_rows.set(matched_rows.get() + 1);
                // `%` を 2 つ以上含むパターンの一致は、`%` への割り当てをやり直す経路を通りうる
                if pattern
                    .chars()
                    .filter(|character| *character == '%')
                    .count()
                    >= 2
                {
                    retried_matches.set(retried_matches.get() + 1);
                }
            } else {
                unmatched_rows.set(unmatched_rows.get() + 1);
            }
            expected_like.push(Value::Boolean(matched));
            expected_not_like.push(Value::Boolean(!matched));
            expected_ilike.push(Value::Boolean(reference_like(
                &text.to_lowercase(),
                &pattern.to_lowercase(),
            )));
        }
        assert_eq!(
            result.columns[0].values, expected_like,
            "LIKE の結果が参照実装と一致する\ntexts={texts:?}\npattern={pattern:?}"
        );
        assert_eq!(
            result.columns[1].values, expected_not_like,
            "NOT LIKE の結果が参照実装と一致する\ntexts={texts:?}\npattern={pattern:?}"
        );
        assert_eq!(
            result.columns[2].values, expected_ilike,
            "ILIKE の結果が参照実装と一致する\ntexts={texts:?}\npattern={pattern:?}"
        );
        Ok(())
    })?;

    for (name, count) in [
        ("一致する行", &matched_rows),
        ("一致しない行", &unmatched_rows),
        ("% を 2 つ以上含むパターンに一致する行", &retried_matches),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}
