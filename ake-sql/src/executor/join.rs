//! JOIN の実行。

use alloc::format;
use alloc::vec;
use alloc::vec::Vec;
use core::cell::Cell;
use core::cmp::Ordering;
use core::hash::{Hash, Hasher};

use hashbrown::Equivalent;
use hashbrown::HashMap;

use crate::batch::Batch;
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::operator::BinaryOp;
use crate::plan::{
    AsofJoinKeys, BoundExpr, JoinSide, JoinType, LogicalPlan, expr_side, map_expr_columns,
};
use crate::types::Type;
use crate::value::Value;

use super::expression::{
    ValueKey, compare_for_grouping, compare_non_null_values, eval_expr, hash_value,
};
use super::ops::BatchBuilder;
use super::row::{RowKeyRef, RowRef};
use super::{BatchSink, ExecContext, OUTPUT_BATCH_ROWS, collect_plan, eval_plan_into};

/// ハッシュ結合の 1 つの値からなるキー。
///
/// [`ValueKey`] を 1 つの値だけで使うと、値ごとに `Vec` を確保してしまう。
/// ハッシュと等値の判定は、長さ 1 の [`ValueKey`] と同じ結果になるようにする。
#[derive(Debug, Clone)]
struct JoinKey(Value);

impl PartialEq for JoinKey {
    fn eq(&self, other: &Self) -> bool {
        compare_for_grouping(&self.0, &other.0) == Ordering::Equal
    }
}

impl Eq for JoinKey {}

impl Hash for JoinKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // 長さ 1 の `ValueKey` と同じ順序でハッシュへ入れる
        1usize.hash(state);
        hash_value(&self.0, state);
    }
}

impl Equivalent<JoinKey> for RowKeyRef<'_> {
    fn equivalent(&self, key: &JoinKey) -> bool {
        if self.0.len() != 1 {
            return false;
        }
        self.0
            .get(0)
            .is_some_and(|left| compare_for_grouping(left, &key.0) == Ordering::Equal)
    }
}

/// ハッシュ結合の build 側で、同じキーを持つ行の位置を保持する。
///
/// 一致する行が 1 件だけのときは `Vec` を確保しない。
#[derive(Debug)]
enum BuildMatches {
    /// 一致する行が 1 件だけの場合の、その位置。
    One(usize),
    /// 一致する行が複数ある場合の、その位置の並び。
    Many(Vec<usize>),
}

impl BuildMatches {
    /// 一致する行の位置を追加する。
    fn push(&mut self, index: usize) {
        match self {
            Self::One(first) => {
                let first = *first;
                *self = Self::Many(vec![first, index]);
            }
            Self::Many(indices) => indices.push(index),
        }
    }

    /// 一致する行の位置を順に返す。
    fn iter(&self) -> BuildMatchesIter<'_> {
        match self {
            Self::One(index) => BuildMatchesIter::One(Some(*index)),
            Self::Many(indices) => BuildMatchesIter::Many(indices.iter()),
        }
    }
}

/// [`BuildMatches`] の行の位置を順に返す反復子。
enum BuildMatchesIter<'a> {
    /// 1 件だけの場合。
    One(Option<usize>),
    /// 複数ある場合。
    Many(core::slice::Iter<'a, usize>),
}

impl Iterator for BuildMatchesIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::One(index) => index.take(),
            Self::Many(indices) => indices.next().copied(),
        }
    }
}

/// 出力バッチを流すための状態。
struct ExecEmitter<'context, 'sink> {
    /// 式の評価に使う実行の状態。
    context: &'context mut ExecContext,
    /// 出力バッチを受け取るコールバック。
    sink: BatchSink<'sink>,
    /// 実行を止めるかどうか。
    stop: &'sink Cell<bool>,
}

impl ExecEmitter<'_, '_> {
    /// バッチを出力する。
    fn emit(&mut self, batch: Batch) -> Result<(), ExecError> {
        let Self { context, sink, .. } = self;
        (**sink)(context, batch)
    }

    /// 実行を止めるかどうかを返す。
    fn is_stopped(&self) -> bool {
        self.stop.get()
    }
}

/// 結合の出力を組み立てる途中の状態。
struct JoinOutputState<'a> {
    /// 左側の行が一致したかどうか。
    matched_left: &'a mut [bool],
    /// 右側の行が一致したかどうか。
    matched_right: &'a mut [bool],
    /// 出力を組み立てるビルダー。
    builder: &'a mut BatchBuilder,
    /// 1 つ以上のバッチを出力したかどうか。
    emitted: &'a mut bool,
}

/// 結合の出力が一定行数に達していれば、バッチにして流す。
fn flush_join_output(
    builder: &mut BatchBuilder,
    emitted: &mut bool,
    emitter: &mut ExecEmitter<'_, '_>,
) -> Result<(), ExecError> {
    if builder.len() >= OUTPUT_BATCH_ROWS {
        let batch = builder.take_batch()?;
        *emitted = true;
        emitter.emit(batch)?;
    }
    Ok(())
}

/// 2 つのバッチを結合し、出力をコールバックへ渡す。
pub(super) fn join_batches_into(
    left: &Batch,
    right: &Batch,
    join_type: JoinType,
    condition: Option<&BoundExpr>,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let mut builder = BatchBuilder::new(
        left.columns
            .iter()
            .chain(right.columns.iter())
            .map(|column| column.data_type),
    );
    let mut matched_left = vec![false; left.num_rows];
    let mut matched_right = vec![false; right.num_rows];
    let mut emitted = false;
    let mut emitter = ExecEmitter {
        context,
        sink,
        stop,
    };
    let mut state = JoinOutputState {
        matched_left: &mut matched_left,
        matched_right: &mut matched_right,
        builder: &mut builder,
        emitted: &mut emitted,
    };
    if let Some(condition) = condition
        && let Some((left_expr, right_expr)) = hash_join_condition(condition, left.columns.len())
    {
        // 小さい側をハッシュテーブルの build 側にして、メモリ使用量を抑える
        let build_left = left.num_rows < right.num_rows;
        fill_hash_join(
            left,
            right,
            &left_expr,
            &right_expr,
            build_left,
            &mut state,
            &mut emitter,
        )?;
    } else {
        fill_nested_loop_join(left, right, condition, &mut state, &mut emitter)?;
    }
    if emitter.is_stopped() {
        return Ok(());
    }
    let JoinOutputState {
        matched_left,
        matched_right,
        builder,
        emitted,
    } = state;
    // 外側結合では、一致しなかった行を左、右の順に追加する
    if matches!(join_type, JoinType::Left | JoinType::Full) {
        for (left_index, matched) in matched_left.iter().enumerate() {
            if !matched {
                builder.push_left_only(RowRef::of(left, left_index)?)?;
                *emitted = true;
                flush_join_output(builder, emitted, &mut emitter)?;
                if emitter.is_stopped() {
                    return Ok(());
                }
            }
        }
    }
    if matches!(join_type, JoinType::Right | JoinType::Full) {
        for (right_index, matched) in matched_right.iter().enumerate() {
            if !matched {
                builder.push_right_only(left.columns.len(), RowRef::of(right, right_index)?)?;
                *emitted = true;
                flush_join_output(builder, emitted, &mut emitter)?;
                if emitter.is_stopped() {
                    return Ok(());
                }
            }
        }
    }
    // 行が 1 つもない場合でも、出力の型を伝えるために空のバッチを渡す
    if builder.len() > 0 || !*emitted {
        emitter.emit(builder.take_batch()?)?;
    }
    Ok(())
}

/// ハッシュ結合の仕様。
pub(super) struct HashJoinSpec {
    /// 左側のキー。
    pub(super) left_expr: BoundExpr,
    /// 右側のキー。
    pub(super) right_expr: BoundExpr,
    /// 左側を build 側にするかどうか。
    pub(super) build_left: bool,
    /// 結合の種類。
    pub(super) join_type: JoinType,
    /// 左側のカラム数。
    pub(super) left_width: usize,
    /// 右側のカラム数。
    pub(super) right_width: usize,
}

/// ハッシュ結合の build 側を集め、probe 側をバッチごとに流す。
pub(super) fn stream_hash_join(
    left: &LogicalPlan,
    right: &LogicalPlan,
    spec: HashJoinSpec,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let HashJoinSpec {
        left_expr,
        right_expr,
        build_left,
        join_type,
        left_width,
        right_width,
    } = spec;
    let (build_plan, probe_plan, build_expr, probe_expr, build_width, probe_width) = if build_left {
        (
            left,
            right,
            &left_expr,
            &right_expr,
            left_width,
            right_width,
        )
    } else {
        (
            right,
            left,
            &right_expr,
            &left_expr,
            right_width,
            left_width,
        )
    };
    let build = collect_plan(build_plan, context, stop)?;
    if stop.get() {
        return Ok(());
    }
    if build.columns.len() != build_width {
        return Err(ExecError::new(
            ExecErrorKind::InvalidPlan,
            format!(
                "join build column count mismatch: expected={build_width}, actual={}",
                build.columns.len()
            ),
        ));
    }
    let mut map: HashMap<JoinKey, BuildMatches> = HashMap::new();
    for build_index in 0..build.num_rows {
        let key = eval_expr(build_expr, RowRef::of(&build, build_index)?, context)?;
        if key.is_null() {
            continue;
        }
        let lookup = RowKeyRef(RowRef::Values(core::slice::from_ref(&key)));
        match map.get_mut(&lookup) {
            Some(matches) => matches.push(build_index),
            None => {
                map.insert(JoinKey(key), BuildMatches::One(build_index));
            }
        }
    }
    let mut matched_build = vec![false; build.num_rows];
    let mut builder: Option<BatchBuilder> = None;
    let mut emitted = false;
    {
        let mut probe_sink = |context: &mut ExecContext, batch: Batch| {
            if batch.columns.len() != probe_width {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    format!(
                        "join probe column count mismatch: expected={probe_width}, actual={}",
                        batch.columns.len()
                    ),
                ));
            }
            if builder.is_none() {
                let data_types: Vec<Type> = if build_left {
                    build
                        .columns
                        .iter()
                        .map(|column| column.data_type)
                        .chain(batch.columns.iter().map(|column| column.data_type))
                        .collect()
                } else {
                    batch
                        .columns
                        .iter()
                        .map(|column| column.data_type)
                        .chain(build.columns.iter().map(|column| column.data_type))
                        .collect()
                };
                builder = Some(BatchBuilder::new(data_types));
            }
            let mut matched_probe = vec![false; batch.num_rows];
            for (probe_index, probe_matched) in matched_probe.iter_mut().enumerate() {
                if stop.get() {
                    return Ok(());
                }
                let key = eval_expr(probe_expr, RowRef::of(&batch, probe_index)?, context)?;
                if key.is_null() {
                    continue;
                }
                // キーを複写せずに、1 つの値からなるキーとして検索する
                let lookup = RowKeyRef(RowRef::Values(core::slice::from_ref(&key)));
                let Some(matches) = map.get(&lookup) else {
                    continue;
                };
                for build_index in matches.iter() {
                    // 一致した組だけ、左側、右側の順に値を出力へ複写する
                    let joined = if build_left {
                        RowRef::joined(&build, build_index, &batch, probe_index)?
                    } else {
                        RowRef::joined(&batch, probe_index, &build, build_index)?
                    };
                    matched_build[build_index] = true;
                    *probe_matched = true;
                    let builder = builder.as_mut().expect("join builder must be initialized");
                    builder.push_row_ref(joined)?;
                    if builder.len() >= OUTPUT_BATCH_ROWS {
                        let output = builder.take_batch()?;
                        emitted = true;
                        sink(context, output)?;
                        if stop.get() {
                            return Ok(());
                        }
                    }
                }
            }
            let probe_needs_unmatched = if build_left {
                matches!(join_type, JoinType::Right | JoinType::Full)
            } else {
                matches!(join_type, JoinType::Left | JoinType::Full)
            };
            if probe_needs_unmatched {
                for (probe_index, matched) in matched_probe.iter().enumerate() {
                    if *matched {
                        continue;
                    }
                    let probe_row = RowRef::of(&batch, probe_index)?;
                    let builder = builder.as_mut().expect("join builder must be initialized");
                    if build_left {
                        builder.push_right_only(left_width, probe_row)?;
                    } else {
                        builder.push_left_only(probe_row)?;
                    }
                    if builder.len() >= OUTPUT_BATCH_ROWS {
                        let output = builder.take_batch()?;
                        emitted = true;
                        sink(context, output)?;
                        if stop.get() {
                            return Ok(());
                        }
                    }
                }
            }
            Ok(())
        };
        eval_plan_into(probe_plan, context, &mut probe_sink, stop)?;
    }
    if stop.get() {
        return Ok(());
    }
    let mut builder = builder.ok_or_else(|| {
        ExecError::new(ExecErrorKind::InvalidPlan, "join probe produced no batches")
    })?;
    let build_needs_unmatched = if build_left {
        matches!(join_type, JoinType::Left | JoinType::Full)
    } else {
        matches!(join_type, JoinType::Right | JoinType::Full)
    };
    if build_needs_unmatched {
        for (build_index, matched) in matched_build.iter().enumerate() {
            if *matched {
                continue;
            }
            let build_row = RowRef::of(&build, build_index)?;
            if build_left {
                builder.push_left_only(build_row)?;
            } else {
                builder.push_right_only(left_width, build_row)?;
            }
            if builder.len() >= OUTPUT_BATCH_ROWS {
                let output = builder.take_batch()?;
                emitted = true;
                sink(context, output)?;
                if stop.get() {
                    return Ok(());
                }
            }
        }
    }
    if builder.len() > 0 || !emitted {
        sink(context, builder.take_batch()?)?;
    }
    Ok(())
}

/// 結合の条件が、左側と右側の等値比較なら、左右の式を返す。
pub(super) fn hash_join_condition(
    condition: &BoundExpr,
    left_len: usize,
) -> Option<(BoundExpr, BoundExpr)> {
    let BoundExpr::Binary {
        op: BinaryOp::Eq,
        left,
        right,
        ..
    } = condition
    else {
        return None;
    };
    match (expr_side(left, left_len), expr_side(right, left_len)) {
        (Some(JoinSide::Left), Some(JoinSide::Right)) => Some((
            (**left).clone(),
            map_expr_columns(right, &|index| index - left_len),
        )),
        (Some(JoinSide::Right), Some(JoinSide::Left)) => Some((
            (**right).clone(),
            map_expr_columns(left, &|index| index - left_len),
        )),
        _ => None,
    }
}

/// 等値結合をハッシュ結合で実行する。
fn fill_hash_join(
    left: &Batch,
    right: &Batch,
    left_expr: &BoundExpr,
    right_expr: &BoundExpr,
    build_left: bool,
    state: &mut JoinOutputState<'_>,
    emitter: &mut ExecEmitter<'_, '_>,
) -> Result<(), ExecError> {
    let (build_batch, build_expr, probe_batch, probe_expr) = if build_left {
        (left, left_expr, right, right_expr)
    } else {
        (right, right_expr, left, left_expr)
    };
    let mut map: HashMap<JoinKey, BuildMatches> = HashMap::new();
    for build_index in 0..build_batch.num_rows {
        let row = RowRef::of(build_batch, build_index)?;
        let key = eval_expr(build_expr, row, emitter.context)?;
        if key.is_null() {
            continue;
        }
        let lookup = RowKeyRef(RowRef::Values(core::slice::from_ref(&key)));
        match map.get_mut(&lookup) {
            Some(matches) => matches.push(build_index),
            None => {
                map.insert(JoinKey(key), BuildMatches::One(build_index));
            }
        }
    }
    for probe_index in 0..probe_batch.num_rows {
        if emitter.is_stopped() {
            return Ok(());
        }
        let probe_row = RowRef::of(probe_batch, probe_index)?;
        let key = eval_expr(probe_expr, probe_row, emitter.context)?;
        if key.is_null() {
            continue;
        }
        // キーを複写せずに、1 つの値からなるキーとして検索する
        let lookup = RowKeyRef(RowRef::Values(core::slice::from_ref(&key)));
        let Some(matches) = map.get(&lookup) else {
            continue;
        };
        for build_index in matches.iter() {
            let (left_index, right_index) = if build_left {
                (build_index, probe_index)
            } else {
                (probe_index, build_index)
            };
            state.matched_left[left_index] = true;
            state.matched_right[right_index] = true;
            state
                .builder
                .push_row_ref(RowRef::joined(left, left_index, right, right_index)?)?;
            flush_join_output(state.builder, state.emitted, emitter)?;
            if emitter.is_stopped() {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// 等値結合でない場合の入れ子ループ結合。
fn fill_nested_loop_join(
    left: &Batch,
    right: &Batch,
    condition: Option<&BoundExpr>,
    state: &mut JoinOutputState<'_>,
    emitter: &mut ExecEmitter<'_, '_>,
) -> Result<(), ExecError> {
    for (left_index, left_matched) in state.matched_left.iter_mut().enumerate() {
        if emitter.is_stopped() {
            return Ok(());
        }
        for (right_index, right_matched) in state.matched_right.iter_mut().enumerate() {
            if emitter.is_stopped() {
                return Ok(());
            }
            // 左右の行を連結した行として条件を評価する。値は複写しない
            let joined = RowRef::joined(left, left_index, right, right_index)?;
            let matched = match condition {
                Some(condition) => {
                    matches!(
                        eval_expr(condition, joined, emitter.context)?,
                        Value::Boolean(true)
                    )
                }
                None => true,
            };
            if matched {
                *left_matched = true;
                *right_matched = true;
                state.builder.push_row_ref(joined)?;
                flush_join_output(state.builder, state.emitted, emitter)?;
                if emitter.is_stopped() {
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}

/// ASOF JOIN の右側の行。
struct AsofRightEntry {
    /// 不等値キーの値。
    key: Value,
    /// 右側のバッチの中での行の位置。
    row: usize,
}

/// ASOF JOIN を実行する。
///
/// 右側を等値キーでグループ化し、グループの中を不等値キーで並べる。左側の行ごとに、
/// 不等値キーの条件を満たす最も近い右側の行を 1 つ選ぶ。右側は必ず build 側にして
/// 保持し、左側はバッチごとに流す。
pub(super) fn asof_join(
    left: &LogicalPlan,
    right: &LogicalPlan,
    join_type: JoinType,
    keys: &AsofJoinKeys,
    context: &mut ExecContext,
    sink: BatchSink<'_>,
    stop: &Cell<bool>,
) -> Result<(), ExecError> {
    let right_batch = collect_plan(right, context, stop)?;
    if stop.get() {
        return Ok(());
    }
    let mut groups: HashMap<ValueKey, Vec<AsofRightEntry>> = HashMap::new();
    for row_index in 0..right_batch.num_rows {
        let row = RowRef::of(&right_batch, row_index)?;
        let mut key_values = Vec::with_capacity(keys.equalities.len());
        let mut has_null = false;
        for (_, right_expr) in &keys.equalities {
            let value = eval_expr(right_expr, row, context)?;
            if value.is_null() {
                has_null = true;
                break;
            }
            key_values.push(value);
        }
        if has_null {
            continue;
        }
        let (_, inequality_right, _) = &keys.inequality;
        let key = eval_expr(inequality_right, row, context)?;
        if key.is_null() {
            continue;
        }
        groups
            .entry(ValueKey(key_values))
            .or_default()
            .push(AsofRightEntry {
                key,
                row: row_index,
            });
    }
    for entries in groups.values_mut() {
        // 等しいキーの行は右側の入力順を保つ。安定ソートなので、同じキーの行は
        // 最初に出現した行から順に並ぶ。
        entries.sort_by(|left, right| compare_non_null_values(&left.key, &right.key));
    }
    let keep_unmatched_left = join_type == JoinType::AsofLeft;
    let (left_inequality, _, inequality_op) = &keys.inequality;
    let mut builder: Option<BatchBuilder> = None;
    let mut emitted = false;
    // 等値キーの値は、行ごとに確保し直さずに使い回す
    let mut key_values = Vec::with_capacity(keys.equalities.len());
    {
        let mut probe_sink = |context: &mut ExecContext, batch: Batch| {
            if builder.is_none() {
                let data_types = batch
                    .columns
                    .iter()
                    .map(|column| column.data_type)
                    .chain(right_batch.columns.iter().map(|column| column.data_type));
                builder = Some(BatchBuilder::new(data_types));
            }
            for row_index in 0..batch.num_rows {
                if stop.get() {
                    return Ok(());
                }
                let left_row = RowRef::of(&batch, row_index)?;
                key_values.clear();
                let mut has_null = false;
                for (left_expr, _) in &keys.equalities {
                    let value = eval_expr(left_expr, left_row, context)?;
                    if value.is_null() {
                        has_null = true;
                        break;
                    }
                    key_values.push(value);
                }
                let left_inequality_value = if has_null {
                    Value::Null
                } else {
                    eval_expr(left_inequality, left_row, context)?
                };
                let matched = if has_null || left_inequality_value.is_null() {
                    None
                } else {
                    // 等値キーを複写せずに検索する
                    groups
                        .get(&RowKeyRef(RowRef::Values(&key_values)))
                        .and_then(|entries| {
                            asof_match(entries, &left_inequality_value, *inequality_op)
                        })
                };
                let builder = builder.as_mut().expect("asof builder must be initialized");
                match matched {
                    Some(entry) => {
                        builder.push_row_ref(RowRef::joined(
                            &batch,
                            row_index,
                            &right_batch,
                            entry.row,
                        )?)?;
                    }
                    None if keep_unmatched_left => {
                        builder.push_left_only(left_row)?;
                    }
                    None => continue,
                }
                if builder.len() >= OUTPUT_BATCH_ROWS {
                    let output = builder.take_batch()?;
                    emitted = true;
                    sink(context, output)?;
                    if stop.get() {
                        return Ok(());
                    }
                }
            }
            Ok(())
        };
        eval_plan_into(left, context, &mut probe_sink, stop)?;
    }
    if stop.get() {
        return Ok(());
    }
    let mut builder = builder.ok_or_else(|| {
        ExecError::new(
            ExecErrorKind::InvalidPlan,
            "ASOF JOIN left side produced no batches",
        )
    })?;
    if builder.len() > 0 || !emitted {
        sink(context, builder.take_batch()?)?;
    }
    Ok(())
}

/// 不等値キーの条件を満たす最も近い右側の行を返す。
///
/// `entries` は不等値キーの昇順に並んでいる。同じキーの行が複数ある場合は、右側の
/// 入力で最初に出現した行を選ぶ。
fn asof_match<'a>(
    entries: &'a [AsofRightEntry],
    left_key: &Value,
    op: BinaryOp,
) -> Option<&'a AsofRightEntry> {
    match op {
        BinaryOp::Gte | BinaryOp::Gt => {
            // 左のキー以下 (または未満) の行のうち、最も大きいキーを持つ行を探す。
            let count = entries.partition_point(|entry| {
                let ordering = compare_non_null_values(&entry.key, left_key);
                if op == BinaryOp::Gte {
                    ordering != Ordering::Greater
                } else {
                    ordering == Ordering::Less
                }
            });
            if count == 0 {
                return None;
            }
            let largest = &entries[count - 1].key;
            // 同じキーの行の先頭を返す。
            let start = entries.partition_point(|entry| {
                compare_non_null_values(&entry.key, largest) == Ordering::Less
            });
            Some(&entries[start])
        }
        BinaryOp::Lte | BinaryOp::Lt => {
            // 左のキー以上 (またはより大きい) の行のうち、最小のキーを持つ行を探す。
            let index = entries.partition_point(|entry| {
                let ordering = compare_non_null_values(&entry.key, left_key);
                if op == BinaryOp::Lte {
                    ordering == Ordering::Less
                } else {
                    ordering != Ordering::Greater
                }
            });
            entries.get(index)
        }
        _ => None,
    }
}
