//! ウィンドウ関数の計算。

use alloc::vec;
use alloc::vec::Vec;
use core::cmp::Ordering;

use hashbrown::HashMap;

use crate::aggregate::AggregateFunction;
use crate::ast::{WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunction};
use crate::batch::{Batch, Column};
use crate::exec_error::{ExecError, ExecErrorKind};
use crate::plan::{AggregateCall, BoundExpr, WindowCall, WindowOrder};
use crate::types::Type;
use crate::value::Value;

use super::ExecContext;
use super::aggregate::{
    QuantileMethod, aggregate_state, numeric_value_as_f64, update_aggregate_state,
};
use super::expression::{
    ValueKey, compare_f64, compare_for_grouping, compare_for_sorting, compare_non_null_values,
    eval_expr,
};
use super::row::{RowKeyRef, RowRef, SelectedRowKeyRef};

/// ウィンドウ関数を計算し、入力のカラムの後ろに結果を追加する。
pub(super) fn window_batch(
    input: Batch,
    windows: &[WindowCall],
    context: &mut ExecContext,
) -> Result<Batch, ExecError> {
    let num_rows = input.num_rows;
    let mut results = Vec::with_capacity(windows.len());
    for call in windows {
        let values = window_column(&input, call, context)?;
        results.push(Column {
            data_type: call.data_type,
            values,
        });
    }
    let mut columns = input.columns;
    columns.extend(results);
    Ok(Batch::from_executor(columns, num_rows))
}

/// 並び替えのキーの値。
///
/// 1 つのキーのときは `Vec` を確保せずに値を持つ。
enum WindowKeys {
    /// キーがない場合。
    Empty,
    /// キーが 1 つの場合の値。
    One(Value),
    /// キーが複数ある場合の値の並び。
    Many(Vec<Value>),
}

impl WindowKeys {
    /// キーの値をスライスとして返す。
    fn as_slice(&self) -> &[Value] {
        match self {
            Self::Empty => &[],
            Self::One(value) => core::slice::from_ref(value),
            Self::Many(values) => values.as_slice(),
        }
    }
}

/// ウィンドウのパーティション内の 1 行。
struct WindowRow {
    /// 入力の中での行の位置。
    index: usize,
    /// ORDER BY のキーの値。
    keys: WindowKeys,
}

/// 1 つのウィンドウ関数の結果を計算する。
fn window_column(
    input: &Batch,
    call: &WindowCall,
    context: &mut ExecContext,
) -> Result<Vec<Value>, ExecError> {
    let mut result = vec![Value::Null; input.num_rows];
    // PARTITION BY がなければ全体が 1 つのパーティションなので、
    // ハッシュ表を作らずに行を直接並べる
    if call.partition_by.is_empty() {
        let entries = ordered_partition(input, None, &call.order_by, context)?;
        compute_window_partition(input, call, &entries, &mut result, context)?;
        return Ok(result);
    }
    let mut partitions: HashMap<ValueKey, Vec<usize>> = HashMap::new();
    // パーティションのキーがすべてカラムの参照なら、行の値を複写せずに検索する
    let partition_columns: Option<Vec<usize>> = call
        .partition_by
        .iter()
        .map(|expr| match expr {
            BoundExpr::Column { index, .. } => Some(*index),
            _ => None,
        })
        .collect();
    if let Some(partition_columns) = partition_columns {
        for index in 0..input.num_rows {
            let lookup = SelectedRowKeyRef::new(input, index, &partition_columns);
            match partitions.get_mut(&lookup) {
                Some(indices) => indices.push(index),
                None => {
                    let row = RowRef::of(input, index)?;
                    let mut key = Vec::with_capacity(partition_columns.len());
                    for &column in &partition_columns {
                        key.push(row.value(column)?.clone());
                    }
                    partitions.insert(ValueKey(key), alloc::vec![index]);
                }
            }
        }
    } else {
        // パーティションのキーは、行ごとに確保し直さずに使い回す
        let mut key = Vec::with_capacity(call.partition_by.len());
        for index in 0..input.num_rows {
            let row = RowRef::of(input, index)?;
            key.clear();
            for expr in &call.partition_by {
                key.push(eval_expr(expr, row, context)?);
            }
            // 既にあるパーティションは、キーを複写せずに検索する。新しいパーティションの
            // ときだけ、キーの値を表へ移す
            match partitions.get_mut(&RowKeyRef(RowRef::Values(&key))) {
                Some(indices) => indices.push(index),
                None => {
                    partitions.insert(ValueKey(core::mem::take(&mut key)), alloc::vec![index]);
                }
            }
        }
    }
    for indices in partitions.into_values() {
        let entries = ordered_partition(input, Some(&indices), &call.order_by, context)?;
        compute_window_partition(input, call, &entries, &mut result, context)?;
    }
    Ok(result)
}

/// パーティションの行を ORDER BY の順に並べる。
fn ordered_partition(
    input: &Batch,
    indices: Option<&[usize]>,
    order_by: &[WindowOrder],
    context: &mut ExecContext,
) -> Result<Vec<WindowRow>, ExecError> {
    let entry_count = indices.map_or(input.num_rows, |indices| indices.len());
    let mut entries = Vec::with_capacity(entry_count);
    let mut push_entry = |index: usize, context: &mut ExecContext| -> Result<(), ExecError> {
        let row = RowRef::of(input, index)?;
        let keys = match order_by {
            [] => WindowKeys::Empty,
            [order] => WindowKeys::One(eval_expr(&order.expr, row, context)?),
            orders => {
                let mut keys = Vec::with_capacity(orders.len());
                for order in orders {
                    keys.push(eval_expr(&order.expr, row, context)?);
                }
                WindowKeys::Many(keys)
            }
        };
        entries.push(WindowRow { index, keys });
        Ok(())
    };
    match indices {
        Some(indices) => {
            for &index in indices {
                push_entry(index, context)?;
            }
        }
        None => {
            for index in 0..input.num_rows {
                push_entry(index, context)?;
            }
        }
    }
    if !order_by.is_empty() {
        entries.sort_by(|left, right| {
            for ((left_key, right_key), order) in left
                .keys
                .as_slice()
                .iter()
                .zip(right.keys.as_slice())
                .zip(order_by)
            {
                let ordering =
                    compare_for_sorting(left_key, right_key, order.descending, order.nulls_first);
                if ordering != Ordering::Equal {
                    return ordering;
                }
            }
            Ordering::Equal
        });
    }
    Ok(entries)
}

/// ORDER BY のキーが同じピアの終わりを返す。
fn window_group_end(entries: &[WindowRow], start: usize) -> usize {
    let mut end = start + 1;
    while end < entries.len()
        && window_keys_equal(entries[start].keys.as_slice(), entries[end].keys.as_slice())
    {
        end += 1;
    }
    end
}

/// ORDER BY のキーがすべて等しいかどうかを返す。
fn window_keys_equal(left: &[Value], right: &[Value]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(left, right)| compare_for_grouping(left, right) == Ordering::Equal)
}

/// ウィンドウのピアグループ。
struct PeerGroups {
    /// 行の位置から、そのピアグループの先頭。
    group_starts: Vec<usize>,
    /// 行の位置から、そのピアグループの終わり (排他)。
    group_ends: Vec<usize>,
    /// 行の位置から、そのピアグループの番号。
    group_indices: Vec<usize>,
    /// ピアグループの番号から、その先頭。
    starts: Vec<usize>,
    /// ピアグループの番号から、その終わり (排他)。
    ends: Vec<usize>,
}

impl PeerGroups {
    /// パーティションの行からピアグループを作る。
    fn new(entries: &[WindowRow]) -> Self {
        let mut group_starts = vec![0; entries.len()];
        let mut group_ends = vec![0; entries.len()];
        let mut group_indices = vec![0; entries.len()];
        let mut starts = Vec::new();
        let mut ends = Vec::new();
        let mut start = 0;
        while start < entries.len() {
            let end = window_group_end(entries, start);
            let group_index = starts.len();
            starts.push(start);
            ends.push(end);
            for position in start..end {
                group_starts[position] = start;
                group_ends[position] = end;
                group_indices[position] = group_index;
            }
            start = end;
        }
        Self {
            group_starts,
            group_ends,
            group_indices,
            starts,
            ends,
        }
    }
}

/// RANGE の値の境界を探すための、数値キーの範囲。
struct RangeOrderInfo {
    /// NULL でも NaN でもないキーの先頭。
    numeric_start: usize,
    /// NULL でも NaN でもないキーの終わり (排他)。
    numeric_end: usize,
}

impl RangeOrderInfo {
    /// 並び替え済みの行から数値キーの範囲を求める。
    fn new(entries: &[WindowRow]) -> Self {
        let mut numeric_start = entries.len();
        let mut numeric_end = 0;
        for (index, entry) in entries.iter().enumerate() {
            if !range_key_is_null_or_nan(&entry.keys.as_slice()[0]) {
                numeric_start = numeric_start.min(index);
                numeric_end = index + 1;
            }
        }
        Self {
            numeric_start,
            numeric_end,
        }
    }
}

/// RANGE の境界の値。
enum RangeBoundary {
    /// 整数の境界。
    Integer(i128),
    /// 浮動小数点の境界。
    Float(f64),
}

/// ウィンドウの既定のフレームを返す。
fn effective_window_frame(call: &WindowCall) -> WindowFrame {
    match call.frame.as_deref() {
        Some(frame) => *frame,
        None => {
            if call.order_by.is_empty() {
                WindowFrame {
                    units: WindowFrameUnits::Range,
                    start: WindowFrameBound::UnboundedPreceding,
                    end: WindowFrameBound::UnboundedFollowing,
                }
            } else {
                WindowFrame {
                    units: WindowFrameUnits::Range,
                    start: WindowFrameBound::UnboundedPreceding,
                    end: WindowFrameBound::CurrentRow,
                }
            }
        }
    }
}

/// フレームにオフセットの指定があるかどうかを返す。
fn window_frame_has_offset(frame: &WindowFrame) -> bool {
    matches!(
        frame.start,
        WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
    ) || matches!(
        frame.end,
        WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
    )
}

/// RANGE の並び替えキーが NULL または NaN かどうかを返す。
fn range_key_is_null_or_nan(key: &Value) -> bool {
    match key {
        Value::Null => true,
        Value::Float32(value) => value.is_nan(),
        Value::Float64(value) => value.is_nan(),
        _ => false,
    }
}

/// RANGE の境界の値を求める。
fn range_boundary(
    current: &Value,
    offset: u64,
    following: bool,
    descending: bool,
) -> RangeBoundary {
    let sign = if following { 1i128 } else { -1i128 };
    let direction = if descending { -1i128 } else { 1i128 };
    let delta = sign * direction * i128::from(offset);
    match current {
        Value::Int32(value) => RangeBoundary::Integer(i128::from(*value) + delta),
        Value::Int64(value) => RangeBoundary::Integer(i128::from(*value) + delta),
        Value::Int128(value) => RangeBoundary::Integer(value.saturating_add(delta)),
        Value::Float32(value) => RangeBoundary::Float(f64::from(*value) + delta as f64),
        Value::Float64(value) => RangeBoundary::Float(*value + delta as f64),
        _ => RangeBoundary::Integer(0),
    }
}

/// 並び替えキーと RANGE の境界を比べる。
fn compare_range_key(key: &Value, boundary: &RangeBoundary) -> Ordering {
    match (key, boundary) {
        (Value::Int32(value), RangeBoundary::Integer(boundary)) => i128::from(*value).cmp(boundary),
        (Value::Int64(value), RangeBoundary::Integer(boundary)) => i128::from(*value).cmp(boundary),
        (Value::Int128(value), RangeBoundary::Integer(boundary)) => value.cmp(boundary),
        (Value::Float32(value), RangeBoundary::Float(boundary)) => {
            compare_f64(f64::from(*value), *boundary)
        }
        (Value::Float64(value), RangeBoundary::Float(boundary)) => compare_f64(*value, *boundary),
        _ => Ordering::Equal,
    }
}

/// RANGE の開始位置を二分探索で求める。
fn range_start_index(
    entries: &[WindowRow],
    info: &RangeOrderInfo,
    boundary: &RangeBoundary,
    descending: bool,
) -> usize {
    let mut low = info.numeric_start;
    let mut high = info.numeric_end;
    while low < high {
        let middle = low + (high - low) / 2;
        let ordering = compare_range_key(&entries[middle].keys.as_slice()[0], boundary);
        let before = if descending {
            ordering == Ordering::Greater
        } else {
            ordering == Ordering::Less
        };
        if before {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

/// RANGE の終了位置を二分探索で求める。
fn range_end_index(
    entries: &[WindowRow],
    info: &RangeOrderInfo,
    boundary: &RangeBoundary,
    descending: bool,
) -> isize {
    let mut low = info.numeric_start;
    let mut high = info.numeric_end;
    while low < high {
        let middle = low + (high - low) / 2;
        let ordering = compare_range_key(&entries[middle].keys.as_slice()[0], boundary);
        let after = if descending {
            ordering == Ordering::Less
        } else {
            ordering == Ordering::Greater
        };
        if after {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    low as isize - 1
}

/// ROWS のフレームの始まりを求める。
fn rows_frame_start(position: usize, len: usize, bound: WindowFrameBound) -> usize {
    let position = position as i128;
    let len_i128 = len as i128;
    let value = match bound {
        WindowFrameBound::UnboundedPreceding => return 0,
        WindowFrameBound::Preceding(offset) => position - i128::from(offset),
        WindowFrameBound::CurrentRow => position,
        WindowFrameBound::Following(offset) => position + i128::from(offset),
        WindowFrameBound::UnboundedFollowing => return len,
    };
    value.clamp(0, len_i128) as usize
}

/// ROWS のフレームの終わりを求める。
fn rows_frame_end(position: usize, len: usize, bound: WindowFrameBound) -> isize {
    let position = position as i128;
    let max = len as i128 - 1;
    let value = match bound {
        WindowFrameBound::UnboundedPreceding => return -1,
        WindowFrameBound::Preceding(offset) => position - i128::from(offset),
        WindowFrameBound::CurrentRow => position,
        WindowFrameBound::Following(offset) => position + i128::from(offset),
        WindowFrameBound::UnboundedFollowing => return max as isize,
    };
    value.clamp(-1, max) as isize
}

/// GROUPS のフレームの始まりを求める。
fn groups_frame_start(
    position: usize,
    len: usize,
    bound: WindowFrameBound,
    peers: &PeerGroups,
) -> usize {
    let group_index = peers.group_indices[position];
    match bound {
        WindowFrameBound::UnboundedPreceding => 0,
        WindowFrameBound::Preceding(offset) => {
            let target = group_index.saturating_sub(usize::try_from(offset).unwrap_or(usize::MAX));
            peers.starts[target]
        }
        WindowFrameBound::CurrentRow => peers.group_starts[position],
        WindowFrameBound::Following(offset) => {
            let target = group_index.saturating_add(usize::try_from(offset).unwrap_or(usize::MAX));
            if target < peers.starts.len() {
                peers.starts[target]
            } else {
                len
            }
        }
        WindowFrameBound::UnboundedFollowing => len,
    }
}

/// GROUPS のフレームの終わりを求める。
fn groups_frame_end(
    position: usize,
    len: usize,
    bound: WindowFrameBound,
    peers: &PeerGroups,
) -> isize {
    let group_index = peers.group_indices[position];
    match bound {
        WindowFrameBound::UnboundedFollowing => len as isize - 1,
        WindowFrameBound::Following(offset) => {
            let target = group_index.saturating_add(usize::try_from(offset).unwrap_or(usize::MAX));
            if target < peers.ends.len() {
                peers.ends[target] as isize - 1
            } else {
                len as isize - 1
            }
        }
        WindowFrameBound::CurrentRow => peers.group_ends[position] as isize - 1,
        WindowFrameBound::Preceding(offset) => {
            let target = usize::try_from(offset)
                .ok()
                .and_then(|offset| group_index.checked_sub(offset));
            match target {
                Some(target) => peers.ends[target] as isize - 1,
                None => -1,
            }
        }
        WindowFrameBound::UnboundedPreceding => -1,
    }
}

/// RANGE のオフセットを使うフレームの境界を求める。
fn range_frame_bounds(
    entries: &[WindowRow],
    position: usize,
    frame: &WindowFrame,
    order_by: &[WindowOrder],
    peers: &PeerGroups,
    info: &RangeOrderInfo,
) -> (usize, isize) {
    let len = entries.len();
    let descending = order_by
        .first()
        .map(|order| order.descending)
        .unwrap_or(false);
    let current = &entries[position].keys.as_slice()[0];
    let null_or_nan = range_key_is_null_or_nan(current);
    let start = match frame.start {
        WindowFrameBound::UnboundedPreceding => {
            if null_or_nan {
                0
            } else {
                info.numeric_start
            }
        }
        WindowFrameBound::CurrentRow => peers.group_starts[position],
        WindowFrameBound::Preceding(offset) => {
            if null_or_nan {
                peers.group_starts[position]
            } else {
                let boundary = range_boundary(current, offset, false, descending);
                range_start_index(entries, info, &boundary, descending)
            }
        }
        WindowFrameBound::Following(offset) => {
            if null_or_nan {
                peers.group_starts[position]
            } else {
                let boundary = range_boundary(current, offset, true, descending);
                range_start_index(entries, info, &boundary, descending)
            }
        }
        WindowFrameBound::UnboundedFollowing => len,
    };
    let end = match frame.end {
        WindowFrameBound::UnboundedFollowing => {
            if null_or_nan {
                len as isize - 1
            } else {
                info.numeric_end as isize - 1
            }
        }
        WindowFrameBound::CurrentRow => peers.group_ends[position] as isize - 1,
        WindowFrameBound::Preceding(offset) => {
            if null_or_nan {
                peers.group_ends[position] as isize - 1
            } else {
                let boundary = range_boundary(current, offset, false, descending);
                range_end_index(entries, info, &boundary, descending)
            }
        }
        WindowFrameBound::Following(offset) => {
            if null_or_nan {
                peers.group_ends[position] as isize - 1
            } else {
                let boundary = range_boundary(current, offset, true, descending);
                range_end_index(entries, info, &boundary, descending)
            }
        }
        WindowFrameBound::UnboundedPreceding => -1,
    };
    (start, end)
}

/// フレームの始まりと終わりを行の位置で求める。
fn window_frame_bounds(
    entries: &[WindowRow],
    position: usize,
    frame: &WindowFrame,
    order_by: &[WindowOrder],
    peers: &PeerGroups,
    range_info: Option<&RangeOrderInfo>,
) -> (usize, isize) {
    let len = entries.len();
    match frame.units {
        WindowFrameUnits::Rows => (
            rows_frame_start(position, len, frame.start),
            rows_frame_end(position, len, frame.end),
        ),
        WindowFrameUnits::Groups => (
            groups_frame_start(position, len, frame.start, peers),
            groups_frame_end(position, len, frame.end, peers),
        ),
        WindowFrameUnits::Range => {
            if window_frame_has_offset(frame) {
                match range_info {
                    Some(info) => {
                        range_frame_bounds(entries, position, frame, order_by, peers, info)
                    }
                    None => (
                        groups_frame_start(position, len, frame.start, peers),
                        groups_frame_end(position, len, frame.end, peers),
                    ),
                }
            } else {
                (
                    groups_frame_start(position, len, frame.start, peers),
                    groups_frame_end(position, len, frame.end, peers),
                )
            }
        }
    }
}

/// パーティションの 1 つ分のウィンドウ関数を計算する。
fn compute_window_partition(
    input: &Batch,
    call: &WindowCall,
    entries: &[WindowRow],
    result: &mut [Value],
    context: &mut ExecContext,
) -> Result<(), ExecError> {
    match call.function {
        WindowFunction::RowNumber => {
            for (position, entry) in entries.iter().enumerate() {
                result[entry.index] = Value::Int64(position as i64 + 1);
            }
        }
        WindowFunction::Rank | WindowFunction::DenseRank => {
            let mut group_start = 0;
            let mut dense_rank = 0i64;
            while group_start < entries.len() {
                let group_end = window_group_end(entries, group_start);
                let value = if matches!(call.function, WindowFunction::Rank) {
                    Value::Int64(group_start as i64 + 1)
                } else {
                    dense_rank += 1;
                    Value::Int64(dense_rank)
                };
                for entry in &entries[group_start..group_end] {
                    result[entry.index] = value.clone();
                }
                group_start = group_end;
            }
        }
        WindowFunction::Aggregate(function)
            if matches!(
                function,
                AggregateFunction::Median
                    | AggregateFunction::QuantileCont
                    | AggregateFunction::QuantileDisc
            ) =>
        {
            compute_quantile_window(input, call, function, entries, result, context)?;
        }
        WindowFunction::CountStar | WindowFunction::Aggregate(_) => {
            let aggregate = match call.function {
                WindowFunction::CountStar => AggregateCall {
                    function: AggregateFunction::Count,
                    arguments: Vec::new(),
                    distinct: false,
                    filter: None,
                    data_type: Type::Int64,
                },
                WindowFunction::Aggregate(function) => AggregateCall {
                    function,
                    arguments: call.arguments.clone(),
                    distinct: false,
                    filter: None,
                    data_type: call.data_type,
                },
                _ => {
                    return Err(ExecError::new(
                        ExecErrorKind::InvalidPlan,
                        "window aggregate function is invalid",
                    ));
                }
            };
            // 集計の引数は、行ごとに確保し直さずに使い回す
            let mut arguments = Vec::new();
            if call.frame.is_none() {
                let mut state = aggregate_state(&aggregate)?;
                let mut group_start = 0;
                while group_start < entries.len() {
                    let group_end = window_group_end(entries, group_start);
                    for entry in &entries[group_start..group_end] {
                        let row = RowRef::of(input, entry.index)?;
                        update_aggregate_state(
                            &mut state,
                            &aggregate,
                            row,
                            context,
                            &mut arguments,
                        )?;
                    }
                    let value = state.result();
                    for entry in &entries[group_start..group_end] {
                        result[entry.index] = value.clone();
                    }
                    group_start = group_end;
                }
            } else {
                let frame = effective_window_frame(call);
                let peers = PeerGroups::new(entries);
                let range_info =
                    if frame.units == WindowFrameUnits::Range && window_frame_has_offset(&frame) {
                        Some(RangeOrderInfo::new(entries))
                    } else {
                        None
                    };
                let fast_path = matches!(frame.start, WindowFrameBound::UnboundedPreceding)
                    && !(frame.units == WindowFrameUnits::Range && window_frame_has_offset(&frame));
                if fast_path {
                    let mut state = aggregate_state(&aggregate)?;
                    let mut next_end = 0usize;
                    for position in 0..entries.len() {
                        let (_, end) = window_frame_bounds(
                            entries,
                            position,
                            &frame,
                            &call.order_by,
                            &peers,
                            range_info.as_ref(),
                        );
                        if end >= 0 {
                            let end = end as usize;
                            while next_end <= end {
                                let entry = &entries[next_end];
                                let row = RowRef::of(input, entry.index)?;
                                update_aggregate_state(
                                    &mut state,
                                    &aggregate,
                                    row,
                                    context,
                                    &mut arguments,
                                )?;
                                next_end += 1;
                            }
                        }
                        result[entries[position].index] = state.result();
                    }
                } else {
                    for position in 0..entries.len() {
                        let (start, end) = window_frame_bounds(
                            entries,
                            position,
                            &frame,
                            &call.order_by,
                            &peers,
                            range_info.as_ref(),
                        );
                        let mut state = aggregate_state(&aggregate)?;
                        if start as isize <= end {
                            for entry in &entries[start..=end as usize] {
                                let row = RowRef::of(input, entry.index)?;
                                update_aggregate_state(
                                    &mut state,
                                    &aggregate,
                                    row,
                                    context,
                                    &mut arguments,
                                )?;
                            }
                        }
                        result[entries[position].index] = state.result();
                    }
                }
            }
        }
        WindowFunction::Lag | WindowFunction::Lead => {
            let offset = call.offset.unwrap_or(1);
            let Some(value_expr) = call.arguments.first() else {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "window value argument is missing",
                ));
            };
            let mut values = Vec::with_capacity(entries.len());
            for entry in entries {
                let row = RowRef::of(input, entry.index)?;
                values.push(eval_expr(value_expr, row, context)?);
            }
            let default_expr = call.arguments.get(1);
            for (position, entry) in entries.iter().enumerate() {
                let target = if matches!(call.function, WindowFunction::Lag) {
                    position.checked_sub(offset)
                } else {
                    position
                        .checked_add(offset)
                        .filter(|target| *target < entries.len())
                };
                let value = if let Some(target) = target {
                    values[target].clone()
                } else if let Some(default_expr) = default_expr {
                    let row = RowRef::of(input, entry.index)?;
                    eval_expr(default_expr, row, context)?
                } else {
                    Value::Null
                };
                result[entry.index] = value;
            }
        }
        WindowFunction::FirstValue | WindowFunction::LastValue => {
            let Some(value_expr) = call.arguments.first() else {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "window value argument is missing",
                ));
            };
            let mut values = Vec::with_capacity(entries.len());
            for entry in entries {
                let row = RowRef::of(input, entry.index)?;
                values.push(eval_expr(value_expr, row, context)?);
            }
            if call.frame.is_none() {
                let mut group_start = 0;
                while group_start < entries.len() {
                    let group_end = window_group_end(entries, group_start);
                    let value = if matches!(call.function, WindowFunction::FirstValue) {
                        values[0].clone()
                    } else {
                        values[group_end - 1].clone()
                    };
                    for entry in &entries[group_start..group_end] {
                        result[entry.index] = value.clone();
                    }
                    group_start = group_end;
                }
            } else {
                let frame = effective_window_frame(call);
                let peers = PeerGroups::new(entries);
                let range_info =
                    if frame.units == WindowFrameUnits::Range && window_frame_has_offset(&frame) {
                        Some(RangeOrderInfo::new(entries))
                    } else {
                        None
                    };
                for position in 0..entries.len() {
                    let (start, end) = window_frame_bounds(
                        entries,
                        position,
                        &frame,
                        &call.order_by,
                        &peers,
                        range_info.as_ref(),
                    );
                    let value = if start as isize <= end {
                        if matches!(call.function, WindowFunction::FirstValue) {
                            values[start].clone()
                        } else {
                            values[end as usize].clone()
                        }
                    } else {
                        Value::Null
                    };
                    result[entries[position].index] = value;
                }
            }
        }
    }
    Ok(())
}

/// 分位点ウィンドウを計算する。
///
/// パーティションごとに値の順位を圧縮し、Fenwick 木でフレーム内の件数を管理する。
/// フレームの開始と終了の移動に合わせて値を追加・削除するため、行ごとにソート
/// し直す処理は行わない。
fn compute_quantile_window(
    input: &Batch,
    call: &WindowCall,
    function: AggregateFunction,
    entries: &[WindowRow],
    result: &mut [Value],
    context: &mut ExecContext,
) -> Result<(), ExecError> {
    let (quantile_position, method) = quantile_spec(function, &call.arguments)?;
    let value_expr = call.arguments.first().ok_or_else(|| {
        ExecError::new(
            ExecErrorKind::InvalidPlan,
            "quantile value argument is missing",
        )
    })?;
    // パーティションの行ごとに分位点の引数を 1 回だけ評価する。
    let mut values = Vec::with_capacity(entries.len());
    let mut sorted_values = Vec::new();
    for entry in entries {
        let row = RowRef::of(input, entry.index)?;
        let value = eval_expr(value_expr, row, context)?;
        if value.is_null() {
            values.push(None);
        } else {
            sorted_values.push(value.clone());
            values.push(Some(value));
        }
    }
    sorted_values.sort_by(compare_non_null_values);
    sorted_values.dedup_by(|left, right| compare_non_null_values(left, right) == Ordering::Equal);
    let mut ranks = Vec::with_capacity(entries.len());
    for value in &values {
        match value {
            Some(value) => {
                let rank = sorted_values
                    .binary_search_by(|probe| compare_non_null_values(probe, value))
                    .expect("quantile value must exist in sorted values");
                ranks.push(Some(rank));
            }
            None => ranks.push(None),
        }
    }

    let frame = effective_window_frame(call);
    let peers = PeerGroups::new(entries);
    let range_info = if frame.units == WindowFrameUnits::Range && window_frame_has_offset(&frame) {
        Some(RangeOrderInfo::new(entries))
    } else {
        None
    };
    // フレーム境界を先に求め、通常のフレームで境界が単調に進むかを確かめる。
    let mut bounds = Vec::with_capacity(entries.len());
    let mut monotonic = true;
    let mut previous = (0usize, 0usize);
    for position in 0..entries.len() {
        let (start, end) = window_frame_bounds(
            entries,
            position,
            &frame,
            &call.order_by,
            &peers,
            range_info.as_ref(),
        );
        let start = start.min(entries.len());
        let end_exclusive = if end < 0 {
            0
        } else {
            (end as usize + 1).min(entries.len())
        };
        let bound = if start >= end_exclusive {
            (start, start)
        } else {
            (start, end_exclusive)
        };
        if position > 0 && (bound.0 < previous.0 || bound.1 < previous.1) {
            monotonic = false;
        }
        previous = bound;
        bounds.push(bound);
    }

    let mut fenwick = FenwickCounts::new(sorted_values.len());
    let mut current_start = 0usize;
    let mut current_end = 0usize;
    for (row_position, &(start, end)) in bounds.iter().enumerate() {
        if monotonic {
            while current_end < end {
                if let Some(rank) = ranks[current_end] {
                    fenwick.add(rank, 1);
                }
                current_end += 1;
            }
            while current_start < start {
                if let Some(rank) = ranks[current_start] {
                    fenwick.add(rank, -1);
                }
                current_start += 1;
            }
        } else {
            // 境界が単調でない特殊なフレームは、その位置のフレームを作り直す。
            fenwick = FenwickCounts::new(sorted_values.len());
            for rank in ranks.iter().take(end).skip(start) {
                if let Some(rank) = *rank {
                    fenwick.add(rank, 1);
                }
            }
            current_start = start;
            current_end = end;
        }
        result[entries[row_position].index] = quantile_from_fenwick(
            &sorted_values,
            &fenwick,
            quantile_position,
            method,
            call.data_type,
        );
    }
    Ok(())
}

/// 分位点ウィンドウの位置と補間の有無を返す。
fn quantile_spec(
    function: AggregateFunction,
    arguments: &[BoundExpr],
) -> Result<(f64, QuantileMethod), ExecError> {
    match function {
        AggregateFunction::Median => Ok((0.5, QuantileMethod::Continuous)),
        AggregateFunction::QuantileCont | AggregateFunction::QuantileDisc => {
            let Some(BoundExpr::Literal {
                value: Value::Float64(position),
            }) = arguments.get(1)
            else {
                return Err(ExecError::new(
                    ExecErrorKind::InvalidPlan,
                    "quantile position is not a literal",
                ));
            };
            let method = if function == AggregateFunction::QuantileDisc {
                QuantileMethod::Discrete
            } else {
                QuantileMethod::Continuous
            };
            Ok((*position, method))
        }
        _ => Err(ExecError::new(
            ExecErrorKind::InvalidPlan,
            "window function is not a quantile aggregate",
        )),
    }
}

/// フレーム内の値から分位点を求める。
fn quantile_from_fenwick(
    sorted_values: &[Value],
    fenwick: &FenwickCounts,
    position: f64,
    method: QuantileMethod,
    data_type: Type,
) -> Value {
    let count = fenwick.total();
    if count == 0 {
        return Value::Null;
    }
    match method {
        QuantileMethod::Discrete => {
            let p = position.abs().min(1.0);
            let product = p * count as f64;
            let truncated = product as usize;
            let ceiling = if product == truncated as f64 {
                truncated
            } else {
                truncated + 1
            };
            let index = ceiling.saturating_sub(1).min(count - 1);
            let rank = if position < 0.0 {
                count - 1 - index
            } else {
                index
            };
            sorted_values[fenwick.kth(rank as i64 + 1)].clone()
        }
        QuantileMethod::Continuous => {
            let p = if position < 0.0 {
                1.0 + position
            } else {
                position
            };
            let p = p.clamp(0.0, 1.0);
            let index = p * (count - 1) as f64;
            let lower = index as usize;
            let upper = if index == lower as f64 {
                lower
            } else {
                lower + 1
            };
            let fraction = index - lower as f64;
            let left = numeric_value_as_f64(&sorted_values[fenwick.kth(lower as i64 + 1)]);
            let right = numeric_value_as_f64(&sorted_values[fenwick.kth(upper as i64 + 1)]);
            let value = left + (right - left) * fraction;
            match data_type {
                Type::Float32 => Value::Float32(value as f32),
                _ => Value::Float64(value),
            }
        }
    }
}

/// 順位ごとの件数を管理する Fenwick 木。
struct FenwickCounts {
    /// 1 始まりの木。添字 0 は使わない。
    tree: Vec<i64>,
    /// 全体の件数。
    total: i64,
}

impl FenwickCounts {
    /// 順位の数から木を作る。
    fn new(len: usize) -> Self {
        Self {
            tree: vec![0; len + 1],
            total: 0,
        }
    }

    /// 指定した順位の件数を加算する。
    fn add(&mut self, rank: usize, delta: i64) {
        let mut index = rank + 1;
        while index < self.tree.len() {
            self.tree[index] += delta;
            index += index.isolate_lowest_one();
        }
        self.total += delta;
    }

    /// 全体の件数を返す。
    fn total(&self) -> usize {
        usize::try_from(self.total).unwrap_or(0)
    }

    /// 1 始まりの順位 k の要素が入っている順位を返す。
    fn kth(&self, k: i64) -> usize {
        let len = self.tree.len().saturating_sub(1);
        let mut index = 0usize;
        let mut step = 1usize;
        while step * 2 <= len {
            step *= 2;
        }
        let mut remaining = k;
        while step > 0 {
            let next = index + step;
            if next <= len && self.tree[next] < remaining {
                index = next;
                remaining -= self.tree[next];
            }
            step >>= 1;
        }
        index
    }
}
