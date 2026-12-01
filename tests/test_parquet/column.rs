//! `column` モジュールのエラーパスを検証する単体テスト。

use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::error::Error;

/// 行数の揃っていないバッチは、最初に食い違ったカラムの位置とともに拒否される。
#[test]
fn row_count_mismatch_is_rejected() {
    let result = ColumnBatch::new(vec![
        Column::int64(vec![1, 2, 3]),
        Column::boolean(vec![true, false, true]),
        Column::float64(vec![0.5, 1.5]),
    ]);
    assert_eq!(
        result,
        Err(Error::RowCountMismatch {
            index: 2,
            expected: 3,
            actual: 2,
        })
    );
}

/// 有効フラグの個数が値の個数と一致しないカラムは作れない。
#[test]
fn validity_length_mismatch_is_rejected() {
    let result = Column::int64(vec![1, 2, 3]).with_validity(vec![true, false]);
    assert_eq!(
        result,
        Err(Error::ValidityLengthMismatch {
            expected: 3,
            actual: 2,
        })
    );
}

/// NULL の行数は、有効フラグが false の行の数である。有効フラグがなければ 0 である。
#[test]
fn null_count_follows_validity() {
    let column = Column::int64(vec![1, 2, 3]);
    assert_eq!(column.null_count(), 0);
    let column = column
        .with_validity(vec![true, false, false])
        .expect("個数が一致している");
    assert_eq!(column.null_count(), 2);
    assert_eq!(column.len(), 3, "NULL の行も行数に含まれる");
}
