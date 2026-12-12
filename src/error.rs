//! エンジンが返すエラーを定義する。

use alloc::string::String;

use crate::id::{OperationId, TableId};

/// `ake` の操作が返すエラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// テーブル名として使えない名前である。
    ///
    /// 1 バイト以上 64 バイト以下の ASCII 英数字・`_`・`-` だけが使える。
    InvalidName {
        /// 拒否した名前。
        name: String,
    },
    /// パーティションの幅が 0 である。
    InvalidPartitionMs,
    /// パーティションの幅が、標準の時間 transform の単位に合わない。
    InvalidPartitionWidth {
        /// 設定されたパーティションの幅 (ミリ秒)。
        partition_ms: u64,
        /// 単位の幅 (ミリ秒)。
        unit_ms: u64,
    },
    /// 保持期間がパーティションの幅より短い。
    RetentionShorterThanPartition {
        /// 設定された保持期間 (ミリ秒)。
        max_age_ms: u64,
        /// パーティションの幅 (ミリ秒)。
        partition_ms: u64,
    },
    /// テーブルごとの保持期間が、ストア全体の保持期間より長い。
    TableRetentionExceedsStore {
        /// テーブルに設定された保持期間 (ミリ秒)。
        max_age_ms: u64,
        /// ストア全体の保持期間 (ミリ秒)。
        store_max_age_ms: u64,
    },
    /// Ake が内部で使う予約カラム名である。
    ReservedColumnName {
        /// 拒否したカラム名。
        name: String,
    },
    /// 同じ名前のテーブルが既にある。
    DuplicateTable {
        /// 重複しているテーブル名。
        name: String,
    },
    /// 存在しないテーブルを指定した。
    UnknownTable {
        /// 指定されたテーブルの ID。
        table: TableId,
    },
    /// テーブルのスキーマが、既存のカラムを変えずに末尾へ追加する形になっていない。
    SchemaChangeNotAppendOnly {
        /// 変更しようとしたテーブルの名前。
        name: String,
    },
    /// 起動時の復旧が完了していない、または復旧に失敗している。
    NotReady,
    /// コンパクションが進行中であるため、セグメントを一覧から外せない。
    ///
    /// 進行中のコンパクションの入力を一覧から外すと、完了したときに出力を元の位置へ
    /// 戻せない。完了を待ってから、もう一度呼ぶこと。
    CompactionInProgress,
    /// 単調に増加しなければならない時刻が、前に受け付けた値より小さかった。
    ///
    /// このエラーを返した場合、エンジンの状態は変化しない。
    MonotonicTimeWentBackwards {
        /// 前に受け付けた単調時計の値 (ミリ秒)。
        last_ms: u64,
        /// 通知された単調時計の値 (ミリ秒)。
        now_ms: u64,
    },
    /// 完了していない書き込みが上限を超えているため、行を追加できない。
    ///
    /// 追加しようとしたバッチは取り込まれていない。
    Backpressure {
        /// 完了していない書き込みのバイト数。
        pending_bytes: u64,
        /// 完了していない書き込みのバイト数の上限。
        limit: u64,
    },
    /// テーブルのセグメントの連番を使い切ったため、新しいセグメントを開けない。
    ///
    /// 連番は符号なし 64 bit 整数であり、同じパーティションで最大の連番を持つセグメントが
    /// 既にある場合に発生する。追加しようとしたバッチは取り込まれていない。
    SequenceExhausted {
        /// 連番を使い切ったテーブルの ID。
        table: TableId,
    },
    /// 追記先に指定したパーティションの開始時刻が、パーティションの幅に整列していない。
    ///
    /// 復旧は整列したパーティションのパスだけを受け付けるため、このようなパーティションへ
    /// 書くと、次に起動したときに復旧に失敗する。追加しようとしたバッチは取り込まれていない。
    UnalignedPartition {
        /// 追記先に指定したパーティションの開始時刻 (エポックミリ秒)。
        partition_start_ms: u64,
        /// 設定されたパーティションの幅 (ミリ秒)。
        partition_ms: u64,
    },
    /// 期限切れで削除待ちの、または削除を依頼中のパーティションへ行を追加しようとした。
    ///
    /// パーティションのディレクトリの削除と競合すると、追加した行が失われる。削除が
    /// 完了するのを待ってから追加すること。追加しようとしたバッチは取り込まれていない。
    PartitionBeingDropped {
        /// 追記先に指定したテーブルの ID。
        table: TableId,
        /// 追記先に指定したパーティションの開始時刻 (エポックミリ秒)。
        partition_start_ms: u64,
    },
    /// パーティションの指定が正しくない。
    InvalidPartitionSpec {
        /// 正しくないと判断した理由。
        reason: &'static str,
    },
    /// 値 transform のソースに指定したカラムの位置が、スキーマの範囲を超えている。
    UnknownPartitionSource {
        /// 指定されたカラムの位置 (0 始まり)。
        index: usize,
    },
    /// 値 transform のソースに指定したカラムが Int64 ではない。
    ///
    /// 値 transform のうち bucket / truncate / void は Int64 のカラムだけを扱う。
    PartitionSourceNotInt64 {
        /// ソースに指定したカラムの名前。
        name: String,
    },
    /// identity transform のソースに指定したカラムが Int64 でも String でもない。
    ///
    /// identity transform は Int64 か String のカラムだけを扱う。
    PartitionSourceNotIdentityType {
        /// ソースに指定したカラムの名前。
        name: String,
    },
    /// identity transform のパーティションを、保持期間つきのストアで作ろうとした。
    ///
    /// identity transform のパーティションは受け付けた時刻を持たないため、期限切れにできない。
    IdentityPartitionWithRetention {
        /// 作ろうとしたテーブルの名前。
        name: String,
    },
    /// identity 以外の値 transform のパーティションを、保持期間つきのストアで作ろうとした。
    ///
    /// bucket / truncate / void のパーティションは受け付けた時刻を持たないため、
    /// 期限切れにできない。
    ValuePartitionWithRetention {
        /// 作ろうとしたテーブルの名前。
        name: String,
        /// 作ろうとしたパーティションの transform の名前。
        transform: String,
    },
    /// 複数フィールドのパーティションを、保持期間つきのストアで作ろうとした。
    ///
    /// 期限はパーティションの開始時刻だけで決まるため、複数フィールドの spec には
    /// リテンションを適用できない。
    CompositePartitionWithRetention {
        /// 作ろうとしたテーブルの名前。
        name: String,
    },
    /// 値 transform のテーブルに、追記先の時間パーティションを明示した。
    ///
    /// 値 transform の追記先は行の値から決まるため、外から指定できない。
    ExplicitPartitionNotSupported {
        /// 追記しようとしたテーブルの ID。
        table: TableId,
    },
    /// 復旧で見つけたセグメントのパーティションの種類が、テーブルの spec と違う。
    PartitionKindMismatch {
        /// 種類が合わなかったテーブルの名前。
        name: String,
    },
    /// 依頼していない、または既に結果を受け取った I/O 操作の結果を通知された。
    UnknownOperation {
        /// 通知された操作の ID。
        operation: OperationId,
    },
    /// I/O 操作の種類に合わない形式で結果を通知された。
    ///
    /// ファイルの列挙の成功を [`crate::event::Event::IoCompleted`] で通知した場合や、
    /// 列挙以外の操作の成功を [`crate::event::Event::Listed`] で通知した場合に発生する。
    UnexpectedEvent {
        /// 通知された操作の ID。
        operation: OperationId,
    },
    /// JSON として解釈できない。
    InvalidJson {
        /// 問題が見つかった位置 (テキストの先頭からのバイト数)。
        position: usize,
        /// パーサーのエラーメッセージ。
        message: String,
    },
    /// JSON の数値が、保存できる範囲を超えている。
    ///
    /// 整数は 10 進数で 38 桁まで、小数と指数表記は 64 bit 浮動小数点数の有限の値まで保存できる。
    JsonNumberOutOfRange {
        /// 数値の位置 (テキストの先頭からのバイト数)。
        position: usize,
    },
    /// JSON のオブジェクトが同じキーを 2 つ以上持っている。
    DuplicateJsonKey {
        /// オブジェクトの位置 (テキストの先頭からのバイト数)。
        position: usize,
        /// 重複しているキー。
        key: String,
    },
    /// 型付きのカラムへ写す JSON が、オブジェクトではない。
    JsonNotObject {
        /// 値の位置 (テキストの先頭からのバイト数)。
        position: usize,
    },
    /// NULL を許容しないカラムへ写す値が、JSON にない。
    ///
    /// キーがない場合と、値が `null` の場合に発生する。
    JsonValueMissing {
        /// 写す先のカラム名。
        column: String,
        /// 値を探した JSON のキー。
        key: String,
    },
    /// JSON の値の種類が、写す先のカラムのデータ型に合わない。
    JsonTypeMismatch {
        /// 写す先のカラム名。
        column: String,
        /// 値の位置 (テキストの先頭からのバイト数)。
        position: usize,
    },
    /// JSON の値を時刻として解釈できない。
    ///
    /// カラムに指定した表記に合わない場合、存在しない日付や時刻の場合、保存できる範囲を
    /// 超えている場合に発生する。
    InvalidJsonTimestamp {
        /// 写す先のカラム名。
        column: String,
        /// 値の位置 (テキストの先頭からのバイト数)。
        position: usize,
    },
    /// JSON テーブルの VARIANT の Shredding の指定が正しくない。
    ///
    /// 宣言していないキーを指定した、同じキーを 2 つ以上指定した、または Shredding に
    /// 対応していないデータ型のキーを指定した場合に発生する。
    InvalidJsonShredding {
        /// 問題のある JSON のキー。
        key: String,
        /// 正しくないと判断した理由。
        reason: &'static str,
    },
    /// セグメントのエンコードに失敗した。
    Parquet {
        /// エンコーダーが返したエラー。
        error: crate::parquet::error::Error,
    },
}

impl core::fmt::Display for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Error::InvalidName { name } => write!(f, "invalid name: name={name:?}"),
            Error::InvalidPartitionMs => {
                write!(f, "partition_ms must be greater than zero")
            }
            Error::InvalidPartitionWidth {
                partition_ms,
                unit_ms,
            } => write!(
                f,
                "partition_ms must divide the partition unit: partition_ms={partition_ms}, unit_ms={unit_ms}"
            ),
            Error::RetentionShorterThanPartition {
                max_age_ms,
                partition_ms,
            } => write!(
                f,
                "retention max_age_ms must be greater than or equal to partition_ms: max_age_ms={max_age_ms}, partition_ms={partition_ms}"
            ),
            Error::TableRetentionExceedsStore {
                max_age_ms,
                store_max_age_ms,
            } => write!(
                f,
                "table retention max_age_ms must be less than or equal to store retention: max_age_ms={max_age_ms}, store_max_age_ms={store_max_age_ms}"
            ),
            Error::ReservedColumnName { name } => {
                write!(f, "column name is reserved by Ake: name={name:?}")
            }
            Error::DuplicateTable { name } => write!(f, "table already exists: name={name:?}"),
            Error::UnknownTable { table } => write!(f, "unknown table: id={}", table.get()),
            Error::SchemaChangeNotAppendOnly { name } => {
                write!(f, "schema change must only append columns: name={name:?}")
            }
            Error::NotReady => write!(f, "engine is not ready"),
            Error::CompactionInProgress => write!(f, "compaction is in progress"),
            Error::MonotonicTimeWentBackwards { last_ms, now_ms } => write!(
                f,
                "monotonic time went backwards: last_ms={last_ms}, now_ms={now_ms}"
            ),
            Error::Backpressure {
                pending_bytes,
                limit,
            } => write!(
                f,
                "too many pending writes: pending_bytes={pending_bytes}, limit={limit}"
            ),
            Error::SequenceExhausted { table } => {
                write!(f, "segment sequence exhausted: table={}", table.get())
            }
            Error::UnalignedPartition {
                partition_start_ms,
                partition_ms,
            } => write!(
                f,
                "partition start is not aligned to the partition width: partition_start_ms={partition_start_ms}, partition_ms={partition_ms}"
            ),
            Error::PartitionBeingDropped {
                table,
                partition_start_ms,
            } => write!(
                f,
                "partition is being dropped: table={}, partition_start_ms={partition_start_ms}",
                table.get()
            ),
            Error::InvalidPartitionSpec { reason } => {
                write!(f, "invalid partition spec: reason={reason}")
            }
            Error::UnknownPartitionSource { index } => {
                write!(f, "partition source column is out of range: index={index}")
            }
            Error::PartitionSourceNotInt64 { name } => {
                write!(f, "partition source column must be int64: name={name:?}")
            }
            Error::PartitionSourceNotIdentityType { name } => write!(
                f,
                "partition source column must be int64 or string for the identity transform: name={name:?}"
            ),
            Error::IdentityPartitionWithRetention { name } => write!(
                f,
                "identity partition cannot be combined with retention: name={name:?}"
            ),
            Error::ValuePartitionWithRetention { name, transform } => write!(
                f,
                "value partition cannot be combined with retention: name={name:?}, transform={transform}"
            ),
            Error::CompositePartitionWithRetention { name } => write!(
                f,
                "composite partition cannot be combined with retention: name={name:?}"
            ),
            Error::ExplicitPartitionNotSupported { table } => write!(
                f,
                "explicit partition is not supported for a value transform partition table: table={}",
                table.get()
            ),
            Error::PartitionKindMismatch { name } => write!(
                f,
                "partition kind of the recovered segments does not match the table spec: name={name:?}"
            ),
            Error::UnknownOperation { operation } => {
                write!(f, "unknown operation: id={}", operation.get())
            }
            Error::UnexpectedEvent { operation } => {
                write!(f, "unexpected event for operation: id={}", operation.get())
            }
            Error::InvalidJson { position, message } => {
                write!(f, "invalid json: position={position}, message={message}")
            }
            Error::JsonNumberOutOfRange { position } => {
                write!(f, "json number is out of range: position={position}")
            }
            Error::DuplicateJsonKey { position, key } => {
                write!(
                    f,
                    "json object key is duplicated: position={position}, key={key:?}"
                )
            }
            Error::JsonNotObject { position } => {
                write!(f, "json value is not an object: position={position}")
            }
            Error::JsonValueMissing { column, key } => {
                write!(f, "json value is missing: column={column:?}, key={key:?}")
            }
            Error::JsonTypeMismatch { column, position } => {
                write!(
                    f,
                    "json value does not match the column type: column={column:?}, position={position}"
                )
            }
            Error::InvalidJsonTimestamp { column, position } => {
                write!(
                    f,
                    "json value is not a valid timestamp: column={column:?}, position={position}"
                )
            }
            Error::InvalidJsonShredding { key, reason } => {
                write!(f, "invalid json shredding: key={key:?}, reason={reason}")
            }
            Error::Parquet { error } => write!(f, "parquet encoder error: {error}"),
        }
    }
}

impl core::error::Error for Error {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Error::Parquet { error } => Some(error),
            _ => None,
        }
    }
}
