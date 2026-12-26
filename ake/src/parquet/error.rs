//! エンコーダーと Reader が返すエラーを定義する。

use alloc::string::String;

use crate::parquet::schema::DataType;

/// Parquet のエンコードと読み出しの操作が返すエラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// スキーマにカラムが 1 つもない。
    EmptySchema,
    /// カラム名が空文字列である。
    EmptyColumnName {
        /// 該当するカラムの位置。
        index: usize,
    },
    /// カラム名が重複している。
    DuplicateColumnName {
        /// 重複しているカラム名。
        name: String,
    },
    /// バッチ内でカラムの行数が揃っていない。
    RowCountMismatch {
        /// 該当するカラムの位置。
        index: usize,
        /// 先頭カラムの行数。
        expected: usize,
        /// 該当するカラムの行数。
        actual: usize,
    },
    /// 有効フラグの個数が値の個数と一致しない。
    ValidityLengthMismatch {
        /// 値の個数。
        expected: usize,
        /// 有効フラグの個数。
        actual: usize,
    },
    /// バッチのカラム数がスキーマと一致しない。
    ColumnCountMismatch {
        /// スキーマのカラム数。
        expected: usize,
        /// バッチのカラム数。
        actual: usize,
    },
    /// バッチのカラムのデータ型がスキーマと一致しない。
    ColumnTypeMismatch {
        /// 該当するカラムの位置。
        index: usize,
        /// スキーマが定めるデータ型。
        expected: DataType,
        /// バッチのカラムのデータ型。
        actual: DataType,
    },
    /// NULL を許容しないカラムに NULL の行が含まれている。
    UnexpectedNull {
        /// 該当するカラムの位置。
        index: usize,
    },
    /// バッチを追加すると未確定のローグループが上限サイズを超える。
    ///
    /// 先にローグループを確定してから追加し直すか、バッチを分割する必要がある。
    RowGroupTooLarge {
        /// 追加した場合のローグループの概算サイズ (バイト)。
        size: usize,
        /// ローグループの概算サイズの上限 (バイト)。
        limit: usize,
    },
    /// 行 ID の計算が `i64` の範囲を超えた。
    RowIdOverflow,
    /// Footer のメタデータが Parquet で表現できるサイズを超えている。
    ///
    /// ローグループの数が多すぎる場合に発生する。
    FooterTooLarge {
        /// Footer のメタデータのサイズ (バイト)。
        size: usize,
    },
    /// `finish()` 済みのエンコーダーに対して操作した。
    Finished,
    /// Variant のオブジェクトが同じキーを 2 つ以上持っている。
    DuplicateVariantKey {
        /// 重複しているキー。
        key: String,
    },
    /// Variant の配列とオブジェクトの入れ子が深すぎる。
    VariantTooDeep {
        /// 受け付ける入れ子の深さの上限。
        limit: usize,
    },
    /// Variant の 10 進数が表現できる範囲を超えている。
    ///
    /// 小数点以下の桁数が 38 を超えているか、絶対値が 10 進数で 38 桁を超えている。
    VariantDecimalOutOfRange {
        /// 指定された小数点以下の桁数。
        scale: u8,
    },
    /// Variant をエンコードした結果が、形式の表現できる大きさを超える。
    ///
    /// 文字列の長さ、配列やオブジェクトの要素数とバイト数、辞書のキーの数とバイト数は、
    /// いずれも符号なし 32 bit 整数で表現される。
    VariantTooLarge {
        /// 表現できなかった大きさ。
        size: usize,
    },
    /// Variant の Shredding の定義が正しくない。
    InvalidVariantShredding {
        /// 正しくないと判断した理由。
        reason: &'static str,
    },
    /// Variant の値が持つ Shredding したフィールドの数が、スキーマの定義と一致しない。
    ///
    /// Shredding されていない値は、フィールドの数が 0 として扱う。
    ///
    /// Shredding するカラムへは、[`crate::parquet::variant::encode_shredded`] が返す値を
    /// 渡さなければならない。フィールドの数は同じで、名前・型・順序が異なる場合は
    /// [`Error::VariantShreddingDefinitionMismatch`] を返す。
    VariantShreddingMismatch {
        /// スキーマが定める、Shredding したフィールドの数。
        expected: usize,
        /// 値が持つ、Shredding したフィールドの数。
        actual: usize,
    },
    /// Variant の値が持つ Shredding の定義が、スキーマの定義と一致しない。
    ///
    /// フィールドの数は同じだが、名前・型・順序のいずれかが異なる場合に返す。
    /// Shredding するカラムへは、スキーマと同じ定義で
    /// [`crate::parquet::variant::encode_shredded`] した値を渡さなければならない。
    VariantShreddingDefinitionMismatch {
        /// 一致しなかったフィールドの位置。
        index: usize,
        /// スキーマが定めるフィールドの名前。
        expected_name: String,
        /// 値が持つフィールドの名前。
        actual_name: String,
        /// スキーマが定めるフィールドのデータ型。
        expected_type: DataType,
        /// 値が持つフィールドのデータ型。
        actual_type: DataType,
    },
    /// 読もうとしたバイト列が、Parquet ファイルとして正しくない。
    ///
    /// 壊れている、途中で切れている、または内容が矛盾している。
    InvalidFile {
        /// 正しくないと判断した理由。
        reason: &'static str,
    },
    /// 読もうとした Parquet ファイルが、この Reader の対応していない形である。
    ///
    /// Reader が読めるのは、このエンコーダーが書く形のファイルだけである。
    UnsupportedFile {
        /// 対応していないと判断した理由。
        reason: &'static str,
    },
    /// 読み出し対象のカラム名が、スキーマに存在しない。
    UnknownColumn {
        /// 見つからなかったカラム名。
        name: String,
    },
    /// Footer のメタデータのサイズが、読み出しの上限を超えている。
    FooterSizeLimitExceeded {
        /// Footer のメタデータのサイズ (バイト)。
        size: usize,
        /// 指定された上限 (バイト)。
        limit: usize,
    },
    /// ページの展開後のサイズが、読み出しの上限を超えている。
    PageTooLarge {
        /// ページの展開後のサイズ (バイト)。
        size: usize,
        /// 指定された上限 (バイト)。
        limit: usize,
    },
    /// 読み出した値が占める推定バイト数の合計が、読み出しの上限を超えている。
    DecodedBytesLimitExceeded {
        /// 指定された上限 (バイト)。
        limit: usize,
    },
    /// 読もうとしたローグループの行数が、指定した上限を超えている。
    TooManyRows {
        /// ローグループの行数。
        rows: u64,
        /// 指定された行数の上限。
        limit: usize,
    },
    /// 存在しないローグループを指定した。
    RowGroupOutOfRange {
        /// 指定されたローグループの位置。
        index: usize,
        /// ファイルが持つローグループの数。
        count: usize,
    },
}

impl core::fmt::Display for Error {
    #[optimize(size)]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Error::EmptySchema => write!(f, "schema has no columns"),
            Error::EmptyColumnName { index } => {
                write!(f, "column name is empty: index={index}")
            }
            Error::DuplicateColumnName { name } => {
                write!(f, "column name is duplicated: name={name:?}")
            }
            Error::RowCountMismatch {
                index,
                expected,
                actual,
            } => write!(
                f,
                "row count mismatch: index={index}, expected={expected}, actual={actual}"
            ),
            Error::ValidityLengthMismatch { expected, actual } => write!(
                f,
                "validity length mismatch: expected={expected}, actual={actual}"
            ),
            Error::UnexpectedNull { index } => {
                write!(f, "null in a non-nullable column: index={index}")
            }
            Error::ColumnCountMismatch { expected, actual } => write!(
                f,
                "column count mismatch: expected={expected}, actual={actual}"
            ),
            Error::ColumnTypeMismatch {
                index,
                expected,
                actual,
            } => write!(
                f,
                "column type mismatch: index={index}, expected={expected:?}, actual={actual:?}"
            ),
            Error::RowGroupTooLarge { size, limit } => {
                write!(f, "row group is too large: size={size}, limit={limit}")
            }
            Error::RowIdOverflow => write!(f, "row id exceeds the i64 range"),
            Error::FooterTooLarge { size } => {
                write!(f, "footer is too large: size={size}")
            }
            Error::Finished => write!(f, "encoder is already finished"),
            Error::DuplicateVariantKey { key } => {
                write!(f, "variant object key is duplicated: key={key:?}")
            }
            Error::VariantTooDeep { limit } => {
                write!(f, "variant nesting is too deep: limit={limit}")
            }
            Error::VariantDecimalOutOfRange { scale } => write!(
                f,
                "variant decimal is out of range: scale={scale}, max_scale=38, max_precision=38"
            ),
            Error::VariantTooLarge { size } => {
                write!(f, "variant is too large: size={size}, limit={}", u32::MAX)
            }
            Error::InvalidVariantShredding { reason } => {
                write!(f, "invalid variant shredding: reason={reason}")
            }
            Error::VariantShreddingMismatch { expected, actual } => write!(
                f,
                "variant shredding mismatch: expected={expected}, actual={actual}"
            ),
            Error::VariantShreddingDefinitionMismatch {
                index,
                expected_name,
                actual_name,
                expected_type,
                actual_type,
            } => write!(
                f,
                "variant shredding definition mismatch: index={index}, expected_name={expected_name:?}, actual_name={actual_name:?}, expected_type={expected_type:?}, actual_type={actual_type:?}"
            ),
            Error::InvalidFile { reason } => write!(f, "invalid parquet file: reason={reason}"),
            Error::UnsupportedFile { reason } => {
                write!(f, "unsupported parquet file: reason={reason}")
            }
            Error::UnknownColumn { name } => {
                write!(f, "column is unknown: name={name:?}")
            }
            Error::FooterSizeLimitExceeded { size, limit } => {
                write!(f, "footer size limit exceeded: size={size}, limit={limit}")
            }
            Error::PageTooLarge { size, limit } => {
                write!(f, "page is too large: size={size}, limit={limit}")
            }
            Error::DecodedBytesLimitExceeded { limit } => {
                write!(f, "decoded bytes limit exceeded: limit={limit}")
            }
            Error::TooManyRows { rows, limit } => {
                write!(f, "row group has too many rows: rows={rows}, limit={limit}")
            }
            Error::RowGroupOutOfRange { index, count } => {
                write!(f, "row group is out of range: index={index}, count={count}")
            }
        }
    }
}

impl core::error::Error for Error {}
