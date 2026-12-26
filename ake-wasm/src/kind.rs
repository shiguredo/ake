//! JavaScript との間で種別を伝える列挙型を定義する。
//!
//! JavaScript 側には同じ名前と値のオブジェクトとして公開されるため、
//! 値を JavaScript 側で定義し直す必要はない。

use wasm_bindgen::prelude::wasm_bindgen;

/// エンジンが依頼する I/O 操作の種類。
#[wasm_bindgen]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionKind {
    /// ストアにあるすべてのファイルの列挙。
    List = 0,
    /// 空のファイルの作成。
    Create = 1,
    /// ファイルへの書き込み。
    Write = 2,
    /// ストレージへの同期。
    Sync = 3,
    /// 名前の変更。
    Rename = 4,
    /// ファイルの削除。
    Delete = 5,
    /// ファイルの全体の読み込み。
    Read = 6,
    /// ディレクトリの再帰的な削除。
    DeleteDirectory = 7,
}

/// エンジンからの通知の種類。
#[wasm_bindgen]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationKind {
    /// 起動時の復旧の完了。
    Ready = 0,
    /// 起動時の復旧の失敗。
    RecoveryFailed = 1,
    /// セグメントの公開。
    SegmentSealed = 2,
    /// セグメントの破棄。
    SegmentFailed = 3,
    /// コミットの完了。
    CommitCompleted = 4,
    /// コミットの失敗。
    CommitFailed = 5,
    /// コンパクションの完了。
    CompactionCompleted = 6,
    /// コンパクションの中止。
    CompactionFailed = 7,
    /// 期限切れのパーティションのドロップ。
    PartitionDropped = 8,
    /// 期限切れのパーティションのドロップに失敗した。
    PartitionDropFailed = 9,
    /// リテンションによるコンパクションの中止。
    CompactionCancelledByRetention = 10,
}

/// カラムのデータ型。
#[wasm_bindgen]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    /// 真偽値。
    Boolean = 0,
    /// 符号付き 32 bit 整数。
    Int32 = 1,
    /// 符号付き 64 bit 整数。
    Int64 = 2,
    /// 32 bit 浮動小数点数。
    Float32 = 3,
    /// 64 bit 浮動小数点数。
    Float64 = 4,
    /// 任意のバイト列。
    Binary = 5,
    /// UTF-8 文字列。
    String = 6,
    /// UTC の 1970-01-01T00:00:00 からのマイクロ秒で表す timestamp。
    Timestamp = 7,
    /// 1970-01-01 からの日数で表す date。
    Date = 8,
    /// 真夜中からのマイクロ秒で表す time。
    Time = 9,
}

/// JSON の値を写す先の、型付きのカラムのデータ型。
///
/// 時刻は、JSON の中での表記ごとに値を分けている。
#[wasm_bindgen]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonColumnType {
    /// 真偽値。
    Boolean = 0,
    /// 符号付き 64 bit 整数。
    Int64 = 1,
    /// 64 bit 浮動小数点数。
    Float64 = 2,
    /// UTF-8 文字列。
    String = 3,
    /// 時刻。RFC 3339 の文字列から変換する。
    TimestampRfc3339 = 4,
    /// 時刻。1970-01-01T00:00:00 (UTC) からの秒数を表す数値から変換する。
    TimestampUnixSeconds = 5,
    /// 時刻。1970-01-01T00:00:00 (UTC) からのミリ秒数を表す数値から変換する。
    TimestampUnixMillis = 6,
}

/// ページの圧縮方式。
#[wasm_bindgen]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionCodec {
    /// 圧縮しない。
    Uncompressed = 0,
    /// Zstandard で圧縮する。
    Zstd = 1,
}

/// 行の追加の結果。
#[wasm_bindgen]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendOutcome {
    /// 追加した。
    Appended = 0,
    /// 完了していない書き込みが多すぎるため、追加を拒否した。
    Backpressure = 1,
}
