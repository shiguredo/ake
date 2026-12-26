//! `error` モジュールのエラーメッセージを検証する単体テスト。

use ake::parquet::error::Error;
use ake::parquet::schema::DataType;

/// エラーメッセージは、原因と、原因を特定するための具体的な値を示す。
///
/// 期待値と実際の値を持つエラーは、その両方を取り違えずに示す。
#[test]
fn error_messages_describe_the_cause() {
    let cases = [
        (Error::EmptySchema, "schema has no columns"),
        (
            Error::EmptyColumnName { index: 2 },
            "column name is empty: index=2",
        ),
        (
            Error::DuplicateColumnName {
                name: "id".to_string(),
            },
            "column name is duplicated: name=\"id\"",
        ),
        (
            Error::RowCountMismatch {
                index: 1,
                expected: 3,
                actual: 2,
            },
            "row count mismatch: index=1, expected=3, actual=2",
        ),
        (
            Error::ValidityLengthMismatch {
                expected: 3,
                actual: 2,
            },
            "validity length mismatch: expected=3, actual=2",
        ),
        (
            Error::ColumnCountMismatch {
                expected: 2,
                actual: 1,
            },
            "column count mismatch: expected=2, actual=1",
        ),
        (
            Error::ColumnTypeMismatch {
                index: 4,
                expected: DataType::Int64,
                actual: DataType::Int32,
            },
            "column type mismatch: index=4, expected=Int64, actual=Int32",
        ),
        (
            Error::UnexpectedNull { index: 5 },
            "null in a non-nullable column: index=5",
        ),
        (
            Error::RowGroupTooLarge { size: 10, limit: 6 },
            "row group is too large: size=10, limit=6",
        ),
        (
            Error::FooterTooLarge { size: 7 },
            "footer is too large: size=7",
        ),
        (Error::Finished, "encoder is already finished"),
        (
            Error::DuplicateVariantKey {
                key: "status".to_string(),
            },
            "variant object key is duplicated: key=\"status\"",
        ),
        (
            Error::VariantTooDeep { limit: 128 },
            "variant nesting is too deep: limit=128",
        ),
        (
            Error::VariantDecimalOutOfRange { scale: 39 },
            "variant decimal is out of range: scale=39, max_scale=38, max_precision=38",
        ),
        (
            Error::VariantTooLarge {
                size: 4_294_967_296,
            },
            "variant is too large: size=4294967296, limit=4294967295",
        ),
        (
            Error::VariantShreddingDefinitionMismatch {
                index: 1,
                expected_name: "event_ts".to_string(),
                actual_name: "event_time".to_string(),
                expected_type: DataType::Int64,
                actual_type: DataType::String,
            },
            "variant shredding definition mismatch: index=1, expected_name=\"event_ts\", actual_name=\"event_time\", expected_type=Int64, actual_type=String",
        ),
        (
            Error::InvalidFile {
                reason: "file is too short",
            },
            "invalid parquet file: reason=file is too short",
        ),
        (
            Error::UnsupportedFile {
                reason: "page type is not supported",
            },
            "unsupported parquet file: reason=page type is not supported",
        ),
        (
            Error::UnknownColumn {
                name: "missing".to_string(),
            },
            "column is unknown: name=\"missing\"",
        ),
        (
            Error::FooterSizeLimitExceeded { size: 10, limit: 5 },
            "footer size limit exceeded: size=10, limit=5",
        ),
        (
            Error::PageTooLarge { size: 10, limit: 5 },
            "page is too large: size=10, limit=5",
        ),
        (
            Error::DecodedBytesLimitExceeded { limit: 5 },
            "decoded bytes limit exceeded: limit=5",
        ),
        (
            Error::TooManyRows {
                rows: 2000,
                limit: 1000,
            },
            "row group has too many rows: rows=2000, limit=1000",
        ),
        (
            Error::RowGroupOutOfRange { index: 3, count: 2 },
            "row group is out of range: index=3, count=2",
        ),
    ];
    for (error, expected) in cases {
        assert_eq!(
            error.to_string(),
            expected,
            "メッセージが想定と異なる: {error:?}"
        );
    }
}
