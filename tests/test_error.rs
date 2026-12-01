//! `error` モジュールのエラーメッセージと、原因となったエラーの取り出しを検証する単体テスト。

use std::error::Error as _;

use ake::error::Error;
use ake::id::{OperationId, TableId};

/// エラーメッセージは、原因と、原因を特定するための具体的な値を示す。
#[test]
fn error_messages_describe_the_cause() {
    let cases = [
        (
            Error::InvalidName {
                name: "a/b".to_string(),
            },
            "invalid name: name=\"a/b\"",
        ),
        (
            Error::DuplicateTable {
                name: "clock".to_string(),
            },
            "table already exists: name=\"clock\"",
        ),
        (
            Error::UnknownTable {
                table: TableId::new(7),
            },
            "unknown table: id=7",
        ),
        (Error::NotReady, "engine is not ready"),
        (
            Error::Backpressure {
                pending_bytes: 20,
                limit: 16,
            },
            "too many pending writes: pending_bytes=20, limit=16",
        ),
        (
            Error::SequenceExhausted {
                table: TableId::new(3),
            },
            "segment sequence exhausted: table=3",
        ),
        (
            Error::UnknownOperation {
                operation: OperationId::new(8),
            },
            "unknown operation: id=8",
        ),
        (
            Error::UnexpectedEvent {
                operation: OperationId::new(9),
            },
            "unexpected event for operation: id=9",
        ),
        (
            Error::InvalidJson {
                position: 4,
                message: "unexpected char".to_string(),
            },
            "invalid json: position=4, message=unexpected char",
        ),
        (
            Error::JsonNumberOutOfRange { position: 7 },
            "json number is out of range: position=7",
        ),
        (
            Error::DuplicateJsonKey {
                position: 0,
                key: "status".to_string(),
            },
            "json object key is duplicated: position=0, key=\"status\"",
        ),
        (
            Error::JsonNotObject { position: 2 },
            "json value is not an object: position=2",
        ),
        (
            Error::JsonValueMissing {
                column: "event_time".to_string(),
                key: "time".to_string(),
            },
            "json value is missing: column=\"event_time\", key=\"time\"",
        ),
        (
            Error::JsonTypeMismatch {
                column: "status".to_string(),
                position: 11,
            },
            "json value does not match the column type: column=\"status\", position=11",
        ),
        (
            Error::InvalidJsonTimestamp {
                column: "event_time".to_string(),
                position: 9,
            },
            "json value is not a valid timestamp: column=\"event_time\", position=9",
        ),
        (
            Error::Parquet {
                error: ake::parquet::error::Error::Finished,
            },
            "parquet encoder error: encoder is already finished",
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

/// エンコーダーのエラーを包んだエラーだけが、原因となったエラーを返す。
#[test]
fn source_is_available_only_for_encoder_errors() {
    let wrapped = Error::Parquet {
        error: ake::parquet::error::Error::Finished,
    };
    let source = wrapped
        .source()
        .expect("エンコーダーのエラーは原因として取り出せる");
    assert_eq!(source.to_string(), "encoder is already finished");

    assert!(
        Error::NotReady.source().is_none(),
        "原因のないエラーが原因を返した"
    );
}
