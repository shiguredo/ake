//! String の identity transform のパーティションを検証する。
//!
//! ソースの String (NULL を許容しない) カラムの値ごとにバッチを分割し、値ごとの
//! セグメントへ追記する。保存パスは値の UTF-8 バイト列を URL-safe base64 にした
//! `s_<base64url>` であり、Unicode や空文字列も一意に表現できる。復旧ではパスから元の
//! 文字列へ戻し、値ごとの連番の続きからセグメントを作る。

use ake::action::Action;
use ake::config::{EngineConfig, Retention};
use ake::engine::Engine;
use ake::error::Error;
use ake::id::TableId;
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch, Values};
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema};
use ake::partition::{PartitionKey, PartitionSpec};

use super::{notifications, ready_engine};

/// String の identity transform のソースになる `kind` と、値を持つ `value` のスキーマ。
fn schema() -> Schema {
    Schema::new(vec![
        Field::new("kind", DataType::String),
        Field::new("value", DataType::Int64),
    ])
    .expect("スキーマは正しい")
}

/// `kind` の並びから、ソースと値を組にしたバッチを作る。
fn batch(kinds: &[&str]) -> ColumnBatch {
    ColumnBatch::new(vec![
        Column::string(kinds.iter().map(|kind| String::from(*kind)).collect()),
        Column::int64((0..kinds.len()).map(|index| index as i64 * 10).collect()),
    ])
    .expect("バッチは正しい")
}

/// String の identity transform のテーブルを作る。
fn create_string_identity_table(engine: &mut Engine) -> TableId {
    engine
        .create_table_with_partition("events", schema(), PartitionSpec::identity(0))
        .expect("String の identity transform のテーブルを作れる")
}

/// 通知から、公開されたセグメントの (パス, パーティションキー, 連番) を取り出す。
fn sealed_segments(notifications: &[Notification]) -> Vec<(String, PartitionKey, u64)> {
    notifications
        .iter()
        .filter_map(|notification| match notification {
            Notification::SegmentSealed { segment } => Some((
                segment.path.clone(),
                segment.partition.clone(),
                segment.sequence,
            )),
            _ => None,
        })
        .collect()
}

/// セグメントの Parquet から、`kind` と `value` の並びを読む。
fn rows_of(bytes: &[u8]) -> (Vec<String>, Vec<i64>) {
    let reader = ParquetReader::new(bytes).expect("セグメントを読める");
    let batch = reader.read_row_group(0, 1024).expect("行を読める");
    let Values::String(kinds) = batch.columns()[0].values() else {
        panic!("kind が STRING ではない");
    };
    let Values::Int64(values) = batch.columns()[1].values() else {
        panic!("value が INT64 ではない");
    };
    (kinds.clone(), values.clone())
}

/// 値ごとにバッチを分割し、値ごとのパーティションのセグメントへ追記する。
#[test]
fn append_routes_rows_by_the_string_value() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_string_identity_table(&mut engine);

    // Unicode と空文字列を含む値を、同じ値を離して並べて追加する。パーティションごとに
    // 元の行の順序が保たれることを確かめる
    engine
        .append(table, &batch(&["abc", "", "あ", "abc", "😀", ""]), 0)
        .expect("追加できる");
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let published = notifications(&mut engine);
    let mut sealed = sealed_segments(&published);
    sealed.sort();
    assert_eq!(
        sealed,
        vec![
            (
                "tables/events/p/s_/000000.parquet".to_string(),
                PartitionKey::string_identity(String::new()),
                0
            ),
            (
                "tables/events/p/s_44GC/000000.parquet".to_string(),
                PartitionKey::string_identity(String::from("あ")),
                0
            ),
            (
                "tables/events/p/s_8J-YgA/000000.parquet".to_string(),
                PartitionKey::string_identity(String::from("😀")),
                0
            ),
            (
                "tables/events/p/s_YWJj/000000.parquet".to_string(),
                PartitionKey::string_identity(String::from("abc")),
                0
            ),
        ],
        "値ごとに別のパーティションのセグメントができ、連番はパーティションごとに 0 から始まる"
    );
    assert!(
        published.contains(&Notification::CommitCompleted { commit }),
        "コミットが完了していない"
    );

    // 空文字列のパーティションにも、その値の行だけが入る
    let bytes = storage
        .files
        .get("tables/events/p/s_/000000.parquet")
        .expect("空文字列のパーティションのファイルがある");
    assert_eq!(
        rows_of(bytes),
        (vec![String::new(), String::new()], vec![10, 50])
    );
    // Unicode の値も、同じセグメントにまとまる
    let bytes = storage
        .files
        .get("tables/events/p/s_8J-YgA/000000.parquet")
        .expect("😀 のパーティションのファイルがある");
    assert_eq!(rows_of(bytes), (vec![String::from("😀")], vec![40]));
    let bytes = storage
        .files
        .get("tables/events/p/s_44GC/000000.parquet")
        .expect("あ のパーティションのファイルがある");
    assert_eq!(rows_of(bytes), (vec![String::from("あ")], vec![20]));
}

/// 同じ値へ続けて追記すると、同じセグメントへ追加される。
#[test]
fn append_to_the_same_value_reuses_the_open_segment() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_string_identity_table(&mut engine);
    engine
        .append(table, &batch(&["key"]), 0)
        .expect("追加できる");
    engine
        .append(table, &batch(&["key"]), 0)
        .expect("追加できる");
    engine
        .append(table, &batch(&["other"]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);

    let mut sealed = sealed_segments(&notifications(&mut engine));
    sealed.sort();
    assert_eq!(sealed.len(), 2, "値ごとに 1 つのセグメントになる");
    let segments = engine.segments();
    let key = segments
        .iter()
        .find(|segment| segment.partition == PartitionKey::string_identity(String::from("key")))
        .expect("key のセグメントがある");
    assert_eq!(key.num_rows, Some(2), "同じ値の行は同じセグメントに入る");
    assert_eq!(key.partition_string_identity_value(), Some("key"));
    assert_eq!(key.partition_identity_value(), None);
    assert_eq!(key.partition_start_ms(), None);
}

/// 追加する行がなければ、セグメントを開かない。
#[test]
fn empty_batch_does_not_open_a_segment() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_string_identity_table(&mut engine);
    engine
        .append(table, &batch(&[]), 0)
        .expect("空でも追加できる");
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::CommitCompleted { commit }]
    );
    assert!(
        engine.segments().is_empty(),
        "空のバッチでセグメントができた"
    );
}

/// 復旧後も、値ごとの連番の続きからセグメントを作る。
#[test]
fn recovery_restores_string_identity_sequences_and_values() {
    let config = EngineConfig::new;
    let (mut engine, mut storage) = ready_engine(config());
    let table = create_string_identity_table(&mut engine);
    engine
        .append(table, &batch(&["あ", "", "あ"]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    notifications(&mut engine);
    assert_eq!(engine.segments().len(), 2);

    // 同じストレージから起動し直す
    let mut engine = Engine::new(config()).expect("設定は正しい");
    storage.run(&mut engine);
    let recovered = notifications(&mut engine);
    assert!(
        matches!(recovered.first(), Some(Notification::Ready { .. })),
        "復旧が完了していない: {recovered:?}"
    );
    let table = create_string_identity_table(&mut engine);
    let recovered_values: Vec<PartitionKey> = engine
        .segments()
        .iter()
        .map(|segment| segment.partition.clone())
        .collect();
    assert!(
        recovered_values.contains(&PartitionKey::string_identity(String::from("")))
            && recovered_values.contains(&PartitionKey::string_identity(String::from("あ"))),
        "復旧で String の identity の値が戻っていない: {recovered_values:?}"
    );

    // 復旧で見つけたセグメントの続きの連番になる
    engine
        .append(table, &batch(&["あ", ""]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let mut sealed = sealed_segments(&notifications(&mut engine));
    sealed.sort();
    assert_eq!(
        sealed,
        vec![
            (
                "tables/events/p/s_/000001.parquet".to_string(),
                PartitionKey::string_identity(String::new()),
                1
            ),
            (
                "tables/events/p/s_44GC/000001.parquet".to_string(),
                PartitionKey::string_identity(String::from("あ")),
                1
            ),
        ],
        "値ごとに、復旧で見つけた連番の続きを使う"
    );
}

/// 復旧した Int64 の identity transform のセグメントがあるテーブルは、String のソースで作れない。
#[test]
fn recovery_rejects_a_changed_identity_source_type() {
    // Int64 の identity transform で書いたストレージを作る
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let int_schema = Schema::new(vec![
        Field::new("kind", DataType::Int64),
        Field::new("value", DataType::Int64),
    ])
    .expect("スキーマは正しい");
    let table = engine
        .create_table_with_partition("events", int_schema, PartitionSpec::identity(0))
        .expect("作成できる");
    engine
        .append(
            table,
            &ColumnBatch::new(vec![Column::int64(vec![1]), Column::int64(vec![10])])
                .expect("バッチは正しい"),
            0,
        )
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert_eq!(engine.segments().len(), 1);

    // 同じストレージから起動し直し、String のソースでテーブルを作ろうとする
    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut engine);
    assert_eq!(
        engine.create_table_with_partition("events", schema(), PartitionSpec::identity(0)),
        Err(Error::PartitionKindMismatch {
            name: String::from("events"),
        }),
        "Int64 と String の identity transform を取り違えて受け入れた"
    );
}

/// 長い文字列も、値ごとのセグメントへ分かれる。
#[test]
fn long_string_value_uses_one_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_string_identity_table(&mut engine);
    let long = "x".repeat(100);
    engine
        .append(table, &batch(&[long.as_str(), long.as_str()]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let mut sealed = sealed_segments(&notifications(&mut engine));
    sealed.sort();
    assert_eq!(sealed.len(), 1);
    assert_eq!(sealed[0].2, 0);
    // 保存パスには値そのものが現れず、パスから元の値を戻せる
    assert_eq!(
        sealed[0].1,
        PartitionKey::string_identity(long),
        "長い文字列がパスの往復で失われた"
    );
}

/// NULL を許容しないソースのカラムに NULL の行を追加すると、状態を変えずに拒否する。
#[test]
fn null_source_value_in_a_non_nullable_column_is_rejected() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    let table = create_string_identity_table(&mut engine);
    let batch = ColumnBatch::new(vec![
        Column::string(vec![String::from("a"), String::from("b")])
            .with_validity(vec![true, false])
            .expect("有効フラグは正しい"),
        Column::int64(vec![10, 20]),
    ])
    .expect("バッチは正しい");
    assert_eq!(
        engine.append(table, &batch, 0),
        Err(Error::Parquet {
            error: ake::parquet::error::Error::UnexpectedNull { index: 0 },
        })
    );
    // 拒否した追加は、セグメントも時計も変えない
    assert!(engine.segments().is_empty());
}

/// 値 transform だけのパーティションは、保持期間を設定しても時間では期限切れにならない。
#[test]
fn string_identity_partition_does_not_expire_by_time() {
    let mut config = EngineConfig::new();
    config.retention = Retention {
        max_age_ms: Some(3_600_000),
        table_max_age_ms: std::collections::BTreeMap::new(),
    };
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine
        .create_table_with_partition("events", schema(), PartitionSpec::identity(0))
        .expect("値 transform のテーブルは保持期間つきでも作れる");
    engine.append(table, &batch(&["a"]), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    notifications(&mut engine);

    // 時間を大きく進めても、値 transform だけのパーティションは落ちない
    engine
        .handle_event(ake::event::Event::Tick {
            now_ms: 100 * 3_600_000,
        })
        .expect("ティックを受け付ける");
    storage.run(&mut engine);
    assert!(
        !notifications(&mut engine)
            .iter()
            .any(|notification| matches!(notification, Notification::PartitionDropped { .. })),
        "値 transform だけのパーティションが時間で期限切れになった"
    );
    assert_eq!(engine.segments().len(), 1, "セグメントが落ちている");
}

/// String の identity transform のテーブルには、外からパーティションを指定できない。
#[test]
fn append_to_partition_is_rejected_for_string_identity_tables() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    let table = create_string_identity_table(&mut engine);
    assert_eq!(
        engine.append_to_partition(table, 0, &batch(&["a"])),
        Err(Error::ExplicitPartitionNotSupported { table })
    );
}

/// コンパクションは、同じ値のセグメントをまとめ、パーティションを保つ。
#[test]
fn compaction_keeps_the_string_identity_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_string_identity_table(&mut engine);
    for index in 0..2 {
        engine
            .append(table, &batch(&["abc", "abc"]), index)
            .expect("追加できる");
        engine.commit().expect("コミットできる");
        storage.run(&mut engine);
    }
    notifications(&mut engine);
    let before = engine.segments().to_vec();
    assert_eq!(before.len(), 2, "コミットごとに同じ値のセグメントができる");

    assert!(engine.compact().expect("コンパクションを始められる"));
    storage.run(&mut engine);
    let published = notifications(&mut engine);
    let compacted = published
        .iter()
        .find_map(|notification| match notification {
            Notification::CompactionCompleted { segment, replaced } => {
                Some((segment.clone(), replaced.len()))
            }
            _ => None,
        })
        .expect("コンパクションが完了する");
    assert_eq!(compacted.1, 2, "2 つのセグメントをまとめる");
    assert_eq!(
        compacted.0.partition,
        PartitionKey::string_identity(String::from("abc"))
    );
    assert_eq!(compacted.0.num_rows, Some(4));
    assert_eq!(
        compacted.0.path,
        "tables/events/p/s_YWJj/000000-000001.parquet"
    );
    let bytes = storage
        .files
        .get(&compacted.0.path)
        .expect("まとめたファイルがある");
    let (kinds, values) = rows_of(bytes);
    assert_eq!(kinds, vec![String::from("abc"); 4]);
    assert_eq!(values, vec![0, 10, 0, 10]);
}

/// 復旧では、String の identity transform のパーティションを期限切れにしない。
#[test]
fn string_identity_partitions_are_never_expired() {
    // 保持期間を設定する前に書いたストレージを、保持期間つきの設定で開き直す。値 transform
    // だけのパーティションは受け付けた時刻を持たないため、期限切れの候補にならない
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_string_identity_table(&mut engine);
    engine.append(table, &batch(&["a"]), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    notifications(&mut engine);

    let mut config = EngineConfig::new();
    config.initial_wall_ms = 10_000_000;
    config.retention = Retention {
        max_age_ms: Some(3_600_000),
        table_max_age_ms: std::collections::BTreeMap::new(),
    };
    let mut engine = Engine::new(config).expect("設定は正しい");
    storage.run(&mut engine);
    let ready = notifications(&mut engine);
    assert!(
        matches!(ready.first(), Some(Notification::Ready { .. })),
        "復旧が完了していない: {ready:?}"
    );
    // 期限切れの候補は、テーブルの spec が分かってから数える
    engine
        .create_table_with_partition("events", schema(), PartitionSpec::identity(0))
        .expect("値 transform のテーブルは保持期間つきでも作れる");
    assert_eq!(
        engine.startup_expiry_candidates().partitions,
        0,
        "String の identity transform のパーティションが期限切れの候補になった"
    );
    // ティックが進んでも、String の identity transform のパーティションはドロップしない
    engine
        .handle_event(ake::event::Event::Tick { now_ms: 3_600_000 })
        .expect("ティックを受け付ける");
    assert!(
        !notifications(&mut engine)
            .iter()
            .any(|notification| matches!(notification, Notification::PartitionDropped { .. })),
        "String の identity transform のパーティションがドロップされた"
    );
    assert_eq!(engine.segments().len(), 1);
    assert!(
        !std::iter::from_fn(|| engine.poll_action())
            .any(|action| matches!(action, Action::DeleteDirectory { .. }))
    );
}
