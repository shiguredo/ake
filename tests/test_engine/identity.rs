//! identity transform のパーティションを検証する。
//!
//! ソースの Int64 カラムの値ごとにバッチを分割し、値ごとのセグメントへ追記する。
//! パーティションキーは時間 transform と区別され、保存パスは `i64_<16 桁 16 進>` に
//! なる。負の値も two's complement で表現し、復旧で元の値へ戻せる。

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

/// identity transform のソースになる `kind` と、値を持つ `value` のスキーマ。
fn schema() -> Schema {
    Schema::new(vec![
        Field::new("kind", DataType::Int64),
        Field::new("value", DataType::Int64),
    ])
    .expect("スキーマは正しい")
}

/// `kind` の並びから、ソースと値を組にしたバッチを作る。
fn batch(kinds: &[i64]) -> ColumnBatch {
    ColumnBatch::new(vec![
        Column::int64(kinds.to_vec()),
        Column::int64(kinds.iter().map(|kind| kind * 10).collect()),
    ])
    .expect("バッチは正しい")
}

/// identity transform のテーブルを作る。
fn create_identity_table(engine: &mut Engine) -> TableId {
    engine
        .create_table_with_partition("events", schema(), PartitionSpec::identity(0))
        .expect("identity transform のテーブルを作れる")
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
fn rows_of(bytes: &[u8]) -> (Vec<i64>, Vec<i64>) {
    let reader = ParquetReader::new(bytes).expect("セグメントを読める");
    let batch = reader.read_row_group(0, 1024).expect("行を読める");
    let Values::Int64(kinds) = batch.columns()[0].values() else {
        panic!("kind が INT64 ではない");
    };
    let Values::Int64(values) = batch.columns()[1].values() else {
        panic!("value が INT64 ではない");
    };
    (kinds.clone(), values.clone())
}

/// 値ごとにバッチを分割し、値ごとのパーティションのセグメントへ追記する。
#[test]
fn append_routes_rows_by_the_identity_value() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_identity_table(&mut engine);

    // 同じ値の行を離して追加し、パーティションごとに元の行の順序が保たれることを確かめる
    engine
        .append(table, &batch(&[2, -1, 2, 5, -1]), 0)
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
                "tables/events/p/i64_0000000000000002/000000.parquet".to_string(),
                PartitionKey::identity(2),
                0
            ),
            (
                "tables/events/p/i64_0000000000000005/000000.parquet".to_string(),
                PartitionKey::identity(5),
                0
            ),
            (
                "tables/events/p/i64_ffffffffffffffff/000000.parquet".to_string(),
                PartitionKey::identity(-1),
                0
            ),
        ],
        "値ごとに別のパーティションのセグメントができ、連番はパーティションごとに 0 から始まる"
    );
    assert!(
        published.contains(&Notification::CommitCompleted { commit }),
        "コミットが完了していない"
    );

    // 負の値も含めて、どのファイルにもそのパーティションの値の行だけが入る
    let bytes = storage
        .files
        .get("tables/events/p/i64_ffffffffffffffff/000000.parquet")
        .expect("-1 のパーティションのファイルがある");
    assert_eq!(rows_of(bytes), (vec![-1, -1], vec![-10, -10]));
    let bytes = storage
        .files
        .get("tables/events/p/i64_0000000000000002/000000.parquet")
        .expect("2 のパーティションのファイルがある");
    assert_eq!(rows_of(bytes), (vec![2, 2], vec![20, 20]));
    let bytes = storage
        .files
        .get("tables/events/p/i64_0000000000000005/000000.parquet")
        .expect("5 のパーティションのファイルがある");
    assert_eq!(rows_of(bytes), (vec![5], vec![50]));
}

/// 同じパーティションへ続けて追記すると、同じセグメントへ追加される。
#[test]
fn append_to_the_same_value_reuses_the_open_segment() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_identity_table(&mut engine);
    engine.append(table, &batch(&[1]), 0).expect("追加できる");
    engine.append(table, &batch(&[1]), 0).expect("追加できる");
    engine.append(table, &batch(&[2]), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);

    let mut sealed = sealed_segments(&notifications(&mut engine));
    sealed.sort();
    assert_eq!(sealed.len(), 2, "値ごとに 1 つのセグメントになる");
    let segments = engine.segments();
    let one = segments
        .iter()
        .find(|segment| segment.partition == PartitionKey::identity(1))
        .expect("値 1 のセグメントがある");
    assert_eq!(one.num_rows, Some(2), "同じ値の行は同じセグメントに入る");
    assert_eq!(one.partition_identity_value(), Some(1));
    assert_eq!(one.partition_start_ms(), None);
}

/// 追加する行がなければ、セグメントを開かない。
#[test]
fn empty_batch_does_not_open_a_segment() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_identity_table(&mut engine);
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
fn recovery_restores_identity_sequences_and_values() {
    let config = || EngineConfig::new();
    let (mut engine, mut storage) = ready_engine(config());
    let table = create_identity_table(&mut engine);
    engine
        .append(table, &batch(&[-7, 3, -7]), 0)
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
    let table = create_identity_table(&mut engine);
    let recovered_values: Vec<PartitionKey> = engine
        .segments()
        .iter()
        .map(|segment| segment.partition.clone())
        .collect();
    assert!(
        recovered_values.contains(&PartitionKey::identity(-7))
            && recovered_values.contains(&PartitionKey::identity(3)),
        "復旧で identity の値が戻っていない: {recovered_values:?}"
    );

    // 復旧で見つけたセグメントの続きの連番になる
    engine
        .append(table, &batch(&[-7, 3]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let mut sealed = sealed_segments(&notifications(&mut engine));
    sealed.sort();
    assert_eq!(
        sealed,
        vec![
            (
                "tables/events/p/i64_0000000000000003/000001.parquet".to_string(),
                PartitionKey::identity(3),
                1
            ),
            (
                "tables/events/p/i64_fffffffffffffff9/000001.parquet".to_string(),
                PartitionKey::identity(-7),
                1
            ),
        ],
        "値ごとに、復旧で見つけた連番の続きを使う"
    );
}

/// identity transform のテーブルには、外からパーティションを指定できない。
#[test]
fn append_to_partition_is_rejected_for_identity_tables() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    let table = create_identity_table(&mut engine);
    assert_eq!(
        engine.append_to_partition(table, 0, &batch(&[1])),
        Err(Error::ExplicitPartitionNotSupported { table })
    );
}

/// 値 transform だけのパーティションは、保持期間を設定しても時間では期限切れにならない。
///
/// 値 transform のパーティションは受け付けた時刻を持たないため、時間の経過で丸ごと落とす
/// 単位にならない。保持期間つきのストアでもテーブルは作れる。
#[test]
fn identity_partition_does_not_expire_by_time() {
    let mut config = EngineConfig::new();
    config.retention = Retention {
        max_age_ms: Some(3_600_000),
        table_max_age_ms: std::collections::BTreeMap::new(),
    };
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine
        .create_table_with_partition("events", schema(), PartitionSpec::identity(0))
        .expect("値 transform のテーブルは保持期間つきでも作れる");
    engine.append(table, &batch(&[1]), 0).expect("追加できる");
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

/// ソースに使えるのは、Int64 か String のユーザーのカラムだけである。
#[test]
fn identity_source_must_be_an_int64_or_string_column() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    // identity transform が扱えるのは Int64 と String だけである
    let float_schema = Schema::new(vec![Field::new("kind", DataType::Float64)]).expect("正しい");
    assert_eq!(
        engine.create_table_with_partition("floats", float_schema, PartitionSpec::identity(0)),
        Err(Error::PartitionSourceNotIdentityType {
            name: String::from("kind"),
        })
    );
    // bucket transform は Int64 のカラムだけを受け付ける
    let string_schema = Schema::new(vec![Field::new("kind", DataType::String)]).expect("正しい");
    assert_eq!(
        engine.create_table_with_partition("strings", string_schema, PartitionSpec::bucket(0, 4)),
        Err(Error::PartitionSourceNotInt64 {
            name: String::from("kind"),
        })
    );

    // NULL を許容するカラムもソースにできる。NULL の行は NULL パーティションへ入る。
    // ここまでの作成はどれも失敗しているため、最初のテーブルの ID になる
    let nullable_schema =
        Schema::new(vec![Field::nullable("kind", DataType::Int64)]).expect("正しい");
    assert_eq!(
        engine.create_table_with_partition("nullable", nullable_schema, PartitionSpec::identity(0)),
        Ok(TableId::new(0)),
        "NULL を許容するカラムをソースにできなかった"
    );

    assert_eq!(
        engine.create_table_with_partition("missing", schema(), PartitionSpec::identity(5)),
        Err(Error::UnknownPartitionSource { index: 5 })
    );

    // identity transform と合成カラムのソースの組み合わせは受け付けない
    assert_eq!(
        engine.create_table_with_partition(
            "invalid",
            schema(),
            PartitionSpec::time(ake::iceberg::schema::PartitionTransform::Identity),
        ),
        Err(Error::InvalidPartitionSpec {
            reason: "the identity transform requires a user column",
        })
    );
}

/// 復旧で見つけたセグメントのパーティションの種類が spec と違えば拒否する。
#[test]
fn recovery_rejects_a_table_whose_partition_kind_changed() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("events", schema()).expect("作成できる");
    engine.append(table, &batch(&[1]), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert_eq!(engine.segments().len(), 1);

    // 時間 transform で書いたセグメントと同じ名前のテーブルを、identity transform では作れない
    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut engine);
    assert_eq!(
        engine.create_table_with_partition("events", schema(), PartitionSpec::identity(0)),
        Err(Error::PartitionKindMismatch {
            name: String::from("events"),
        })
    );
}

/// NULL を許容するソースの NULL の行は、NULL パーティションへ送る。
#[test]
fn null_source_value_goes_to_the_null_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition(
            "events",
            Schema::new(vec![
                Field::nullable("kind", DataType::Int64),
                Field::new("value", DataType::Int64),
            ])
            .expect("スキーマは正しい"),
            PartitionSpec::identity(0),
        )
        .expect("NULL を許容するソースで identity transform のテーブルを作れる");
    // 2 行目が NULL である。NULL の行は transform を適用せず、値のパーティションに入れない
    let batch = ColumnBatch::new(vec![
        Column::int64(vec![1, 0])
            .with_validity(vec![true, false])
            .expect("有効フラグは正しい"),
        Column::int64(vec![10, 20]),
    ])
    .expect("バッチは正しい");
    engine.append(table, &batch, 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);

    let mut sealed = sealed_segments(&notifications(&mut engine));
    sealed.sort();
    assert_eq!(
        sealed,
        vec![
            (
                "tables/events/p/i64_0000000000000001/000000.parquet".to_string(),
                PartitionKey::identity(1),
                0
            ),
            (
                "tables/events/p/null/000000.parquet".to_string(),
                PartitionKey::null(),
                0
            ),
        ],
        "NULL の行が NULL パーティション以外へ入った"
    );

    // NULL パーティションのファイルには、NULL の行だけが入る
    let bytes = storage
        .files
        .get("tables/events/p/null/000000.parquet")
        .expect("NULL パーティションのファイルがある");
    assert_eq!(rows_of(bytes), (vec![0], vec![20]));
    let reader = ParquetReader::new(bytes).expect("セグメントを読める");
    let recovered = reader.read_row_group(0, 1024).expect("行を読める");
    assert_eq!(
        recovered.columns()[0].validity(),
        Some(&[false][..]),
        "NULL の行の有効フラグが失われた"
    );
}

/// コンパクションは、同じ値のセグメントをまとめ、パーティションを保つ。
#[test]
fn compaction_keeps_the_identity_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_identity_table(&mut engine);
    for index in 0..2 {
        engine
            .append(table, &batch(&[4, 4]), index)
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
    assert_eq!(compacted.0.partition, PartitionKey::identity(4));
    assert_eq!(compacted.0.num_rows, Some(4));
    assert_eq!(
        compacted.0.path,
        "tables/events/p/i64_0000000000000004/000000-000001.parquet"
    );
    let bytes = storage
        .files
        .get(&compacted.0.path)
        .expect("まとめたファイルがある");
    assert_eq!(rows_of(bytes), (vec![4; 4], vec![40; 4]));
}

/// 復旧では、identity transform のパーティションを期限切れにしない。
#[test]
fn identity_partitions_are_never_expired() {
    // 保持期間を設定したストアは identity のテーブルを作れないため、時間 transform の
    // テーブルだけを書いたストレージに対して、identity のパスが期限切れの候補にならない
    // ことを確かめる
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_identity_table(&mut engine);
    engine.append(table, &batch(&[-1]), 0).expect("追加できる");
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
        "identity transform のパーティションが期限切れの候補になった"
    );
    // ティックが進んでも、identity transform のパーティションはドロップしない
    engine
        .handle_event(ake::event::Event::Tick { now_ms: 3_600_000 })
        .expect("ティックを受け付ける");
    assert!(
        !notifications(&mut engine)
            .iter()
            .any(|notification| matches!(notification, Notification::PartitionDropped { .. })),
        "identity transform のパーティションがドロップされた"
    );
    assert_eq!(engine.segments().len(), 1);
    // ドロップの依頼も出ていない
    assert!(
        !std::iter::from_fn(|| engine.poll_action())
            .any(|action| matches!(action, Action::DeleteDirectory { .. }))
    );
}
