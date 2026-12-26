//! テーブルのスキーマを、末尾へのカラム追加で広げられるかを検証する。

use std::assert_matches;
use std::collections::{BTreeMap, BTreeSet};

use ake::config::EngineConfig;
use ake::engine::Engine;
use ake::error::Error;
use ake::id::TableId;
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch, DefaultValue, Values};
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema, VariantShreddedField, VariantShredding};
use ake::parquet::variant;

use super::{MemoryStorage, batch, extended_schema, notifications, ready_engine, schema};

/// 指定した行数のセグメントを 1 つ確定して公開する。
fn seal_one(engine: &mut Engine, storage: &mut MemoryStorage, table: TableId, rows: i64) {
    engine.append(table, &batch(rows), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(engine);
    notifications(engine);
}

/// 2 つのキーを切り出す VARIANT カラムを持つスキーマを作る。
fn variant_schema(fields: [(&str, DataType); 2]) -> Schema {
    let shredding = VariantShredding::new(
        fields
            .into_iter()
            .map(|(name, data_type)| VariantShreddedField::new(name, data_type))
            .collect(),
    )
    .expect("切り出しの定義は正しい");
    let field = Field::new("payload", DataType::Variant)
        .with_variant_shredding(shredding)
        .expect("VARIANT から切り出せる");
    Schema::new(vec![field]).expect("スキーマは正しい")
}

/// 書き直しの対象となる、キー a と b を切り出したセグメントを確定する。
fn seal_variant(engine: &mut Engine, storage: &mut MemoryStorage) -> TableId {
    let initial = variant_schema([("a", DataType::Int64), ("b", DataType::Int64)]);
    let table = engine.create_table("events", initial).expect("作成できる");
    let original = engine.table_schema(table).expect("作成済みである");
    let shredding = original.fields()[0]
        .variant_shredding()
        .expect("定義がある");
    let value = ake::json::parse(r#"{"a":1,"b":2}"#).expect("JSON は正しい");
    let encoded = variant::encode_shredded(&value, shredding).expect("値を切り出せる");
    let batch = ColumnBatch::new(vec![Column::variant(vec![encoded])]).expect("バッチは正しい");
    engine.append(table, &batch, 0).expect("追加できる");
    engine.commit().expect("確定できる");
    storage.run(engine);
    notifications(engine);
    table
}

mod field_ids {
    use super::*;

    /// 既存のカラムを変える変更は拒否する。
    #[test]
    fn alter_table_rejects_changes_to_existing_columns() {
        let (mut engine, _storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");

        let changed =
            Schema::new(vec![Field::new("value", DataType::Int32)]).expect("スキーマは正しい");
        assert_eq!(
            engine.alter_table(table, changed),
            Err(Error::SchemaChangeNotAppendOnly {
                name: String::from("clock")
            })
        );

        let renamed =
            Schema::new(vec![Field::new("other", DataType::Int64)]).expect("スキーマは正しい");
        assert_eq!(
            engine.alter_table(table, renamed),
            Err(Error::SchemaChangeNotAppendOnly {
                name: String::from("clock")
            })
        );
    }

    /// 列定義が同じでも既存 ID を変更したり、合成列の ID を追加列に流用したりはできない。
    /// 拒否したあともスキーマと採番状態を変更しない。
    #[test]
    fn alter_table_does_not_apply_invalid_field_ids() {
        let (mut engine, _storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        let original = engine.table_schema(table).expect("作成済みである").clone();
        for (value_id, label_id) in [(3, 4), (1, 2), (1, 1), (1, i32::MAX)] {
            let invalid = Schema::new(vec![
                Field::new("value", DataType::Int64).with_field_id(value_id),
                Field::nullable("label", DataType::String).with_field_id(label_id),
            ])
            .expect("型と列名は正しい");
            assert_matches!(
                engine.alter_table(table, invalid),
                Err(Error::InvalidSchema { .. })
            );
            assert_eq!(
                engine.table_schema(table).expect("テーブルが残っている"),
                &original
            );
            assert_eq!(
                engine
                    .table_schema(table)
                    .expect("テーブルがある")
                    .partition_column_id(),
                2
            );
        }
        engine
            .alter_table(table, extended_schema())
            .expect("末尾に追加できる");
        let fields = engine.table_schema(table).expect("変更できた").fields();
        assert_eq!(fields[1].field_id(), 3);
    }

    /// 同じスキーマの指定は何もしない。
    #[test]
    fn alter_table_accepts_the_current_schema() {
        let (mut engine, _storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        engine
            .alter_table(table, schema())
            .expect("同じスキーマは受け付ける");
    }

    /// カラムを足すと、開いているセグメントが確定し、その後の行は新しいスキーマで書かれる。
    #[test]
    fn alter_table_seals_the_open_segment_and_writes_the_new_columns() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");

        // 古いスキーマのセグメントを開かせる
        engine.append(table, &batch(1), 0).expect("追加できる");

        engine
            .alter_table(table, extended_schema())
            .expect("広げられる");

        // 新しいスキーマの行は、追加したカラムも書く
        let extended_batch = ColumnBatch::new(vec![
            Column::int64(vec![1]),
            Column::string(vec![String::from("first")]),
        ])
        .expect("バッチは正しい");
        engine
            .append(table, &extended_batch, 0)
            .expect("追加できる");
        engine.commit().expect("確定できる");
        storage.run(&mut engine);

        let mut schemas: Vec<Vec<(String, i32)>> = storage
            .files
            .iter()
            .filter(|(path, _)| path.ends_with(".parquet"))
            .map(|(_, bytes)| {
                ParquetReader::new(bytes)
                    .expect("読める")
                    .schema()
                    .fields()
                    .iter()
                    // 列位置と ID が一致する場合も、Footer に ID が書かれていることを確認する。
                    .map(|field| {
                        (
                            String::from(field.name()),
                            field.field_id().expect("すべてのカラムに ID がある"),
                        )
                    })
                    .collect()
            })
            .collect();
        schemas.sort();
        // パーティション用カラムが末尾へ移っても ID は変わらない。追加列の ID は 3 になる
        assert_eq!(
            schemas,
            vec![
                vec![
                    (String::from("value"), 1),
                    (String::from("_ake_partition_start"), 2)
                ],
                vec![
                    (String::from("value"), 1),
                    (String::from("label"), 3),
                    (String::from("_ake_partition_start"), 2)
                ],
            ]
        );
    }

    /// 予約カラム名は、テーブルの作成でもカラム追加でも拒否する。
    ///
    /// 予約名を追加できてしまうと、行を書くときの内部スキーマが重複して作れず、
    /// その後の追加がパニックする。
    #[test]
    fn reserved_column_names_are_rejected_on_alter() {
        let (mut engine, _storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");

        for name in [
            "_ake_partition_start",
            "_AKE_PARTITION_START",
            "_row_id",
            "_last_updated_sequence_number",
        ] {
            let extended = Schema::new(vec![
                Field::new("value", DataType::Int64),
                Field::nullable(name, DataType::Int64),
            ])
            .expect("スキーマは正しい");
            assert!(
                matches!(
                    engine.alter_table(table, extended),
                    Err(Error::ReservedColumnName { .. })
                ),
                "予約名の追加が拒否されない: name={name}"
            );
        }
    }

    /// 予約カラム名を含むスキーマでは、テーブルを作れない。
    #[test]
    fn reserved_column_names_are_rejected_on_create() {
        let (mut engine, _storage) = ready_engine(EngineConfig::new());
        for name in ["_ake_partition_start", "_row_id"] {
            let reserved = Schema::new(vec![
                Field::new("value", DataType::Int64),
                Field::nullable(name, DataType::Int64),
            ])
            .expect("スキーマは正しい");
            assert!(
                matches!(
                    engine.create_table("clock", reserved),
                    Err(Error::ReservedColumnName { .. })
                ),
                "予約名のテーブルが作れてしまう: name={name}"
            );
        }
    }
}

mod variant_shredding {
    use super::*;

    /// 切り出した値は位置で対応するため、キーや型、並びが変わると元の値を復元できない。
    /// 論理型が同じ VARIANT でも、書き直しとカラム追加のどちらからも変更を拒否する。
    #[test]
    fn schema_changes_reject_modified_variant_shredding() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = seal_variant(&mut engine, &mut storage);
        let original = engine.table_schema(table).expect("作成済みである").clone();
        let paths = [engine.segments()[0].path.clone()];

        for changed in [
            variant_schema([("c", DataType::Int64), ("b", DataType::Int64)]),
            variant_schema([("a", DataType::String), ("b", DataType::Int64)]),
            variant_schema([("b", DataType::Int64), ("a", DataType::Int64)]),
            Schema::new(vec![Field::new("payload", DataType::Variant)]).expect("スキーマは正しい"),
        ] {
            let error = Error::SchemaChangeNotAppendOnly {
                name: String::from("events"),
            };
            // alter_table を経ず、確定したセグメントを直接書き直す場合も検証する。
            assert_eq!(
                engine.rewrite_segments_with_schema(
                    table,
                    &paths,
                    changed.clone(),
                    None,
                    BTreeMap::new()
                ),
                Err(error.clone())
            );
            assert!(
                engine.poll_action().is_none(),
                "スキーマを拒否したのに書き直しを開始した"
            );
            assert_eq!(
                engine.table_schema(table).expect("テーブルがある"),
                &original
            );
            assert_eq!(engine.alter_table(table, changed), Err(error));
            assert_eq!(
                engine.table_schema(table).expect("テーブルがある"),
                &original
            );
        }

        // 拒否したあとも同じ入力を使える。パーティション用カラムが末尾へ移っても、
        // 定義を変えなかった VARIANT のキーと値は書き直す前と一致しなければならない。
        let extended = Schema::new(vec![
            original.fields()[0].to_parquet_field(),
            Field::nullable("label", DataType::String),
        ])
        .expect("スキーマは正しい");
        assert_eq!(
            engine.rewrite_segments_with_schema(table, &paths, extended, None, BTreeMap::new()),
            Ok(true)
        );
        storage.run(&mut engine);
        let output = engine
            .segments()
            .iter()
            .find(|segment| segment.path != paths[0])
            .expect("拒否後に書き直した出力がある");
        let reader = ParquetReader::new(&storage.files[&output.path]).expect("出力を読める");
        let batch = reader.read_row_group(0, 1).expect("書き直した行を読める");
        let Values::Variant(values) = batch.columns()[0].values() else {
            panic!("VARIANT がない");
        };
        assert_eq!(
            variant::decode(values[0].metadata(), values[0].value()).expect("値を復元できる"),
            ake::json::parse(r#"{"a":1,"b":2}"#).expect("JSON は正しい")
        );
        assert_eq!(batch.columns()[1].null_count(), 1);
    }

    /// 復旧で誤った切り出し定義を登録しても、入力ファイルの値を別のキーに書き換えない。
    #[test]
    fn rewrite_rejects_variant_shredding_different_from_the_footer() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        seal_variant(&mut engine, &mut storage);
        drop(engine);

        let mut recovered = Engine::new(EngineConfig::new()).expect("設定は正しい");
        storage.run(&mut recovered);
        notifications(&mut recovered);
        let wrong = variant_schema([("c", DataType::Int64), ("b", DataType::Int64)]);
        let table = recovered
            .create_table("events", wrong.clone())
            .expect("登録できる");
        let input = recovered.segments()[0].clone();
        // 登録したスキーマと引数は同じなので、実際の Footer を読んで初めて不一致が分かる。
        assert_eq!(
            recovered.rewrite_segments_with_schema(
                table,
                core::slice::from_ref(&input.path),
                wrong,
                None,
                BTreeMap::new()
            ),
            Ok(true)
        );
        storage.run(&mut recovered);
        assert_eq!(
            notifications(&mut recovered),
            vec![Notification::CompactionFailed {
                skipped: Some(input.path.clone())
            }]
        );
        assert_eq!(recovered.segments(), &[input]);
    }

    /// 通常のコンパクションでも、登録した VARIANT の切り出し定義と入力ファイルの定義が
    /// 違えば、元のファイルを残して処理を中断する。
    ///
    /// 旧形式のカンマ区切りの記録ではキーの区切りを一意に決められず、登録した定義と
    /// ファイルの定義が食い違ったまま受理される場合がある。そのまま書き直すと、登録した
    /// 定義と逆の切り出しで書かれたファイルを公開してしまう。不一致の入力は今後の
    /// コンパクションから外し、登録した定義と一致する後続の組はまとめられることを確かめる。
    #[test]
    fn compaction_rejects_variant_shredding_different_from_registered_schema() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine
            .create_table(
                "events",
                variant_schema([("a", DataType::Int64), ("b", DataType::Int64)]),
            )
            .expect("作成できる");
        let initial = engine.table_schema(table).expect("テーブルがある").clone();
        let shredding = initial.fields()[0]
            .variant_shredding()
            .expect("切り出しの定義がある");
        for _ in 0..2 {
            let value = ake::json::parse(r#"{"a":1,"b":2}"#).expect("JSON は正しい");
            let encoded = variant::encode_shredded(&value, shredding).expect("値を切り出せる");
            let batch =
                ColumnBatch::new(vec![Column::variant(vec![encoded])]).expect("バッチは正しい");
            engine.append(table, &batch, 0).expect("追加できる");
            engine.commit().expect("確定できる");
            storage.run(&mut engine);
            notifications(&mut engine);
        }
        drop(engine);

        let mut recovered = Engine::new(EngineConfig::new()).expect("設定は正しい");
        storage.run(&mut recovered);
        notifications(&mut recovered);
        // 登録したスキーマだけが別のキーの切り出しを指定している。
        let wrong = Schema::new(vec![
            Field::new("payload", DataType::Variant)
                .with_variant_shredding(
                    VariantShredding::new(vec![VariantShreddedField::new("a,b", DataType::Int64)])
                        .expect("切り出しの定義は正しい"),
                )
                .expect("VARIANT から切り出せる"),
        ])
        .expect("スキーマは正しい");
        let table = recovered
            .create_table("events", wrong.clone())
            .expect("登録できる");
        let new_shredding = wrong.fields()[0]
            .variant_shredding()
            .expect("切り出しの定義がある");
        // 登録した定義と一致するセグメントを 2 つ追加し、前半は旧形式、後半は新しい定義で書く。
        for _ in 0..2 {
            let value = ake::json::parse(r#"{"a,b":3}"#).expect("JSON は正しい");
            let encoded = variant::encode_shredded(&value, new_shredding).expect("値を切り出せる");
            let batch =
                ColumnBatch::new(vec![Column::variant(vec![encoded])]).expect("バッチは正しい");
            recovered.append(table, &batch, 0).expect("追加できる");
            recovered.commit().expect("確定できる");
            storage.run(&mut recovered);
            notifications(&mut recovered);
        }
        let inputs = recovered.segments().to_vec();
        assert_eq!(inputs.len(), 4, "4 つの入力が復旧していない");
        let files = storage.files.clone();
        // 先頭から順に、登録した定義と合わないセグメントを対象から外す。
        for index in [0, 1] {
            let skipped = inputs[index].path.clone();
            assert_eq!(recovered.compact(), Ok(true));
            storage.run(&mut recovered);
            assert_eq!(
                notifications(&mut recovered),
                vec![Notification::CompactionFailed {
                    skipped: Some(skipped)
                }]
            );
            assert_eq!(recovered.segments(), inputs, "セグメント一覧が変わっている");
            assert_eq!(storage.files, files, "元のファイルが書き換わっている");
        }
        // 不一致の入力を外した後は、登録した定義と一致する後半の 2 つをまとめられる。
        assert_eq!(recovered.compact(), Ok(true));
        storage.run(&mut recovered);
        assert!(
            matches!(
                notifications(&mut recovered).as_slice(),
                [Notification::CompactionCompleted { replaced, .. }] if replaced.len() == 2
            ),
            "登録済みの定義と一致する組がまとまっていない"
        );
        let remaining: Vec<_> = recovered
            .segments()
            .iter()
            .map(|segment| segment.path.as_str())
            .collect();
        assert_eq!(remaining.len(), 3);
        assert!(remaining.contains(&inputs[0].path.as_str()));
        assert!(remaining.contains(&inputs[1].path.as_str()));
        assert!(remaining.iter().all(|path| *path != inputs[2].path));
        assert!(remaining.iter().all(|path| *path != inputs[3].path));
    }
}

mod rewrite_recovery {
    use super::*;

    /// 復旧時に登録した定義がどれか 1 つの入力と合わなければ、書き直し全体を中止する。
    #[test]
    fn rewrite_rejects_incompatible_input_after_recovery() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        // 先頭の 2 つだけならまとめられる。最後のセグメントにだけ label がある。
        seal_one(&mut engine, &mut storage, table, 1);
        seal_one(&mut engine, &mut storage, table, 1);
        engine
            .alter_table(table, extended_schema())
            .expect("末尾に追加できる");
        let row = ColumnBatch::new(vec![
            Column::int64(vec![2]),
            Column::string(vec![String::from("last")]),
        ])
        .expect("バッチは正しい");
        engine.append(table, &row, 0).expect("追加できる");
        engine.commit().expect("確定できる");
        storage.run(&mut engine);
        let partitions = engine
            .partition_specs(table)
            .expect("テーブルがある")
            .clone();
        drop(engine);

        let files = storage.files.clone();
        let value = Field::new("value", DataType::Int64).with_field_id(1);
        let label = Field::nullable("label", DataType::String).with_field_id(3);
        let nullable = Field::nullable("value", DataType::Int64).with_field_id(1);
        // それぞれ、欠落、改番、並びの変更、NULL の許容の変更、パーティション用カラムの改番。
        // 最後の要素は、最初に書き直しを中止する入力の位置である。欠落と改番は先頭の 2 つが
        // 一致するため 3 つ目、並びと NULL の許容とパーティション用カラムの変更は 1 つ目で
        // 中止する
        for (fields, partition_id, failed_input) in [
            (vec![value.clone()], 2, 2),
            (vec![value.clone(), label.clone().with_field_id(4)], 2, 2),
            (vec![label.clone(), value.clone()], 2, 0),
            (vec![nullable, label.clone()], 2, 0),
            (vec![value, label], 4, 0),
        ] {
            // 書き直しを中止したときに、書きかけの出力も残らないことを確かめる。
            let mut config = EngineConfig::new();
            config.row_group_target_bytes = 1;
            let mut recovered = Engine::new(config).expect("設定は正しい");
            storage.run(&mut recovered);
            notifications(&mut recovered);
            let wrong = Schema::new(fields).expect("スキーマ単体では正しい");
            let table = recovered
                .create_table_with_partitions_and_ids(
                    "clock",
                    wrong.clone(),
                    partitions.clone(),
                    Some(partition_id),
                )
                .expect("登録できる");
            let inputs = recovered.segments().to_vec();
            let paths: Vec<_> = inputs.iter().map(|segment| segment.path.clone()).collect();
            assert_eq!(paths.len(), 3);
            assert_eq!(
                recovered.rewrite_segments_with_schema(table, &paths, wrong, None, BTreeMap::new()),
                Ok(true)
            );
            storage.run(&mut recovered);
            // 中止した入力をスキップとして記録するため、通知の skipped にもそのパスが入る
            assert_eq!(
                notifications(&mut recovered),
                vec![Notification::CompactionFailed {
                    skipped: Some(inputs[failed_input].path.clone())
                }]
            );
            assert_eq!(recovered.segments(), inputs);
            assert_eq!(storage.files, files);
        }
    }

    /// スキーマを広げる書き直しでは、読めない入力があれば書き直し全体を中止する。
    ///
    /// 呼び出し側は書き直しが完了したものとして全入力を退役させる。そのため、3 つ目の
    /// 入力が読めないときに先頭 2 つだけで部分成功すると、残りの行が一覧から消える。
    /// 3 つ目の入力で `ParquetReader::new` が失敗する場合も Fatal として扱い、書きかけの
    /// 出力を残さずに中止することを確かめる。
    #[test]
    fn rewrite_with_schema_aborts_on_unreadable_input_after_recovery() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        // 3 つ目の入力は、2 つ読み終えて enough が成り立つ位置にある。4 つ目の入力も含めて、
        // 先頭だけが書き直されないことを確かめる
        for _ in 0..4 {
            seal_one(&mut engine, &mut storage, table, 1);
        }
        let saved = engine.table_schema(table).expect("テーブルがある").clone();
        let partitions = engine
            .partition_specs(table)
            .expect("テーブルがある")
            .clone();
        drop(engine);

        // 3 つ目の入力の保存済みバイト列を、Parquet として読めないものに置き換える。
        // Footer のスキーマ不一致ではなく、`ParquetReader::new` の時点で失敗することを確かめる
        let broken = "tables/clock/p/0/000002.parquet".to_string();
        storage.files.insert(broken.clone(), b"broken".to_vec());
        assert!(
            ParquetReader::new(&storage.files[&broken]).is_err(),
            "3 本目の入力が ParquetReader::new で失敗しない"
        );

        let mut config = EngineConfig::new();
        // 書き直しの途中で出力をローグループ単位に書き出し、書きかけのファイルが
        // 残らないことを確かめられるようにする
        config.row_group_target_bytes = 1;
        let mut recovered = Engine::new(config).expect("設定は正しい");
        storage.run(&mut recovered);
        notifications(&mut recovered);
        // 保存済みのスキーマと合成列 ID のまま登録する。そうしないと、3 本目より前の
        // 入力で Footer のスキーマ不一致が起きてしまう
        let saved_schema =
            Schema::new(saved.fields().iter().map(Field::to_parquet_field).collect())
                .expect("保存済みのスキーマは正しい");
        let table = recovered
            .create_table_with_partitions_and_ids(
                "clock",
                saved_schema.clone(),
                partitions,
                Some(saved.partition_column_id()),
            )
            .expect("保存済みのスキーマと合成列 ID で登録できる");
        let inputs = recovered.segments().to_vec();
        let paths: Vec<_> = inputs.iter().map(|segment| segment.path.clone()).collect();
        assert_eq!(paths.len(), 4, "4 つの入力が復旧していない");
        assert_eq!(paths[2], broken, "壊した入力が 3 本目にない");
        let files = storage.files.clone();

        assert_eq!(
            recovered.rewrite_segments_with_schema(
                table,
                &paths,
                saved_schema,
                None,
                BTreeMap::new()
            ),
            Ok(true)
        );
        storage.run(&mut recovered);
        // 3 つ目の入力で中止し、その入力をスキップとして記録する
        assert_eq!(
            notifications(&mut recovered),
            vec![Notification::CompactionFailed {
                skipped: Some(broken.clone())
            }]
        );
        assert_eq!(recovered.segments(), inputs, "セグメント一覧が変わっている");
        assert_eq!(storage.files, files, "書きかけの出力が残っている");
    }

    /// カラムを足したスキーマで、既存のセグメントを書き直せる。
    #[test]
    fn rewrite_segments_with_schema_fills_added_columns_with_null() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        engine.append(table, &batch(2), 0).expect("追加できる");
        engine.commit().expect("確定できる");
        storage.run(&mut engine);

        let paths: Vec<String> = engine
            .segments()
            .iter()
            .filter(|segment| segment.table == "clock")
            .map(|segment| segment.path.clone())
            .collect();
        assert_eq!(paths.len(), 1, "セグメントが 1 つでない");
        let lineage = BTreeMap::from([(paths[0].clone(), (1_i64, 1_i64))]);
        assert!(
            engine
                .rewrite_segments_with_schema(
                    table,
                    &paths,
                    extended_schema(),
                    Some(lineage),
                    BTreeMap::new(),
                )
                .expect("書き直せる"),
            "書き直しが始まっていない"
        );
        storage.run(&mut engine);
        let mut completed = false;
        while let Some(notification) = engine.poll_notification() {
            if matches!(notification, Notification::CompactionCompleted { .. }) {
                completed = true;
                break;
            }
        }
        assert!(completed, "コンパクションが完了していない");

        let rewritten = storage
            .files
            .iter()
            .filter(|(candidate, _)| candidate.ends_with(".parquet") && *candidate != &paths[0])
            .map(|(_, bytes)| ParquetReader::new(bytes).expect("読める"))
            .next()
            .expect("書き直したファイルがある");
        let ids: Vec<_> = rewritten
            .schema()
            .fields()
            .iter()
            .map(|field| {
                (
                    field.name(),
                    field.field_id().expect("書き直したカラムに ID がある"),
                )
            })
            .collect();
        // 書き直しの出力でも、通常の行の追加と同じ ID を使う
        assert!(ids.contains(&("value", 1)), "元の列の ID が違う: {ids:?}");
        assert!(ids.contains(&("label", 3)), "追加列の ID が違う: {ids:?}");
        assert!(
            ids.contains(&("_ake_partition_start", 2)),
            "パーティション用の列の ID が違う: {ids:?}"
        );
        assert_eq!(rewritten.num_row_groups(), 1);
    }

    /// 行リネージを渡さない書き換えは、行 ID のカラムを書かない。
    ///
    /// まだ Iceberg のカタログへ公開していないセグメントは、行 ID を持たない。その
    /// セグメントをスキーマを広げて書き直すときは、来歴を引き継がず、行 ID を metadata.json
    /// の組み立てで新しく割り当てる。ここでは、出力のスキーマに予約カラムが入らないことを
    /// 確かめる。
    #[test]
    fn rewrite_segments_without_lineage_does_not_write_row_ids() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        engine.append(table, &batch(2), 0).expect("追加できる");
        engine.commit().expect("確定できる");
        storage.run(&mut engine);

        let input = engine.segments()[0].clone();
        assert!(
            engine
                .rewrite_segments_with_schema(
                    table,
                    core::slice::from_ref(&input.path),
                    extended_schema(),
                    None,
                    BTreeMap::new(),
                )
                .expect("書き直せる"),
            "書き直しが始まっていない"
        );
        storage.run(&mut engine);
        notifications(&mut engine);

        let rewritten = storage
            .files
            .iter()
            .filter(|(candidate, _)| candidate.ends_with(".parquet") && *candidate != &input.path)
            .map(|(_, bytes)| ParquetReader::new(bytes).expect("読める"))
            .next()
            .expect("書き直したファイルがある");
        let names: Vec<&str> = rewritten
            .schema()
            .fields()
            .iter()
            .map(|field| field.name())
            .collect();
        // 追加したカラムと、パーティション用のカラムは書く
        assert!(names.contains(&"label"), "追加したカラムがない: {names:?}");
        assert!(
            names.contains(&"_ake_partition_start"),
            "パーティション用のカラムがない: {names:?}"
        );
        // 来歴を渡していないため、行 ID のカラムは書かない。行 ID は metadata.json の
        // 組み立てで、新しいファイルとして割り当てる
        assert!(
            !names.contains(&"_row_id") && !names.contains(&"_last_updated_sequence_number"),
            "行リネージのカラムを書いている: {names:?}"
        );
    }

    /// テーブルのスキーマは、書き直しが完了したときに更新する。
    ///
    /// 書き直しの途中でスキーマを先に更新すると、書き直しが失敗して出力を公開できなくても
    /// テーブルのスキーマだけが新しいものになる。完了するまで古いスキーマのままであることと、
    /// 失敗した場合は古いスキーマのままであることを確かめる。
    #[test]
    fn rewrite_segments_with_schema_updates_table_schema_on_completion() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        seal_one(&mut engine, &mut storage, table, 2);
        let input = engine.segments()[0].clone();
        let original = engine.table_schema(table).expect("テーブルがある").clone();

        assert!(
            engine
                .rewrite_segments_with_schema(
                    table,
                    core::slice::from_ref(&input.path),
                    extended_schema(),
                    None,
                    BTreeMap::new(),
                )
                .expect("書き直せる"),
            "書き直しが始まっていない"
        );
        // 完了するまでは、テーブルのスキーマを古いままにする
        assert_eq!(
            engine.table_schema(table).expect("テーブルがある"),
            &original,
            "書き直しの完了前にテーブルのスキーマが更新されている"
        );
        let mut completed = false;
        while let Some(action) = engine.poll_action() {
            let event = storage.execute(action);
            engine.handle_event(event).expect("結果は受け付けられる");
            let done = notifications(&mut engine).iter().any(|notification| {
                matches!(notification, Notification::CompactionCompleted { .. })
            });
            if done {
                completed = true;
                break;
            }
            assert_eq!(
                engine.table_schema(table).expect("テーブルがある"),
                &original,
                "書き直しの完了前にテーブルのスキーマが更新されている"
            );
        }
        assert!(completed, "書き直しが完了していない");
        let updated = engine.table_schema(table).expect("テーブルがある");
        let fields = updated.fields();
        assert_eq!(
            fields.len(),
            2,
            "追加したカラムがスキーマに反映されていない"
        );
        assert_eq!((fields[0].name(), fields[0].field_id()), ("value", 1));
        assert_eq!((fields[1].name(), fields[1].field_id()), ("label", 3));
        assert_eq!(updated.partition_column_id(), 2);

        // 読めない入力を書き直そうとして失敗しても、テーブルのスキーマは変えない
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        seal_one(&mut engine, &mut storage, table, 2);
        let input = engine.segments()[0].clone();
        let original = engine.table_schema(table).expect("テーブルがある").clone();
        storage.files.insert(input.path.clone(), b"broken".to_vec());
        assert!(
            engine
                .rewrite_segments_with_schema(
                    table,
                    core::slice::from_ref(&input.path),
                    extended_schema(),
                    None,
                    BTreeMap::new(),
                )
                .expect("書き直せる"),
            "書き直しが始まっていない"
        );
        storage.run(&mut engine);
        assert_eq!(
            notifications(&mut engine),
            vec![Notification::CompactionFailed {
                skipped: Some(input.path.clone())
            }]
        );
        assert_eq!(
            engine.table_schema(table).expect("テーブルがある"),
            &original,
            "失敗した書き直しでテーブルのスキーマが更新されている"
        );
    }

    /// スキーマを広げる書き換えで一覧に残した入力を、コンパクションの候補にしない。
    ///
    /// 入力を一覧に残すのは、Iceberg のカタログの過去の版が参照するファイルを読めるように
    /// するためであり、行はすべて出力に含まれている。入力には行リネージが無いため、
    /// 書き直そうとするとコンパクションが中断する。
    #[test]
    fn rewrite_inputs_are_not_compaction_candidates() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        seal_one(&mut engine, &mut storage, table, 2);
        let input = engine.segments()[0].clone();
        assert!(
            engine
                .rewrite_segments_with_schema(
                    table,
                    core::slice::from_ref(&input.path),
                    extended_schema(),
                    Some(BTreeMap::from([(input.path.clone(), (0_i64, 1_i64))])),
                    BTreeMap::new(),
                )
                .expect("書き直せる"),
            "書き直しが始まっていない"
        );
        storage.run(&mut engine);
        notifications(&mut engine);
        // 書き換えの入力と出力が、確定済みの一覧に残っている
        assert_eq!(engine.segments().len(), 2, "入力と出力が一覧に残っていない");
        let output = engine
            .segments()
            .iter()
            .find(|segment| segment.path != input.path)
            .expect("出力がある")
            .clone();
        // カタログの現在の版が持つ来歴だけで書き直そうとしても、置き換え済みの入力は選ばれない。
        // 選ばれると、行リネージを持たない入力の読み込みでコンパクションが中断する
        let lineage = BTreeMap::from([(output.path.clone(), (0_i64, 1_i64))]);
        let tables = BTreeSet::from([String::from("clock")]);
        assert_eq!(
            engine.rewrite_tables_with_lineage(&tables, &lineage),
            Ok(false),
            "置き換え済みの入力がコンパクションの候補になっている"
        );
        // 手動のコンパクションでも、置き換え済みの入力は候補にしない
        assert_eq!(
            engine.compact(),
            Ok(false),
            "置き換え済みの入力がコンパクションの候補になっている"
        );
    }

    /// 開き直したストアでも、スキーマを広げた書き換えの入力を候補にしない。
    ///
    /// エンジンは書き換えの入力と出力を、Iceberg のカタログの過去の版を読むために一覧へ
    /// 戻す。入力の行は出力にすべて含まれており、入力には来歴が無い。カタログの現在の版が
    /// 持つ来歴だけを渡したときに、入力まで候補にすると、開き直すたびにコンパクションが
    /// 中断する。
    #[test]
    fn recovered_rewrite_inputs_are_not_compaction_candidates() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        seal_one(&mut engine, &mut storage, table, 2);
        let input = engine.segments()[0].clone();
        assert!(
            engine
                .rewrite_segments_with_schema(
                    table,
                    core::slice::from_ref(&input.path),
                    extended_schema(),
                    Some(BTreeMap::from([(input.path.clone(), (0_i64, 1_i64))])),
                    BTreeMap::new(),
                )
                .expect("書き直せる"),
            "書き直しが始まっていない"
        );
        storage.run(&mut engine);
        notifications(&mut engine);
        let output = engine
            .segments()
            .iter()
            .find(|segment| segment.path != input.path)
            .expect("出力がある")
            .clone();
        // 書き直しで追加したカラムの ID は 3 であり、後ろにあるパーティション用カラムの ID は 2 である。
        let saved = engine.table_schema(table).expect("テーブルがある").clone();
        assert_eq!(saved.fields()[1].field_id(), 3);
        assert_eq!(saved.partition_column_id(), 2);
        let partitions = engine
            .partition_specs(table)
            .expect("テーブルがある")
            .clone();
        // エンジンを捨て、保存されているセグメントから開き直す。入力と出力が一覧に戻る
        drop(engine);
        // Iceberg のストアと同じく、過去の版が参照する入力を残す復旧を使う
        let mut recovered =
            Engine::new_keeping_superseded_segments(EngineConfig::new()).expect("設定は正しい");
        storage.run(&mut recovered);
        notifications(&mut recovered);
        let restored = recovered
            .create_table_with_partitions_and_ids(
                "clock",
                Schema::new(saved.fields().iter().map(Field::to_parquet_field).collect())
                    .expect("保存済みのスキーマは正しい"),
                partitions,
                Some(saved.partition_column_id()),
            )
            .expect("保存済みの ID で登録できる");
        assert_eq!(
            recovered.table_schema(restored).expect("復旧できた"),
            &saved
        );
        assert_eq!(
            recovered.segments().len(),
            2,
            "入力と出力が一覧に戻っていない"
        );
        // カタログの現在の版が持つ来歴だけを渡す。入力には来歴が無いため候補にしない
        let lineage = BTreeMap::from([(output.path.clone(), (0_i64, 1_i64))]);
        let tables = BTreeSet::from([String::from("clock")]);
        assert_eq!(
            recovered.rewrite_tables_with_lineage(&tables, &lineage),
            Ok(false),
            "開き直した後で、置き換え済みの入力がコンパクションの候補になっている"
        );
    }

    /// 既定値を渡す書き直しは、追加したカラムを既定値で埋める。
    #[test]
    fn rewrite_with_schema_fills_defaults() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        seal_one(&mut engine, &mut storage, table, 3);
        let inputs = engine.segments().to_vec();
        let mut lineage = BTreeMap::new();
        lineage.insert(inputs[0].path.clone(), (0, 1));

        let extended = Schema::new(vec![
            Field::new("value", DataType::Int64),
            Field::nullable("label", DataType::String),
        ])
        .expect("スキーマは正しい");
        let mut defaults = BTreeMap::new();
        defaults.insert(
            String::from("label"),
            DefaultValue::String(String::from("filled")),
        );
        assert_eq!(
            engine.rewrite_segments_with_schema(
                table,
                &[inputs[0].path.clone()],
                extended,
                Some(lineage),
                defaults,
            ),
            Ok(true)
        );
        storage.run(&mut engine);

        let output = engine
            .segments()
            .iter()
            .find(|segment| segment.path != inputs[0].path)
            .expect("出力がある")
            .path
            .clone();
        let bytes = storage.files.get(&output).expect("出力ファイルがある");
        let reader = ParquetReader::new(bytes).expect("出力を読める");
        let batch = reader.read_row_group(0, 1024).expect("行を読める");
        let Values::String(labels) = batch.columns()[1].values() else {
            panic!("label が STRING ではない");
        };
        assert_eq!(labels, &["filled", "filled", "filled"]);
    }

    /// 既定値の型がカラムと合わない場合は、値を埋めずに NULL にする。
    #[test]
    fn rewrite_with_mismatched_default_leaves_null() {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        seal_one(&mut engine, &mut storage, table, 2);
        let inputs = engine.segments().to_vec();
        let mut lineage = BTreeMap::new();
        lineage.insert(inputs[0].path.clone(), (0, 1));

        let extended = Schema::new(vec![
            Field::new("value", DataType::Int64),
            Field::nullable("label", DataType::String),
        ])
        .expect("スキーマは正しい");
        let mut defaults = BTreeMap::new();
        // 文字列のカラムに整数の既定値を渡す
        defaults.insert(String::from("label"), DefaultValue::Int64(7));
        assert_eq!(
            engine.rewrite_segments_with_schema(
                table,
                &[inputs[0].path.clone()],
                extended,
                Some(lineage),
                defaults,
            ),
            Ok(true)
        );
        storage.run(&mut engine);

        let output = engine
            .segments()
            .iter()
            .find(|segment| segment.path != inputs[0].path)
            .expect("出力がある")
            .path
            .clone();
        let bytes = storage.files.get(&output).expect("出力ファイルがある");
        let reader = ParquetReader::new(bytes).expect("出力を読める");
        let batch = reader.read_row_group(0, 1024).expect("行を読める");
        assert!(
            batch.columns()[1].validity().is_some(),
            "型の合わない既定値は、値を埋めずに NULL にする"
        );
    }
}
