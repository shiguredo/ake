//! スキーマ変更前後の Iceberg と Parquet の field ID の一致を検証する。

use ake::config::EngineConfig;
use ake::engine::Engine;
use ake::iceberg::metadata::{read_history, read_previous};
use ake::iceberg::schema::{PartitionLayout, PartitionTransform};
use ake::iceberg::{FileTotals, Operation, SnapshotInput, build_snapshot, build_snapshot_with_ids};
use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::schema::{DataType, Field, Schema};
use ake::partition::{PartitionSpec, PartitionSpecs};
use bytes::Bytes;
use parquet::file::reader::{FileReader, SerializedFileReader};
use pbt::storage::MemoryStorage;

/// 新規テーブルと、非連番の ID を持つ既存テーブルの双方で、追加した列だけが最大 ID の
/// 次から採番されることを確かめる。
///
/// Engine の確定済みスキーマを使ってスナップショットを生成する。保存された結果を
/// Apache の Parquet Reader と Iceberg の履歴読み込みで照合し、列順への依存を検出する。
#[test]
fn prop_field_ids_survive_schema_extension() -> noprop::TestResult {
    let mut runner = noprop::Runner::new(noprop::seed_from_env_or_time("AKE_PBT_SEED")?);
    runner.run(128, |ctx| {
        let original = noprop::sample_usize_in(ctx, 1..=8);
        let total = original + noprop::sample_usize_in(ctx, 1..=5);
        let bare: Vec<_> = (0..total)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64))
            .collect();
        let mut initial = bare[..original].to_vec();
        let mut expected = Vec::new();
        let partition_id = if noprop::sample_bool(ctx) {
            // 各列を別の区間から選び、降順の飛び番を作る。合成列の ID は最大より
            // 小さいことも大きいこともある。
            for (i, field) in initial.iter_mut().rev().enumerate() {
                let id = i * 100 + noprop::sample_usize_in(ctx, 10..=99);
                *field = field.clone().with_field_id(id as i32);
            }
            expected.extend(initial.iter().filter_map(Field::field_id));
            Some(noprop::sample_choice(ctx, &[1, 1000, 1_000_000]))
        } else {
            expected.extend(1..=original as i32);
            None
        };
        let partition = partition_id.unwrap_or(original as i32 + 1);
        let mut storage = MemoryStorage::new();
        let mut engine = Engine::new(EngineConfig::new())?;
        let list = engine.poll_action().ok_or("列挙の依頼がない")?;
        engine.handle_event(storage.execute(list))?;
        let table = engine.create_table_with_partitions_and_ids(
            "events",
            Schema::new(initial)?,
            PartitionSpecs::single(PartitionSpec::time(PartitionTransform::Hour)),
            partition_id,
        )?;
        assert_eq!(engine.table_schema(table)?.partition_column_id(), partition);

        let partitions = [PartitionLayout::time_with_source_id(
            PartitionTransform::Hour,
            partition,
        )];
        let input = SnapshotInput {
            store_path: "opfs://ake",
            table: "events",
            table_uuid: "00000000-0000-4000-8000-000000000000",
            snapshot_id: 1,
            parent_snapshot_id: None,
            version: 1,
            timestamp_ms: 100,
            schema: &engine.table_schema(table)?.clone(),
            operation: Operation::Append,
            partitions: &partitions,
            default_spec_id: 0,
            next_row_id: 0,
            files: &[],
            replaced: FileTotals::default(),
            delete_files: &[],
            history: &[],
            metadata_log: &[],
            previous_manifests: &[],
            properties: &[],
            sync_markers: [[0x44; 16]; 2],
        };
        // schema ID はローカルのハッシュと異なる値を指定し、保持版で再計算されないか確認する
        let first = build_snapshot_with_ids(&input, Some(7), None)?;
        let first_text = std::str::from_utf8(&first.metadata)?;
        let (history, log) =
            read_history(first_text, &first.manifest_list_path, &first.metadata_path)?;
        assert_eq!(&history.schema, engine.table_schema(table)?);

        // 全列の ID を省略して変更しても、割り当て済みの ID は変わらない
        let maximum = expected.iter().copied().fold(partition, i32::max);
        expected.extend((1..=total - original).map(|i| maximum + i as i32));
        engine.alter_table(table, Schema::new(bare.clone())?)?;
        let second = build_snapshot(&SnapshotInput {
            snapshot_id: 2,
            parent_snapshot_id: Some(1),
            version: 2,
            timestamp_ms: 200,
            schema: engine.table_schema(table)?,
            history: std::slice::from_ref(&history),
            metadata_log: std::slice::from_ref(&log),
            ..input
        })?;
        let second_text = std::str::from_utf8(&second.metadata)?;
        let current = read_previous(second_text)?;
        assert_eq!(current.schema.partition_column_id(), partition);
        assert_eq!(&current.schema, engine.table_schema(table)?);
        assert_eq!(
            current
                .schema
                .fields()
                .iter()
                .map(Field::field_id)
                .collect::<Vec<_>>(),
            expected
        );
        let (retained, _) =
            read_history(second_text, &first.manifest_list_path, &first.metadata_path)?;
        assert_eq!(retained, history, "保持版のスキーマまたは ID が変わった");

        // ID を明示した列と未採番の追加列をまとめて登録しても、後から alter_table で
        // 同じ列を追加した場合と同じ ID になる。
        let mut mixed: Vec<_> = history
            .schema
            .fields()
            .iter()
            .map(Field::to_parquet_field)
            .collect();
        mixed.extend_from_slice(&bare[original..]);
        let restored = engine.create_table_with_partitions_and_ids(
            "restored",
            Schema::new(mixed)?,
            PartitionSpecs::single(PartitionSpec::time(PartitionTransform::Hour)),
            Some(history.schema.partition_column_id()),
        )?;
        assert_eq!(
            engine.table_schema(restored)?.partition_column_id(),
            partition
        );
        assert_eq!(engine.table_schema(restored)?, engine.table_schema(table)?);

        let batch = ColumnBatch::new((0..total).map(|i| Column::int64(vec![i as i64])).collect())?;
        engine.append(table, &batch, 0)?;
        engine.commit()?;
        while let Some(action) = engine.poll_action() {
            engine.handle_event(storage.execute(action))?;
        }
        let (_, bytes) = storage
            .files
            .into_iter()
            .find(|(path, _)| path.ends_with(".parquet"))
            .ok_or("出力ファイルがない")?;
        let reader = SerializedFileReader::new(Bytes::from(bytes))?;
        let root = reader
            .metadata()
            .file_metadata()
            .schema_descr()
            .root_schema();
        expected.push(partition);
        assert_eq!(root.get_fields().len(), expected.len());
        for (field, id) in root.get_fields().iter().zip(expected) {
            let info = field.get_basic_info();
            assert!(info.has_id(), "ID がない: {}", field.name());
            assert_eq!(info.id(), id, "Parquet の ID が異なる: {}", field.name());
        }
        Ok(())
    })?;
    Ok(())
}
