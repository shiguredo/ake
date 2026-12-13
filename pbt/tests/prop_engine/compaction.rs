//! `ake` の `engine::compaction` モジュールの Property-Based Testing。
//!
//! コンパクションの途中の、どの時点で I/O が失敗しても、どの時点で異常終了しても、
//! 公開された行が失われず、重複もしないことを確かめる。

use std::cell::Cell as Counter;
use std::collections::BTreeSet;

use ake::action::Action;
use ake::config::EngineConfig;
use ake::event::Event;
use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::compression::Compression;
use pbt::parquet_reader::{self, Cell};

use super::{TABLE_NAMES, World, table_index};

/// コンパクションを始めてから処理する I/O 操作の数の上限。
///
/// 読み込み、作成、書き込み、同期、名前の変更、元のセグメントの削除を、すべて含められる数である。
const MAX_STEPS: usize = 24;

/// まとめられるセグメントがなくなるまで、I/O をすべて成功させながらコンパクションを繰り返す。
fn settle(world: &mut World) -> noprop::TestResult {
    loop {
        while world.step(false, false)? {
            world.drain_notifications();
        }
        world.drain_notifications();
        if !world.engine.compact()? {
            return Ok(());
        }
    }
}

/// コンパクションの途中で I/O が失敗しても、異常終了しても、公開された行はそのまま残る。
///
/// 確定済みのセグメントをいくつか作り、コンパクションを始める。途中の 1 つの操作を
/// 失敗させるか、途中で異常終了させてから、最後までやり直す。
///
/// - 失敗や異常終了の位置によらず、公開された行は 1 つも失われず、重複もしない
/// - 行の順序は、追加した順のままである
/// - 書き直したセグメントの公開の後、元のセグメントを削除し終える前に異常終了した場合は、
///   次の起動で元のセグメントが削除される
/// - 最後には、確定済みのセグメントの一覧が、ストレージにあるファイルと一致し、
///   まとめられるセグメントは残っていない
#[test]
fn prop_compaction_keeps_rows_across_failures_and_restarts() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let failed_compactions = Counter::new(0usize);
    let restarts_before_publish = Counter::new(0usize);
    let restarts_with_superseded = Counter::new(0usize);
    let uninterrupted = Counter::new(0usize);
    let multi_write_compactions = Counter::new(0usize);

    runner.run(256, |ctx| {
        let mut config = EngineConfig::new();
        // 目安のサイズ 1 は、書き直す途中でローグループを何度も書き出す設定である
        config.row_group_target_bytes = noprop::sample_choice(ctx, &[1, 256, 1 << 20]);
        let mut world = World::new(&config)?;

        // 確定済みのセグメントを、テーブルごとにいくつか作る
        let mut segments = [0usize; 2];
        for (table, count) in segments.iter_mut().enumerate() {
            *count = noprop::sample_usize_in(ctx, 0..=5);
            for _ in 0..*count {
                let rows = noprop::sample_usize_in(ctx, 1..=6);
                world.append(table, rows)?;
                world.commit()?;
                while world.step(false, false)? {}
                world.drain_notifications();
            }
        }
        let appended = world.appended_rows();
        assert_eq!(world.settled_rows(), appended, "準備の段階で行が失われた");

        // コンパクションを始め、途中まで進める。途中の 1 つの操作を失敗させることがある
        let started = world.engine.compact()?;
        assert_eq!(started, segments.iter().any(|count| *count >= 2));
        let steps = noprop::sample_usize_in(ctx, 0..=MAX_STEPS);
        let failing = noprop::sample_bool(ctx).then(|| noprop::sample_usize_in(ctx, 0..=MAX_STEPS));
        for step in 0..steps {
            if !world.step(failing == Some(step), false)? {
                break;
            }
            world.drain_notifications();
        }

        // 異常終了させることがある。書き直したセグメントが公開済みで、元のセグメントが
        // 残っている時点で終了すると、次の起動で元のセグメントが削除される
        let failed_before = world.failed_compactions;
        let restart = noprop::sample_bool(ctx);
        if restart {
            let compacting = world.engine.is_compacting();
            let superseded_before = world.deleted_superseded_segments;
            world.restart()?;
            if world.deleted_superseded_segments > superseded_before {
                restarts_with_superseded.set(restarts_with_superseded.get() + 1);
            } else if compacting {
                restarts_before_publish.set(restarts_before_publish.get() + 1);
            }
        }
        settle(&mut world)?;
        // 目安のサイズが 1 の場合は、バッチを追加するたびにローグループを書き出す
        if config.row_group_target_bytes == 1 && world.completed_compactions > 0 {
            multi_write_compactions.set(multi_write_compactions.get() + 1);
        }
        if world.failed_compactions > 0 {
            failed_compactions.set(failed_compactions.get() + 1);
        } else if !restart && failed_before == 0 && started {
            uninterrupted.set(uninterrupted.get() + 1);
        }

        // 行は失われていない。異常終了しても、確定済みだった行は数え直されない
        assert_eq!(world.appended_rows(), appended);
        assert_eq!(world.settled_rows(), appended);
        for accounting in &world.accounting {
            assert_eq!(accounting.lost, 0, "確定済みの行が失われた");
        }
        assert_eq!(world.engine.pending_io_bytes(), 0);
        assert!(!world.engine.is_compacting());

        // 一覧はストレージと一致し、書きかけのファイルも、置き換え済みのファイルも残っていない
        let listed: BTreeSet<&str> = world
            .engine
            .segments()
            .iter()
            .map(|segment| segment.path.as_str())
            .collect();
        let stored: BTreeSet<&str> = world.storage.files.keys().map(String::as_str).collect();
        assert_eq!(listed, stored, "一覧とストレージのファイルが一致しない");

        // テーブルごとに、公開された行の通し番号が、重複も欠落もなく、追加した順に並んでいる
        let mut published: [Vec<i64>; 2] = [Vec::new(), Vec::new()];
        for (path, bytes) in &world.storage.files {
            let table = table_index(path.split('/').nth(1).ok_or("想定していないパス")?);
            let parquet = parquet_reader::read(bytes.clone())?;
            for row_group in &parquet.row_groups {
                for cell in &row_group[0].cells {
                    let Some(Cell::Int64(id)) = cell else {
                        return Err(format!("通し番号ではない値: {cell:?}").into());
                    };
                    published[table].push(*id);
                }
            }
        }
        for (table, ids) in published.iter().enumerate() {
            let expected: Vec<i64> = (0..world.accounting[table].appended as i64).collect();
            assert_eq!(
                ids, &expected,
                "公開された行が、追加した行と一致しない: {}",
                TABLE_NAMES[table]
            );
        }
        Ok(())
    })?;

    for (name, count) in [
        ("コンパクションの中止", &failed_compactions),
        (
            "書き直したセグメントの公開より前の異常終了",
            &restarts_before_publish,
        ),
        (
            "元のセグメントを削除し終える前の異常終了",
            &restarts_with_superseded,
        ),
        ("中断のないコンパクション", &uninterrupted),
        (
            "ローグループを複数回書き出すコンパクション",
            &multi_write_compactions,
        ),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}

/// 候補がなかったティックの後で複数のパーティションが候補になっても、選択順を保つ。
#[test]
fn prop_automatic_compaction_revisits_updated_partitions() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    runner.run(128, |ctx| {
        let mut config = EngineConfig::new();
        config.compaction_min_segments = noprop::sample_usize_in(ctx, 2..=5);
        // 同じテーブルのファイルを同じサイズにそろえ、大きさの差で候補から外れないようにする。
        config.encoder.compression = Compression::Uncompressed;
        let rows = noprop::sample_usize_in(ctx, 1..=8);
        let reversed = noprop::sample_bool(ctx);
        let distinct_partition_starts = noprop::sample_bool(ctx);
        let fail_first_read = noprop::sample_bool(ctx);
        let mut world = World::new(&config)?;
        let batches = [
            ColumnBatch::new(vec![
                Column::int64(vec![0; rows]),
                Column::string(vec!["text".to_owned(); rows]),
            ])?,
            ColumnBatch::new(vec![Column::int64(vec![0; rows])])?,
        ];
        let publish = |world: &mut World, table: usize| -> noprop::TestResult {
            world
                .engine
                .append(world.tables[table], &batches[table], world.now_ms)?;
            world.accounting[table].appended += rows as u64;
            world.commit()?;
            while world.step(false, false)? {}
            world.drain_notifications();
            Ok(())
        };
        world.tick()?;
        assert!(world.engine.poll_action().is_none());

        let order = if reversed { [1, 0] } else { [0, 1] };
        if distinct_partition_starts {
            // 追記先の時間が進んでも、ティックに未処理の古い候補を忘れてはならない。
            for table in order {
                for _ in 0..config.compaction_min_segments {
                    publish(&mut world, table)?;
                }
                // hour transform のウィンドウを越えて、パーティションを切り替える
                world.now_ms += 3_600_000;
            }
        } else {
            // 同じ開始時刻に並行して追加したときは、どちらかが下限に達するまで I/O を始めない。
            for _ in 0..config.compaction_min_segments {
                world.now_ms += noprop::sample_usize_in(ctx, 1..=10) as u64;
                world.tick()?;
                assert!(world.engine.poll_action().is_none());
                for table in order {
                    publish(&mut world, table)?;
                }
            }
        }

        // 公開順ではなくテーブル名順で選ぶ。最初の読み込みに失敗しても、次のティックで
        // 同じ候補を再試行し、その後で残っている候補も選ぶ。
        for name in TABLE_NAMES {
            let attempts = if name == TABLE_NAMES[0] && fail_first_read {
                2
            } else {
                1
            };
            for attempt in 0..attempts {
                world.tick()?;
                let action = world.engine.poll_action().expect("読み込みの依頼がある");
                let Action::Read {
                    ref path,
                    operation,
                } = action
                else {
                    panic!("読み込みではない操作が依頼された: {action:?}");
                };
                assert!(
                    path.starts_with(&format!("tables/{name}/")),
                    "選択順が異なる: {path}"
                );
                if attempt + 1 < attempts {
                    world.engine.handle_event(Event::IoFailed { operation })?;
                } else {
                    world.engine.handle_event(world.storage.execute(action))?;
                }
                while world.step(false, false)? {}
                world.drain_notifications();
            }
        }
        world.tick()?;
        assert!(world.engine.poll_action().is_none());
        assert_eq!(world.completed_compactions, TABLE_NAMES.len());
        assert_eq!(world.settled_rows(), world.appended_rows());
        Ok(())
    })?;
    Ok(())
}
