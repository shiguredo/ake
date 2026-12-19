//! `ake` の `engine` モジュールの Property-Based Testing。
//!
//! 行の追加・時刻の経過・コミット・コンパクション・I/O の成功と失敗・異常終了からの
//! 再起動を無作為に並べ、追加した行の行き先 (公開された・失われた) が常に説明できることを
//! 確かめる。コンパクションを挟んでも、公開された行が失われず、重複もしないことを確かめる。
//! リテンションを有効にした場合は、保持期間を過ぎたパーティションだけがドロップされ、
//! 保持期間内の行はドロップされないことを、公開 API の通知とストレージの内容から確かめる。

use std::cell::Cell as Counter;
use std::collections::{BTreeMap, BTreeSet};

use ake::action::Action;
use ake::config::EngineConfig;
use ake::engine::Engine;
use ake::error::Error;
use ake::event::{Event, FileEntry};
use ake::id::{CommitId, TableId};
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::schema::{DataType, Field, Schema};
use pbt::parquet_reader::{self, Cell};
use pbt::storage::MemoryStorage;

mod compaction;
mod field_ids;

/// テーブルの名前。
const TABLE_NAMES: [&str; 2] = ["alpha", "beta"];

/// テーブルの時間 transform (hour) のウィンドウの幅 (ミリ秒)。
///
/// パーティションの幅はテーブルの partition spec から決まるため、この試験は hour の
/// ウィンドウでパーティションを切り替え、保持期間もこの幅を単位に決める。
const HOUR_MS: u64 = 3_600_000;

/// 操作の重み (追加・時刻の経過・コミット・I/O の成功・I/O の失敗・コンパクション・
/// 異常終了と再起動)。
///
/// I/O の成功を多めにして公開まで進むケースを確保しつつ、失敗とコンパクションと再起動も
/// 1 ケースに数回は現れるようにしている。
const OPERATION_WEIGHTS: [u32; 7] = [6, 3, 2, 10, 1, 2, 1];

/// テーブルごとの行の行き先の集計。
#[derive(Debug, Default, Clone, Copy)]
struct Accounting {
    /// エンジンが受け付けた行数。
    appended: u64,
    /// いまも残っている、公開されたセグメントに含まれる行数。
    sealed: u64,
    /// リテンションのドロップで失われた行数。
    dropped: u64,
    /// I/O の失敗と、異常終了の時点で公開されていなかったことで失われた行数。
    lost: u64,
}

/// 公開を見届けたセグメントの、試験側で覚えておく内容。
#[derive(Debug, Clone, Copy)]
struct PublishedSegment {
    /// テーブルの位置。
    table: usize,
    /// パーティションの開始時刻 (エポックミリ秒)。
    partition_start_ms: u64,
    /// セグメントの最初の連番。まとめたセグメントでは、範囲の最初である。
    sequence: u64,
    /// セグメントの最後の連番。まとめていなければ `sequence` と同じである。
    last_sequence: u64,
    /// 行数。
    rows: u64,
}

/// エンジンと、その外側の世界 (ストレージと検証用の集計)。
struct World {
    engine: Engine,
    storage: MemoryStorage,
    /// エンジンへ渡した設定。再起動のたびに、時計の起点だけを書き換える。
    config: EngineConfig,
    tables: Vec<TableId>,
    accounting: [Accounting; 2],
    /// 次に追加する行の通し番号 (テーブルごと)。
    next_ids: [i64; 2],
    /// 完了を待っているコミットと、依頼した時点で受け付け済みだった行数の合計。
    commits: BTreeMap<CommitId, u64>,
    /// 公開を見届けたセグメントのパスと、その内容。
    ///
    /// コンパクションで置き換えられたセグメントは取り除き、書き直したセグメントを加える。
    /// リテンションでドロップしたセグメントも取り除く。
    /// 再起動した後のエンジンは過去のセグメントの行数を知らないため、ここで覚えておく。
    published: BTreeMap<String, PublishedSegment>,
    /// I/O の失敗を通知したファイルのパス。
    ///
    /// 失敗した後の内容は不定とみなし、同じファイルへの依頼済みの書き込みも失敗させる。
    broken: BTreeSet<String>,
    /// この試験シナリオの単調時計の現在値 (ミリ秒)。前へは進めない。
    now_ms: u64,
    /// いまのエンジンを起動したときの単調時計の値 (ミリ秒)。
    boot_monotonic_ms: u64,
    /// いまのエンジンを起動したときの実時刻 (エポックミリ秒)。ロジカルウォールの起点である。
    boot_wall_ms: u64,
    completed_commits: usize,
    failed_commits: usize,
    failed_segments: usize,
    /// リテンションでドロップしたパーティションの数。
    dropped_partitions: usize,
    deleted_incomplete_segments: usize,
    /// 再起動時に削除を依頼された、置き換え済みのセグメントの数。
    deleted_superseded_segments: usize,
    /// 完了したコンパクションの数。
    completed_compactions: usize,
    /// 中止されたコンパクションの数。
    failed_compactions: usize,
    /// 破棄済みのセグメントに対する書き込みの成功を、遅れて通知した回数。
    late_successes: usize,
    /// 破棄済みのセグメントに対する書き込みの失敗を、遅れて通知した回数。
    late_failures: usize,
}

impl World {
    /// 空のストレージの上でエンジンを起動する。
    fn new(config: &EngineConfig) -> noprop::TestResult<Self> {
        let mut world = Self {
            engine: Engine::new(config.clone())?,
            storage: MemoryStorage::new(),
            config: config.clone(),
            tables: Vec::new(),
            accounting: [Accounting::default(); 2],
            next_ids: [0; 2],
            commits: BTreeMap::new(),
            published: BTreeMap::new(),
            broken: BTreeSet::new(),
            now_ms: config.initial_monotonic_ms,
            boot_monotonic_ms: config.initial_monotonic_ms,
            boot_wall_ms: config.initial_wall_ms,
            completed_commits: 0,
            failed_commits: 0,
            failed_segments: 0,
            dropped_partitions: 0,
            deleted_incomplete_segments: 0,
            deleted_superseded_segments: 0,
            completed_compactions: 0,
            failed_compactions: 0,
            late_successes: 0,
            late_failures: 0,
        };
        world.recover()?;
        Ok(world)
    }

    /// 単調時計を、この試験シナリオの現在値まで進める。
    fn tick(&mut self) -> noprop::TestResult {
        self.engine.handle_event(Event::Tick {
            now_ms: self.now_ms,
        })?;
        Ok(())
    }

    /// 削除が依頼された時点で、そのパーティションの行がすべて最低保持期間を過ぎていることを、
    /// この試験が独立に進めた単調時計から確かめる。行はパーティションの終わりより前に
    /// 受理されるため、終わりから保持期間を引いた値がロジカルウォールを越えていればよい。
    fn assert_partition_may_be_dropped(&self, directory: &str) -> noprop::TestResult {
        let segment = self
            .published
            .iter()
            .find(|(path, _)| path.starts_with(&format!("{directory}/")))
            .map(|(_, segment)| *segment)
            .ok_or_else(|| format!("公開済みのセグメントがない: {directory}"))?;
        let table = TABLE_NAMES[segment.table];
        let max_age_ms = self
            .config
            .retention
            .table_max_age_ms
            .get(table)
            .copied()
            .or(self.config.retention.max_age_ms)
            .ok_or_else(|| format!("保持期間のないテーブルの削除が依頼された: {directory}"))?;
        assert!(
            // 起動からの経過とロジカルウォールは、エンジンではなく、この試験が進めた
            // 単調時計と、この試験が渡した起動時の実時刻から計算する。パーティションの
            // 終了は、hour transform のウィンドウの終わりである
            self.now_ms - self.boot_monotonic_ms >= max_age_ms
                && segment.partition_start_ms + HOUR_MS
                    <= (self.boot_wall_ms + (self.now_ms - self.boot_monotonic_ms))
                        .saturating_sub(max_age_ms),
            "保持期間を過ぎていないか、起動からの経過が足りないパーティションの削除が依頼された: {directory}"
        );
        Ok(())
    }

    /// 起動時の復旧を最後まで進め、テーブルを作る。
    fn recover(&mut self) -> noprop::TestResult {
        let incomplete = self
            .storage
            .files
            .keys()
            .filter(|path| path.ends_with(".tmp"))
            .count();
        // 確定済みのセグメントは、パスから読み取れる連番の範囲だけが手がかりである
        let mut completed = Vec::new();
        for path in self.storage.files.keys() {
            if path.ends_with(".tmp") {
                continue;
            }
            completed.push((path.clone(), parse_recovered_range(path)?));
        }
        // 復旧が置き換え済みとみなすセグメントは、公開を見届けたかどうかではなく、残った
        // ファイルの範囲の含み関係で決まる。コンパクションの名前の変更を依頼した後に中止すると、
        // 置き換えたセグメントと、確定済みの名前で公開された書き直したファイルの両方が
        // ストレージに残る。そのため、一覧にないファイルの数と、削除を依頼する数は一致しない
        let (kept, superseded) = split_recovered_files(&completed);
        let list = self.engine.poll_action().ok_or("列挙が依頼されていない")?;
        assert!(matches!(list, Action::List { .. }));
        let event = self.storage.execute(list);
        self.engine.handle_event(event)?;
        // 期限切れに見える復旧データの数は、既存の単体テストで確かめている。
        // ここでは、残っていたファイルの数と、削除を依頼した数が一致することだけを見る
        assert!(
            matches!(
                self.engine.poll_notification(),
                Some(Notification::Ready {
                    deleted_incomplete_segments,
                    deleted_superseded_segments,
                    ..
                }) if deleted_incomplete_segments == incomplete
                    && deleted_superseded_segments == superseded
            ),
            "残っていたファイルの数と、削除を依頼した数が一致しない"
        );
        self.deleted_incomplete_segments += incomplete;
        self.deleted_superseded_segments += superseded;
        // 起動したエンジンの一覧は、この試験が残ったファイルから独立に求めた一覧と一致する
        let listed: BTreeSet<&str> = self
            .engine
            .segments()
            .iter()
            .map(|segment| segment.path.as_str())
            .collect();
        let expected: BTreeSet<&str> = kept.iter().map(|(path, _)| path.as_str()).collect();
        assert_eq!(
            listed, expected,
            "起動時の一覧が、残っているファイルから決まる一覧と一致しない"
        );
        // 公開を見届けていなかったファイルが残っている場合は、コンパクションの書き直した
        // ファイルである。公開の依頼の後に終了したため、エンジンはその行数を知らない。
        // 範囲に厳密に含まれる、公開を見届けたセグメントから行数を引き継ぐ
        for (path, range) in kept {
            if self.published.contains_key(&path) {
                continue;
            }
            let mut covered: Vec<(String, PublishedSegment)> = self
                .published
                .iter()
                .filter(|(_, segment)| range.strictly_contains(&published_range(segment)))
                .map(|(path, segment)| (path.clone(), *segment))
                .collect();
            covered.sort_by_key(|(_, segment)| segment.sequence);
            assert!(
                !covered.is_empty(),
                "一覧にないファイルに、置き換えたセグメントがない: {path}"
            );
            // 書き直したファイルの範囲は、置き換えたセグメントの範囲の和とちょうど一致する
            assert_eq!(
                covered[0].1.sequence, range.sequence,
                "書き直したファイルの範囲が、置き換えたセグメントの範囲の和と一致しない: {path}"
            );
            for pair in covered.windows(2) {
                assert_eq!(
                    pair[0].1.last_sequence + 1,
                    pair[1].1.sequence,
                    "書き直したファイルの範囲が、置き換えたセグメントの範囲の和と一致しない: {path}"
                );
            }
            assert_eq!(
                covered[covered.len() - 1].1.last_sequence,
                range.last_sequence,
                "書き直したファイルの範囲が、置き換えたセグメントの範囲の和と一致しない: {path}"
            );
            let rows: u64 = covered.iter().map(|(_, segment)| segment.rows).sum();
            for (covered_path, _) in covered {
                assert!(
                    self.published.remove(&covered_path).is_some(),
                    "置き換えたセグメントが公開の一覧から外れていない: {covered_path}"
                );
            }
            self.published.insert(
                path,
                PublishedSegment {
                    table: table_index(&range.table),
                    partition_start_ms: range.partition_start_ms,
                    sequence: range.sequence,
                    last_sequence: range.last_sequence,
                    rows,
                },
            );
        }
        let known: BTreeSet<&str> = self.published.keys().map(String::as_str).collect();
        assert_eq!(
            listed, known,
            "起動時の一覧が、公開を見届けたセグメントと一致しない"
        );

        self.tables.clear();
        let alpha = Schema::new(vec![
            Field::new("id", DataType::Int64),
            Field::nullable("text", DataType::String),
        ])?;
        let beta = Schema::new(vec![Field::new("id", DataType::Int64)])?;
        self.tables
            .push(self.engine.create_table(TABLE_NAMES[0], alpha)?);
        self.tables
            .push(self.engine.create_table(TABLE_NAMES[1], beta)?);
        Ok(())
    }

    /// テーブルへ、通し番号を持つ行を追加する。
    fn append(&mut self, table: usize, rows: usize) -> noprop::TestResult {
        let first = self.next_ids[table];
        let ids: Vec<i64> = (first..first + rows as i64).collect();
        let mut columns = vec![Column::int64(ids.clone())];
        if table == 0 {
            // 3 行に 1 行を NULL にする
            let text = Column::string(ids.iter().map(|id| format!("row-{id}")).collect())
                .with_validity(ids.iter().map(|id| id % 3 != 0).collect())?;
            columns.push(text);
        }
        let batch = ColumnBatch::new(columns)?;
        match self.engine.append(self.tables[table], &batch, self.now_ms) {
            Ok(()) => {
                self.next_ids[table] += rows as i64;
                self.accounting[table].appended += rows as u64;
                Ok(())
            }
            // 完了待ちの書き込みが多すぎて拒否された行は、受け付けられていない
            Err(Error::Backpressure { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// 受け付け済みの行数の合計を返す。
    fn appended_rows(&self) -> u64 {
        self.accounting.iter().map(|table| table.appended).sum()
    }

    /// 行き先が決まった (公開された、ドロップされた、または失われた) 行数の合計を返す。
    fn settled_rows(&self) -> u64 {
        self.accounting
            .iter()
            .map(|table| table.sealed + table.dropped + table.lost)
            .sum()
    }

    /// コミットを依頼する。
    fn commit(&mut self) -> noprop::TestResult {
        let commit = self.engine.commit()?;
        self.commits.insert(commit, self.appended_rows());
        Ok(())
    }

    /// 次に依頼されている I/O 操作を 1 つ処理する。操作がなければ `false` を返す。
    ///
    /// `fail` が `true` の場合は、実行せずに失敗を通知する。
    ///
    /// I/O が失敗したファイルに対する依頼済みの書き込みは、内容が不定になったファイルへの
    /// 書き込みであり、実行しない。エンジンは最初の失敗でそのセグメントを破棄しているため、
    /// 結果はどちらであっても無視されなければならない。`late_success` が `true` の場合は
    /// 成功を、そうでない場合は失敗を通知する。
    fn step(&mut self, fail: bool, late_success: bool) -> noprop::TestResult<bool> {
        let Some(action) = self.engine.poll_action() else {
            return Ok(false);
        };
        let operation = action.operation();
        let path = match &action {
            Action::List { .. } => None,
            Action::Create { path, .. }
            | Action::Write { path, .. }
            | Action::Sync { path, .. }
            | Action::Delete { path, .. }
            | Action::DeleteDirectory { path, .. }
            | Action::Read { path, .. }
            | Action::Rename { from: path, .. } => Some(path.clone()),
        };
        if matches!(action, Action::Read { .. }) {
            // 読み込みの失敗は、確定済みのセグメントの内容を変えない
            if fail {
                self.engine.handle_event(Event::IoFailed { operation })?;
            } else {
                let event = self.storage.execute(action);
                self.engine.handle_event(event)?;
            }
            return Ok(true);
        }
        if matches!(action, Action::DeleteDirectory { .. }) {
            if let Action::DeleteDirectory { path, .. } = &action {
                self.assert_partition_may_be_dropped(path)?;
            }
            // ディレクトリの削除はファイルの内容を変えない。失敗を通知しても、あとで
            // 再試行できるように内容はそのままにしておく
            if fail {
                self.engine.handle_event(Event::IoFailed { operation })?;
            } else {
                let event = self.storage.execute(action);
                self.engine.handle_event(event)?;
            }
            return Ok(true);
        }
        let already_broken = path.as_ref().is_some_and(|path| self.broken.contains(path));
        if let Action::Delete { path, .. } = &action {
            // 削除は、内容が不定になったファイルに対しても実行できる
            self.broken.remove(path);
            let event = self.storage.execute(action);
            self.engine.handle_event(event)?;
            return Ok(true);
        }
        if already_broken {
            // 書き込みの失敗を通知した後に、同じファイルを同期したり公開したりしてはならない
            assert!(
                matches!(action, Action::Write { .. }),
                "I/O が失敗したファイルに対する操作が依頼された: {action:?}"
            );
            if late_success && !fail {
                self.engine.handle_event(Event::IoCompleted { operation })?;
                self.late_successes += 1;
            } else {
                self.engine.handle_event(Event::IoFailed { operation })?;
                self.late_failures += 1;
            }
            return Ok(true);
        }
        if fail {
            if let Some(path) = path {
                self.broken.insert(path);
            }
            self.engine.handle_event(Event::IoFailed { operation })?;
        } else {
            let event = self.storage.execute(action);
            self.engine.handle_event(event)?;
        }
        Ok(true)
    }

    /// 溜まっている通知をすべて処理し、集計へ反映する。
    fn drain_notifications(&mut self) {
        while let Some(notification) = self.engine.poll_notification() {
            match notification {
                Notification::SegmentSealed { segment } => {
                    let table = table_index(&segment.table);
                    let rows = segment.num_rows.expect("公開したセグメントの行数は分かる");
                    self.accounting[table].sealed += rows;
                    assert!(
                        self.storage.files.contains_key(&segment.path),
                        "公開が通知されたセグメントがストレージにない: {}",
                        segment.path
                    );
                    assert!(
                        self.published
                            .insert(
                                segment.path.clone(),
                                PublishedSegment {
                                    table,
                                    partition_start_ms: segment
                                        .partition_start_ms()
                                        .expect("時間 transform のセグメントである"),
                                    sequence: segment.sequence,
                                    last_sequence: segment.last_sequence,
                                    rows,
                                },
                            )
                            .is_none(),
                        "同じパスのセグメントが 2 度公開された: {}",
                        segment.path
                    );
                }
                Notification::CompactionCompleted { segment, replaced } => {
                    assert!(
                        self.storage.files.contains_key(&segment.path),
                        "書き直したセグメントがストレージにない: {}",
                        segment.path
                    );
                    assert!(replaced.len() >= 2, "まとめたセグメントが 2 つに満たない");
                    // 書き直したセグメントの行数は、置き換えたセグメントの行数の合計と一致する
                    let mut rows = 0;
                    for input in &replaced {
                        let published = self
                            .published
                            .remove(&input.path)
                            .expect("置き換えたセグメントは、公開を見届けたものである");
                        rows += published.rows;
                        assert_eq!(input.table, segment.table);
                        assert_eq!(input.partition, segment.partition);
                    }
                    assert_eq!(segment.num_rows, Some(rows), "まとめた前後で行数が違う");
                    // 範囲は、置き換えたセグメントの連番の範囲の和とちょうど一致する
                    assert_eq!(segment.sequence, replaced[0].sequence);
                    assert_eq!(
                        segment.last_sequence,
                        replaced[replaced.len() - 1].last_sequence
                    );
                    for pair in replaced.windows(2) {
                        assert_eq!(pair[0].last_sequence + 1, pair[1].sequence);
                    }
                    assert!(
                        self.published
                            .insert(
                                segment.path.clone(),
                                PublishedSegment {
                                    table: table_index(&segment.table),
                                    partition_start_ms: segment
                                        .partition_start_ms()
                                        .expect("時間 transform のセグメントである"),
                                    sequence: segment.sequence,
                                    last_sequence: segment.last_sequence,
                                    rows,
                                },
                            )
                            .is_none(),
                        "同じパスのセグメントが 2 度公開された: {}",
                        segment.path
                    );
                    self.completed_compactions += 1;
                }
                Notification::CompactionFailed { .. } => {
                    self.failed_compactions += 1;
                }
                Notification::CompactionCancelledByRetention => {
                    // 行は、対応するパーティションのドロップの結果を受け取ってから数える
                }
                Notification::SegmentFailed {
                    table, lost_rows, ..
                } => {
                    let index = self
                        .tables
                        .iter()
                        .position(|id| *id == table)
                        .expect("通知されたテーブルは作成済みである");
                    self.accounting[index].lost += lost_rows;
                    self.failed_segments += 1;
                }
                Notification::CommitCompleted { commit } => {
                    let appended = self
                        .commits
                        .remove(&commit)
                        .expect("完了が通知されたコミットは依頼済みである");
                    // コミットが完了した時点で、依頼より前に受け付けた行は、公開されているか、
                    // 失われたことが通知されているかのどちらかである
                    assert!(
                        self.settled_rows() >= appended,
                        "行き先の決まっていない行が残ったままコミットが完了した"
                    );
                    self.completed_commits += 1;
                }
                Notification::CommitFailed { commit } => {
                    self.commits
                        .remove(&commit)
                        .expect("失敗が通知されたコミットは依頼済みである");
                    let lost: u64 = self.accounting.iter().map(|table| table.lost).sum();
                    assert!(lost > 0, "失われた行がないのにコミットが失敗した");
                    self.failed_commits += 1;
                }
                Notification::Ready { .. } | Notification::RecoveryFailed { .. } => {
                    panic!("復旧の通知は起動時にだけ届く: {notification:?}");
                }
                Notification::PartitionDropped {
                    table,
                    partition_start_ms,
                    segments,
                    ..
                } => {
                    let index = table_index(&table);
                    let prefix = format!("tables/{table}/p/{partition_start_ms}/");
                    // ドロップはパーティション単位で、そこにあった公開済みのセグメントだけを
                    // 対象にする。ドロップした行は、I/O の失敗で失われた行とは別に数える
                    let dropped: Vec<(String, PublishedSegment)> = self
                        .published
                        .iter()
                        .filter(|(path, _)| path.starts_with(&prefix))
                        .map(|(path, segment)| (path.clone(), *segment))
                        .collect();
                    assert_eq!(
                        dropped.len(),
                        segments,
                        "ドロップしたセグメントの数が通知と違う: {prefix}"
                    );
                    let rows: u64 = dropped.iter().map(|(_, segment)| segment.rows).sum();
                    for (path, _) in &dropped {
                        self.published.remove(path);
                    }
                    self.accounting[index].sealed -= rows;
                    self.accounting[index].dropped += rows;
                    self.dropped_partitions += 1;
                }
                Notification::PartitionDropFailed { .. } => {
                    // 失敗したドロップは、行を移さずに再試行される
                }
            }
        }
    }

    /// 異常終了に見立ててエンジンを捨て、同じストレージの上で起動し直す。
    fn restart(&mut self) -> noprop::TestResult {
        // 公開されていなかった行は、通知されることなく失われる
        for table in &mut self.accounting {
            table.lost = table.appended - table.sealed - table.dropped;
        }
        self.commits.clear();
        self.broken.clear();
        // 実際の時計は進んだままである。新しいエンジンには、いまの実時刻と単調時計を
        // 渡し直す。ロジカルウォールは、前のエンジンが使っていた値から続く
        self.boot_wall_ms += self.now_ms - self.boot_monotonic_ms;
        self.boot_monotonic_ms = self.now_ms;
        self.config.initial_wall_ms = self.boot_wall_ms;
        self.config.initial_monotonic_ms = self.boot_monotonic_ms;
        self.engine = Engine::new(self.config.clone())?;
        self.recover()
    }
}

/// テーブルの名前から、テーブルの位置を返す。
fn table_index(name: &str) -> usize {
    TABLE_NAMES
        .iter()
        .position(|table| *table == name)
        .expect("テーブルの名前は既知のものである")
}

/// 公開を見届けたセグメントの、連番の範囲。
///
/// 起動時の復旧は範囲の含み関係でセグメントを選ぶため、公開の記録にも範囲を持たせる。
fn published_range(segment: &PublishedSegment) -> RecoveredRange {
    RecoveredRange {
        table: TABLE_NAMES[segment.table].to_string(),
        partition_start_ms: segment.partition_start_ms,
        sequence: segment.sequence,
        last_sequence: segment.last_sequence,
    }
}

/// 起動時の復旧でストレージから読み取れる、確定済みのセグメントの範囲。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RecoveredRange {
    /// テーブル名。
    table: String,
    /// パーティションの開始時刻 (エポックミリ秒)。
    partition_start_ms: u64,
    /// 範囲の最初の連番。
    sequence: u64,
    /// 範囲の最後の連番。
    last_sequence: u64,
}

impl RecoveredRange {
    /// 同じテーブルの同じパーティションにあり、`inner` より厳密に広い範囲を持つかどうか。
    ///
    /// 範囲がまったく同じ場合は、どちらも置き換え済みとはみなさない。
    fn strictly_contains(&self, inner: &Self) -> bool {
        self.table == inner.table
            && self.partition_start_ms == inner.partition_start_ms
            && self.sequence <= inner.sequence
            && inner.last_sequence <= self.last_sequence
            && (self.sequence, self.last_sequence) != (inner.sequence, inner.last_sequence)
    }
}

/// 確定済みのセグメントのパスから、テーブル名・パーティションの開始時刻・連番の範囲を読み取る。
///
/// パスの形は `tables/<table>/p/<epoch_ms>/<最初>[-<最後>].parquet` である。
/// パーティションの幅はパスに含まれず、復旧で置き換え済みかどうかの判定にも使わない。
/// 連番は、エンジンが付ける 0 埋めの名前も、0 埋めのない名前も受け付ける。
fn parse_recovered_range(path: &str) -> Result<RecoveredRange, String> {
    let parts: Vec<&str> = path.split('/').collect();
    let [tables, table, partition_directory, partition_start_ms, file] = parts.as_slice() else {
        return Err(format!("復旧するファイルのパスを解釈できない: {path}"));
    };
    if *tables != "tables" || *partition_directory != "p" {
        return Err(format!("復旧するファイルのパスを解釈できない: {path}"));
    }
    let partition_start_ms = partition_start_ms
        .parse::<u64>()
        .map_err(|_| format!("パーティションの開始時刻を読み取れない: {path}"))?;
    let name = file
        .strip_suffix(".parquet")
        .ok_or_else(|| format!("確定済みのセグメントの名前ではない: {path}"))?;
    let (first, last) = name.split_once('-').unwrap_or((name, name));
    let sequence = first
        .parse::<u64>()
        .map_err(|_| format!("範囲の最初の連番を読み取れない: {path}"))?;
    let last_sequence = last
        .parse::<u64>()
        .map_err(|_| format!("範囲の最後の連番を読み取れない: {path}"))?;
    if last_sequence < sequence {
        return Err(format!("範囲の最初と最後が逆である: {path}"));
    }
    Ok(RecoveredRange {
        table: (*table).to_string(),
        partition_start_ms,
        sequence,
        last_sequence,
    })
}

/// ストレージに残った確定済みのファイルを、起動時の復旧の規則で分ける。
///
/// 同じテーブルの同じパーティションに、連番の範囲がより広いセグメントがあれば、その範囲に
/// 厳密に含まれるセグメントは置き換え済みとして削除を依頼される。範囲がまったく同じ
/// セグメントは、どちらも残す。残すファイルと、削除を依頼されるファイルの数を返す。
fn split_recovered_files(
    files: &[(String, RecoveredRange)],
) -> (Vec<(String, RecoveredRange)>, usize) {
    let mut kept = Vec::new();
    let mut superseded = 0;
    for (path, range) in files {
        if files
            .iter()
            .any(|(_, other)| other.strictly_contains(range))
        {
            superseded += 1;
        } else {
            kept.push((path.clone(), range.clone()));
        }
    }
    (kept, superseded)
}

/// 削除に失敗した期限切れパーティションを、エンジンが再試行するまでの待ちティック数の上限。
///
/// エンジンは削除に失敗するたびに、再試行までのティック数を倍にする (最大 64 ティック)。
/// 再試行待ちのパーティションがある間は、ティックしても新しい I/O が依頼されない。
const EXPIRED_DELETION_MAX_RETRY_TICKS: usize = 64;

/// 期限切れパーティションの物理的なドロップを、最後まで進める。
///
/// 時刻は進めないため、これ以上に新しい期限切れは生まれない。I/O はすべて成功させるため、
/// 削除待ちのパーティションは、再試行の間隔が過ぎた後にすべてドロップされる。
///
/// 依頼が来ないティックが 1 回だけでも、削除に失敗したパーティションが再試行を待っている
/// ことがある。再試行の間隔は最大 64 ティックであるため、それを超えて依頼が来なければ、
/// 削除待ちのパーティションは残っていないと判断できる。
fn flush_expired_drops(world: &mut World) -> noprop::TestResult {
    let mut idle_ticks = 0;
    for _ in 0..8192 {
        world.tick()?;
        world.drain_notifications();
        if world.step(false, false)? {
            // 削除を依頼したか、まだ結果を待っている操作がある
            idle_ticks = 0;
            world.drain_notifications();
            continue;
        }
        idle_ticks += 1;
        if idle_ticks > EXPIRED_DELETION_MAX_RETRY_TICKS {
            return Ok(());
        }
    }
    Err("期限切れパーティションのドロップが終わらない".into())
}

/// 追加した行は、公開されたセグメントに含まれるか、リテンションでドロップされるか、
/// 失われたことが通知されるかのいずれかになる。
///
/// - ストレージに対する約束 (末尾への追記、同期してからの公開、既存のファイルを
///   上書きしない) が、I/O の失敗や再起動を挟んでも守られる
/// - コミットの完了は、それより前に受け付けた行の行き先がすべて決まった後に通知される
/// - 破棄されたセグメントに対する依頼済みの書き込みの結果は、成功でも失敗でも無視される
/// - 依頼された I/O の結果をすべて通知し終えると、完了待ちの書き込みのバイト数は 0 に戻る
/// - 最後にすべての I/O を成功させてコミットすると、書き込み途中のファイルは残らず、
///   公開されたファイルはすべて公式の Reader で読め、その行数が通知と一致する
/// - 公開された行の通し番号は、テーブルごとに重複がなく、追加した順に並ぶ
/// - コンパクションで書き直したセグメントの行数は、置き換えたセグメントの行数の合計と一致し、
///   連番の範囲は、置き換えたセグメントの範囲の和と一致する
/// - コンパクションの途中で I/O が失敗しても、再起動しても、公開された行は失われず、
///   重複もしない
/// - コンパクションの名前の変更を依頼した後に終了し、書き直したファイルと置き換えた
///   セグメントの両方がストレージに残っていても、起動時の復旧は範囲の広いファイルを
///   残し、狭い範囲のファイルを削除して、行を失わない
/// - リテンションでドロップされた行は、I/O の失敗で失われた行とは別に数えられる
/// - ドロップは、保持期間を過ぎたパーティションにある公開済みのセグメントだけを対象に
///   まとめて行い、通知のセグメント数は試験側が覚えている数と一致する。保持期間内の
///   パーティションはドロップされない
/// - 削除に失敗して再試行を待っているパーティションも、再試行の間隔が過ぎた後に
///   ドロップされ、一覧からもストレージからも消える
/// - 最後には、確定済みのセグメントの一覧が、ストレージにあるファイルと一致する
fn run_every_appended_row_is_published_or_reported_lost(seed: u64) -> noprop::TestResult {
    let mut runner = noprop::Runner::new(seed);

    let completed_commits = Counter::new(0usize);
    let failed_commits = Counter::new(0usize);
    let failed_segments = Counter::new(0usize);
    let dropped_partitions = Counter::new(0usize);
    let deleted_incomplete_segments = Counter::new(0usize);
    let multi_segment_tables = Counter::new(0usize);
    let lossless_cases = Counter::new(0usize);
    let late_successes = Counter::new(0usize);
    let late_failures = Counter::new(0usize);
    let completed_compactions = Counter::new(0usize);
    let surviving_compacted_segments = Counter::new(0usize);

    runner.run(128, |ctx| {
        let mut config = EngineConfig::new();
        // ローグループとセグメントが細かく切り替わる設定と、まとまる設定の両方を試す。
        // 目安のサイズ 0 は、行のない追加でも「目安に達した」ことになる境界である
        config.row_group_target_bytes = noprop::sample_choice(ctx, &[0, 1, 256, 1 << 20]);
        config.segment_max_bytes = noprop::sample_choice(ctx, &[1, 4096, 1 << 30]);
        config.row_group_interval_ms = 100;
        config.segment_interval_ms = 1_000;
        config.max_pending_io_bytes = noprop::sample_choice(ctx, &[64, 1 << 30]);
        // 自動のコンパクションを使わない設定と、時刻の通知で始まる設定の両方を試す
        config.compaction_min_segments = noprop::sample_choice(ctx, &[0, 0, 2, 3]);
        // 起動した実時刻と単調時計の起点を独立に選ぶ。ロジカルウォールが単調時計そのもの
        // ではなく、起動した実時刻に進みを足した値であることを確かめられるようにする
        config.initial_wall_ms = noprop::sample_choice(ctx, &[0, 1_000_000]);
        config.initial_monotonic_ms = noprop::sample_choice(ctx, &[0, 7_000]);
        // リテンションの設定は、無効・ストア全体・テーブルごと・その両方を混ぜる。
        // テーブルごとの設定は、ストア全体の設定以下にする
        // 保持期間は、テーブルの時間 transform のウィンドウの幅以上でなければならない
        let store_max_age_ms = HOUR_MS * noprop::sample_choice(ctx, &[1, 2, 4]);
        let table_max_age_ms = HOUR_MS * noprop::sample_choice(ctx, &[1, 2]);
        config.retention.max_age_ms = noprop::sample_bool(ctx).then_some(store_max_age_ms);
        if noprop::sample_bool(ctx) {
            config.retention.table_max_age_ms.insert(
                TABLE_NAMES[0].to_string(),
                table_max_age_ms.min(store_max_age_ms),
            );
        }
        let mut world = World::new(&config)?;

        let steps = noprop::sample_usize_in(ctx, 0..=120);
        for _ in 0..steps {
            match noprop::sample_weighted_index(ctx, &OPERATION_WEIGHTS) {
                0 => {
                    let table = noprop::sample_usize_in(ctx, 0..=1);
                    let rows = noprop::sample_with_boundaries(
                        ctx,
                        &[0, 1],
                        noprop::Ratio::one_nth(4),
                        |ctx| noprop::sample_usize_in(ctx, 0..=40),
                    );
                    world.append(table, rows)?;
                }
                1 => {
                    // 小さな進みと、時間 transform のウィンドウを越える進みを混ぜる。
                    // ウィンドウを越えないと、パーティションの切り替えも保持期間による
                    // ドロップも起こらない
                    world.now_ms +=
                        noprop::sample_choice(ctx, &[0u64, 1, 600, HOUR_MS, 2 * HOUR_MS]);
                    world.tick()?;
                }
                2 => world.commit()?,
                3 => {
                    let late_success = noprop::sample_bool(ctx);
                    world.step(false, late_success)?;
                }
                4 => {
                    world.step(true, false)?;
                }
                5 => {
                    world.engine.compact()?;
                }
                _ => world.restart()?,
            }
            world.drain_notifications();
        }

        // 最後に、I/O をすべて成功させながらコミットが完了するまで進める。
        // 途中で破棄されたセグメントがあると最初のコミットは失敗として報告されるため、
        // 完了するまで依頼し直す
        let mut settled = false;
        for _ in 0..3 {
            world.commit()?;
            while world.step(false, false)? {
                world.drain_notifications();
            }
            world.drain_notifications();
            assert!(world.commits.is_empty(), "応答のないコミットが残っている");
            if world.settled_rows() == world.appended_rows() {
                settled = true;
                break;
            }
        }
        assert!(
            settled,
            "コミットを繰り返しても、行き先の決まらない行が残っている"
        );
        // 操作の途中で始めたコンパクションは、I/O の失敗や再起動に遮られて、完了まで進むことが
        // 少ない。I/O がすべて成功するここでコンパクションを始め、完了まで進める。以降の確認は、
        // まとめた後の状態に対しても成り立つ
        if world.engine.compact()? {
            while world.step(false, false)? {
                world.drain_notifications();
            }
            world.drain_notifications();
        }
        flush_expired_drops(&mut world)?;
        // 完了待ちのバイト数が戻らないと、いずれ行の追加が拒否され続けるようになる
        assert_eq!(
            world.engine.pending_io_bytes(),
            0,
            "すべての I/O の結果を通知したのに、完了待ちの書き込みが残っている"
        );

        for (table, accounting) in world.accounting.iter().enumerate() {
            assert_eq!(
                accounting.appended,
                accounting.sealed + accounting.dropped + accounting.lost,
                "行き先の説明できない行がある: {}",
                TABLE_NAMES[table]
            );
        }
        assert!(
            world
                .storage
                .files
                .keys()
                .all(|path| path.ends_with(".parquet")),
            "書き込み途中のファイルが残っている: {:?}",
            world.storage.files.keys().collect::<Vec<_>>()
        );

        // 確定済みのセグメントの一覧は、ストレージにあるファイルと一致する。
        // 置き換えたセグメントは残っておらず、書き直したセグメントは一覧に入っている
        let listed: BTreeSet<&str> = world
            .engine
            .segments()
            .iter()
            .map(|segment| segment.path.as_str())
            .collect();
        let stored: BTreeSet<&str> = world.storage.files.keys().map(String::as_str).collect();
        assert_eq!(listed, stored, "一覧とストレージのファイルが一致しない");
        assert_eq!(
            listed.len(),
            world.engine.segments().len(),
            "一覧に重複がある"
        );
        if listed.iter().any(|path| {
            path.contains('-')
                && path
                    .rsplit('/')
                    .next()
                    .is_some_and(|file| file.contains('-'))
        }) {
            surviving_compacted_segments.set(surviving_compacted_segments.get() + 1);
        }

        // 公開されたファイルを読み戻す。順番は、パスを解釈し直さず、公開を見届けたときの
        // (テーブル, パーティションの開始時刻, 連番) の数値で決める
        let mut order: Vec<_> = world.published.iter().collect();
        order.sort_by_key(|(_, segment)| {
            (segment.table, segment.partition_start_ms, segment.sequence)
        });
        let mut published: [Vec<i64>; 2] = [Vec::new(), Vec::new()];
        let mut segments = [0usize; 2];
        for (path, segment) in order {
            let table = segment.table;
            let bytes = world
                .storage
                .files
                .get(path)
                .expect("公開を見届けたセグメントがストレージにある");
            let parquet = parquet_reader::read(bytes.clone())?;
            segments[table] += 1;
            for row_group in &parquet.row_groups {
                for cell in &row_group[0].cells {
                    let Some(Cell::Int64(id)) = cell else {
                        return Err(format!("通し番号ではない値: {cell:?}").into());
                    };
                    published[table].push(*id);
                }
                if table == 0 {
                    // NULL の位置と値が、通し番号から決まる内容と一致する
                    for (cell, id) in row_group[1].cells.iter().zip(&row_group[0].cells) {
                        let Some(Cell::Int64(id)) = id else {
                            return Err("通し番号がない".into());
                        };
                        let expected = (id % 3 != 0).then(|| Cell::String(format!("row-{id}")));
                        assert_eq!(cell, &expected);
                    }
                }
            }
        }
        for (table, ids) in published.iter().enumerate() {
            assert_eq!(
                ids.len() as u64,
                world.accounting[table].sealed,
                "公開されたファイルの行数が通知と一致しない: {}",
                TABLE_NAMES[table]
            );
            assert!(
                ids.windows(2).all(|pair| pair[0] < pair[1]),
                "公開された行が追加した順に並んでいない: {}",
                TABLE_NAMES[table]
            );
        }

        completed_commits.set(completed_commits.get() + world.completed_commits);
        failed_commits.set(failed_commits.get() + world.failed_commits);
        failed_segments.set(failed_segments.get() + world.failed_segments);
        dropped_partitions.set(dropped_partitions.get() + world.dropped_partitions);
        deleted_incomplete_segments
            .set(deleted_incomplete_segments.get() + world.deleted_incomplete_segments);
        late_successes.set(late_successes.get() + world.late_successes);
        late_failures.set(late_failures.get() + world.late_failures);
        completed_compactions.set(completed_compactions.get() + world.completed_compactions);
        if segments.iter().any(|count| *count >= 2) {
            multi_segment_tables.set(multi_segment_tables.get() + 1);
        }
        if world
            .accounting
            .iter()
            .any(|table| table.appended > 0 && table.lost == 0)
        {
            lossless_cases.set(lossless_cases.get() + 1);
        }
        Ok(())
    })?;

    // コンパクションの中止と、その途中での再起動は、まれにしか現れない。それらは
    // compaction.rs の Property-Based Testing で、狙って確かめている。
    // 300 個のシードで計測したところ、どの領域も 128 ケース中 10 ケース以上で現れた。
    // 最も少ないのは、最後まで残ったまとめたセグメントと、コンパクションの完了であり、
    // どちらも中央値は 20 ケース以上 (1 ケースあたり 1/7 以上) である。見逃しは
    // (59/64)^128 ≈ 3e-5 以下である。
    // 遅れて届く結果は、作成と書き込みがまとめて依頼された直後の失敗で現れる。8 つのシードで
    // 計測したところ、成功・失敗ともに 128 ケース中 22 ケース以上 (1 ケースあたり 1/6 以上) で
    // 現れた。見逃しは (53/64)^128 ≈ 3e-11 以下である
    for (name, count) in [
        ("コミットの完了", &completed_commits),
        ("コミットの失敗", &failed_commits),
        ("セグメントの破棄", &failed_segments),
        (
            "リテンションによるパーティションのドロップ",
            &dropped_partitions,
        ),
        (
            "再起動時の書き込み途中のセグメントの削除",
            &deleted_incomplete_segments,
        ),
        ("複数のセグメントを持つテーブル", &multi_segment_tables),
        ("I/O の失敗で行が失われないテーブル", &lossless_cases),
        (
            "破棄済みのセグメントへ遅れて届いた書き込みの成功",
            &late_successes,
        ),
        (
            "破棄済みのセグメントへ遅れて届いた書き込みの失敗",
            &late_failures,
        ),
        ("コンパクションの完了", &completed_compactions),
        (
            "最後まで残った、まとめたセグメント",
            &surviving_compacted_segments,
        ),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}

/// 環境変数のシードで、追加した行の行き先が常に説明できることを確かめる。
#[test]
fn prop_every_appended_row_is_published_or_reported_lost() -> noprop::TestResult {
    run_every_appended_row_is_published_or_reported_lost(noprop::seed_from_env_or_time(
        "AKE_PBT_SEED",
    )?)
}

/// シード 0x18f02f76a1994dcd で見つかった、起動時の復旧の数え方の不一致を固定して確かめる。
///
/// このシードの 31 ケース目 (添字 30) で、コンパクションの名前の変更を依頼した後に中止した
/// ために、置き換えたセグメントと、確定済みの名前で公開された書き直したファイルの両方が
/// 残る状態が現れた。修正前の PBT モデルは、この状態で残っていたファイルの数と、削除を
/// 依頼した数が一致しなかった。環境変数に依存せず、同じシードで常に同じケースを通す。
#[test]
fn regression_recovery_count_on_fixed_seed() -> noprop::TestResult {
    run_every_appended_row_is_published_or_reported_lost(0x18f02f76a1994dcd)
}

/// シード 0x0000000000000379 で見つかった、削除の再試行待ちを見落とす不具合を固定して確かめる。
///
/// このシードの 4 ケース目 (添字 3) で、期限切れパーティションの削除が 2 回失敗した。
/// エンジンは 2 回目の失敗の後、再試行まで 2 ティック空ける。修正前の PBT は、最終確認で
/// 依頼が来ないティックが 1 回あるとドロップが終わったとみなしており、再試行待ちの
/// パーティションをストレージに残したまま「一覧とストレージのファイルが一致しない」で
/// 失敗した。環境変数に依存せず、同じシードで常に同じケースを通す。
#[test]
fn regression_expired_drop_retry_on_fixed_seed() -> noprop::TestResult {
    run_every_appended_row_is_published_or_reported_lost(0x379)
}

/// 書き直したセグメントの名前の変更を依頼した後に、保持期間の期限切れでコンパクションが
/// 中止されると、置き換えたセグメントと、確定済みの名前で公開された書き直したファイルの
/// 両方がストレージに残る。この状態で異常終了しても、起動時の復旧は範囲の広い書き直した
/// ファイルを残し、その範囲に厳密に含まれる元のセグメントを削除するため、行は失われない。
///
/// シード 0x18f02f76a1994dcd の 31 ケース目 (添字 30) で、この状態が実際に現れた。
/// 環境変数に依存せず、同じ状態を直接作って確かめる。
#[test]
fn recovery_keeps_compacted_segment_published_after_cancellation() -> noprop::TestResult {
    let mut config = EngineConfig::new();
    config.retention.max_age_ms = Some(HOUR_MS);
    config.initial_monotonic_ms = 0;
    config.initial_wall_ms = 0;
    let mut world = World::new(&config)?;
    // まとめる対象になる 2 つのセグメントを公開する
    for rows in [3, 4] {
        world.append(1, rows)?;
        world.commit()?;
        while world.step(false, false)? {}
        world.drain_notifications();
    }
    assert_eq!(
        world.engine.segments().len(),
        2,
        "コンパクションの対象がない"
    );
    let output = "tables/beta/p/0/000000-000001.parquet";

    // コンパクションを、確定済みの名前への変更を依頼するところまで進める。名前の変更は
    // 依頼だけを受けて、まだ実行しない
    assert!(world.engine.compact()?, "コンパクションが開始されていない");
    let mut pending_rename = None;
    while let Some(action) = world.engine.poll_action() {
        if matches!(action, Action::Rename { .. }) {
            pending_rename = Some(action);
            break;
        }
        let event = world.storage.execute(action);
        world.engine.handle_event(event)?;
    }
    let pending_rename = pending_rename.expect("コンパクションの名前の変更が依頼されていない");

    // 名前の変更の結果を返す前に、パーティションを期限切れにしてコンパクションを中止する
    world.now_ms = 2 * HOUR_MS;
    world.tick()?;
    assert_eq!(
        world.engine.poll_notification(),
        Some(Notification::CompactionCancelledByRetention),
        "リテンションによるコンパクションの中止が通知されていない"
    );
    // 中止した後に、依頼済みの名前の変更を実行する。エンジンは中止したコンパクションの
    // 結果として無視するが、ストレージには確定済みの名前のファイルが残る
    let event = world.storage.execute(pending_rename);
    world.engine.handle_event(event)?;
    assert!(
        world.engine.poll_notification().is_none(),
        "中止したコンパクションの完了が通知された"
    );
    assert!(
        world.storage.files.contains_key(output),
        "書き直したファイルがストレージにない"
    );
    // 中止したコンパクションが依頼した削除は実行せずにエンジンを捨てる。名前の変更だけが
    // 実行された状態で異常終了したことになる。起動し直すと、書き直したファイルだけが
    // 確定済みのセグメントとして残る
    world.restart()?;
    let segments = world.engine.segments().to_vec();
    assert_eq!(
        segments.len(),
        1,
        "置き換え済みのセグメントが一覧から外れていない"
    );
    assert_eq!(
        segments[0].path, output,
        "残ったセグメントが書き直したファイルではない"
    );
    assert_eq!(
        (segments[0].sequence, segments[0].last_sequence),
        (0, 1),
        "書き直したファイルの範囲が違う"
    );
    assert_eq!(
        world.deleted_superseded_segments, 2,
        "置き換え済みとして削除を依頼したセグメントの数が違う"
    );
    // 行数は、公開を見届けた元のセグメントから引き継ぐ
    assert_eq!(
        world.published[output].rows, 7,
        "書き直したファイルの行数が違う"
    );

    // 削除を進めると、置き換えたセグメントだけがストレージから消える
    while world.step(false, false)? {}
    world.drain_notifications();
    assert_eq!(
        world
            .storage
            .files
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec![output],
        "置き換えたセグメントがストレージから消えていない"
    );
    // 書き直したファイルには、置き換えたセグメントの行がすべて入っている
    let parquet = parquet_reader::read(world.storage.files[output].clone())?;
    let mut ids = Vec::new();
    for row_group in &parquet.row_groups {
        for cell in &row_group[0].cells {
            let Some(Cell::Int64(id)) = cell else {
                return Err(format!("通し番号ではない値: {cell:?}").into());
            };
            ids.push(*id);
        }
    }
    assert_eq!(
        ids,
        (0..7).collect::<Vec<i64>>(),
        "書き直したファイルに、置き換えたセグメントの行が残っていない"
    );
    Ok(())
}

/// 期限切れパーティションの削除に失敗すると、エンジンは間隔を空けて再試行する。
/// 再試行待ちの間は新しい I/O を依頼しないため、依頼が来ないティックが 1 回続いただけで
/// 削除が終わったとみなしてはならない。
///
/// シード 0x379 の 4 ケース目 (添字 3) で、2 回失敗した削除がこの状態になった。
/// 環境変数に依存せず、同じ状態を直接作って確かめる。
#[test]
fn expired_partition_drop_is_retried_until_deleted() -> noprop::TestResult {
    let mut config = EngineConfig::new();
    config.retention.max_age_ms = Some(HOUR_MS);
    config.initial_monotonic_ms = 0;
    config.initial_wall_ms = 0;
    let mut world = World::new(&config)?;
    // 公開済みのセグメントを 1 つ作る
    world.append(0, 3)?;
    world.commit()?;
    while world.step(false, false)? {}
    world.drain_notifications();
    assert_eq!(
        world.accounting[0].sealed, 3,
        "準備の段階で行が公開されていない"
    );
    let path = world.engine.segments()[0].path.clone();

    // パーティションを期限切れにすると、ディレクトリの削除が依頼される
    world.now_ms = 2 * HOUR_MS;
    world.tick()?;
    world.drain_notifications();
    assert!(
        !world
            .engine
            .segments()
            .iter()
            .any(|segment| segment.path == path),
        "期限切れのパーティションが一覧から外れていない"
    );

    // 削除を 2 回失敗させる。再試行の間隔は 1 ティック、2 ティックと伸びる
    for attempt in 1..=2 {
        assert!(
            world.step(true, false)?,
            "削除の依頼が出ていない: {attempt} 回目"
        );
        world.drain_notifications();
        if attempt == 1 {
            // 1 回目の失敗の後は、次のティックで再試行が依頼される
            world.tick()?;
            world.drain_notifications();
        }
    }
    // 2 回目の失敗の後は、再試行まで 2 ティック待つ。1 ティック進めても、まだ依頼は出ない
    world.tick()?;
    world.drain_notifications();
    assert!(
        !world.step(false, false)?,
        "再試行待ちの間は新しい I/O が依頼されない"
    );

    // 再試行の間隔が過ぎるまでティックを続けると、削除が完了する
    flush_expired_drops(&mut world)?;
    assert!(
        world.storage.files.is_empty(),
        "削除待ちのファイルがストレージに残っている"
    );
    assert_eq!(
        world.accounting[0].sealed, 0,
        "ドロップした行が公開のまま数えられている"
    );
    assert_eq!(world.accounting[0].dropped, 3, "ドロップした行数が違う");
    assert_eq!(
        world.dropped_partitions, 1,
        "ドロップしたパーティションの数が違う"
    );
    assert!(
        world.engine.segments().is_empty(),
        "一覧に期限切れのセグメントが残っている"
    );
    Ok(())
}

/// 列挙の結果に含めるファイルの、名前から読み取れる内容。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ListedRange {
    table: &'static str,
    partition_start_ms: u64,
    /// 範囲の最初の連番。
    first: u64,
    /// 範囲の最後の連番。
    last: u64,
}

impl ListedRange {
    /// 同じテーブルの同じパーティションにあり、`inner` より厳密に広い範囲を持つかどうか。
    fn strictly_contains(self, inner: Self) -> bool {
        self.table == inner.table
            && self.partition_start_ms == inner.partition_start_ms
            && self.first <= inner.first
            && inner.last <= self.last
            && (self.first, self.last) != (inner.first, inner.last)
    }
}

/// 起動時の復旧が置き換え済みとして削除するセグメントは、同じテーブルの同じパーティションにある、
/// より広い範囲のセグメントに含まれるものだけである。
///
/// 列挙の結果として、連番の範囲を名前に持つファイルを無作為に並べて渡す。同じファイルが
/// 2 回現れる場合と、連番の桁数だけが違う名前のファイルがある場合を含める。
///
/// - 列挙の結果のファイルは、残すか、削除を依頼するかのどちらかである
/// - 削除を依頼するファイルの範囲は、残すファイルのどれかの範囲に含まれ、かつ同じ範囲ではない
/// - 残すファイルの範囲は、列挙の結果のどのファイルの範囲にも、厳密には含まれない
/// - 範囲がまったく同じファイルは、互いを理由に削除されることはない
#[test]
fn prop_recovery_deletes_only_strictly_contained_segments() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let cases_with_deletion = Counter::new(0usize);
    let cases_with_identical_ranges = Counter::new(0usize);

    runner.run(1024, |ctx| {
        let mut engine = Engine::new(EngineConfig::new())?;
        let list = engine.poll_action().expect("列挙が依頼されている");

        // 名前から読み取れる内容と、そのパス
        let mut listed: Vec<(ListedRange, String)> = Vec::new();
        let count = noprop::sample_usize_in(ctx, 0..=12);
        for _ in 0..count {
            let table = noprop::sample_choice(ctx, &TABLE_NAMES);
            let partition_start_ms = noprop::sample_choice(ctx, &[0u64, 3_600_000]);
            // 範囲が含まれ合うように、連番は狭い範囲から選ぶ
            let first = noprop::sample_usize_in(ctx, 0..=4) as u64;
            let last = first + noprop::sample_usize_in(ctx, 0..=3) as u64;
            // このエンジンは 6 桁に埋めた名前だけを作るが、埋めていない名前も解釈する
            let name = match (first == last, noprop::sample_bool(ctx)) {
                (true, true) => format!("{first:06}"),
                (true, false) => format!("{first}"),
                (false, true) => format!("{first:06}-{last:06}"),
                (false, false) => format!("{first}-{last}"),
            };
            let range = ListedRange {
                table,
                partition_start_ms,
                first,
                last,
            };
            listed.push((
                range,
                format!("tables/{table}/p/{partition_start_ms}/{name}.parquet"),
            ));
        }
        let entries = listed
            .iter()
            .map(|(_, path)| FileEntry {
                path: path.clone(),
                size: 1,
            })
            .collect();
        engine.handle_event(Event::Listed {
            operation: list.operation(),
            entries,
        })?;

        let deleted: Vec<String> = std::iter::from_fn(|| engine.poll_action())
            .map(|action| match action {
                Action::Delete { path, .. } => path,
                other => panic!("復旧で依頼されるのは削除だけである: {other:?}"),
            })
            .collect();
        assert_eq!(
            engine.poll_notification(),
            Some(Notification::Ready {
                deleted_incomplete_segments: 0,
                deleted_superseded_segments: deleted.len(),
            })
        );

        // 列挙の結果のファイルは、残すか、削除を依頼するかのどちらかである
        let mut remaining: BTreeMap<&str, usize> = BTreeMap::new();
        for (_, path) in &listed {
            *remaining.entry(path.as_str()).or_default() += 1;
        }
        let kept = engine.segments();
        for path in kept
            .iter()
            .map(|segment| segment.path.as_str())
            .chain(deleted.iter().map(String::as_str))
        {
            let count = remaining
                .get_mut(path)
                .expect("列挙の結果にないファイルが現れた");
            assert!(*count > 0, "列挙の結果より多く現れた: {path}");
            *count -= 1;
        }
        assert!(
            remaining.values().all(|count| *count == 0),
            "残されず、削除も依頼されないファイルがある"
        );

        let range_of = |path: &str| {
            listed
                .iter()
                .find(|(_, listed_path)| listed_path == path)
                .expect("列挙の結果にあるファイルである")
                .0
        };
        let kept_ranges: Vec<ListedRange> =
            kept.iter().map(|segment| range_of(&segment.path)).collect();
        // 一覧の内容は、名前から読み取れる内容と一致する
        for (segment, range) in kept.iter().zip(&kept_ranges) {
            assert_eq!(segment.table, range.table);
            assert_eq!(
                segment.partition.time_start_ms(),
                Some(range.partition_start_ms)
            );
            assert_eq!(
                (segment.sequence, segment.last_sequence),
                (range.first, range.last)
            );
        }
        for path in &deleted {
            let range = range_of(path);
            assert!(
                kept_ranges
                    .iter()
                    .any(|outer| outer.strictly_contains(range)),
                "より広い範囲のセグメントがないのに、削除が依頼された: {path}"
            );
        }
        for range in &kept_ranges {
            assert!(
                !listed
                    .iter()
                    .any(|(outer, _)| outer.strictly_contains(*range)),
                "より広い範囲のセグメントがあるのに、残された: {range:?}"
            );
        }

        if !deleted.is_empty() {
            cases_with_deletion.set(cases_with_deletion.get() + 1);
        }
        let ranges: BTreeSet<ListedRange> = listed.iter().map(|(range, _)| *range).collect();
        if ranges.len() < listed.len() {
            cases_with_identical_ranges.set(cases_with_identical_ranges.get() + 1);
        }
        Ok(())
    })?;

    assert!(cases_with_deletion.get() > 0);
    assert!(cases_with_identical_ranges.get() > 0);
    Ok(())
}
