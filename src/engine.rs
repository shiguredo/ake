//! ストレージエンジン本体の状態遷移を実装する。

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use crate::parquet::column::ColumnBatch;
use crate::parquet::encoder::ParquetEncoder;
use crate::parquet::schema::Schema;

use crate::action::Action;
use crate::config::{EngineConfig, Retention};
use crate::error::Error;
use crate::event::{Event, FileEntry};
use crate::id::{CommitId, OperationId, TableId};
use crate::notification::Notification;
use crate::partition_path;
use crate::segment::SegmentInfo;

mod compaction;

use compaction::Compaction;

/// エンジン全体の状態。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// 起動時のファイル列挙の結果を待っている。
    Recovering,
    /// テーブルの作成や行の追加を受け付けている。
    Ready,
    /// 起動時の復旧に失敗し、利用できない。
    Failed,
}

/// テーブル 1 つ分の状態。
struct Table {
    name: String,
    schema: Schema,
    /// このテーブルだけの保持期間。`None` の場合はエンジン全体の設定を使う。
    retention: Option<Retention>,
    /// 行の追加を受け付けているセグメントの連番。
    open: Option<u64>,
    /// 次に開くセグメントの連番。使い切った場合は `None` である。
    next_sequence: Option<u64>,
}

/// 進行中のセグメントを識別するキー。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct SegmentKey {
    table: TableId,
    /// パーティションの開始時刻 (エポックミリ秒)。
    partition_start_ms: u64,
    sequence: u64,
}

/// 進行中のセグメントの段階。
///
/// 公開までの I/O を一度に依頼せず、前の段階の成功を確認してから次の段階へ進む。
/// 書き込みに失敗したファイルを誤って公開しないためである。
enum Phase {
    /// 行の追加を受け付けている。
    Open {
        encoder: ParquetEncoder,
        /// バッファリング中のローグループに最初の行を追加した時刻。
        row_group_started_at_ms: u64,
    },
    /// Footer までの書き込みを依頼し、すべての完了を待っている。
    Writing,
    /// ストレージへの同期を依頼し、完了を待っている。
    Syncing,
    /// 確定済みの名前への変更を依頼し、完了を待っている。
    Renaming,
}

/// 進行中のセグメント 1 つ分の状態。
struct Segment {
    phase: Phase,
    /// ファイルの作成を依頼済みかどうか。
    created: bool,
    /// 完了していないファイルの作成と書き込みの数。
    pending_writes: usize,
    /// セグメントを開いた時刻。
    opened_at_ms: u64,
    /// このセグメントに追加した行数。
    rows: u64,
    /// Footer まで含めたファイルサイズ。確定へ進むまでは 0 である。
    bytes: u64,
}

/// 完了を待っている I/O 操作の種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OperationKind {
    /// 起動時のファイル列挙。
    List,
    /// セグメントに対する作成・書き込み・同期・名前の変更。
    Segment(SegmentKey),
    /// 結果を問わない後始末 (不完全なセグメントや、置き換え済みのセグメントの削除)。
    Cleanup,
    /// コンパクションのための、元のセグメントの読み込み。値はコンパクションの通し番号である。
    CompactionRead(u64),
    /// コンパクションのための、書き直したセグメントに対する作成・書き込み・同期・名前の変更。
    /// 値はコンパクションの通し番号である。
    CompactionWrite(u64),
    /// 期限切れのパーティションのディレクトリ削除。
    DeleteDirectory,
}

/// 完了を待っている I/O 操作 1 つ分の情報。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Operation {
    kind: OperationKind,
    /// 書き込みの場合のバイト数。それ以外は 0 である。
    bytes: usize,
}

/// 完了を待っているコミット 1 つ分の情報。
struct PendingCommit {
    id: CommitId,
    /// 公開を待っているセグメント。
    waiting: BTreeSet<SegmentKey>,
}

/// 削除待ちの期限切れパーティションの集計。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct ExpiredPartition {
    /// 削除するセグメントの数。
    segments: usize,
    /// 削除するセグメントの合計バイト数。
    bytes: u64,
    /// 削除を依頼した回数。失敗したものを後回しにして、公平に処理するために使う。
    attempts: u32,
}

/// テーブルに適用するリテンションの期間を返す。ドロップしない場合は `None` を返す。
///
/// テーブルごとの設定は、ストア全体の設定より優先する。復旧時の判定はストア全体だけを
/// 見るため、この関数は復旧では使わない。
fn retention_max_age_ms(
    tables: &[Table],
    default_retention: Option<&Retention>,
    table: &str,
) -> Option<u64> {
    tables
        .iter()
        .find(|candidate| candidate.name == table)
        .and_then(|table| table.retention.as_ref())
        .or(default_retention)
        .map(|retention| retention.max_age_ms)
}

/// 削除を依頼したパーティションの情報。
#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingPartitionDeletion {
    /// テーブル名。
    table: String,
    /// パーティションの開始時刻 (エポックミリ秒)。
    partition_start_ms: u64,
    /// 削除するセグメントの数。
    segments: usize,
    /// 削除するセグメントの合計バイト数。
    bytes: u64,
    /// 削除を依頼した回数。
    attempts: u32,
}

/// 1 ティックで削除する期限切れパーティションの上限。
const MAX_EXPIRED_REMOVALS_PER_TICK: usize = 8;

/// 同時に依頼しておけるディレクトリ削除の上限。
///
/// 削除の完了を待たずに次のティックが届いても、依頼が積み上がり続けないようにする。
/// セグメントの書き込みを `max_pending_io_bytes` で抑えるのと同じ役割である。
const MAX_PENDING_PARTITION_DELETIONS: usize = 8;

/// 1 ティックで再試行に回す、失敗済みパーティションの上限。
///
/// 失敗したものだけが枠を占有すると、まだ試していないパーティションが後回しになる。
/// 再試行を先に処理しつつ、残りの枠を新しいパーティションに残す。
const MAX_PARTITION_DELETION_RETRIES_PER_TICK: usize = 4;

/// Sans I/O なストレージエンジン。
///
/// I/O・時計・タイマーには触れない。実行すべき I/O を [`Engine::poll_action`] で出力し、
/// その結果と時刻の経過を [`Engine::handle_event`] で受け取る。
pub struct Engine {
    config: EngineConfig,
    state: State,
    /// [`Event::Tick`] または [`Event::TickWall`] で最後に通知された単調時計の時刻。
    now_ms: u64,
    /// 現在のアクティブパーティションの開始時刻 (エポックミリ秒)。
    active_partition_start_ms: u64,
    /// 巻き戻らないロジカルウォール (エポックミリ秒)。
    logical_wall_ms: u64,
    /// 最後に受け入れた実時刻 (エポックミリ秒)。
    wall_ms: u64,
    /// テーブルの一覧。添字が [`TableId`] の値である。
    tables: Vec<Table>,
    /// 進行中 (行を受け付けている、または公開へ進めている) のセグメント。
    segments: BTreeMap<SegmentKey, Segment>,
    /// 完了を待っている I/O 操作。キーは [`OperationId`] の値である。
    operations: BTreeMap<u64, Operation>,
    next_operation: u64,
    next_commit: u64,
    commits: Vec<PendingCommit>,
    /// まだどのコミットにも報告していないセグメントの破棄があるかどうか。
    failed_since_commit: bool,
    /// 完了していない書き込みの合計バイト数。
    ///
    /// 取り出された書き込みのバイト列はエンジンのメモリの外にあるため、合計はメモリの
    /// 大きさに縛られない。32 bit のターゲットでもあふれないよう、64 bit で持つ。
    pending_io_bytes: u64,
    actions: VecDeque<Action>,
    notifications: VecDeque<Notification>,
    /// 確定済みのセグメントの一覧。
    sealed: Vec<SegmentInfo>,
    /// 進行中のコンパクション。同時に進めるのは 1 つだけである。
    compaction: Option<Compaction>,
    /// 次に始めるコンパクションの通し番号。
    next_compaction: u64,
    /// 読めなかった、またはスキーマが合わなかったため、コンパクションの対象から外すセグメントのパス。
    compaction_skips: BTreeSet<String>,
    /// 起動時に見つけた、パーティションとテーブルごとの使用済みの連番の次の値。
    /// 使用済みの連番が上限に達していて続きがない場合は `None` である。
    recovered_next_sequences: BTreeMap<(u64, String), Option<u64>>,
    /// 削除待ちの期限切れパーティション。キーは (開始時刻, テーブル名)。
    pending_expired: BTreeMap<(u64, String), ExpiredPartition>,
    /// 削除を依頼中のパーティション。キーは操作の ID。
    pending_deletions: BTreeMap<u64, PendingPartitionDeletion>,
}

/// [`Engine::append`] と [`Engine::append_owned`] が共通して使う、追加するバッチの持ち方。
enum BatchInput<'a> {
    /// 呼び出し側が保持し続けるバッチを借用する。
    Borrowed(&'a ColumnBatch),
    /// 呼び出し側から渡されたバッチを所有する。
    Owned(ColumnBatch),
}

impl BatchInput<'_> {
    /// バッチの行数を返す。
    fn num_rows(&self) -> usize {
        match self {
            BatchInput::Borrowed(batch) => batch.num_rows(),
            BatchInput::Owned(batch) => batch.num_rows(),
        }
    }

    /// 未確定のローグループにバッチを追加する。
    ///
    /// 所有しているバッチは値を複写せずに移すため、呼び出しごとに所有権を消費する。
    fn append_to(self, encoder: &mut ParquetEncoder) -> Result<(), Error> {
        match self {
            BatchInput::Borrowed(batch) => encoder.append_batch(batch),
            BatchInput::Owned(batch) => encoder.append_batch_owned(batch),
        }
        .map_err(|error| Error::Parquet { error })
    }
}

impl Engine {
    /// 設定からエンジンを作る。
    ///
    /// 作成した時点で、起動時の復旧のための [`Action::List`] が出力待ちになる。
    ///
    /// `partition_ms` が 0 の場合や、保持期間が `partition_ms` より短い場合もエラーを返す。
    pub fn new(config: EngineConfig) -> Result<Self, Error> {
        if config.partition_ms == 0 {
            return Err(Error::InvalidPartitionMs);
        }
        if let Some(retention) = &config.retention
            && retention.max_age_ms < config.partition_ms
        {
            return Err(Error::RetentionShorterThanPartition {
                max_age_ms: retention.max_age_ms,
                partition_ms: config.partition_ms,
            });
        }
        let initial_wall_ms = config.initial_wall_ms;
        let active_partition_start_ms = initial_wall_ms - (initial_wall_ms % config.partition_ms);
        let logical_wall_ms = initial_wall_ms;
        let mut engine = Self {
            config,
            state: State::Recovering,
            now_ms: 0,
            active_partition_start_ms,
            logical_wall_ms,
            wall_ms: initial_wall_ms,
            tables: Vec::new(),
            segments: BTreeMap::new(),
            operations: BTreeMap::new(),
            next_operation: 0,
            next_commit: 0,
            commits: Vec::new(),
            failed_since_commit: false,
            pending_io_bytes: 0,
            actions: VecDeque::new(),
            notifications: VecDeque::new(),
            sealed: Vec::new(),
            compaction: None,
            next_compaction: 0,
            compaction_skips: BTreeSet::new(),
            recovered_next_sequences: BTreeMap::new(),
            pending_expired: BTreeMap::new(),
            pending_deletions: BTreeMap::new(),
        };
        let operation = engine.new_operation(OperationKind::List, 0);
        engine.actions.push_back(Action::List { operation });
        Ok(engine)
    }

    /// テーブルを作る。
    ///
    /// 保持期間はストア全体の設定を使う。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - 起動時の復旧が完了していない ([`Error::NotReady`])
    /// - テーブル名として使えない名前である ([`Error::InvalidName`])
    /// - 同じ名前のテーブルが既にある ([`Error::DuplicateTable`])
    /// - 保持期間の Hive パーティション列として予約されたカラム名がある ([`Error::ReservedColumnName`])
    pub fn create_table(&mut self, name: &str, schema: Schema) -> Result<TableId, Error> {
        self.create_table_with_retention(name, schema, None)
    }

    /// テーブルだけの保持期間を指定してテーブルを作る。
    ///
    /// `retention` が `None` の場合はエンジン全体の設定を使う。次の場合はエラーを返す。
    ///
    /// - 保持期間がパーティション幅より短い ([`Error::RetentionShorterThanPartition`])
    /// - 保持期間がストア全体の保持期間より長い ([`Error::TableRetentionExceedsStore`])
    ///
    /// 復旧時の期限切れ判定はストア全体の設定だけを見るため、テーブルごとの保持期間は
    /// ストア全体の保持期間以下でなければならない。
    pub fn create_table_with_retention(
        &mut self,
        name: &str,
        schema: Schema,
        retention: Option<Retention>,
    ) -> Result<TableId, Error> {
        self.ensure_ready()?;
        if !partition_path::is_valid_name(name) {
            return Err(Error::InvalidName {
                name: name.to_string(),
            });
        }
        if let Some(retention) = &retention
            && retention.max_age_ms < self.config.partition_ms
        {
            return Err(Error::RetentionShorterThanPartition {
                max_age_ms: retention.max_age_ms,
                partition_ms: self.config.partition_ms,
            });
        }
        // 復旧時の期限切れ判定はストア全体の設定だけを見るため、テーブルごとの保持期間は
        // ストア全体より長くできない。
        if let (Some(store_retention), Some(table_retention)) = (&self.config.retention, &retention)
            && table_retention.max_age_ms > store_retention.max_age_ms
        {
            return Err(Error::TableRetentionExceedsStore {
                max_age_ms: table_retention.max_age_ms,
                store_max_age_ms: store_retention.max_age_ms,
            });
        }
        if let Some(field) = schema
            .fields()
            .iter()
            .find(|field| is_reserved_column_name(field.name()))
        {
            return Err(Error::ReservedColumnName {
                name: field.name().to_string(),
            });
        }
        if self.tables.iter().any(|table| table.name == name) {
            return Err(Error::DuplicateTable {
                name: name.to_string(),
            });
        }
        let id = u32::try_from(self.tables.len())
            .expect("never fails: the number of tables held in memory fits in u32");
        // 同じパーティションとテーブルで書かれたセグメントが残っている場合は、その続きの連番から始める
        let partition_start_ms = self.active_partition_start_ms;
        let next_sequence = self
            .recovered_next_sequences
            .get(&(partition_start_ms, name.to_string()))
            .copied()
            .unwrap_or(Some(0));
        self.tables.push(Table {
            name: name.to_string(),
            schema,
            retention,
            open: None,
            next_sequence,
        });
        Ok(TableId::new(id))
    }

    /// テーブルに行を追加する。
    ///
    /// 追加した行はメモリ上にバッファリングされるだけで、この時点では永続化されない。
    /// バッファが目安のサイズに達するとローグループの書き込みを依頼し、セグメントが
    /// 最大サイズに達するとセグメントを確定して次のセグメントへ移る。
    ///
    /// セグメントは最初の行を取り込むときに開く。行のないバッチはセグメントを開かない。
    ///
    /// エラーを返した場合、エンジンの状態は変化しない。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - 起動時の復旧が完了していない ([`Error::NotReady`])
    /// - 存在しないテーブルを指定した ([`Error::UnknownTable`])
    /// - 完了していない書き込みが上限を超えている ([`Error::Backpressure`])
    /// - 新しいセグメントを開く必要があるが、連番を使い切っている
    ///   ([`Error::SequenceExhausted`])
    /// - バッチがテーブルのスキーマに合わない ([`Error::Parquet`])
    pub fn append(&mut self, table: TableId, batch: &ColumnBatch) -> Result<(), Error> {
        self.append_batch(table, BatchInput::Borrowed(batch))
    }

    /// テーブルに行を追加する。バッチの所有権を受け取る。
    ///
    /// 意味・状態遷移・エラーは [`Engine::append`] と同じである。追加した行を保持する間だけ
    /// バッチのメモリを使い回すため、可変長の値を深く複写しない。
    pub fn append_owned(&mut self, table: TableId, batch: ColumnBatch) -> Result<(), Error> {
        self.append_batch(table, BatchInput::Owned(batch))
    }

    /// バッチをテーブルに追加する。[`Engine::append`] と [`Engine::append_owned`] の
    /// 共通処理である。
    fn append_batch(&mut self, table: TableId, input: BatchInput<'_>) -> Result<(), Error> {
        self.ensure_ready()?;
        let Some(index) = self.table_index(table) else {
            return Err(Error::UnknownTable { table });
        };
        if self.pending_io_bytes > self.config.max_pending_io_bytes {
            return Err(Error::Backpressure {
                pending_bytes: self.pending_io_bytes,
                limit: self.config.max_pending_io_bytes,
            });
        }

        let now_ms = self.now_ms;
        let partition_start_ms = self.active_partition_start_ms;
        let row_group_target_bytes = self.config.row_group_target_bytes;
        let num_rows = input.num_rows();
        let (key, reached_target) = match self.tables[index].open {
            Some(sequence) => {
                let key = SegmentKey {
                    table,
                    partition_start_ms,
                    sequence,
                };
                let segment = self
                    .segments
                    .get_mut(&key)
                    .expect("never fails: a table's open segment is always tracked");
                let Phase::Open {
                    encoder,
                    row_group_started_at_ms,
                } = &mut segment.phase
                else {
                    unreachable!(
                        "never happens: a table's open segment is always in the open phase"
                    );
                };
                let was_empty = encoder.buffered_rows() == 0;
                input.append_to(encoder)?;
                if was_empty {
                    *row_group_started_at_ms = now_ms;
                }
                segment.rows += num_rows as u64;
                // 行がない間は書き出さない。目安のサイズが 0 の場合に、行のない追加だけで
                // 空のローグループを書き出そうとするのを防ぐ
                let reached_target = encoder.buffered_rows() > 0
                    && encoder.buffered_bytes() >= row_group_target_bytes;
                (key, reached_target)
            }
            None => {
                let entry = &mut self.tables[index];
                let Some(sequence) = entry.next_sequence else {
                    return Err(Error::SequenceExhausted { table });
                };
                // バッチを取り込めることと行があることを確かめてから、セグメントを開く。
                // 拒否した追加や行のない追加で、行のないセグメントを残さないためである
                let mut encoder = ParquetEncoder::new(entry.schema.clone(), self.config.encoder);
                input.append_to(&mut encoder)?;
                if num_rows == 0 {
                    return Ok(());
                }
                let reached_target = encoder.buffered_bytes() >= row_group_target_bytes;

                // 連番が上限に達した場合は、次に開くセグメントがないことを控える。
                // 連番を巻き戻して使うと、確定済みのセグメントを上書きしてしまう
                entry.next_sequence = sequence.checked_add(1);
                entry.open = Some(sequence);
                let key = SegmentKey {
                    table,
                    partition_start_ms,
                    sequence,
                };
                // 開くだけではファイルを作らない。最初の書き込みを依頼するときに作成も依頼する
                self.segments.insert(
                    key,
                    Segment {
                        phase: Phase::Open {
                            encoder,
                            row_group_started_at_ms: now_ms,
                        },
                        created: false,
                        pending_writes: 0,
                        opened_at_ms: now_ms,
                        rows: num_rows as u64,
                        bytes: 0,
                    },
                );
                (key, reached_target)
            }
        };

        if reached_target {
            self.flush_row_group(key);
        }
        Ok(())
    }

    /// これまでに追加した行をすべて確定済みのセグメントとして公開するよう依頼する。
    ///
    /// 開いているセグメントをすべて確定へ進め、その公開が終わった時点で
    /// [`Notification::CommitCompleted`] を通知する。対象のセグメントが I/O の失敗で
    /// 破棄された場合、および前回のコミット以降にセグメントが破棄されていた場合は
    /// [`Notification::CommitFailed`] を通知する。
    ///
    /// 公開すべきセグメントがない場合は、ただちに完了を通知する。
    ///
    /// 起動時の復旧が完了していない場合は [`Error::NotReady`] を返す。
    pub fn commit(&mut self) -> Result<CommitId, Error> {
        self.ensure_ready()?;
        let id = CommitId::new(self.next_commit);
        self.next_commit += 1;

        for index in 0..self.tables.len() {
            if let Some(key) = self.open_segment_key(index) {
                self.seal_segment(key);
            }
        }

        if self.failed_since_commit {
            // 失われた行があることを、このコミットの失敗として報告する
            self.failed_since_commit = false;
            self.notifications
                .push_back(Notification::CommitFailed { commit: id });
            return Ok(id);
        }

        // 開いていたセグメントは確定へ進めたため、残っている進行中のセグメントは
        // すべて公開待ちである
        let waiting: BTreeSet<SegmentKey> = self.segments.keys().copied().collect();
        if waiting.is_empty() {
            self.notifications
                .push_back(Notification::CommitCompleted { commit: id });
        } else {
            self.commits.push(PendingCommit { id, waiting });
        }
        Ok(id)
    }

    /// 外部からの通知を処理する。
    ///
    /// エラーを返した場合、エンジンの状態は変化しない。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - 依頼していない、または結果を受け取り済みの操作である ([`Error::UnknownOperation`])
    /// - 操作の種類に合わない形式の通知である ([`Error::UnexpectedEvent`])
    pub fn handle_event(&mut self, event: Event) -> Result<(), Error> {
        match event {
            Event::Tick { now_ms } => {
                self.handle_tick(now_ms);
                Ok(())
            }
            Event::TickWall {
                monotonic_ms,
                wall_ms,
            } => {
                self.handle_tick_with_wall(monotonic_ms, wall_ms);
                Ok(())
            }
            Event::IoCompleted { operation } => self.handle_io_result(operation, true),
            Event::IoFailed { operation } => self.handle_io_result(operation, false),
            Event::Listed { operation, entries } => self.handle_listed(operation, entries),
            Event::ReadCompleted { operation, bytes } => {
                self.handle_read_completed(operation, &bytes)
            }
        }
    }

    /// 次に実行すべき I/O 操作を取り出す。
    ///
    /// 実行すべき操作がない場合は `None` を返す。
    pub fn poll_action(&mut self) -> Option<Action> {
        self.actions.pop_front()
    }

    /// 次の通知を取り出す。
    ///
    /// 通知がない場合は `None` を返す。
    pub fn poll_notification(&mut self) -> Option<Notification> {
        self.notifications.pop_front()
    }

    /// 確定済みのセグメントの一覧を返す。
    ///
    /// 起動時に見つけた過去のセグメントと、このエンジンが公開したセグメントを含む。
    /// 書き込み中のセグメントは含まない。
    pub fn segments(&self) -> &[SegmentInfo] {
        &self.sealed
    }

    /// 完了していない書き込みの合計バイト数を返す。
    ///
    /// まだ [`Engine::poll_action`] で取り出されていない書き込みも含む。
    pub fn pending_io_bytes(&self) -> u64 {
        self.pending_io_bytes
    }

    /// テーブルの作成や行の追加を受け付けられる状態であることを確認する。
    fn ensure_ready(&self) -> Result<(), Error> {
        match self.state {
            State::Ready => Ok(()),
            State::Recovering | State::Failed => Err(Error::NotReady),
        }
    }

    /// テーブルの ID を一覧の添字にする。存在しないテーブルの場合は `None` を返す。
    fn table_index(&self, table: TableId) -> Option<usize> {
        let index = usize::try_from(table.get()).ok()?;
        (index < self.tables.len()).then_some(index)
    }

    /// 進行中のセグメントが属するテーブルを返す。
    fn table_of(&self, key: SegmentKey) -> &Table {
        let index = self
            .table_index(key.table)
            .expect("never fails: a segment always belongs to an existing table");
        &self.tables[index]
    }

    /// 進行中のセグメントの、書き込み中のファイルのパスを返す。
    fn incomplete_path(&self, key: SegmentKey) -> String {
        partition_path::incomplete_segment_path(
            &self.table_of(key).name,
            self.config.partition_ms,
            key.partition_start_ms,
            key.sequence,
        )
    }

    /// 新しい I/O 操作を登録し、その ID を返す。
    fn new_operation(&mut self, kind: OperationKind, bytes: usize) -> OperationId {
        let id = self.next_operation;
        self.next_operation += 1;
        self.operations.insert(id, Operation { kind, bytes });
        OperationId::new(id)
    }

    /// 添字で指定したテーブルの、行の追加を受け付けているセグメントのキーを返す。
    ///
    /// 開いているセグメントがない場合は `None` を返す。
    ///
    /// `index` はテーブルの一覧の範囲内でなければならない。
    fn open_segment_key(&self, index: usize) -> Option<SegmentKey> {
        let sequence = self.tables[index].open?;
        let table = u32::try_from(index)
            .expect("never fails: every table index was checked to fit in u32 on creation");
        Some(SegmentKey {
            table: TableId::new(table),
            partition_start_ms: self.active_partition_start_ms,
            sequence,
        })
    }

    /// 開いているセグメントのバッファをローグループとして書き出すよう依頼する。
    ///
    /// 書き出した結果、セグメントが最大サイズに達した場合は確定へ進める。
    ///
    /// `key` は、行の追加を受け付けており、バッファに行があるセグメントのものでなければ
    /// ならない。
    fn flush_row_group(&mut self, key: SegmentKey) {
        let segment_max_bytes = self.config.segment_max_bytes;
        let segment = self
            .segments
            .get_mut(&key)
            .expect("never fails: a table's open segment is always tracked");
        let Phase::Open { encoder, .. } = &mut segment.phase else {
            unreachable!("never happens: a table's open segment is always in the open phase");
        };
        encoder
            .flush_row_group()
            .expect("never fails: the encoder of an open segment is not finished");
        let offset = encoder.bytes_drained();
        let bytes = encoder.drain();
        let full = encoder.bytes_written() >= segment_max_bytes;
        self.request_write(key, offset, bytes);
        if full {
            self.seal_segment(key);
        }
    }

    /// 開いているセグメントを確定へ進める。
    ///
    /// 残りの行と Footer の書き込みを依頼し、以降は行の追加を受け付けない。
    ///
    /// `key` は、行の追加を受け付けているセグメントのものでなければならない。
    fn seal_segment(&mut self, key: SegmentKey) {
        let index = self
            .table_index(key.table)
            .expect("never fails: a segment always belongs to an existing table");
        self.tables[index].open = None;

        let segment = self
            .segments
            .get_mut(&key)
            .expect("never fails: a table's open segment is always tracked");
        let Phase::Open { mut encoder, .. } =
            core::mem::replace(&mut segment.phase, Phase::Writing)
        else {
            unreachable!("never happens: a table's open segment is always in the open phase");
        };

        if encoder.finish().is_err() {
            // Footer を生成できなければ完全なファイルにならないため、セグメントごと破棄する
            self.fail_segment(key);
            return;
        }
        segment.bytes = encoder.bytes_written();
        let offset = encoder.bytes_drained();
        let bytes = encoder.drain();
        self.request_write(key, offset, bytes);
    }

    /// セグメントのファイルへの書き込みを依頼する。
    ///
    /// そのセグメントで最初の書き込みの場合は、先にファイルの作成を依頼する。
    ///
    /// `key` は進行中のセグメントのものでなければならず、`bytes` は空であってはならない。
    fn request_write(&mut self, key: SegmentKey, offset: u64, bytes: Vec<u8>) {
        debug_assert!(
            !bytes.is_empty(),
            "never happens: a row group and a footer are never empty"
        );
        let path = self.incomplete_path(key);
        let segment = self
            .segments
            .get_mut(&key)
            .expect("never fails: writes are requested only for tracked segments");
        let create = !segment.created;
        segment.created = true;
        segment.pending_writes += if create { 2 } else { 1 };

        if create {
            let operation = self.new_operation(OperationKind::Segment(key), 0);
            self.actions.push_back(Action::Create {
                operation,
                path: path.clone(),
            });
        }
        let operation = self.new_operation(OperationKind::Segment(key), bytes.len());
        self.pending_io_bytes += bytes.len() as u64;
        self.actions.push_back(Action::Write {
            operation,
            path,
            offset,
            bytes,
        });
    }

    /// 時刻の経過を処理する。
    ///
    /// 時間が経ったローグループの書き出しと、セグメントのローテーションを行う。
    fn handle_tick(&mut self, now_ms: u64) {
        // 時刻が巻き戻って通知されても、経過時間の計算が破綻しないようにする
        self.now_ms = self.now_ms.max(now_ms);
        self.handle_tick_intervals();
    }

    /// 経過時間によるローグループの書き出し、セグメントのローテーション、
    /// 自動コンパクションを行う。
    fn handle_tick_intervals(&mut self) {
        let now_ms = self.now_ms;

        for index in 0..self.tables.len() {
            let Some(key) = self.open_segment_key(index) else {
                continue;
            };
            let segment = self
                .segments
                .get(&key)
                .expect("never fails: a table's open segment is always tracked");
            let Phase::Open {
                encoder,
                row_group_started_at_ms,
            } = &segment.phase
            else {
                unreachable!("never happens: a table's open segment is always in the open phase");
            };
            let segment_age_ms = now_ms.saturating_sub(segment.opened_at_ms);
            let row_group_age_ms = now_ms.saturating_sub(*row_group_started_at_ms);

            if segment_age_ms >= self.config.segment_interval_ms {
                self.seal_segment(key);
            } else if encoder.buffered_rows() > 0
                && row_group_age_ms >= self.config.row_group_interval_ms
            {
                self.flush_row_group(key);
            }
        }

        // 設定されていれば、まとめられるセグメントがたまった時点でコンパクションを始める
        if self.state == State::Ready && self.config.compaction_min_segments > 0 {
            // 繰り返し動くため、大きなセグメントを丸ごと書き直し続けない選び方にする
            self.start_compaction(self.config.compaction_min_segments, true, true);
        }
    }

    /// 実時刻と単調時計の進みを処理する。
    ///
    /// 実時刻だけが大きく進んだ場合でも、単調時計の進みと `max_wall_jump_ms` を超えて
    /// パーティションの判定を進めない。アクティブパーティションが変わった場合は、開いている
    /// セグメントをすべて確定へ進めてから、テーブルの連番を新しいパーティションのものへ切り替える。
    fn handle_tick_with_wall(&mut self, monotonic_ms: u64, wall_ms: u64) {
        // 起動時の実時刻が未設定なら、最初のティックの実時刻を基準にする
        if self.wall_ms == 0 {
            self.wall_ms = wall_ms;
            self.logical_wall_ms = self.logical_wall_ms.max(wall_ms);
        }
        let monotonic_delta = monotonic_ms.saturating_sub(self.now_ms);
        let allowed_advance = monotonic_delta.saturating_add(self.config.max_wall_jump_ms);
        let effective_wall_ms = wall_ms.min(self.wall_ms.saturating_add(allowed_advance));
        self.now_ms = self.now_ms.max(monotonic_ms);
        self.wall_ms = self.wall_ms.max(effective_wall_ms);
        self.logical_wall_ms = self.logical_wall_ms.max(effective_wall_ms);

        let next_active = self.logical_wall_ms - (self.logical_wall_ms % self.config.partition_ms);
        if next_active > self.active_partition_start_ms {
            for index in 0..self.tables.len() {
                if let Some(key) = self.open_segment_key(index) {
                    self.seal_segment(key);
                }
            }
            self.active_partition_start_ms = next_active;
            for table in &mut self.tables {
                table.open = None;
                table.next_sequence = self
                    .recovered_next_sequences
                    .get(&(next_active, table.name.clone()))
                    .copied()
                    .unwrap_or(Some(0));
            }
        }

        self.expire_partitions();
        self.handle_tick_intervals();
        self.start_expired_deletions();
    }

    /// 期限切れのパーティションを一覧から外し、削除待ちに積む。
    fn expire_partitions(&mut self) {
        let default_retention = self.config.retention.as_ref();
        let logical_wall_ms = self.logical_wall_ms;
        let tables = &self.tables;
        if default_retention.is_none() && tables.iter().all(|table| table.retention.is_none()) {
            return;
        }
        let active_partition_start_ms = self.active_partition_start_ms;
        let partition_ms = self.config.partition_ms;
        // 進行中のセグメントがあるパーティションは、そのセグメントが終わるまで削除しない。
        // `.tmp` を消すと、公開の途中の同期が失敗するためである
        let busy = self.busy_partitions();
        let mut expired: BTreeMap<(u64, String), ExpiredPartition> = BTreeMap::new();
        self.sealed.retain(|segment| {
            let Some(max_age_ms) = retention_max_age_ms(tables, default_retention, &segment.table)
            else {
                return true;
            };
            let cutoff = logical_wall_ms.saturating_sub(max_age_ms);
            let partition_start_ms = segment.partition_start_ms;
            if partition_start_ms != active_partition_start_ms
                && partition_start_ms.saturating_add(partition_ms) <= cutoff
                && !busy.contains(&(partition_start_ms, segment.table.clone()))
            {
                let entry = expired
                    .entry((partition_start_ms, segment.table.clone()))
                    .or_default();
                entry.segments += 1;
                entry.bytes += segment.num_bytes;
                false
            } else {
                true
            }
        });
        // 期限切れになったパーティションを入力に持つコンパクションは、ここで中止する。
        // 中止しないと、削除したパーティションのディレクトリに出力を書き戻してしまう
        let compaction_expired = self.compaction.as_ref().is_some_and(|compaction| {
            compaction
                .inputs()
                .iter()
                .any(|input| expired.contains_key(&(input.partition_start_ms, input.table.clone())))
        });
        if compaction_expired {
            self.abort_compaction(None);
        }
        for (key, count) in expired {
            let entry = self.pending_expired.entry(key).or_default();
            entry.segments += count.segments;
            entry.bytes += count.bytes;
        }
    }

    /// 削除待ちの期限切れパーティションから、最大 [`MAX_EXPIRED_REMOVALS_PER_TICK`] 個の
    /// ディレクトリ削除を依頼する。
    fn start_expired_deletions(&mut self) {
        let busy = self.busy_partitions();
        let limit = MAX_EXPIRED_REMOVALS_PER_TICK
            .min(MAX_PENDING_PARTITION_DELETIONS.saturating_sub(self.pending_deletions.len()));
        if limit == 0 {
            return;
        }
        let mut retries = 0;
        for _ in 0..limit {
            // 失敗したパーティションを先に、ただし 1 ティックの半分まで再試行する。
            // 残りの枠は、まだ試していないパーティションに残す。
            let prefer_retry = retries < MAX_PARTITION_DELETION_RETRIES_PER_TICK;
            let next = self
                .next_expired_deletion(&busy, prefer_retry)
                .or_else(|| self.next_expired_deletion(&busy, !prefer_retry));
            let Some(key) = next else {
                break;
            };
            let Some(expired) = self.pending_expired.remove(&key) else {
                break;
            };
            if expired.attempts > 0 {
                retries += 1;
            }
            let (partition_start_ms, table) = key;
            let path = partition_path::partition_directory(
                &table,
                self.config.partition_ms,
                partition_start_ms,
            );
            let operation = self.new_operation(OperationKind::DeleteDirectory, 0);
            self.pending_deletions.insert(
                operation.get(),
                PendingPartitionDeletion {
                    table,
                    partition_start_ms,
                    segments: expired.segments,
                    bytes: expired.bytes,
                    attempts: expired.attempts,
                },
            );
            self.actions
                .push_back(Action::DeleteDirectory { operation, path });
        }
    }

    /// 削除を依頼する期限切れパーティションを 1 つ選ぶ。
    ///
    /// `retry` が `true` の場合は失敗済みのものだけを、`false` の場合はまだ試していない
    /// ものだけを対象にする。
    fn next_expired_deletion(
        &self,
        busy: &BTreeSet<(u64, String)>,
        retry: bool,
    ) -> Option<(u64, String)> {
        self.pending_expired
            .iter()
            .filter(|((partition_start_ms, table), _)| {
                !busy.contains(&(*partition_start_ms, table.clone()))
            })
            .filter(|(_, expired)| (expired.attempts > 0) == retry)
            .min_by(|left, right| {
                left.1
                    .attempts
                    .cmp(&right.1.attempts)
                    .then_with(|| left.0.cmp(right.0))
            })
            .map(|(key, _)| key.clone())
    }

    /// 進行中のセグメントがあるパーティションの (開始時刻, テーブル名) を返す。
    ///
    /// 進行中のセグメントがあるパーティションを削除すると、その `.tmp` を消してしまい、
    /// 公開の途中で同期に失敗する。削除は、進行中のセグメントがなくなるまで待つ。
    fn busy_partitions(&self) -> BTreeSet<(u64, String)> {
        self.segments
            .keys()
            .map(|key| {
                (
                    key.partition_start_ms,
                    self.tables[key.table.get() as usize].name.clone(),
                )
            })
            .collect()
    }

    /// ファイルの列挙以外の I/O 操作の結果を処理する。
    fn handle_io_result(&mut self, operation: OperationId, succeeded: bool) -> Result<(), Error> {
        let Some(entry) = self.operations.get(&operation.get()).copied() else {
            return Err(Error::UnknownOperation { operation });
        };
        match entry.kind {
            OperationKind::List => {
                if succeeded {
                    // 列挙の成功は結果を伴う Event::Listed で通知しなければならない
                    return Err(Error::UnexpectedEvent { operation });
                }
                self.operations.remove(&operation.get());
                self.state = State::Failed;
                self.notifications.push_back(Notification::RecoveryFailed);
            }
            OperationKind::Cleanup => {
                // 削除できなくても、次に起動したときに削除し直すため、結果は問わない
                self.operations.remove(&operation.get());
            }
            OperationKind::DeleteDirectory => {
                self.operations.remove(&operation.get());
                let Some(removal) = self.pending_deletions.remove(&operation.get()) else {
                    return Ok(());
                };
                if succeeded {
                    self.notifications
                        .push_back(Notification::PartitionDropped {
                            table: removal.table,
                            partition_start_ms: removal.partition_start_ms,
                            segments: removal.segments,
                            bytes: removal.bytes,
                        });
                } else {
                    // 削除に失敗したパーティションは、次のティックで削除を依頼し直す。失敗も通知する
                    self.notifications
                        .push_back(Notification::PartitionDropFailed {
                            table: removal.table.clone(),
                            partition_start_ms: removal.partition_start_ms,
                            segments: removal.segments,
                            bytes: removal.bytes,
                        });
                    let entry = self
                        .pending_expired
                        .entry((removal.partition_start_ms, removal.table))
                        .or_default();
                    entry.segments += removal.segments;
                    entry.bytes += removal.bytes;
                    entry.attempts = removal.attempts.saturating_add(1);
                }
            }
            OperationKind::CompactionRead(generation) => {
                if succeeded {
                    // 読み込みの成功は結果を伴う Event::ReadCompleted で通知しなければならない
                    return Err(Error::UnexpectedEvent { operation });
                }
                self.operations.remove(&operation.get());
                if self.is_current_compaction(generation) {
                    self.abort_compaction(None);
                }
            }
            OperationKind::CompactionWrite(generation) => {
                self.operations.remove(&operation.get());
                self.pending_io_bytes -= entry.bytes as u64;
                // 中止したコンパクションが依頼していた操作の、遅れて届いた結果は無視する
                if self.is_current_compaction(generation) {
                    if succeeded {
                        self.advance_compaction();
                    } else {
                        self.abort_compaction(None);
                    }
                }
            }
            OperationKind::Segment(key) => {
                self.operations.remove(&operation.get());
                self.pending_io_bytes -= entry.bytes as u64;
                if succeeded {
                    self.advance_segment(key);
                } else {
                    self.fail_segment(key);
                }
            }
        }
        Ok(())
    }

    /// セグメントに対する I/O 操作が 1 つ成功したことを受けて、段階を進める。
    fn advance_segment(&mut self, key: SegmentKey) {
        let Some(segment) = self.segments.get_mut(&key) else {
            // 破棄済みのセグメントに対して依頼していた操作の、遅れて届いた結果
            return;
        };
        match segment.phase {
            Phase::Open { .. } => {
                segment.pending_writes -= 1;
            }
            Phase::Writing => {
                segment.pending_writes -= 1;
                if segment.pending_writes == 0 {
                    // Footer まで書き込めたことを確認できたので、同期へ進む
                    segment.phase = Phase::Syncing;
                    let path = self.incomplete_path(key);
                    let operation = self.new_operation(OperationKind::Segment(key), 0);
                    self.actions.push_back(Action::Sync { operation, path });
                }
            }
            Phase::Syncing => {
                // 同期できたことを確認できたので、確定済みの名前へ変えて公開する
                segment.phase = Phase::Renaming;
                let table = self.table_of(key);
                let from = self.incomplete_path(key);
                let to = partition_path::segment_path(
                    &table.name,
                    self.config.partition_ms,
                    key.partition_start_ms,
                    key.sequence,
                );
                let operation = self.new_operation(OperationKind::Segment(key), 0);
                self.actions.push_back(Action::Rename {
                    operation,
                    from,
                    to,
                });
            }
            Phase::Renaming => {
                self.finish_segment(key);
            }
        }
    }

    /// 公開まで終えたセグメントを確定済みとして記録し、待っているコミットを進める。
    ///
    /// `key` は進行中のセグメントのものでなければならない。
    fn finish_segment(&mut self, key: SegmentKey) {
        let segment = self
            .segments
            .remove(&key)
            .expect("never fails: only a tracked segment finishes its publication");
        let table = self.table_of(key);
        let info = SegmentInfo {
            path: partition_path::segment_path(
                &table.name,
                self.config.partition_ms,
                key.partition_start_ms,
                key.sequence,
            ),
            table: table.name.clone(),
            partition_ms: self.config.partition_ms,
            partition_start_ms: key.partition_start_ms,
            sequence: key.sequence,
            last_sequence: key.sequence,
            num_bytes: segment.bytes,
            num_rows: Some(segment.rows),
        };
        self.sealed.push(info.clone());
        self.notifications
            .push_back(Notification::SegmentSealed { segment: info });

        // このセグメントを待っていたコミットのうち、待つものがなくなったものを完了させる
        let mut completed = Vec::new();
        self.commits.retain_mut(|commit| {
            commit.waiting.remove(&key);
            if commit.waiting.is_empty() {
                completed.push(commit.id);
                false
            } else {
                true
            }
        });
        for commit in completed {
            self.notifications
                .push_back(Notification::CommitCompleted { commit });
        }
    }

    /// 進行中のセグメントを破棄する。
    ///
    /// 書き込み位置が不明になった可能性があるため再試行はせず、追加済みの行を諦める。
    /// 作成済みのファイルの削除を依頼し、このセグメントを待っていたコミットを失敗させる。
    fn fail_segment(&mut self, key: SegmentKey) {
        let path = self.incomplete_path(key);
        let Some(segment) = self.segments.remove(&key) else {
            // 同じセグメントに対する別の操作の失敗で、既に破棄済みである
            return;
        };
        let index = self
            .table_index(key.table)
            .expect("never fails: a segment always belongs to an existing table");
        if self.tables[index].open == Some(key.sequence) {
            self.tables[index].open = None;
        }

        if segment.created {
            let operation = self.new_operation(OperationKind::Cleanup, 0);
            self.actions.push_back(Action::Delete {
                operation,
                path: path.clone(),
            });
        }
        self.notifications.push_back(Notification::SegmentFailed {
            table: key.table,
            path,
            lost_rows: segment.rows,
        });

        let mut failed = Vec::new();
        self.commits.retain(|commit| {
            if commit.waiting.contains(&key) {
                failed.push(commit.id);
                false
            } else {
                true
            }
        });
        if failed.is_empty() {
            // どのコミットにも報告できていないため、次のコミットの失敗として報告する
            self.failed_since_commit = true;
        }
        for commit in failed {
            self.notifications
                .push_back(Notification::CommitFailed { commit });
        }
    }

    /// 起動時のファイル列挙の結果を処理する。
    ///
    /// 不完全なセグメントと、置き換え済みのセグメントの削除を依頼し、確定済みのセグメントを
    /// 一覧に加える。
    fn handle_listed(
        &mut self,
        operation: OperationId,
        entries: Vec<FileEntry>,
    ) -> Result<(), Error> {
        let Some(entry) = self.operations.get(&operation.get()).copied() else {
            return Err(Error::UnknownOperation { operation });
        };
        if entry.kind != OperationKind::List {
            return Err(Error::UnexpectedEvent { operation });
        }
        self.operations.remove(&operation.get());

        self.recover_hive(entries)
    }

    /// 起動時の復旧。
    fn recover_hive(&mut self, entries: Vec<FileEntry>) -> Result<(), Error> {
        let max_age_ms = self
            .config
            .retention
            .as_ref()
            .map(|retention| retention.max_age_ms);
        let partition_ms = self.config.partition_ms;
        let mut deleted_incomplete_segments = 0;
        let mut complete_segments: Vec<(SegmentInfo, u64)> = Vec::new();
        let mut next_sequences: BTreeMap<(u64, String), Option<u64>> = BTreeMap::new();
        let mut max_existing: Option<u64> = None;

        for entry in entries {
            let Some(parsed) = partition_path::parse_segment_path(&entry.path) else {
                if partition_path::is_legacy_path(&entry.path) {
                    return self.fail_recovery();
                }
                continue;
            };
            let parsed_partition_ms = parsed.partition_ms;
            let partition_start_ms = parsed.partition_start_ms;
            let sequence = parsed.sequence;
            let last_sequence = parsed.last_sequence;
            let incomplete = parsed.incomplete;
            let table = parsed.table.to_string();

            if parsed_partition_ms != partition_ms || partition_start_ms % partition_ms != 0 {
                return self.fail_recovery();
            }
            max_existing = Some(match max_existing {
                Some(current) => current.max(partition_start_ms),
                None => partition_start_ms,
            });

            let next = next_sequences
                .entry((partition_start_ms, table.clone()))
                .or_insert(Some(0));
            *next = match (*next, last_sequence.checked_add(1)) {
                (Some(current), Some(candidate)) => Some(current.max(candidate)),
                _ => None,
            };

            if incomplete {
                let operation = self.new_operation(OperationKind::Cleanup, 0);
                self.actions.push_back(Action::Delete {
                    operation,
                    path: entry.path,
                });
                deleted_incomplete_segments += 1;
            } else {
                complete_segments.push((
                    SegmentInfo {
                        path: entry.path,
                        table,
                        partition_ms,
                        partition_start_ms,
                        sequence,
                        last_sequence,
                        num_bytes: entry.size,
                        num_rows: None,
                    },
                    partition_start_ms,
                ));
            }
        }

        let initial_wall_ms = self.config.initial_wall_ms;
        let initial_partition = initial_wall_ms - (initial_wall_ms % partition_ms);
        let active_partition_start_ms =
            initial_partition.max(max_existing.unwrap_or(initial_partition));
        // 将来のパーティションが残っていても、ロジカルウォールは起動時の実時刻から始める。
        // そうしないと、時計を戻して再起動しただけで保持期間内のデータを落としてしまう
        let logical_wall_ms = initial_wall_ms;
        self.active_partition_start_ms = active_partition_start_ms;
        self.logical_wall_ms = logical_wall_ms;
        self.wall_ms = logical_wall_ms;
        self.recovered_next_sequences = next_sequences;

        let mut pending_expired: BTreeMap<(u64, String), ExpiredPartition> = BTreeMap::new();
        if let Some(max_age_ms) = max_age_ms {
            let cutoff = logical_wall_ms.saturating_sub(max_age_ms);
            for (segment, partition_start_ms) in complete_segments {
                if partition_start_ms != active_partition_start_ms
                    && partition_start_ms.saturating_add(partition_ms) <= cutoff
                {
                    let entry = pending_expired
                        .entry((partition_start_ms, segment.table.clone()))
                        .or_default();
                    entry.segments += 1;
                    entry.bytes += segment.num_bytes;
                } else {
                    self.sealed.push(segment);
                }
            }
        } else {
            for (segment, _) in complete_segments {
                self.sealed.push(segment);
            }
        }
        self.pending_expired = pending_expired;

        let deleted_superseded_segments = self.delete_superseded_segments();
        self.sealed
            .sort_by(|left, right| left.path.cmp(&right.path));

        self.state = State::Ready;
        let expired_partitions = self.pending_expired.len();
        let expired_segments = self
            .pending_expired
            .values()
            .map(|entry| entry.segments)
            .sum();
        let expired_bytes = self.pending_expired.values().map(|entry| entry.bytes).sum();
        self.notifications.push_back(Notification::Ready {
            deleted_incomplete_segments,
            deleted_superseded_segments,
            expired_partitions,
            expired_segments,
            expired_bytes,
        });
        self.start_expired_deletions();
        Ok(())
    }

    /// 復旧に失敗した状態にする。
    fn fail_recovery(&mut self) -> Result<(), Error> {
        self.state = State::Failed;
        self.notifications.push_back(Notification::RecoveryFailed);
        Ok(())
    }
}

impl Engine {
    /// 確定済みのセグメントの一覧から、置き換え済みのセグメントを取り除き、その削除を依頼する。
    /// 取り除いた数を返す。
    ///
    /// 同じテーブルの同じパーティションに、連番の範囲がより広いセグメントがあれば、その範囲に
    /// 含まれるセグメントは置き換え済みである。範囲がまったく同じセグメントは、どちらも
    /// 置き換え済みとはみなさない。列挙の結果に同じファイルが 2 回現れた場合に、そのファイルを
    /// 削除してしまわないためである。まとめたセグメントは、元のセグメントの行を
    /// すべて書き終えて同期した後に公開されるため、元のセグメントを削除しても行は失われない。
    ///
    /// 範囲の一部だけが重なるセグメントは、このエンジンは作らない。見つけた場合は、どちらも
    /// 置き換え済みとはみなさずに残す。
    fn delete_superseded_segments(&mut self) -> usize {
        // テーブルとパーティションごとに、範囲の始まりの昇順、同じ始まりなら範囲の広い順に並べる。
        // こう並べると、あるセグメントを含むセグメントは、必ずそれより前に現れる
        self.sealed.sort_by(|left, right| {
            (&left.table, left.partition_start_ms, left.sequence)
                .cmp(&(&right.table, right.partition_start_ms, right.sequence))
                .then(right.last_sequence.cmp(&left.last_sequence))
        });

        let mut kept: Vec<SegmentInfo> = Vec::new();
        let mut superseded = Vec::new();
        // 同じテーブルの同じパーティションで、これまでに残したセグメントのうち、
        // 範囲の最後の連番が最大のものの範囲 (最初の連番と最後の連番)
        let mut cover: Option<(u64, u64)> = None;
        for segment in core::mem::take(&mut self.sealed) {
            let same_partition = kept.last().is_some_and(|previous| {
                previous.table == segment.table
                    && previous.partition_start_ms == segment.partition_start_ms
            });
            if !same_partition {
                cover = None;
            }
            let range = (segment.sequence, segment.last_sequence);
            match cover {
                // 始まりは前のセグメント以降であるため、終わりが範囲に収まれば全体が含まれる。
                // 範囲がまったく同じ場合は、置き換え済みとはみなさない
                Some(cover) if range.1 <= cover.1 && range != cover => superseded.push(segment),
                _ => {
                    if cover.is_none_or(|cover| range.1 > cover.1) {
                        cover = Some(range);
                    }
                    kept.push(segment);
                }
            }
        }
        self.sealed = kept;

        let count = superseded.len();
        for segment in superseded {
            let operation = self.new_operation(OperationKind::Cleanup, 0);
            self.actions.push_back(Action::Delete {
                operation,
                path: segment.path,
            });
        }
        count
    }
}

/// 保持期間の Hive パーティション列として予約するカラム名かどうかを返す。
fn is_reserved_column_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("partition_ms") || name.eq_ignore_ascii_case("partition_start_ms")
}

impl core::fmt::Debug for Engine {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        // バッファリングしているデータ本体は巨大になりうるため、要約だけを出力する
        f.debug_struct("Engine")
            .field("state", &self.state)
            .field("now_ms", &self.now_ms)
            .field("active_partition_start_ms", &self.active_partition_start_ms)
            .field("partition_ms", &self.config.partition_ms)
            .field("logical_wall_ms", &self.logical_wall_ms)
            .field("wall_ms", &self.wall_ms)
            .field("tables", &self.tables.len())
            .field("active_segments", &self.segments.len())
            .field("pending_operations", &self.operations.len())
            .field("pending_io_bytes", &self.pending_io_bytes)
            .field("sealed_segments", &self.sealed.len())
            .field("compacting", &self.compaction.is_some())
            .finish_non_exhaustive()
    }
}
