//! 小さなセグメントをまとめて書き直す (コンパクション)。
//!
//! 同じテーブルの同じパーティションにあり、連番が隣り合う確定済みのセグメントを読み、
//! その行を 1 つのセグメントへ書き直す。行は 1 つも失わず、内容も変えない。
//!
//! 手順は次のとおり。前の段階の成功を確かめてから、次の段階へ進む。
//!
//! 1. 元のセグメントを 1 つずつ読み、行を書き直す
//! 2. 書き直したセグメントを、書き込み中の名前で書き、ストレージへ同期する
//! 3. まとめた連番の範囲を持つ名前へ変えて、公開する
//! 4. 確定済みのセグメントの一覧を入れ替え、元のセグメントの削除を依頼する
//!
//! 元のセグメントの削除を依頼するのは、書き直したセグメントを公開した後である。
//! どの時点で終了しても、コンパクション自体では行は失われない。ただし保持期間が有効な
//! 場合、期限切れのパーティションはドロップされ得る。3 と 4 の間で終了した場合は、元のセグメントが
//! 残るが、次に起動したときに、範囲つきの名前から置き換え済みと分かるため削除する。
//!
//! まとめた範囲は、元のセグメントの連番の範囲の和とちょうど一致する。連番が隣り合う
//! セグメントだけをまとめるため、範囲の中に、他のセグメントの連番が入ることはない。

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use crate::action::Action;
use crate::error::Error;
use crate::iceberg::schema::ResolvedSchema;
use crate::id::{OperationId, TableId};
use crate::notification::Notification;
use crate::parquet::column::{Column, ColumnBatch, DefaultValue};
use crate::parquet::encoder::ParquetEncoder;
use crate::parquet::error::Error as ParquetError;
use crate::parquet::reader::ParquetReader;
use crate::parquet::schema::{DataType, Field, Schema};
use crate::partition::{PartitionKey, PartitionSpec};
use crate::partition_path;
use crate::row_lineage;
use crate::segment::SegmentInfo;

use super::{Engine, OperationKind, State};

/// 1 回のコンパクションでまとめるセグメントの数の下限。
const MIN_SEGMENTS: usize = 2;

/// 読み戻すローグループの行数の上限。
///
/// 読み戻しには行数に比例したメモリを使う。壊れたファイルが極端に大きな行数を名乗っても
/// 大量のメモリを確保しないよう、上限を設ける。これを超えるローグループを持つセグメントは、
/// まとめる対象から外す。
const MAX_ROW_GROUP_ROWS: usize = 1 << 20;

/// 進行中のコンパクションの段階。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// 元のセグメントを読み、行を書き直している。
    Reading,
    /// Footer までの書き込みを依頼し、すべての完了を待っている。
    Writing,
    /// ストレージへの同期を依頼し、完了を待っている。
    Syncing,
    /// 確定済みの名前への変更を依頼し、完了を待っている。
    Renaming,
}

/// 進行中のコンパクション 1 つ分の状態。
pub(super) struct Compaction {
    /// このコンパクションの通し番号。
    ///
    /// 中止したコンパクションが依頼していた操作の結果が、後から届くことがある。
    /// それを次のコンパクションの結果と取り違えないために使う。
    generation: u64,
    table: String,
    /// まとめる元のセグメント。連番の順に並ぶ。
    inputs: Vec<SegmentInfo>,
    /// 読み終えて、行を書き直した元のセグメントの数。
    consumed: usize,
    /// 書き直す先のスキーマ。最初の元のセグメントを読むまでは分からない。
    schema: Option<Schema>,
    /// スキーマを広げる書き直しの、出力のスキーマ。指定しない場合は入力に合わせる。
    target_schema: Option<Schema>,
    /// 書き直しの完了時にテーブルへ適用するユーザーのスキーマ。
    ///
    /// `target_schema` は出力ファイルに書く内部スキーマであり、こちらはテーブルに登録する
    /// ユーザーのカラム定義である。書き直しが失敗または中止した場合は適用しない。
    table_schema: Option<ResolvedSchema>,
    /// 入力を 1 つだけ書き直す場合の、出力に割り当てる連番。
    ///
    /// 入力の連番をそのまま使うと、元のファイルと名前が重なるため、新しい連番を使う。
    output_sequence: Option<u64>,
    /// 出力のファイル名に記録する、置き換え元の連番の範囲。
    ///
    /// 単一入力の書き直しでは入力そのもの、入力をさらにまとめた場合は、その入力が
    /// 置き換えた元のセグメントの範囲を記録する。再起動後も置き換え済みの入力を
    /// 候補に戻さないためである。
    output_replaced: Vec<(u64, u64)>,
    /// 追加したカラムを埋める既定値。キーはカラムの名前である。
    defaults: BTreeMap<String, DefaultValue>,
    /// 書き直す先のエンコーダー。最初の元のセグメントを読んだときに作る。
    encoder: Option<ParquetEncoder>,
    phase: Phase,
    /// 書き込み中のファイルのパス。
    incomplete_path: String,
    /// ファイルの作成を依頼済みかどうか。
    created: bool,
    /// 元のセグメントを削除せず、確定済みの一覧に残すかどうか。
    ///
    /// Iceberg のカタログを更新するまで、元のデータファイルを読める状態に保つために使う。
    retain_inputs: bool,
    /// 完了していないファイルの作成と書き込みの数。
    pending_writes: usize,
    /// 書き直した行数。
    rows: u64,
    /// Footer まで含めたファイルサイズ。Footer を書くまでは 0 である。
    bytes: u64,
    /// 入力パスごとの、先頭行 ID とデータの sequence number。
    ///
    /// Iceberg の行リネージを実体カラムとして書き直すときに使う。`None` の場合は、
    /// 入力に行リネージのカラムがあればそのまま引き継ぎ、なければ書かない。
    lineage: Option<BTreeMap<String, (i64, i64)>>,
    /// 出力が行リネージのカラムを持つかどうか。最初の入力を読んだときに決める。
    ///
    /// 来歴を渡した場合は、入力にカラムがなくても来歴から値を合成するため、常に
    /// `Some(true)` になる。来歴を渡さない場合は、最初の入力がカラムを持つときだけ
    /// `Some(true)` にする。来歴を渡さないときに後続の入力でカラムの有無が食い違う
    /// 場合は、列を黙って落とさずに拒否する。
    output_lineage: Option<bool>,
    /// 現在読んでいる入力の、先頭からの行数。
    current_input_rows: u64,
}

/// 元のセグメントを取り込めなかった理由。
enum Rejection {
    /// 元のセグメントを読めない (壊れている、対応していない形である)。
    ///
    /// target_schema を指定した書き直しでは使わない。読めない入力はすべて
    /// [`Rejection::Fatal`] として扱い、書き直し全体を中止する。
    Unreadable,
    /// 書き直しの途中で、元のセグメントの行を読み切れなかった。または通常のコンパクションで、
    /// 登録済みのテーブルスキーマと入力ファイルのカラム定義が一致しなかった。
    ///
    /// 追加済みの行があるかもしれないため、手前までを公開せずにコンパクション全体を中止する。
    /// 対象の入力は以後のコンパクションから外し、次の呼び出しで残りの組へ進めるようにする。
    Partial,
    /// 元のセグメントのスキーマが、それまでに読んだものと違う。
    SchemaMismatch,
    /// 書き直しを続けられない。
    ///
    /// target_schema を指定した書き直しでは、読めない入力もここに含める。呼び出し側は
    /// 全入力を置き換えたものとして入力を退役させるため、途中までの出力を公開できない。
    Fatal,
}

impl Compaction {
    /// コンパクションの入力セグメントを返す。
    pub(super) fn inputs(&self) -> &[SegmentInfo] {
        &self.inputs
    }
}

impl Engine {
    /// 小さなセグメントをまとめて書き直すコンパクションを、1 つ始める。
    ///
    /// 同じテーブルの同じパーティションにあり、連番が隣り合う確定済みのセグメントを 2 つ以上
    /// 選び、1 つのセグメントへ書き直す。対象になるのは、設定のセグメントの最大サイズより
    /// 小さいセグメントであり、まとめた後の大きさがそれを大きく超えないように選ぶ。
    /// 過去のパーティションのセグメントも対象になる。
    ///
    /// 始めた場合は `true` を返す。まとめられるセグメントがない場合と、既にコンパクションが
    /// 進行中の場合は、何もせずに `false` を返す。
    ///
    /// 終わると [`Notification::CompactionCompleted`] を通知する。I/O の失敗などで
    /// まとめられなかった場合は [`Notification::CompactionFailed`] を通知する。入力が
    /// リテンションのドロップの対象になった場合は [`Notification::CompactionCancelledByRetention`]
    /// を通知する。続けてこの関数を呼ぶと、残りのセグメントをまとめられる。
    ///
    /// 起動時の復旧が完了していない場合は [`Error::NotReady`] を返す。
    pub fn compact(&mut self) -> Result<bool, Error> {
        self.ensure_ready()?;
        if self.compaction.is_some() {
            return Ok(false);
        }
        // 手動では下限と対象の条件が異なるため、自動の探索結果を使わない。
        let Some(inputs) = self.select_compaction(MIN_SEGMENTS, false, None, None, None) else {
            return Ok(false);
        };
        self.start_compaction(inputs, false, None, None, None, BTreeMap::new());
        Ok(true)
    }

    /// 小さなセグメントをまとめて書き直すが、元のセグメントは削除しない
    ///
    /// 出力を確定済みの一覧へ追加し、元のセグメントも一覧に残す。元のセグメントの削除は
    /// 依頼しない。Iceberg のカタログを新しいスナップショットへ切り替えるまで、元の
    /// スナップショットを読める状態に保つために使う。
    ///
    /// I/O は行わない。ファイルの読み書きは Action として出力し、呼び出し側が実行する。
    ///
    /// 完了すると [`Notification::CompactionCompleted`] を通知する。`replaced` には元の
    /// セグメントが入る。呼び出し側は、カタログの公開後に元のセグメントを削除する。
    pub fn rewrite(&mut self) -> Result<bool, Error> {
        self.ensure_ready()?;
        if self.compaction.is_some() {
            return Ok(false);
        }
        let Some(inputs) = self.select_compaction(MIN_SEGMENTS, false, None, None, None) else {
            return Ok(false);
        };
        self.start_compaction(inputs, true, None, None, None, BTreeMap::new());
        Ok(true)
    }

    /// 指定したテーブルのセグメントだけを対象に、小さなセグメントをまとめて書き直す
    ///
    /// Iceberg のカタログを更新できるのは、呼び出し側が登録しているテーブルだけである。
    /// ほかのテーブルを書き換えると、カタログへ公開できない出力が残るため、対象を限る。
    ///
    /// それ以外の動作は [`Engine::rewrite`] と同じである。
    pub fn rewrite_tables(&mut self, tables: &BTreeSet<String>) -> Result<bool, Error> {
        self.ensure_ready()?;
        if self.compaction.is_some() {
            return Ok(false);
        }
        let Some(inputs) = self.select_compaction(MIN_SEGMENTS, false, None, Some(tables), None)
        else {
            return Ok(false);
        };
        self.start_compaction(inputs, true, None, None, None, BTreeMap::new());
        Ok(true)
    }

    /// 行リネージを保ちながら、指定したテーブルのセグメントを書き直す
    ///
    /// `lineage` は入力パスごとの、先頭行 ID とデータの sequence number である。
    /// 出力には `_row_id` と `_last_updated_sequence_number` を実体カラムとして書き、
    /// 入力にすでにカラムがある場合は、その値をそのまま引き継ぐ。
    ///
    /// 候補にするのは、`lineage` に含まれるセグメントだけである。行 ID を引き継ぐ来歴が
    /// 分からないセグメントを書き直さないためである。呼び出し側は、書き直してよい
    /// セグメントすべての来歴を渡すこと。Iceberg のカタログを更新する側は、現在の版が
    /// 参照するファイルだけを渡すことで、過去の版だけが参照するファイルを候補にしない。
    pub fn rewrite_tables_with_lineage(
        &mut self,
        tables: &BTreeSet<String>,
        lineage: &BTreeMap<String, (i64, i64)>,
    ) -> Result<bool, Error> {
        self.rewrite_tables_with_lineage_and_min_segments(tables, lineage, MIN_SEGMENTS)
    }

    /// 最小セグメント数を指定して、行リネージを保ちながら書き直す
    ///
    /// 自動コンパクションは、小さなファイルが十分にたまるまで待つ。手動の
    /// コンパクションは 2 つから始める。下限に 2 未満を指定しても、1 つだけでは書き直さない。
    pub fn rewrite_tables_with_lineage_and_min_segments(
        &mut self,
        tables: &BTreeSet<String>,
        lineage: &BTreeMap<String, (i64, i64)>,
        min_segments: usize,
    ) -> Result<bool, Error> {
        self.ensure_ready()?;
        if self.compaction.is_some() {
            return Ok(false);
        }
        let Some(inputs) = self.select_compaction(
            min_segments.max(MIN_SEGMENTS),
            false,
            None,
            Some(tables),
            Some(lineage),
        ) else {
            return Ok(false);
        };
        self.start_compaction(
            inputs,
            true,
            Some(lineage.clone()),
            None,
            None,
            BTreeMap::new(),
        );
        Ok(true)
    }

    /// 指定したセグメントを、指定したスキーマで書き直す
    ///
    /// スキーマは現在と同じか、末尾へのカラム追加でなければならない。既存の field ID は
    /// 省略しても引き継ぐ。追加するカラムの採番と既存の VARIANT の切り出し定義の制約は
    /// [`Engine::alter_table`] と同じである。入力にないカラムは、型の合う `defaults` の値か、
    /// NULL を許容する場合は NULL で埋める。VARIANT は NULL で補えない。
    /// 入力ごとに、ユーザーのカラムが field ID と VARIANT の切り出し定義も含めて出力の
    /// 先頭から順に一致し、パーティション用カラムも一致することを確かめる。一致しない場合や
    /// 値を補えない場合、入力が読めない場合は、途中までの出力を公開せずに書き直し全体を
    /// 中断し [`Notification::CompactionFailed`] を通知する。
    /// 元のセグメントは、カタログが新しいスナップショットを公開するまで一覧に残す。
    ///
    /// `lineage` を渡した場合は、入力を書き直すときに先頭の行 ID とデータ sequence number を
    /// 引き継ぐ。省略した場合は行リネージを引き継がない。ただし、省略しても入力に行リネージ
    /// の 2 列があれば、その値をそのまま出力へ引き継ぐ。入力にカラムがなければ、出力には
    /// 行リネージのカラムを書かない。最初の入力で出力に行リネージのカラムを持つかを決め、
    /// 来歴を渡さないときに後続の入力で有無が食い違う場合は書き直し全体を中止する。まだ
    /// カタログへ公開していないセグメントは、行 ID を持たないため省略する。その場合の
    /// 行 ID は、metadata.json を組み立てるときに新しいファイルとして割り当てる。
    ///
    /// 書き直しを始める前に、テーブルの開いているセグメントをすべて確定へ進める。
    /// テーブルのスキーマは、書き直しが完了したときに更新する。失敗または中止した場合は
    /// スキーマを変えない。書き直しを始めた場合は `true` を返す。`paths` が空、重複する、
    /// 未確定のパスを含む、複数のパーティションにまたがる、またはすでにコンパクションが
    /// 進行中の場合は、何もせずに `false` を返す。
    ///
    /// `false` を返す条件を調べる前に、起動状態、テーブル、スキーマを検証する。この検証の
    /// エラーは [`Engine::alter_table`] と同じである。セグメントを 1 つだけ書き直すときに
    /// 出力の連番を確保できなければ [`Error::SequenceExhausted`] を返す。
    pub fn rewrite_segments_with_schema(
        &mut self,
        table: TableId,
        paths: &[String],
        schema: Schema,
        lineage: Option<BTreeMap<String, (i64, i64)>>,
        defaults: BTreeMap<String, DefaultValue>,
    ) -> Result<bool, Error> {
        self.ensure_ready()?;
        let index = self
            .table_index(table)
            .ok_or(Error::UnknownTable { table })?;
        let schema = super::normalize_schema(schema, None, Some(&self.tables[index]))?;
        if self.compaction.is_some() || paths.is_empty() {
            return Ok(false);
        }
        // 書き直しの入力に、置き換え済みのセグメントが含まれていないか確かめる。
        // 公開に失敗した出力の対応も、残った出力のファイル名から復元する
        self.prune_replaced_inputs();
        let name = self.tables[index].name.clone();
        let mut inputs: Vec<SegmentInfo> = self
            .sealed
            .iter()
            .filter(|segment| {
                segment.table == name && paths.iter().any(|path| path == &segment.path)
            })
            .cloned()
            .collect();
        if inputs.len() != paths.len() {
            return Ok(false);
        }
        inputs.sort_by_key(|segment| segment.sequence);
        let Some(first) = inputs.first() else {
            return Ok(false);
        };
        let partition = &first.partition;
        if inputs.iter().any(|segment| &segment.partition != partition) {
            return Ok(false);
        }
        // 入力を連番の昇順に並べ、隣り合っていることを確かめる。間のセグメントを
        // 含めずに書き直すと、出力が名乗る連番の範囲に中間のセグメントが入り、
        // 再起動時に置き換え済みとして削除されて行が失われる
        if inputs
            .windows(2)
            .any(|pair| pair[0].last_sequence.checked_add(1) != Some(pair[1].sequence))
        {
            return Ok(false);
        }
        let first_sequence = first.sequence;
        let last_sequence = inputs
            .last()
            .map(|segment| segment.last_sequence)
            .unwrap_or(first.last_sequence);
        // 入力に含まれないセグメントが、出力の連番の範囲に重なる場合も書き直さない。
        // 包含や交差を許すと、出力に含まれない行が置き換え済みとして扱われる
        if self.sealed.iter().any(|segment| {
            segment.table == name
                && &segment.partition == partition
                && !paths.iter().any(|path| path == &segment.path)
                && segment.sequence <= last_sequence
                && segment.last_sequence >= first_sequence
        }) {
            return Ok(false);
        }
        // 既に書き直した入力をもう一度書き直すと、出力に同じ行が二重に入る
        if inputs
            .iter()
            .any(|segment| self.replaced_inputs.contains_key(&segment.path))
        {
            return Ok(false);
        }
        // 入力を 1 つだけ書き直す場合は、出力に新しい連番を割り当てる。
        // 入力の連番を使い回すと、元のファイルと名前が重なるためである。
        // 連番は、開いているセグメントも含めて次に使える値から取る
        let output_sequence = if inputs.len() == 1 {
            let sequence = self
                .next_sequence(index, partition)
                .ok_or(Error::SequenceExhausted { table })?;
            // 書き直したセグメントにも連番を割り当てたため、次に開くセグメントの連番を
            // 出力より後ろへ進める。パーティションとテーブルごとに記録する
            self.reserve_sequence_for_table(&name, partition, sequence);
            Some(sequence)
        } else {
            None
        };
        // 出力には、ユーザーのカラムに加えてパーティション用のカラムを書く
        let target = super::storage_schema(&schema);
        // 開いているセグメントは古いスキーマで書いているため、すべて先に確定へ進める。
        // パーティションごとに開いているセグメントがあり得る
        let open: Vec<_> = self.tables[index].open.values().cloned().collect();
        for key in open {
            self.seal_segment(key);
        }
        self.start_compaction(
            inputs,
            true,
            lineage,
            Some(target),
            output_sequence,
            defaults,
        );
        // テーブルのスキーマは、書き直しが完了したときに適用する。失敗または中止した
        // 場合は適用しないため、進行中のコンパクションに預ける
        self.compaction
            .as_mut()
            .expect("never fails: start_compaction sets a running compaction")
            .table_schema = Some(schema);
        Ok(true)
    }

    /// 指定したパスを確定済みの一覧から外す。ファイルは削除しない
    ///
    /// I/O は行わない。ファイルは呼び出し側の GC が削除する。
    pub fn remove_sealed(&mut self, paths: &[String]) -> Result<usize, Error> {
        self.ensure_ready()?;
        // 進行中のコンパクションの入力を外すと、完了したときに出力を一覧へ戻せない
        if self.compaction.is_some() {
            return Err(Error::CompactionInProgress);
        }
        let before = self.sealed.len();
        self.sealed.retain(|segment| !paths.contains(&segment.path));
        Ok(before - self.sealed.len())
    }

    /// rewrite で残した元のセグメントを、確定済みの一覧から外して削除を依頼する
    ///
    /// Iceberg の新しいスナップショットを公開した後で呼ぶ。確定済みの一覧にないパスは無視する。
    /// 削除は依頼として積むだけで、読み取りリースの解放を待つのは呼び出し側の役目である。
    ///
    /// I/O は行わない。ファイルの削除は Action として出力し、呼び出し側が実行する。
    pub fn finalize(&mut self, paths: &[String]) -> Result<usize, Error> {
        self.ensure_ready()?;
        // 進行中のコンパクションの入力を外すと、完了したときに出力を一覧へ戻せない
        if self.compaction.is_some() {
            return Err(Error::CompactionInProgress);
        }
        let mut removed = Vec::new();
        self.sealed.retain(|segment| {
            if paths.iter().any(|path| path == &segment.path) {
                removed.push(segment.path.clone());
                false
            } else {
                true
            }
        });
        for path in &removed {
            let operation = self.new_operation(OperationKind::Cleanup, 0);
            self.actions.push_back(Action::Delete {
                operation,
                path: path.clone(),
            });
        }
        Ok(removed.len())
    }

    /// コンパクションが進行中かどうかを返す。
    pub fn is_compacting(&self) -> bool {
        self.compaction.is_some()
    }

    /// 設定された下限を満たすパーティションがあれば、自動コンパクションを始める。
    pub(super) fn start_automatic_compaction(&mut self) {
        let min_segments = self.config.compaction_min_segments;
        if self.state != State::Ready || min_segments == 0 || self.compaction.is_some() {
            return;
        }
        let pending = self.automatic_compaction_pending.clone();
        if pending.as_ref().is_some_and(BTreeSet::is_empty) {
            return;
        }
        if let Some(inputs) = self.select_compaction(
            min_segments.max(MIN_SEGMENTS),
            true,
            pending.as_ref(),
            None,
            None,
        ) {
            // I/O 失敗後の再試行や、選ばれなかった候補の探索に備え、集合は空にしない。
            self.start_compaction(inputs, false, None, None, None, BTreeMap::new());
        } else {
            // 連番の並びはパーティションをまたがず、時刻が進んでも自動の対象から外れることしか
            // ない。期限切れでパーティションを丸ごと削除しても、他のパーティションの選択には
            // 影響しない。以降は公開や書き直しなどで条件が変わった時刻だけを調べればよい。
            self.automatic_compaction_pending = Some(BTreeSet::new());
        }
    }

    /// 一覧または選択除外が変わったパーティションのキーを、次の探索対象にする。
    pub(super) fn revisit_compaction_partition(&mut self, partition: PartitionKey) {
        if let Some(pending) = &mut self.automatic_compaction_pending {
            pending.insert(partition);
        }
    }

    /// 選んだセグメントの書き直しを始める。
    fn start_compaction(
        &mut self,
        inputs: Vec<SegmentInfo>,
        retain_inputs: bool,
        lineage: Option<BTreeMap<String, (i64, i64)>>,
        target_schema: Option<Schema>,
        output_sequence: Option<u64>,
        defaults: BTreeMap<String, DefaultValue>,
    ) {
        let first = inputs
            .first()
            .expect("never fails: a compaction has at least one input");
        let mut output_replaced = self.replaced_ranges_of(&inputs);
        if inputs.len() == 1 {
            output_replaced.push((first.sequence, first.last_sequence));
        }
        let output_replaced = merge_ranges(output_replaced);
        let generation = self.next_compaction;
        self.next_compaction += 1;
        let incomplete_path = match output_sequence {
            Some(sequence) => {
                if inputs.len() == 1 {
                    partition_path::incomplete_rewritten_segment_path(
                        &first.table,
                        &first.partition,
                        sequence,
                        &output_replaced,
                    )
                } else {
                    partition_path::incomplete_segment_path(
                        &first.table,
                        &first.partition,
                        sequence,
                    )
                }
            }
            None => partition_path::incomplete_compacted_segment_path_with_replaced(
                &first.table,
                &first.partition,
                first.sequence,
                inputs
                    .last()
                    .expect("never fails: a compaction has at least one input")
                    .last_sequence,
                &output_replaced,
            ),
        };
        self.compaction = Some(Compaction {
            generation,
            table: first.table.clone(),
            incomplete_path,
            output_sequence,
            output_replaced,
            inputs,
            consumed: 0,
            schema: None,
            target_schema,
            table_schema: None,
            defaults,
            encoder: None,
            phase: Phase::Reading,
            created: false,
            retain_inputs,
            pending_writes: 0,
            rows: 0,
            bytes: 0,
            lineage,
            output_lineage: None,
            current_input_rows: 0,
        });
        self.request_compaction_read();
    }

    /// まとめる元のセグメントを選ぶ。
    ///
    /// 同じテーブルの同じパーティションで、連番がちょうど隣り合うセグメントの並びのうち、
    /// `min_segments` 個以上あるものを返す。大きさの合計は、設定のセグメントの最大サイズ
    /// 以下にする。読めなかったことがあるセグメントは選ばない。
    ///
    /// 自動の場合は、期限切れが近いパーティションを対象から外す。また、最大のセグメントが
    /// 残りの合計より大きくならない並びだけを選ぶ。大きくなったセグメントを、小さなセグメントが
    /// 少したまるたびに自動で丸ごと書き直すのを防ぐためである。
    ///
    /// ほかのセグメントに連番の範囲を包含されているセグメントは選ばない。rewrite は入力を
    /// 一覧に残すため、古いカタログの版だけが参照する入力が残る。これを書き直すと、同じ
    /// 範囲の出力を作り直すことになるためである。
    ///
    /// `lineage` を渡した場合は、`lineage` に含まれるセグメントだけを候補にする。Iceberg の
    /// カタログの現在の版が持たない古いセグメントは、行 ID を引き継ぐ来歴が無いため
    /// 書き直せない。
    ///
    /// まとめるたびに大きさがおよそ倍になるため、同じ行を書き直す回数は、全体の大きさの
    /// 対数程度で済む。
    fn select_compaction(
        &mut self,
        min_segments: usize,
        automatic: bool,
        pending: Option<&BTreeSet<PartitionKey>>,
        tables: Option<&BTreeSet<String>>,
        lineage: Option<&BTreeMap<String, (i64, i64)>>,
    ) -> Option<Vec<SegmentInfo>> {
        // 置き換え済みの入力を候補に戻さないよう、一覧から外れた出力の対応を先に捨てる
        self.prune_replaced_inputs();
        let target = self.config.segment_max_bytes;
        // 絞る単位はパーティション全体である。途中のファイルだけを外すと並びの判定が変わる。
        let mut candidates: Vec<&SegmentInfo> = if let Some(pending) = pending {
            self.sealed
                .iter()
                .filter(|segment| pending.contains(&segment.partition))
                .collect()
        } else {
            self.sealed.iter().collect()
        };
        if let Some(tables) = tables {
            candidates.retain(|segment| tables.contains(&segment.table));
        }
        // rewrite で一覧に残した入力は、行がすべて出力に含まれている。カタログの過去の版
        // だけが参照する入力には行リネージが無いため、書き直すとコンパクションが中断する
        if !self.replaced_inputs.is_empty() {
            candidates.retain(|segment| !self.replaced_inputs.contains_key(&segment.path));
        }
        // 来歴を渡された場合は、来歴に含まれるセグメントだけを候補にする。書き直しを
        // 始めてから来歴が無いと分かると、そのセグメントを外すまでコンパクションを
        // 繰り返せない。開き直したストアでも、カタログの現在の版が参照する入力だけを
        // 対象にする
        if let Some(lineage) = lineage {
            candidates.retain(|segment| lineage.contains_key(&segment.path));
        }
        candidates.sort_by(|left, right| {
            (&left.table, &left.partition, left.sequence)
                .cmp(&(&right.table, &right.partition, right.sequence))
                .then_with(|| right.last_sequence.cmp(&left.last_sequence))
        });
        // 同じ範囲を包含するセグメントのうち、最も広いものだけを候補に残す。連番の昇順に
        // 並んでいるため、直前までに見た最も広いセグメントと比べればよい
        let mut covered = BTreeSet::new();
        let mut widest: Option<&SegmentInfo> = None;
        for segment in &candidates {
            let Some(cover) = widest else {
                widest = Some(segment);
                continue;
            };
            if cover.table != segment.table || cover.partition != segment.partition {
                widest = Some(segment);
                continue;
            }
            if cover.path != segment.path && cover.last_sequence >= segment.last_sequence {
                covered.insert(segment.path.as_str());
            }
            if segment.last_sequence > cover.last_sequence {
                widest = Some(segment);
            }
        }
        candidates.retain(|segment| !covered.contains(segment.path.as_str()));
        let eligible = |segment: &SegmentInfo| {
            segment.num_bytes < target
                && !self.compaction_skips.contains(&segment.path)
                && !(automatic && self.is_past_retention_age(segment))
        };

        let mut start = 0;
        while start < candidates.len() {
            let first = candidates[start];
            if !eligible(first) {
                start += 1;
                continue;
            }
            let mut end = start + 1;
            let mut total = first.num_bytes;
            while let Some(next) = candidates.get(end).copied() {
                let previous = candidates[end - 1];
                let adjacent = next.table == previous.table
                    && next.partition == previous.partition
                    && previous.last_sequence.checked_add(1) == Some(next.sequence);
                let Some(merged) = total.checked_add(next.num_bytes) else {
                    break;
                };
                // スキーマが合わなかった組は、隣り合っていてもまとめない
                let pair_skipped = self
                    .compaction_pair_skips
                    .contains(&(previous.path.clone(), next.path.clone()));
                if !adjacent || pair_skipped || !eligible(next) || merged > target {
                    break;
                }
                total = merged;
                end += 1;
            }
            let run = if automatic {
                balanced_run(&candidates[start..end])
            } else {
                &candidates[start..end]
            };
            if run.len() >= min_segments {
                return Some(run.iter().map(|segment| (*segment).clone()).collect());
            }
            start += 1;
        }
        None
    }

    /// 一覧から外れた入出力の対応を、置き換え済み入力の記録から捨てる。
    ///
    /// rewrite の出力が公開に失敗して退役した場合は、入力の行を引き継ぐセグメントが
    /// 一覧から消える。その入力を候補に戻さないと、カタログが参照している入力を
    /// 永久にまとめられなくなる。
    fn prune_replaced_inputs(&mut self) {
        let sealed: BTreeSet<&str> = self
            .sealed
            .iter()
            .map(|segment| segment.path.as_str())
            .collect();
        self.replaced_inputs.retain(|input, output| {
            sealed.contains(input.as_str()) && sealed.contains(output.as_str())
        });
        // 書き直しの出力をまとめた後に公開へ失敗して出力を一覧から外した場合、残った
        // 書き直しの出力が持つ置き換え元の対応を失うと、置き換え済みの入力が候補に
        // 戻る。ファイル名に記録した置き換え元の範囲から対応を復元する
        let mut restored: BTreeMap<String, (u64, String)> = BTreeMap::new();
        for (input, output) in &self.replaced_inputs {
            if let Some(parsed) = partition_path::parse_segment_path(output) {
                restored.insert(input.clone(), (parsed.sequence, output.clone()));
            }
        }
        for segment in &self.sealed {
            let Some(parsed) = partition_path::parse_segment_path(&segment.path) else {
                continue;
            };
            for &(first, last) in &parsed.replaced {
                let input = if first == last {
                    partition_path::segment_path(parsed.table, &parsed.partition, first)
                } else {
                    partition_path::compacted_segment_path(
                        parsed.table,
                        &parsed.partition,
                        first,
                        last,
                    )
                };
                if !sealed.contains(input.as_str()) {
                    continue;
                }
                // 同じ入力を複数の出力が置き換えている場合は、より新しい出力を選ぶ
                let candidate = (segment.sequence, segment.path.clone());
                let replace = restored
                    .get(&input)
                    .is_none_or(|(sequence, _)| *sequence < candidate.0);
                if replace {
                    restored.insert(input, candidate);
                }
            }
        }
        self.replaced_inputs = restored
            .into_iter()
            .map(|(input, (_, output))| (input, output))
            .collect();
    }

    /// 入力が置き換えた元のセグメントの連番の範囲を集める。
    ///
    /// 入力が書き直しの出力である場合、その出力をさらにまとめると、置き換え元の
    /// セグメントは新しい出力の連番の範囲の外に残る。新しい出力のファイル名にも
    /// 置き換え元の範囲を記録し、再起動後も候補から外せるようにする。
    fn replaced_ranges_of(&self, inputs: &[SegmentInfo]) -> Vec<(u64, u64)> {
        let mut ranges = Vec::new();
        for (replaced, output) in &self.replaced_inputs {
            if !inputs.iter().any(|input| &input.path == output) {
                continue;
            }
            let Some(parsed) = partition_path::parse_segment_path(replaced) else {
                continue;
            };
            ranges.push((parsed.sequence, parsed.last_sequence));
        }
        ranges
    }

    /// 自動のコンパクションの対象から外すほど、まもなく削除されるパーティションかどうか。
    ///
    /// 保持期間を過ぎたパーティションでも、再起動した直後の猶予が長く残っている間は、まだ
    /// 削除されない。その間はまとめてよい。パーティションの開始から保持期間が経過し、
    /// かつ猶予も終わっている (または 1 パーティション幅以内に終わる) ときだけ、削除が
    /// 近いとみなして対象から外す。
    fn is_past_retention_age(&self, segment: &SegmentInfo) -> bool {
        let Some(max_age_ms) = self.config.retention.max_age_ms_for(&segment.table) else {
            return false;
        };
        // 値 transform だけのパーティションは期限切れにならない
        let Some(partition_start_ms) = segment.partition.time_start_ms() else {
            return false;
        };
        // パーティションの幅は spec の時間 transform から決まる。spec が分からない場合は、
        // 削除が近いとは判断せずに対象から外さない
        let Some(table) = self.tables.iter().find(|table| table.name == segment.table) else {
            return false;
        };
        let Some(transform) = table
            .partitions
            .get(segment.partition.spec_id())
            .and_then(PartitionSpec::time_transform)
        else {
            return false;
        };
        let Some(partition_end_ms) = transform.time_window_end(partition_start_ms) else {
            return false;
        };
        if partition_start_ms.saturating_add(max_age_ms) > self.logical_wall_ms {
            return false;
        }
        let elapsed_ms = self
            .monotonic_ms
            .saturating_sub(self.config.initial_monotonic_ms);
        let grace_remaining_ms = max_age_ms.saturating_sub(elapsed_ms);
        // 猶予が、パーティション 1 つ分の幅以内に終わるなら、まもなく削除される
        let window_ms = partition_end_ms.saturating_sub(partition_start_ms);
        grace_remaining_ms <= window_ms
    }

    /// 次の元のセグメントの読み込みを依頼する。
    fn request_compaction_read(&mut self) {
        let compaction = self
            .compaction
            .as_ref()
            .expect("never fails: a read is requested only during a compaction");
        let generation = compaction.generation;
        let path = compaction.inputs[compaction.consumed].path.clone();
        let operation = self.new_operation(OperationKind::CompactionRead(generation), 0);
        self.actions.push_back(Action::Read { operation, path });
    }

    /// 読み込みの結果を処理する。
    ///
    /// 読んだセグメントの行を書き直し、次のセグメントの読み込みを依頼する。すべて読み終えた
    /// 場合は、Footer の書き込みへ進む。
    pub(super) fn handle_read_completed(
        &mut self,
        operation: OperationId,
        bytes: &[u8],
    ) -> Result<(), Error> {
        let Some(entry) = self.operations.get(&operation.get()).cloned() else {
            return Err(Error::UnknownOperation { operation });
        };
        let OperationKind::CompactionRead(generation) = entry.kind else {
            return Err(Error::UnexpectedEvent { operation });
        };
        self.operations.remove(&operation.get());
        if !self.is_current_compaction(generation) {
            // 中止したコンパクションが依頼していた読み込みの、遅れて届いた結果
            return Ok(());
        }

        let mut compaction = self
            .compaction
            .take()
            .expect("never fails: the generation was just checked against the compaction");
        match self.consume_compaction_input(&mut compaction, bytes) {
            Ok(()) => {
                compaction.consumed += 1;
                let finished = compaction.consumed == compaction.inputs.len();
                self.compaction = Some(compaction);
                if finished {
                    self.seal_compaction();
                } else {
                    self.request_compaction_read();
                }
            }
            Err(rejection) => {
                // 行を書き直し終えたセグメントが 2 つ以上あり、Partial / Fatal でなければ
                // そこまでをまとめる
                let enough = compaction.consumed >= MIN_SEGMENTS;
                // 読めないセグメントは以後も選ばない。スキーマが違う場合は、その組を
                // まとめられない組として記録し、以後はその境界で並びを切る
                let skipped = match rejection {
                    Rejection::Unreadable | Rejection::Partial => {
                        let path = compaction.inputs[compaction.consumed].path.clone();
                        self.compaction_skips.insert(path.clone());
                        Some(path)
                    }
                    Rejection::SchemaMismatch => {
                        let next = compaction.inputs[compaction.consumed].path.clone();
                        let previous = if enough {
                            compaction.inputs.truncate(compaction.consumed);
                            compacted_path(&compaction)
                        } else {
                            compaction.inputs[0].path.clone()
                        };
                        self.compaction_pair_skips.insert((previous, next.clone()));
                        Some(next)
                    }
                    Rejection::Fatal => {
                        // 書き直しを続けられない入力を、次のコンパクションでも選び続けないよう
                        // スキップとして記録する。target_schema を指定した書き直しは明示した
                        // パスだけを扱い、この記録の影響を受けない
                        let path = compaction.inputs[compaction.consumed].path.clone();
                        self.compaction_skips.insert(path.clone());
                        Some(path)
                    }
                };
                if skipped.is_some() {
                    self.revisit_compaction_partition(compaction.inputs[0].partition.clone());
                }
                if !matches!(rejection, Rejection::Fatal | Rejection::Partial) && enough {
                    compaction.inputs.truncate(compaction.consumed);
                    self.compaction = Some(compaction);
                    self.seal_compaction();
                } else {
                    self.compaction = Some(compaction);
                    self.abort_compaction(skipped);
                }
            }
        }
        Ok(())
    }

    /// 元のセグメント 1 つ分のバイト列を読み、行を書き直す先へ追加する。
    ///
    /// エラーを返した場合、書き直す先には、このセグメントの行は 1 つも追加されていない。
    /// ただし [`Rejection::Partial`] と [`Rejection::Fatal`] の場合は、この限りではない。
    fn consume_compaction_input(
        &mut self,
        compaction: &mut Compaction,
        bytes: &[u8],
    ) -> Result<(), Rejection> {
        // スキーマを広げる書き直し (target_schema あり) では、読めない入力をスキップして
        // 手前までを部分成功にしてはいけない。呼び出し側は書き直しが完了したものとして
        // 全入力を退役させるため、途中の入力を落とすと残りの行が失われる。target_schema を
        // 指定した書き直しでは、読めない入力をすべて Fatal として書き直し全体を中止する。
        // 通常のコンパクション (target_schema なし) では、従来どおり Unreadable として
        // 読めないセグメントを対象から外し、手前までをまとめる。
        let reader = ParquetReader::new(bytes).map_err(|_| {
            if compaction.target_schema.is_some() {
                Rejection::Fatal
            } else {
                Rejection::Unreadable
            }
        })?;
        let visible = visible_schema(reader.schema()).map_err(|_| Rejection::Fatal)?;
        if let Some(target) = &compaction.target_schema {
            // 復旧時の登録内容だけでは、各ファイルの列や ID を保証できない。末尾の
            // パーティション用カラムを分け、ユーザーのカラムは末尾への追加だけを許す。
            let (partition, fields) = visible.fields().split_last().ok_or(Rejection::Fatal)?;
            let (target_partition, target_fields) =
                target.fields().split_last().ok_or(Rejection::Fatal)?;
            if partition != target_partition || !target_fields.starts_with(fields) {
                // 通常のコンパクションと違い、一致した入力だけを公開してはいけない。
                return Err(Rejection::Fatal);
            }
        } else {
            // 通常のコンパクションでも、登録済みのテーブルスキーマと入力ファイルの
            // カラム定義 (field ID、型、NULL の許容、VARIANT の切り出し定義) を照合する。
            // 入力が古いスキーマの先頭部分であることは許すが、VARIANT の切り出し定義などが
            // 食い違ったまま書き直すと、登録した定義と逆のファイルを公開してしまう。
            if let Some(table) = self
                .tables
                .iter()
                .find(|table| table.name == compaction.table)
            {
                let registered = super::storage_schema(&table.schema);
                if !matches_registered_schema(&visible, &registered) {
                    // 登録済みの定義と合わない入力を、次のコンパクションでも選び続けないよう
                    // Partial としてパスをスキップ記録させ、書き直し全体を中止する。
                    return Err(Rejection::Partial);
                }
            }
            if compaction
                .schema
                .as_ref()
                .is_some_and(|schema| schema != &visible)
            {
                return Err(Rejection::SchemaMismatch);
            }
        }
        let input_path = compaction.inputs[compaction.consumed].path.clone();
        // 行リネージのカラムは、予約された 2 列がそろっているときだけ値を引き継げる。
        // 片方だけを持つファイルは壊れているものとして扱い、列を黙って落とさない
        let lineage_columns = reader
            .schema()
            .fields()
            .iter()
            .filter(|field| row_lineage::is_field(field))
            .count();
        if lineage_columns != 0 && lineage_columns != row_lineage::fields().len() {
            return Err(Rejection::Fatal);
        }
        let has_lineage_columns = lineage_columns != 0;
        // 出力が行リネージのカラムを持つかは、最初の入力で決める。来歴を渡した場合は、
        // 入力にカラムがなくても来歴から値を合成するため、常に出力にカラムを持つ
        let output_lineage = match compaction.output_lineage {
            Some(output_lineage) => {
                // 出力にカラムを持つ場合は、入力にカラムがなくても来歴があれば合成できる。
                // それ以外の食い違いは、列を黙って落とすことになるため拒否する
                let compatible = match (output_lineage, has_lineage_columns) {
                    (true, true) | (false, false) => true,
                    // 出力にカラムを持つ場合は、来歴があれば入力の欠けた列を合成できる
                    (true, false) => compaction.lineage.is_some(),
                    // 出力にカラムを持たないのに、入力にカラムがあると列を落とすことになる
                    (false, true) => false,
                };
                if !compatible {
                    // スキーマを広げる書き直しは、入力の一部だけを公開してはいけないため
                    // 全体を中止する。通常のコンパクションは、合わない組を記録して手前までを
                    // まとめる
                    return Err(if compaction.target_schema.is_some() {
                        Rejection::Fatal
                    } else {
                        Rejection::SchemaMismatch
                    });
                }
                output_lineage
            }
            None => {
                let output_lineage = compaction.lineage.is_some() || has_lineage_columns;
                compaction.output_lineage = Some(output_lineage);
                output_lineage
            }
        };
        let lineage = match &compaction.lineage {
            Some(lineage) if !has_lineage_columns => {
                Some(*lineage.get(&input_path).ok_or(Rejection::Fatal)?)
            }
            _ => None,
        };
        // 入力にカラムがある場合は、その値をそのまま引き継ぐ
        let preserve_lineage = has_lineage_columns;
        let mut encoder = match compaction.encoder.take() {
            Some(encoder) => encoder,
            None => {
                let output = compaction
                    .target_schema
                    .clone()
                    .unwrap_or_else(|| visible.clone());
                compaction.schema = Some(output.clone());
                let mut fields = output.fields().to_vec();
                if output_lineage {
                    fields.extend(row_lineage::fields());
                }
                let output_schema = Schema::new(fields).map_err(|_| Rejection::Fatal)?;
                ParquetEncoder::new(output_schema, self.config.encoder)
            }
        };
        compaction.current_input_rows = 0;
        // 1 ローグループずつ読み、すぐに書き直し先へ追加する。途中で失敗しても、
        // 書き直したファイルは公開前なので、行が一部だけ公開されることはない。
        for index in 0..reader.num_row_groups() {
            let batch = reader
                .read_row_group(index, MAX_ROW_GROUP_ROWS)
                .map_err(|_| {
                    if compaction.target_schema.is_some() {
                        // スキーマを広げる書き直しでは、読めない入力を行ごとに飛ばさず全体を中止する。
                        Rejection::Fatal
                    } else {
                        Rejection::Partial
                    }
                })?;
            let output_batch = match &compaction.target_schema {
                Some(target) => output_batch_for_target(
                    &batch,
                    reader.schema(),
                    target,
                    &compaction.defaults,
                    lineage,
                    preserve_lineage,
                    compaction.current_input_rows,
                ),
                None => output_batch(
                    &batch,
                    reader.schema(),
                    lineage,
                    preserve_lineage,
                    compaction.current_input_rows,
                ),
            }
            .map_err(|_| Rejection::Fatal)?;
            compaction.current_input_rows += batch.num_rows() as u64;
            self.append_compaction_batches(
                compaction,
                &mut encoder,
                core::slice::from_ref(&output_batch),
            )?;
        }
        compaction.encoder = Some(encoder);
        Ok(())
    }

    /// 読み戻したバッチを、書き直す先のエンコーダーへ追加する。
    ///
    /// バッファが目安のサイズに達するたびにローグループを書き出し、その書き込みを依頼する。
    fn append_compaction_batches(
        &mut self,
        compaction: &mut Compaction,
        encoder: &mut ParquetEncoder,
        batches: &[ColumnBatch],
    ) -> Result<(), Rejection> {
        let target = self.config.row_group_target_bytes;
        for batch in batches {
            // 目安のサイズに達していれば、追加する前にローグループを書き出す
            let mut flush = encoder.buffered_rows() > 0 && encoder.buffered_bytes() >= target;
            loop {
                if flush {
                    encoder.flush_row_group().map_err(|_| Rejection::Fatal)?;
                    let offset = encoder.bytes_drained();
                    let bytes = encoder.drain();
                    self.request_compaction_write(compaction, offset, bytes);
                }
                match encoder.append_batch(batch) {
                    Ok(()) => break,
                    // バッファに溜まっている行と合わせると上限を超える場合は、書き出してから
                    // 追加し直す
                    Err(ParquetError::RowGroupTooLarge { .. })
                        if !flush && encoder.buffered_rows() > 0 =>
                    {
                        flush = true;
                    }
                    Err(_) => return Err(Rejection::Fatal),
                }
            }
            compaction.rows += batch.num_rows() as u64;
        }
        Ok(())
    }

    /// 書き直したセグメントのファイルへの書き込みを依頼する。
    ///
    /// 最初の書き込みの場合は、先にファイルの作成を依頼する。
    fn request_compaction_write(
        &mut self,
        compaction: &mut Compaction,
        offset: u64,
        bytes: Vec<u8>,
    ) {
        if bytes.is_empty() {
            return;
        }
        let kind = OperationKind::CompactionWrite(compaction.generation);
        if !compaction.created {
            compaction.created = true;
            compaction.pending_writes += 1;
            let operation = self.new_operation(kind.clone(), 0);
            self.actions.push_back(Action::Create {
                operation,
                path: compaction.incomplete_path.clone(),
            });
        }
        compaction.pending_writes += 1;
        let operation = self.new_operation(kind, bytes.len());
        self.pending_io_bytes += bytes.len() as u64;
        self.actions.push_back(Action::Write {
            operation,
            path: compaction.incomplete_path.clone(),
            offset,
            bytes,
        });
    }

    /// すべての元のセグメントの行を書き直し終えたことを受けて、Footer の書き込みを依頼する。
    fn seal_compaction(&mut self) {
        let mut compaction = self
            .compaction
            .take()
            .expect("never fails: only a running compaction is sealed");
        let encoder = compaction
            .encoder
            .as_mut()
            .expect("never fails: at least one input was consumed before sealing");
        if encoder.finish().is_err() {
            // Footer を生成できなければ完全なファイルにならないため、中止する
            self.compaction = Some(compaction);
            self.abort_compaction(None);
            return;
        }
        compaction.bytes = encoder.bytes_written();
        let offset = encoder.bytes_drained();
        let bytes = encoder.drain();
        compaction.encoder = None;
        compaction.phase = Phase::Writing;
        self.request_compaction_write(&mut compaction, offset, bytes);
        self.compaction = Some(compaction);
    }

    /// 通し番号が、進行中のコンパクションのものかどうかを返す。
    pub(super) fn is_current_compaction(&self, generation: u64) -> bool {
        self.compaction
            .as_ref()
            .is_some_and(|compaction| compaction.generation == generation)
    }

    /// コンパクションの書き込み・同期・名前の変更が 1 つ成功したことを受けて、段階を進める。
    pub(super) fn advance_compaction(&mut self) {
        let mut compaction = self
            .compaction
            .take()
            .expect("never fails: only a running compaction advances");
        let kind = OperationKind::CompactionWrite(compaction.generation);
        match compaction.phase {
            Phase::Reading => {
                compaction.pending_writes -= 1;
            }
            Phase::Writing => {
                compaction.pending_writes -= 1;
                if compaction.pending_writes == 0 {
                    // Footer まで書き込めたことを確認できたので、同期へ進む
                    compaction.phase = Phase::Syncing;
                    let operation = self.new_operation(kind.clone(), 0);
                    self.actions.push_back(Action::Sync {
                        operation,
                        path: compaction.incomplete_path.clone(),
                    });
                }
            }
            Phase::Syncing => {
                // 同期できたことを確認できたので、確定済みの名前へ変えて公開する
                compaction.phase = Phase::Renaming;
                let operation = self.new_operation(kind.clone(), 0);
                self.actions.push_back(Action::Rename {
                    operation,
                    from: compaction.incomplete_path.clone(),
                    to: compacted_path(&compaction),
                });
            }
            Phase::Renaming => {
                self.complete_compaction(compaction);
                return;
            }
        }
        self.compaction = Some(compaction);
    }

    /// 公開まで終えたコンパクションの結果を、確定済みのセグメントの一覧へ反映する。
    ///
    /// 一覧の元のセグメントを、書き直したセグメントに入れ替え、元のセグメントの削除を依頼する。
    fn complete_compaction(&mut self, compaction: Compaction) {
        let first = compaction
            .inputs
            .first()
            .expect("never fails: a compaction has at least one input");
        let sequence = compaction.output_sequence.unwrap_or(first.sequence);
        let last_sequence = match compaction.output_sequence {
            Some(sequence) => sequence,
            None => {
                compaction
                    .inputs
                    .last()
                    .expect("never fails: a compaction has at least one input")
                    .last_sequence
            }
        };
        let segment = SegmentInfo {
            path: compacted_path(&compaction),
            table: compaction.table.clone(),
            partition: first.partition.clone(),
            sequence,
            last_sequence,
            num_bytes: compaction.bytes,
            num_rows: Some(compaction.rows),
        };

        // 元のセグメントを一覧から外し、最初の元のセグメントがあった位置へ入れる。
        // rewrite の場合は元のセグメントを一覧に残し、出力だけを追加する
        let position = self
            .sealed
            .iter()
            .position(|sealed| sealed.path == first.path)
            .expect("never fails: the inputs of a compaction stay sealed until it completes");
        if !compaction.retain_inputs {
            self.sealed.retain(|sealed| {
                !compaction
                    .inputs
                    .iter()
                    .any(|input| input.path == sealed.path)
            });
        }
        self.sealed
            .insert(position.min(self.sealed.len()), segment.clone());
        // 置き換え済み入力の対応を、新しい出力へ付け替える。
        //
        // rewrite の出力を、retain しない通常のコンパクションが入力として消費すると、
        // その出力は一覧から外れる。対応を古い出力へ向けたままにすると
        // prune_replaced_inputs が対応ごと捨て、行をすべて含む出力へ
        // 置き換え済みの入力が再び候補に戻る。その入力を書き直すと、出力に含まれている
        // 行をもう一度書き出すことになり、行が重複したりコンパクションが中断したりする
        let consumed: BTreeSet<&str> = compaction
            .inputs
            .iter()
            .map(|input| input.path.as_str())
            .collect();
        for output in self.replaced_inputs.values_mut() {
            if consumed.contains(output.as_str()) {
                *output = segment.path.clone();
            }
        }
        // 入力を一覧に残した場合は、その入力が出力に置き換わったことを記録する。以後の
        // コンパクションは、行をすべて含む出力だけを候補にする。入力には行リネージが
        // 無いため、書き直そうとするとコンパクションが中断する
        if compaction.retain_inputs {
            for input in &compaction.inputs {
                if input.path != segment.path {
                    self.replaced_inputs
                        .insert(input.path.clone(), segment.path.clone());
                }
            }
        }
        self.revisit_compaction_partition(segment.partition.clone());

        // 書き直しが公開まで終えたので、テーブルのスキーマを適用する。失敗または中止した
        // 場合はスキーマを変えないため、ここで初めて更新する。スキーマを変えたときは、
        // 読めなかったセグメントのスキップも解除して選び直せるようにする
        if let Some(schema) = compaction.table_schema
            && let Some(index) = self
                .tables
                .iter()
                .position(|table| table.name == compaction.table)
        {
            self.tables[index].schema = schema;
            let table_name = compaction.table.clone();
            self.clear_compaction_skips_of_table(&table_name);
        }

        // 書き直したセグメントは公開済みであり、元のセグメントの行をすべて含んでいる。
        // rewrite の場合は、Iceberg のカタログを更新するまで元のセグメントを残す。
        // 削除できなくても、次に起動したときに置き換え済みとして削除するため、結果は問わない
        if !compaction.retain_inputs {
            for input in &compaction.inputs {
                let operation = self.new_operation(OperationKind::Cleanup, 0);
                self.actions.push_back(Action::Delete {
                    operation,
                    path: input.path.clone(),
                });
            }
        }
        self.notifications
            .push_back(Notification::CompactionCompleted {
                segment,
                replaced: compaction.inputs,
            });
    }

    /// まとめられなかったため、進行中のコンパクションを中止する。
    ///
    /// `skipped` は、対象から外したセグメントのパスである。
    pub(super) fn abort_compaction(&mut self, skipped: Option<String>) {
        self.discard_compaction();
        self.notifications
            .push_back(Notification::CompactionFailed { skipped });
    }

    /// 入力の期限切れにより、進行中のコンパクションを中止する。
    pub(super) fn expire_compaction(&mut self) {
        self.discard_compaction();
        self.notifications
            .push_back(Notification::CompactionCancelledByRetention);
    }

    /// 進行中のコンパクションを取り除き、書きかけのファイルがあれば削除を依頼する。
    fn discard_compaction(&mut self) {
        let compaction = self
            .compaction
            .take()
            .expect("never fails: only a running compaction is aborted");
        if compaction.created {
            // 書き込み中のファイルに加え、確定名への rename を依頼済みの場合は、その出力も
            // 消す。rename が完了した後に中止すると、どの一覧にも載らない完成ファイルが残る。
            // 依頼は rename の後に積まれるため、実行順も rename、delete の順になる。
            let mut paths = vec![compaction.incomplete_path.clone()];
            if compaction.phase == Phase::Renaming {
                paths.push(compacted_path(&compaction));
            }
            for path in paths {
                let operation = self.new_operation(OperationKind::Cleanup, 0);
                self.actions.push_back(Action::Delete { operation, path });
            }
        }
    }
}

/// 連番が隣り合うセグメントの並びから、いちばん大きなセグメントが残りの合計より大きく
/// ならない、連続した部分を取り出す。
///
/// 極端に大きなセグメントが先頭にあれば、それを外す。それ以外の位置にあれば、その手前までに
/// する。条件を満たす部分が残らなければ、空の並びを返す。
fn balanced_run<'a>(mut run: &'a [&'a SegmentInfo]) -> &'a [&'a SegmentInfo] {
    while let Some((position, largest)) = run
        .iter()
        .enumerate()
        .max_by_key(|(_, segment)| segment.num_bytes)
    {
        let total: u64 = run.iter().map(|segment| segment.num_bytes).sum();
        if largest.num_bytes <= total - largest.num_bytes {
            break;
        }
        run = if position == 0 {
            &run[1..]
        } else {
            &run[..position]
        };
    }
    run
}

/// 書き直したセグメントの、確定済みのパスを返す。
///
/// 範囲は、行を書き直した元のセグメントの連番の範囲の和である。
fn compacted_path(compaction: &Compaction) -> String {
    let first = compaction
        .inputs
        .first()
        .expect("never fails: a compaction has at least one input");
    match compaction.output_sequence {
        Some(sequence) => {
            if compaction.inputs.len() == 1 {
                partition_path::rewritten_segment_path(
                    &compaction.table,
                    &first.partition,
                    sequence,
                    &compaction.output_replaced,
                )
            } else {
                partition_path::segment_path(&compaction.table, &first.partition, sequence)
            }
        }
        None => partition_path::compacted_segment_path_with_replaced(
            &compaction.table,
            &first.partition,
            first.sequence,
            compaction
                .inputs
                .last()
                .expect("never fails: a compaction has at least one input")
                .last_sequence,
            &compaction.output_replaced,
        ),
    }
}

/// 置き換え元の連番の範囲を、重なりと隣接をまとめて並べる。
///
/// 隣接する範囲をまとめても、その間に置き換えられていないセグメントの連番は存在しない。
/// ファイル名に同じ範囲を重複して記録しないためにも使う。
fn merge_ranges(mut ranges: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    ranges.sort_unstable();
    let mut merged: Vec<(u64, u64)> = Vec::new();
    for (first, last) in ranges {
        if let Some(previous) = merged.last_mut()
            && first <= previous.1.saturating_add(1)
        {
            previous.1 = previous.1.max(last);
            continue;
        }
        merged.push((first, last));
    }
    merged
}

/// 行リネージのカラムを除いたスキーマを返す。
fn visible_schema(schema: &Schema) -> Result<Schema, crate::parquet::error::Error> {
    Schema::new(
        schema
            .fields()
            .iter()
            .filter(|field| !row_lineage::is_field(field))
            .cloned()
            .collect(),
    )
}

/// 通常のコンパクションで、入力の可視スキーマが登録済みのテーブルスキーマの先頭部分かを返す
///
/// ユーザーのカラムは名前、型、NULL の許容、field ID、VARIANT の切り出し定義まで一致させる。
/// 登録後に追加したカラムが入力に無い場合は、古いスキーマのセグメントとして許す。パーティション
/// 用カラムも名前、型、NULL の許容、field ID を照合する。合成列の ID が登録と違うセグメントを
/// 通常コンパクションで書き直すと、公開時に登録した ID と出力の ID が食い違うためである。
/// 入力に登録済みスキーマより多くのユーザーカラムがあれば false にする。
fn matches_registered_schema(visible: &Schema, registered: &Schema) -> bool {
    let (
        Some((visible_partition, visible_fields)),
        Some((registered_partition, registered_fields)),
    ) = (
        visible.fields().split_last(),
        registered.fields().split_last(),
    )
    else {
        return false;
    };
    if visible_partition != registered_partition || visible_fields.len() > registered_fields.len() {
        return false;
    }
    visible_fields
        .iter()
        .zip(registered_fields)
        .all(|(visible, registered)| visible == registered)
}

/// 入力バッチから、行リネージを除いたユーザーのカラムとパーティション用カラムを取り出す。
fn visible_batch(batch: &ColumnBatch, schema: &Schema) -> Vec<Column> {
    batch
        .columns()
        .iter()
        .zip(schema.fields())
        .filter(|(_, field)| !row_lineage::is_field(field))
        .map(|(column, _)| column.clone())
        .collect()
}

/// 入力バッチから、行リネージのカラムを取り出す。
fn lineage_batch(batch: &ColumnBatch, schema: &Schema) -> (Option<Column>, Option<Column>) {
    let mut row_id = None;
    let mut last_updated = None;
    for (column, field) in batch.columns().iter().zip(schema.fields()) {
        if field.name() == row_lineage::ROW_ID {
            row_id = Some(column.clone());
        } else if field.name() == row_lineage::LAST_UPDATED_SEQUENCE_NUMBER {
            last_updated = Some(column.clone());
        }
    }
    (row_id, last_updated)
}

/// 入力バッチに、出力用の行リネージのカラムを加える。
///
/// 入力にカラムがある場合はその値を引き継ぎ、無い場合はカタログの来歴から作る。
fn output_batch(
    batch: &ColumnBatch,
    schema: &Schema,
    lineage: Option<(i64, i64)>,
    preserve_lineage: bool,
    input_row_offset: u64,
) -> Result<ColumnBatch, crate::parquet::error::Error> {
    output_batch_with_columns(
        visible_batch(batch, schema),
        batch,
        schema,
        lineage,
        preserve_lineage,
        input_row_offset,
    )
}

/// 指定した出力のスキーマに合わせて、入力バッチからカラムを組み立てる
///
/// 入力との一致を確認したカラムはそのまま使い、追加したカラムだけを既定値で埋める。
/// 型の合う既定値がない場合は NULL を許容し、かつ VARIANT でないカラムだけを NULL で埋める。
fn output_batch_for_target(
    batch: &ColumnBatch,
    input: &Schema,
    target: &Schema,
    defaults: &BTreeMap<String, DefaultValue>,
    lineage: Option<(i64, i64)>,
    preserve_lineage: bool,
    input_row_offset: u64,
) -> Result<ColumnBatch, crate::parquet::error::Error> {
    // パーティション用カラムを一度外し、追加したカラムの後ろに戻す。
    let mut columns = visible_batch(batch, input);
    let partition = columns.pop().ok_or(ParquetError::EmptySchema)?;
    let (_, fields) = target
        .fields()
        .split_last()
        .ok_or(ParquetError::EmptySchema)?;
    for (index, field) in fields.iter().enumerate().skip(columns.len()) {
        let fallback = defaults
            .get(field.name())
            .filter(|default| default.data_type() == field.data_type());
        match fallback {
            Some(default) => columns.push(constant_column(default, batch.num_rows())),
            None if field.is_nullable() => columns.push(
                null_column(field, batch.num_rows())
                    .ok_or(ParquetError::UnexpectedNull { index })?,
            ),
            None => return Err(ParquetError::UnexpectedNull { index }),
        }
    }
    columns.push(partition);
    output_batch_with_columns(
        columns,
        batch,
        input,
        lineage,
        preserve_lineage,
        input_row_offset,
    )
}

/// すべての行に同じ既定値を持つカラムを作る
fn constant_column(value: &DefaultValue, rows: usize) -> Column {
    use crate::parquet::column::Values;
    let values = match value {
        DefaultValue::Boolean(value) => Values::Boolean(alloc::vec![*value; rows]),
        DefaultValue::Int32(value) => Values::Int32(alloc::vec![*value; rows]),
        DefaultValue::Int64(value) => Values::Int64(alloc::vec![*value; rows]),
        DefaultValue::Float32(value) => Values::Float32(alloc::vec![*value; rows]),
        DefaultValue::Float64(value) => Values::Float64(alloc::vec![*value; rows]),
        DefaultValue::Binary(value) => Values::Binary(alloc::vec![value.clone(); rows]),
        DefaultValue::String(value) => Values::String(alloc::vec![value.clone(); rows]),
        DefaultValue::Timestamp(value) => Values::Timestamp(alloc::vec![*value; rows]),
        DefaultValue::Date(value) => Values::Date(alloc::vec![*value; rows]),
        DefaultValue::Time(value) => Values::Time(alloc::vec![*value; rows]),
    };
    Column::new(values)
}

/// 値を持たないカラムを作る
fn null_column(field: &Field, rows: usize) -> Option<Column> {
    use crate::parquet::column::Values;
    let values = match field.data_type() {
        DataType::Boolean => Values::Boolean(alloc::vec![false; rows]),
        DataType::Int32 => Values::Int32(alloc::vec![0; rows]),
        DataType::Int64 => Values::Int64(alloc::vec![0; rows]),
        DataType::Float32 => Values::Float32(alloc::vec![0.0; rows]),
        DataType::Float64 => Values::Float64(alloc::vec![0.0; rows]),
        DataType::Binary => Values::Binary(alloc::vec![Vec::new(); rows]),
        DataType::String => Values::String(alloc::vec![String::new(); rows]),
        DataType::Timestamp => Values::Timestamp(alloc::vec![0; rows]),
        DataType::Date => Values::Date(alloc::vec![0; rows]),
        DataType::Time => Values::Time(alloc::vec![0; rows]),
        DataType::Variant => return None,
    };
    Column::new(values)
        .with_validity(alloc::vec![false; rows])
        .ok()
}

fn output_batch_with_columns(
    mut columns: Vec<Column>,
    batch: &ColumnBatch,
    schema: &Schema,
    lineage: Option<(i64, i64)>,
    preserve_lineage: bool,
    input_row_offset: u64,
) -> Result<ColumnBatch, crate::parquet::error::Error> {
    if lineage.is_some() || preserve_lineage {
        let (row_id, last_updated) = lineage_batch(batch, schema);
        let rows = batch.num_rows();
        let row_id = match row_id {
            Some(row_id) => Some(row_id),
            None => match lineage {
                Some((first_row_id, _)) => {
                    let mut values = Vec::with_capacity(rows);
                    for index in 0..rows {
                        let offset = u64::try_from(index)
                            .ok()
                            .and_then(|index| input_row_offset.checked_add(index))
                            .and_then(|offset| i64::try_from(offset).ok())
                            .and_then(|offset| first_row_id.checked_add(offset))
                            .ok_or(crate::parquet::error::Error::RowIdOverflow)?;
                        values.push(offset);
                    }
                    Some(Column::int64(values))
                }
                None => None,
            },
        };
        let last_updated = match last_updated {
            Some(last_updated) => Some(last_updated),
            None => lineage.map(|(_, data_sequence_number)| {
                Column::int64(alloc::vec![data_sequence_number; rows])
            }),
        };
        let (Some(row_id), Some(last_updated)) = (row_id, last_updated) else {
            return Err(crate::parquet::error::Error::RowIdOverflow);
        };
        columns.push(row_id);
        columns.push(last_updated);
    }
    ColumnBatch::new(columns)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::schema::PARTITION_COLUMN_NAME;

    /// 登録済みのスキーマと同じ user 列と、末尾のパーティション用カラムを持つスキーマを作る。
    fn schema_with_fields(fields: Vec<Field>) -> Schema {
        Schema::new(fields).expect("テストのスキーマは正しい")
    }

    /// 通常のコンパクションでは、パーティション用カラムの型、NULL の許容、field ID を照合する。
    #[test]
    fn normal_compaction_checks_partition_column_definition() {
        let value = Field::new("value", DataType::Int64).with_field_id(1);
        let registered = schema_with_fields(vec![
            value.clone(),
            Field::nullable(PARTITION_COLUMN_NAME, DataType::Timestamp).with_field_id(2),
        ]);
        assert!(matches_registered_schema(&registered, &registered));

        // 合成列の ID が違うと、登録した ID と出力の Footer が食い違うため拒否する。
        let other_id = schema_with_fields(vec![
            value.clone(),
            Field::nullable(PARTITION_COLUMN_NAME, DataType::Timestamp).with_field_id(99),
        ]);
        assert!(!matches_registered_schema(&other_id, &registered));

        let wrong_type = schema_with_fields(vec![
            value.clone(),
            Field::nullable(PARTITION_COLUMN_NAME, DataType::Int64).with_field_id(2),
        ]);
        assert!(!matches_registered_schema(&wrong_type, &registered));

        let not_nullable = schema_with_fields(vec![
            value.clone(),
            Field::new(PARTITION_COLUMN_NAME, DataType::Timestamp).with_field_id(2),
        ]);
        assert!(!matches_registered_schema(&not_nullable, &registered));

        // ユーザーカラムの field ID は、これまでどおり変更を拒否する。
        let wrong_user_id = schema_with_fields(vec![
            value.with_field_id(5),
            Field::nullable(PARTITION_COLUMN_NAME, DataType::Timestamp).with_field_id(2),
        ]);
        assert!(!matches_registered_schema(&wrong_user_id, &registered));
    }
}
