//! エンジンの動作設定を定義する。

use alloc::string::String;

use crate::parquet::encoder::EncoderOptions;

/// エンジンの動作設定。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    /// セッションの名前。
    ///
    /// セグメントを置くディレクトリの名前になる。エンジンを起動するたびに異なる名前を
    /// 指定することを想定しているが、同じ名前を使い回しても既存のセグメントは上書きしない。
    ///
    /// 1 バイト以上 64 バイト以下の ASCII 英数字・`_`・`-` だけが使える。
    pub session: String,
    /// Row Group を出力する目安のサイズ (バイト)。
    ///
    /// バッファリングしているデータの概算サイズがこの値以上になると Row Group を出力する。
    ///
    /// 既定値は 256 KiB。
    pub row_group_target_bytes: usize,
    /// Row Group を出力する間隔 (ミリ秒)。
    ///
    /// バッファリングを始めてからこの時間が経過すると、サイズが目安に達していなくても
    /// Row Group を出力する。経過時間は [`crate::event::Event::Tick`] で判断する。
    ///
    /// 既定値は 5 秒。
    pub row_group_interval_ms: u64,
    /// セグメントの最大サイズ (バイト)。
    ///
    /// 出力済みのバイト数がこの値以上になると、セグメントを確定して次のセグメントへ移る。
    ///
    /// 既定値は 32 MiB。
    pub segment_max_bytes: u64,
    /// セグメントをローテーションする間隔 (ミリ秒)。
    ///
    /// セグメントを開いてからこの時間が経過すると、セグメントを確定して次のセグメントへ移る。
    /// 経過時間は [`crate::event::Event::Tick`] で判断する。
    ///
    /// 確定していないセグメントの行は、異常終了で失われる。間隔を短くすると失われる行は
    /// 減るが、小さなセグメントが増える。増えたセグメントは、コンパクションでまとめる。
    ///
    /// 既定値は 5 秒。
    pub segment_interval_ms: u64,
    /// 完了していない書き込みのバイト数の上限。
    ///
    /// 外部へ依頼したまま完了の通知を受けていない書き込みの合計がこの値を超えている間、
    /// 行の追加を [`crate::error::Error::Backpressure`] で拒否する。
    ///
    /// 既定値は 16 MiB。
    pub max_pending_io_bytes: u64,
    /// コンパクションを自動で始める、まとめられるセグメントの数。
    ///
    /// 同じテーブルの同じセッションに、連番が隣り合う小さなセグメントがこの数以上たまると、
    /// [`crate::event::Event::Tick`] のときにコンパクションを始める。0 の場合は自動では始めない。
    /// 2 未満の値は 2 として扱う。[`crate::engine::Engine::compact`] は、この設定に関係なく呼べる。
    ///
    /// 自動で始めるコンパクションは、他より極端に大きなセグメントを対象から外す。まとめて
    /// 大きくなったセグメントを、小さなセグメントが少したまるたびに丸ごと書き直さないため
    /// である。大きなセグメントは、残りの合計が同じ大きさに達した時点で、一緒にまとめる。
    ///
    /// 既定値は 12。ローテーションの間隔が既定値の 5 秒であれば、テーブルごとに、
    /// およそ 1 分に 1 回まとめることになる。
    pub compaction_min_segments: usize,
    /// セグメントをエンコードするときの設定。
    pub encoder: EncoderOptions,
}

impl EngineConfig {
    /// セッションの名前を指定し、それ以外は既定値の設定を作る。
    pub fn new(session: impl Into<String>) -> Self {
        Self {
            session: session.into(),
            row_group_target_bytes: 256 * 1024,
            row_group_interval_ms: 5_000,
            segment_max_bytes: 32 * 1024 * 1024,
            segment_interval_ms: 5_000,
            max_pending_io_bytes: 16 * 1024 * 1024,
            compaction_min_segments: 12,
            encoder: EncoderOptions::default(),
        }
    }
}
