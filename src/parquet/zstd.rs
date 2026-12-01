//! Zstandard の圧縮と伸長を提供する。
//!
//! 圧縮はページを書くときに、伸長は書いたファイルを読み戻すときに使う。
//!
//! 根拠: RFC 8878 (Zstandard Compression and the 'application/zstd' Media Type) の
//! 3.1 節 (Frames)、3.1.1 節 (Zstandard Frames)、3.1.1.1 節 (Frame Header)。
//! この RFC が将来改訂された場合は見直す必要がある。

use alloc::vec::Vec;

use ruzstd::decoding::errors::{FrameDecoderError, ReadFrameHeaderError};
use ruzstd::decoding::{BlockDecodingStrategy, FrameDecoder};
use ruzstd::encoding::CompressionLevel;

/// 伸長を受け付けるフレームのウィンドウサイズの上限 (バイト)。
///
/// 伸長器はウィンドウサイズ分のメモリを保持する必要があるため、これより大きな
/// ウィンドウサイズを要求するフレームは拒否する。
///
/// 根拠: RFC 8878 3.1.1.1.2 節 (Window Descriptor)。
/// 相互運用性のため、伸長器は 8 MB までのウィンドウサイズに対応し、圧縮器は 8 MB を
/// 超えるウィンドウサイズを要求するフレームを生成しないことが推奨されている。
const MAX_WINDOW_SIZE: u64 = 8 * 1024 * 1024;

/// 伸長できなかった理由。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DecompressError {
    /// 入力が Zstandard として伸長できない。
    ///
    /// データが壊れている、途中で切れている、対応していない機能 (辞書や大きすぎる
    /// ウィンドウサイズ) を必要としている、のいずれかである。
    InvalidData,
    /// 伸長後のサイズが上限を超えた。
    OutputTooLarge,
}

/// Zstandard の圧縮器。
///
/// 圧縮レベルは速度を優先した 1 種類 (公式実装のレベル 1 相当) だけである。
/// 下位ライブラリがこれより高い圧縮レベルを実装していないため、選択肢を設けていない。
#[derive(Debug)]
pub(crate) struct Compressor {
    level: CompressionLevel,
}

impl Compressor {
    /// 圧縮器を作る。
    pub(crate) fn new() -> Self {
        Self {
            level: CompressionLevel::Fastest,
        }
    }

    /// `input` を 1 つの Zstandard フレームへ圧縮し、`output` の末尾へ追記する。
    ///
    /// `input` が空の場合も、空の内容を表す正しいフレームを追記する。
    ///
    /// 生成するフレームは以下の性質を持つ。いずれも RFC 8878 でフレームの任意の要素と
    /// されているものであり、持たなくても正しいフレームである。
    ///
    /// - 伸長後のサイズ (`Frame_Content_Size`、3.1.1.1.4 節) を持たない
    /// - チェックサム (`Content_Checksum`、3.1.1 節) を持たない
    /// - 辞書 (`Dictionary_ID`、3.1.1.1.3 節) を使わない
    ///
    /// 圧縮しても縮まないデータはそのまま格納されるため、出力が入力より大きくなるのは
    /// フレームとブロックのヘッダーの分だけである。
    pub(crate) fn compress(&mut self, input: &[u8], output: &mut Vec<u8>) {
        // 入出力ともメモリ上のバイト列であり、下位ライブラリの読み書きが失敗することはない
        ruzstd::encoding::compress(input, output, self.level);
    }
}

/// Zstandard の伸長器。
///
/// 内部のバッファを使い回すため、繰り返し伸長する場合は同じ伸長器を使うとよい。
pub(crate) struct Decompressor {
    decoder: FrameDecoder,
}

impl Decompressor {
    /// 伸長器を作る。
    pub(crate) fn new() -> Self {
        let mut decoder = FrameDecoder::new();
        decoder.set_max_window_size(MAX_WINDOW_SIZE);
        Self { decoder }
    }

    /// `input` を伸長し、`output` の末尾へ追記する。
    ///
    /// `input` は 0 個以上の完全な Zstandard フレームを並べたものでなければならない。
    /// 複数のフレームがある場合は、伸長結果を順に連結する (RFC 8878 3.1 節)。
    /// スキップ可能フレームは読み飛ばす (RFC 8878 3.1.2 節)。
    ///
    /// `max_output_size` は追記するバイト数の上限である。入力が壊れていたり悪意のある
    /// ものだったりしても、`output` がこの上限を超えて伸びることはない。伸長中に使う
    /// メモリは、これとは別にウィンドウサイズ (最大 8 MiB) 程度である。
    ///
    /// エラーを返した場合、`output` は呼び出し前の内容に戻る。
    pub(crate) fn decompress(
        &mut self,
        input: &[u8],
        output: &mut Vec<u8>,
        max_output_size: usize,
    ) -> Result<(), DecompressError> {
        let start = output.len();
        let result = self.decompress_frames(input, output, start, max_output_size);
        if result.is_err() {
            // 途中まで追記した分を捨て、呼び出し前の内容に戻す
            output.truncate(start);
        }
        result
    }

    /// 連続するフレームを順に伸長して `output` へ追記する。
    ///
    /// `start` は呼び出し前の `output` の長さであり、追記したバイト数を求めるために使う。
    /// エラー時に `output` を元へ戻すのは呼び出し側の責務である。
    fn decompress_frames(
        &mut self,
        mut input: &[u8],
        output: &mut Vec<u8>,
        start: usize,
        max_output_size: usize,
    ) -> Result<(), DecompressError> {
        while !input.is_empty() {
            // フレームヘッダーを読む。読んだ分だけ input が先へ進む
            match self.decoder.init(&mut input) {
                Ok(()) => {}
                Err(FrameDecoderError::ReadFrameHeaderError(ReadFrameHeaderError::SkipFrame {
                    length,
                    ..
                })) => {
                    // スキップ可能フレームの中身は伸長結果に含めない
                    let rest = usize::try_from(length)
                        .ok()
                        .and_then(|length| input.get(length..))
                        .ok_or(DecompressError::InvalidData)?;
                    input = rest;
                    continue;
                }
                Err(_) => return Err(DecompressError::InvalidData),
            }

            loop {
                // メモリ使用量を抑えるため、1 ブロックずつ伸長して回収する。
                // 1 ブロックの内容は、RFC 8878 3.1.1.2.4 節の表記で最大 128 KB である
                self.decoder
                    .decode_blocks(&mut input, BlockDecodingStrategy::UptoBlocks(1))
                    .map_err(|_| DecompressError::InvalidData)?;

                // 回収する前にサイズを確かめ、上限を超える分を output へ書かない
                let appended = output.len() - start;
                if self.decoder.can_collect() > max_output_size - appended {
                    return Err(DecompressError::OutputTooLarge);
                }
                self.decoder
                    .collect_to_writer(&mut *output)
                    .map_err(|_| DecompressError::InvalidData)?;

                if self.decoder.is_finished() {
                    break;
                }
            }
        }
        Ok(())
    }
}

impl core::fmt::Debug for Decompressor {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        // 下位ライブラリの伸長器は Debug を実装していないため、型名だけを出力する
        f.debug_struct("Decompressor").finish_non_exhaustive()
    }
}
