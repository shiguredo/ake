//! Parquet の Footer と列を読むためのバインディング。
//!
//! ストアやエンジンとは独立して動く。JavaScript 側がファイルのバイト列を用意し、
//! このモジュールへ渡す。I/O は行わない。

use std::string::{String, ToString};
use std::vec::Vec;

use ake::parquet::column::Values;
use ake::parquet::reader::{FooterInfo, ParquetReader, ProjectedColumn, ReadLimits};
use ake::parquet::schema::DataType;
use wasm_bindgen::JsError;
use wasm_bindgen::prelude::wasm_bindgen;

use crate::engine::js_error;

/// ファイル末尾のバイト列と、ファイル全体の長さから Footer を読み、JSON で返す。
///
/// `tail` はファイルの末尾のバイト列である。`file_len` はファイル全体の長さである。
/// `max_footer_bytes` は Footer のメタデータのバイト数の上限である。
///
/// 返す JSON は次の形である。
///
/// ```text
/// {"numRows":"6","numRowGroups":3,"rowGroupRows":["2","2","2"],"footerBytes":123,"rowGroupOffsets":["4"],"columns":[{"name":"value","fieldId":1,"type":"int64","nullable":false},{"name":"payload","fieldId":2,"type":"variant","nullable":false,"shredding":[{"name":"status","type":"int64"}]}]}
/// ```
///
/// `numRows` は 64 bit 整数を正確に表すため、10 進数の文字列にする。
/// `columns` の `fieldId` は、Parquet のスキーマに field ID がある場合だけ含める。
/// `columns` の `shredding` は、Shredding した VARIANT のカラムだけに含める。値は
/// `typed_value` に切り出した JSON のキーと型の並びである。
#[wasm_bindgen(js_name = parquetFooter)]
pub fn parquet_footer(
    tail: Vec<u8>,
    file_len: u64,
    max_footer_bytes: f64,
) -> Result<String, JsError> {
    let max_footer_bytes = to_limit(max_footer_bytes, "maxFooterBytes")?;
    let info =
        ake::parquet::reader::read_footer(&tail, file_len, max_footer_bytes).map_err(js_error)?;
    Ok(footer_json(&info))
}

/// push で送信する Parquet のデータ本体と Footer の組み立て方。
#[wasm_bindgen]
pub struct ParquetPushFile {
    layout: ake::parquet::PushFileLayout,
}

#[wasm_bindgen]
impl ParquetPushFile {
    /// 元ファイルから残す範囲を、開始位置と終了位置 (含まない) の組の列として取り出す。
    #[wasm_bindgen(js_name = takeRanges)]
    pub fn take_ranges(&mut self) -> Vec<u64> {
        self.layout
            .ranges
            .drain(..)
            .flat_map(|range| [range.start, range.end])
            .collect()
    }

    /// 変換後の Footer メタデータを取り出す。バイト数と Magic Bytes は含めない。
    #[wasm_bindgen(js_name = takeMetadata)]
    pub fn take_metadata(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.layout.metadata)
    }
}

/// push 用に列 ID を変換し、行リネージの実体化済みの列を取り除く。
///
/// `metadata` はバイト数と Magic Bytes を除いた Footer、`dataEnd` は元の Footer の開始位置。
/// ID 配列の条件とエラーは [`ake::parquet::plan_push_file`] と同じ。変換不要なら `None` を返す。
#[wasm_bindgen(js_name = planParquetPushFile)]
pub fn plan_parquet_push_file(
    metadata: Vec<u8>,
    data_end: u64,
    from_ids: Vec<i32>,
    to_ids: Vec<i32>,
) -> Result<Option<ParquetPushFile>, JsError> {
    let plan =
        ake::parquet::plan_push_file(&metadata, data_end, &from_ids, &to_ids).map_err(js_error)?;
    Ok(plan.map(|layout| ParquetPushFile { layout }))
}

/// 読み出した Parquet ファイル 1 つ分の状態。
///
/// コンストラクタではバイト列を保持するだけで、Footer の検証と列の読み出しは
/// [`ParquetFile::read`] で行う。
/// 列の値は、型ごとの `takeColumn*` で取り出す。取り出した列は再利用できない。
#[wasm_bindgen]
pub struct ParquetFile {
    /// まだ読んでいないファイルのバイト列。読み出した後は `None`。
    bytes: Option<Vec<u8>>,
    /// 読み出したカラム。まだ読み出していない場合は空である。
    columns: Vec<Option<ProjectedColumn>>,
    /// 実際に読み出した行数。
    read_rows: usize,
    /// 行数の上限で打ち切ったかどうか。
    truncated: bool,
    /// BINARY カラムの、値ごとの長さ。値の本体と別に取り出すために保持する。
    binary_lengths: Option<(usize, Vec<u32>)>,
}

#[wasm_bindgen]
impl ParquetFile {
    /// ファイルの全体を保持する。
    ///
    /// Footer の検証と列の読み出しは [`ParquetFile::read`] で行う。データ本体は
    /// この時点では読まない。
    #[wasm_bindgen(constructor)]
    pub fn new(bytes: Vec<u8>) -> Result<ParquetFile, JsError> {
        Ok(Self {
            bytes: Some(bytes),
            columns: Vec::new(),
            read_rows: 0,
            truncated: false,
            binary_lengths: None,
        })
    }

    /// 指定したカラムを、すべてのローグループから読み出す。
    ///
    /// 読み出した結果は、型ごとの `takeColumn*` で取り出す。このメソッドは 1 回だけ
    /// 呼べる。読み出した後に再度呼ぶと失敗する。
    pub fn read(
        &mut self,
        columns: Vec<String>,
        max_rows: f64,
        max_decoded_bytes: f64,
        max_page_bytes: f64,
    ) -> Result<(), JsError> {
        let limits = ReadLimits::new(
            to_limit(max_rows, "maxRows")?,
            to_limit(max_decoded_bytes, "maxDecodedBytes")?,
            to_limit(max_page_bytes, "maxPageBytes")?,
        );
        let bytes = self
            .bytes
            .take()
            .ok_or_else(|| JsError::new("parquet file is already read"))?;
        let reader = match ParquetReader::new(&bytes) {
            Ok(reader) => reader,
            Err(error) => {
                self.bytes = Some(bytes);
                return Err(js_error(error));
            }
        };
        let names: Vec<&str> = columns.iter().map(String::as_str).collect();
        let result = reader.read_columns(&names, &limits);
        drop(reader);
        match result {
            Ok(batch) => {
                self.columns = batch.columns.into_iter().map(Some).collect();
                self.read_rows = batch.num_rows;
                self.truncated = batch.truncated;
                Ok(())
            }
            Err(error) => {
                self.bytes = Some(bytes);
                Err(js_error(error))
            }
        }
    }

    /// 実際に読み出した行数を返す。
    #[wasm_bindgen(js_name = readRows)]
    pub fn read_rows(&self) -> usize {
        self.read_rows
    }

    /// 行数の上限で打ち切ったかどうかを返す。
    pub fn truncated(&self) -> bool {
        self.truncated
    }

    /// BOOLEAN のカラムの値を、1 値 1 バイトの並びとして取り出す。
    #[wasm_bindgen(js_name = takeColumnBoolean)]
    pub fn take_column_boolean(&mut self, index: usize) -> Result<Vec<u8>, JsError> {
        match self.take_column(index)?.values {
            Values::Boolean(values) => Ok(values.into_iter().map(u8::from).collect()),
            other => Err(unexpected_type(other.data_type(), "boolean")),
        }
    }

    /// INT32 のカラムの値を取り出す。
    #[wasm_bindgen(js_name = takeColumnInt32)]
    pub fn take_column_int32(&mut self, index: usize) -> Result<Vec<i32>, JsError> {
        match self.take_column(index)?.values {
            Values::Int32(values) => Ok(values),
            other => Err(unexpected_type(other.data_type(), "int32")),
        }
    }

    /// INT64 のカラムの値を取り出す。
    #[wasm_bindgen(js_name = takeColumnInt64)]
    pub fn take_column_int64(&mut self, index: usize) -> Result<Vec<i64>, JsError> {
        match self.take_column(index)?.values {
            Values::Int64(values) => Ok(values),
            other => Err(unexpected_type(other.data_type(), "int64")),
        }
    }

    /// FLOAT32 のカラムの値を取り出す。
    #[wasm_bindgen(js_name = takeColumnFloat32)]
    pub fn take_column_float32(&mut self, index: usize) -> Result<Vec<f32>, JsError> {
        match self.take_column(index)?.values {
            Values::Float32(values) => Ok(values),
            other => Err(unexpected_type(other.data_type(), "float32")),
        }
    }

    /// FLOAT64 のカラムの値を取り出す。
    #[wasm_bindgen(js_name = takeColumnFloat64)]
    pub fn take_column_float64(&mut self, index: usize) -> Result<Vec<f64>, JsError> {
        match self.take_column(index)?.values {
            Values::Float64(values) => Ok(values),
            other => Err(unexpected_type(other.data_type(), "float64")),
        }
    }

    /// STRING のカラムの値を取り出す。
    #[wasm_bindgen(js_name = takeColumnString)]
    pub fn take_column_string(&mut self, index: usize) -> Result<Vec<String>, JsError> {
        match self.take_column(index)?.values {
            Values::String(values) => Ok(values),
            other => Err(unexpected_type(other.data_type(), "string")),
        }
    }

    /// TIMESTAMP のカラムの値を、UTC のマイクロ秒として取り出す。
    #[wasm_bindgen(js_name = takeColumnTimestamp)]
    pub fn take_column_timestamp(&mut self, index: usize) -> Result<Vec<i64>, JsError> {
        match self.take_column(index)?.values {
            Values::Timestamp(values) => Ok(values),
            other => Err(unexpected_type(other.data_type(), "timestamp")),
        }
    }

    /// DATE のカラムの値を、1970-01-01 からの日数として取り出す。
    #[wasm_bindgen(js_name = takeColumnDate)]
    pub fn take_column_date(&mut self, index: usize) -> Result<Vec<i32>, JsError> {
        match self.take_column(index)?.values {
            Values::Date(values) => Ok(values),
            other => Err(unexpected_type(other.data_type(), "date")),
        }
    }

    /// TIME のカラムの値を、真夜中からのマイクロ秒として取り出す。
    #[wasm_bindgen(js_name = takeColumnTime)]
    pub fn take_column_time(&mut self, index: usize) -> Result<Vec<i64>, JsError> {
        match self.take_column(index)?.values {
            Values::Time(values) => Ok(values),
            other => Err(unexpected_type(other.data_type(), "time")),
        }
    }

    /// BINARY のカラムの値を、すべての値を連結したバイト列として取り出す。
    ///
    /// 値ごとの長さは [`ParquetFile::take_column_binary_lengths`] で取り出す。
    #[wasm_bindgen(js_name = takeColumnBinary)]
    pub fn take_column_binary(&mut self, index: usize) -> Result<Vec<u8>, JsError> {
        let column = self.take_column(index)?;
        let values = match column.values {
            Values::Binary(values) => values,
            other => return Err(unexpected_type(other.data_type(), "binary")),
        };
        let mut data = Vec::new();
        let mut lengths = Vec::with_capacity(values.len());
        for value in values {
            let length = u32::try_from(value.len())
                .map_err(|_| JsError::new("binary value is too large"))?;
            lengths.push(length);
            data.extend_from_slice(&value);
        }
        self.binary_lengths = Some((index, lengths));
        Ok(data)
    }

    /// BINARY のカラムの、値ごとの長さを取り出す。
    ///
    /// [`ParquetFile::take_column_binary`] の直後にだけ呼べる。
    #[wasm_bindgen(js_name = takeColumnBinaryLengths)]
    pub fn take_column_binary_lengths(&mut self, index: usize) -> Result<Vec<u32>, JsError> {
        match self.binary_lengths.take() {
            Some((stored_index, lengths)) if stored_index == index => Ok(lengths),
            Some((stored_index, lengths)) => {
                self.binary_lengths = Some((stored_index, lengths));
                Err(JsError::new(&format!(
                    "binary lengths are for a different column: expected={stored_index}, actual={index}"
                )))
            }
            None => Err(JsError::new(
                "binary lengths are not available: call takeColumnBinary first",
            )),
        }
    }

    /// VARIANT のカラムの値を、行ごとの JSON のテキストとして取り出す。
    #[wasm_bindgen(js_name = takeVariantJson)]
    pub fn take_variant_json(&mut self, index: usize) -> Result<Vec<String>, JsError> {
        let column = self.take_column(index)?;
        let values = match column.values {
            Values::Variant(values) => values,
            other => return Err(unexpected_type(other.data_type(), "variant")),
        };
        let mut texts = Vec::with_capacity(values.len());
        for value in values {
            let decoded =
                ake::parquet::variant::decode(value.metadata(), value.value()).map_err(js_error)?;
            texts.push(ake::parquet::variant::to_json(&decoded));
        }
        Ok(texts)
    }

    /// カラムの行ごとの有効フラグを、1 値 1 バイトの並びとして取り出す。
    ///
    /// NULL を許容しないカラムでは `undefined` を返す。値の取り出しより先に呼ぶ。
    #[wasm_bindgen(js_name = takeColumnValidity)]
    pub fn take_column_validity(&mut self, index: usize) -> Result<Option<Vec<u8>>, JsError> {
        let count = self.columns.len();
        let column = self
            .columns
            .get_mut(index)
            .ok_or_else(|| column_index_error(index, count))?
            .as_mut()
            .ok_or_else(|| column_taken_error(index))?;
        Ok(column
            .validity
            .take()
            .map(|validity| validity.into_iter().map(u8::from).collect()))
    }
}

impl ParquetFile {
    /// 読み出したカラムを 1 つ取り出す。取り出したカラムは再利用できない。
    fn take_column(&mut self, index: usize) -> Result<ProjectedColumn, JsError> {
        let count = self.columns.len();
        self.columns
            .get_mut(index)
            .ok_or_else(|| column_index_error(index, count))?
            .take()
            .ok_or_else(|| column_taken_error(index))
    }
}

/// カラムの位置が範囲外であることを表すエラーを作る。
fn column_index_error(index: usize, count: usize) -> JsError {
    JsError::new(&format!(
        "column index is out of range: index={index}, count={count}"
    ))
}

/// カラムの値を既に取り出していることを表すエラーを作る。
fn column_taken_error(index: usize) -> JsError {
    JsError::new(&format!("column values are already taken: index={index}"))
}

/// カラムの型が期待と違うことを表すエラーを作る。
fn unexpected_type(data_type: DataType, expected: &str) -> JsError {
    JsError::new(&format!(
        "unexpected column type: expected={expected}, actual={data_type:?}"
    ))
}

/// JavaScript の数値を、0 以上のプラットフォームの上限内の整数にする。
fn to_limit(value: f64, name: &str) -> Result<usize, JsError> {
    if !value.is_finite() || value < 0.0 || value.fract() != 0.0 || value > usize::MAX as f64 {
        return Err(JsError::new(&format!(
            "invalid {name}: expected a non-negative integer within the platform limit, actual={value}"
        )));
    }
    Ok(value as usize)
}

/// Footer のメタデータを JSON にする。
fn footer_json(info: &FooterInfo) -> String {
    let statistics = info.column_statistics();
    nojson::json(|f| {
        f.object(|o| {
            o.member("numRows", info.num_rows().to_string())?;
            o.member("numRowGroups", info.num_row_groups())?;
            o.member(
                "rowGroupRows",
                nojson::array(|a| {
                    for rows in info.row_group_rows() {
                        a.element(rows.to_string())?;
                    }
                    Ok(())
                }),
            )?;
            o.member("footerBytes", info.footer_bytes())?;
            o.member(
                "rowGroupOffsets",
                nojson::array(|a| {
                    for offset in info.row_group_offsets() {
                        a.element(offset.to_string())?;
                    }
                    Ok(())
                }),
            )?;
            o.member(
                "columns",
                nojson::array(|a| {
                    for field in info.schema().fields() {
                        a.element(nojson::object(|o| {
                            o.member("name", field.name())?;
                            if let Some(id) = field.field_id() {
                                o.member("fieldId", id)?;
                            }
                            o.member("type", data_type_name(field.data_type()))?;
                            o.member("nullable", field.is_nullable())?;
                            if let Some(shredding) = field.variant_shredding() {
                                // 復旧時に、保存済みの JSON テーブルの Shredding の構成が
                                // 登録しようとしているスキーマと一致するかを確かめる
                                o.member(
                                    "shredding",
                                    nojson::array(|a| {
                                        for shredded in shredding.fields() {
                                            a.element(nojson::object(|o| {
                                                o.member("name", shredded.name())?;
                                                o.member(
                                                    "type",
                                                    data_type_name(shredded.data_type()),
                                                )?;
                                                Ok(())
                                            }))?;
                                        }
                                        Ok(())
                                    }),
                                )?;
                            }
                            // フラットなカラムには統計情報がある。Variant のカラムにはない
                            if let Some(column) = statistics.iter().find(|column| {
                                column.path().len() == 1 && column.path()[0] == field.name()
                            }) {
                                o.member("compressedBytes", column.compressed_size().to_string())?;
                                o.member("numValues", column.num_values().to_string())?;
                                o.member("nullCount", column.null_count())?;
                                o.member("minValue", column.min_value().map(hex_encode))?;
                                o.member("maxValue", column.max_value().map(hex_encode))?;
                            }
                            Ok(())
                        }))?;
                    }
                    Ok(())
                }),
            )
        })
    })
    .to_string()
}

/// バイト列を、小文字の 16 進数の文字列にする
fn hex_encode(bytes: &[u8]) -> String {
    use core::fmt::Write;
    let mut output = String::new();
    for byte in bytes {
        write!(output, "{byte:02x}").expect("never fails: writing to a String");
    }
    output
}

/// データ型の名前を返す。
fn data_type_name(data_type: DataType) -> &'static str {
    match data_type {
        DataType::Boolean => "boolean",
        DataType::Int32 => "int32",
        DataType::Int64 => "int64",
        DataType::Float32 => "float32",
        DataType::Float64 => "float64",
        DataType::Binary => "binary",
        DataType::String => "string",
        DataType::Timestamp => "timestamp",
        DataType::Date => "date",
        DataType::Time => "time",
        DataType::Variant => "variant",
    }
}
