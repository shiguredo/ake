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
/// {"numRows":"6","numRowGroups":3,"rowGroupRows":["2","2","2"],"footerBytes":123,"columns":[{"name":"value","type":"int64","nullable":false}]}
/// ```
///
/// `numRows` は 64 bit 整数を正確に表すため、10 進数の文字列にする。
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
    let mut output = String::new();
    output.push_str("{\"numRows\":\"");
    output.push_str(&info.num_rows().to_string());
    output.push_str("\",\"numRowGroups\":");
    output.push_str(&info.num_row_groups().to_string());
    output.push_str(",\"rowGroupRows\":[");
    for (index, rows) in info.row_group_rows().iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        output.push('"');
        output.push_str(&rows.to_string());
        output.push('"');
    }
    output.push_str("],\"footerBytes\":");
    output.push_str(&info.footer_bytes().to_string());
    output.push_str(",\"columns\":[");
    let statistics = info.column_statistics();
    for (index, field) in info.schema().fields().iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        output.push_str("{\"name\":\"");
        output.push_str(&json_escape(field.name()));
        output.push_str("\",\"type\":\"");
        output.push_str(data_type_name(field.data_type()));
        output.push_str("\",\"nullable\":");
        output.push_str(if field.is_nullable() { "true" } else { "false" });
        // フラットなカラムには統計情報がある。Variant のカラムにはない
        if let Some(column) = statistics
            .iter()
            .find(|column| column.path().len() == 1 && column.path()[0] == field.name())
        {
            output.push_str(",\"compressedBytes\":\"");
            output.push_str(&column.compressed_size().to_string());
            output.push_str("\",\"numValues\":\"");
            output.push_str(&column.num_values().to_string());
            output.push_str("\",\"nullCount\":");
            match column.null_count() {
                Some(count) => output.push_str(&count.to_string()),
                None => output.push_str("null"),
            }
            output.push_str(",\"minValue\":");
            match column.min_value() {
                Some(value) => {
                    output.push('"');
                    output.push_str(&hex_encode(value));
                    output.push('"');
                }
                None => output.push_str("null"),
            }
            output.push_str(",\"maxValue\":");
            match column.max_value() {
                Some(value) => {
                    output.push('"');
                    output.push_str(&hex_encode(value));
                    output.push('"');
                }
                None => output.push_str("null"),
            }
        }
        output.push('}');
    }
    output.push_str("]}");
    output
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

/// JSON の文字列の中で特別な意味を持つ文字をエスケープする。
fn json_escape(value: &str) -> String {
    let mut output = String::new();
    for character in value.chars() {
        match character {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            character if character <= '\u{1F}' => {
                use core::fmt::Write;
                write!(output, "\\u{:04x}", character as u32)
                    .expect("never fails: writing to a String");
            }
            character => output.push(character),
        }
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
        DataType::Variant => "variant",
    }
}

#[cfg(test)]
mod tests {
    use super::json_escape;

    /// JSON の文字列として特別な意味を持つ文字を、正しくエスケープする。
    #[test]
    fn json_escape_handles_special_characters() {
        assert_eq!(
            json_escape("a\"b\\c\n\t\r\u{0001}あ"),
            "a\\\"b\\\\c\\n\\t\\r\\u0001あ"
        );
    }
}
