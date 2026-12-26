//! Puffin ファイルと Iceberg v3 の削除ベクターを JavaScript へ公開する。

use ake::puffin::{PuffinBlob, write_deletion_vector, write_puffin};
use nojson::{JsonParseError, RawJson, RawJsonValue};
use std::collections::BTreeMap;
use wasm_bindgen::JsError;
use wasm_bindgen::prelude::wasm_bindgen;

/// 削除ベクターを 1 つ含む Puffin ファイルを組み立てる。
///
/// `request` は、データファイルごとの削除位置を持つ JSON 配列である。
///
/// ```json
/// [
///   {
///     "referencedDataFile": "opfs://ake/tables/events/data/000000.parquet",
///     "positions": ["0", "5", "9"]
///   }
/// ]
/// ```
///
/// 位置は 10 進文字列で受け取り、64 bit 整数として読む。返すバイト列には、
/// データファイルごとに `deletion-vector-v1` の Blob が入る。
#[wasm_bindgen(js_name = buildDeletionVectors)]
pub fn build_deletion_vectors(request: &str) -> Result<Vec<u8>, JsError> {
    let json = RawJson::parse(request).map_err(|error| JsError::new(&error.to_string()))?;
    let entries: Vec<RawJsonValue<'_, '_>> = json
        .value()
        .try_into()
        .map_err(|error: JsonParseError| JsError::new(&error.to_string()))?;
    let mut blobs = Vec::with_capacity(entries.len());
    for entry in entries {
        let referenced_data_file: String = entry
            .to_member("referencedDataFile")
            .map_err(|error| JsError::new(&error.to_string()))?
            .required()
            .map_err(|error| JsError::new(&error.to_string()))?
            .try_into()
            .map_err(|error: JsonParseError| JsError::new(&error.to_string()))?;
        let positions: Vec<String> = entry
            .to_member("positions")
            .map_err(|error| JsError::new(&error.to_string()))?
            .required()
            .map_err(|error| JsError::new(&error.to_string()))?
            .try_into()
            .map_err(|error: JsonParseError| JsError::new(&error.to_string()))?;
        let positions: Vec<u64> = positions
            .iter()
            .map(|position| {
                position
                    .parse::<u64>()
                    .map_err(|_| JsError::new("invalid deletion vector position"))
            })
            .collect::<Result<_, _>>()?;
        let mut positions = positions;
        positions.sort_unstable();
        positions.dedup();
        let data = write_deletion_vector(&positions)
            .ok_or_else(|| JsError::new("deletion vector must not be empty"))?;
        let mut properties = BTreeMap::new();
        properties.insert(String::from("referenced-data-file"), referenced_data_file);
        properties.insert(String::from("cardinality"), positions.len().to_string());
        blobs.push(PuffinBlob {
            blob_type: String::from("deletion-vector-v1"),
            fields: Vec::new(),
            properties,
            data,
        });
    }
    Ok(write_puffin(&blobs))
}

/// 削除ベクターの Blob を検証する。
///
/// 長さ、Magic、CRC-32 を確かめる。壊れている場合はエラーを返す。
#[wasm_bindgen(js_name = verifyDeletionVector)]
pub fn verify_deletion_vector(blob: &[u8]) -> Result<(), JsError> {
    ake::puffin::verify_deletion_vector(blob).map_err(|error| JsError::new(&error))
}

/// 削除ベクターの Blob を読み、削除する行の位置を返す。
///
/// 長さ、Magic、CRC-32 を検証し、壊れている場合はエラーを返す。返す位置は昇順である。
#[wasm_bindgen(js_name = decodeDeletionVector)]
pub fn decode_deletion_vector(blob: &[u8]) -> Result<Vec<u64>, JsError> {
    ake::puffin::decode_deletion_vector(blob).map_err(|error| JsError::new(&error))
}
