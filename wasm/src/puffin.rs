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
    // 長さ (4 バイト)、Magic (4 バイト)、CRC-32 (4 バイト) が最低限必要
    if blob.len() < 12 {
        return Err(JsError::new("deletion vector is too short"));
    }
    let length = u32::from_be_bytes(blob[..4].try_into().expect("never fails: 4 bytes"));
    if usize::try_from(length)
        .ok()
        .and_then(|length| length.checked_add(8))
        != Some(blob.len())
    {
        return Err(JsError::new(
            "deletion vector length does not match the blob",
        ));
    }
    const MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];
    if blob[4..8] != MAGIC {
        return Err(JsError::new("deletion vector magic does not match"));
    }
    // CRC-32 は、Magic と Roaring bitmap の全体を対象にする
    let body_end = blob.len() - 4;
    let expected = u32::from_be_bytes(
        blob[body_end..]
            .try_into()
            .expect("never fails: the last 4 bytes"),
    );
    let actual = shiguredo_s3_crc::crc32(&blob[4..body_end]);
    if actual != expected {
        return Err(JsError::new(&format!(
            "deletion vector checksum does not match: expected={expected:08x}, actual={actual:08x}"
        )));
    }
    Ok(())
}
