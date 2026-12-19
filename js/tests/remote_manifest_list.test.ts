// Iceberg の manifest list を読み、リモートの manifest を引き継ぐ情報を作れることを確かめる。
//
// 実際のエンジンと buildIcebergFromFields が書いた manifest list を入力にする。
// モックは使わず、Ake が生成した Avro の Object Container File をそのまま読む。

import { assert, test } from "vite-plus/test";

import { readManifestList } from "../src/remote/manifest_list.ts";
import { buildTwoPartitionRecord } from "./helpers/iceberg_records.ts";

test("Ake が書いた manifest list から引き継ぎ用のエントリーを読める", async () => {
  const record = await buildTwoPartitionRecord(0n, "s3://warehouse/prefix");
  const entries = await readManifestList(record.manifestListBytes);
  assert.equal(entries.length, 1);
  const [entry] = entries;
  assert.ok(entry !== undefined);
  assert.equal(entry.content, 0);
  assert.equal(entry.partitionSpecId, 0);
  assert.match(entry.manifestPath, /^s3:\/\/warehouse\/prefix\/tables\/events\/metadata\//u);
  assert.equal(entry.addedDataFiles, 2);
  assert.equal(entry.existingDataFiles, 0);
  assert.equal(entry.deletedDataFiles, 0);
  assert.equal(entry.addedRows, "5");
  assert.equal(entry.existingRows, "0");
  assert.equal(entry.deletedRows, "0");
  assert.equal(entry.firstRowId, "0");
});

test("Avro の Object Container File ではない入力を拒否する", async () => {
  const rejection = await readManifestList(new Uint8Array([0, 1, 2, 3])).catch(
    (error: unknown) => error,
  );
  assert.instanceOf(rejection, Error);
  assert.match(rejection.message, /invalid avro object container file magic/u);
});
