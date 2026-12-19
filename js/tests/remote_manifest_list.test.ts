// Iceberg の manifest list を読み、リモートの manifest を引き継ぐ情報を作れることを確かめる。
//
// 実際のエンジンと buildIcebergFromFields が書いた manifest list を入力にする。
// モックは使わず、Ake が生成した Avro の Object Container File をそのまま読む。

import { assert, test } from "vite-plus/test";

import { readManifestList } from "../src/remote/manifest_list.ts";
import { buildTwoPartitionRecord } from "./helpers/iceberg_records.ts";

/** Avro の long を ZigZag 可変長整数にする */
function avroLong(value: bigint): number[] {
  let encoded = (value << 1n) ^ (value >> 63n);
  const bytes: number[] = [];
  while (encoded >= 0x80n) {
    bytes.push(Number(encoded & 127n) | 0x80);
    encoded >>= 7n;
  }
  bytes.push(Number(encoded));
  return bytes;
}

/** Avro の int を ZigZag 可変長整数にする */
function avroInt(value: number): number[] {
  return avroLong(BigInt(value));
}

/** Avro の string をバイト列にする */
function avroString(value: string): number[] {
  const bytes = new TextEncoder().encode(value);
  return [...avroLong(BigInt(bytes.length)), ...bytes];
}

/** Avro の bytes をバイト列にする */
function avroBytes(value: Uint8Array): number[] {
  return [...avroLong(BigInt(value.length)), ...value];
}

/** Avro の map<string, bytes> を書く */
function avroBytesMap(entries: readonly (readonly [string, Uint8Array])[]): number[] {
  const bytes: number[] = [...avroLong(BigInt(entries.length))];
  for (const [key, value] of entries) {
    bytes.push(...avroString(key), ...avroBytes(value));
  }
  bytes.push(...avroLong(0n));
  return bytes;
}

/** 圧縮指定に従って Avro のブロックを圧縮する */
async function compressBlock(block: Uint8Array, codec: string): Promise<Uint8Array> {
  if (codec === "null") {
    return block;
  }
  const copy = new Uint8Array(block.byteLength);
  copy.set(block);
  const stream = new Blob([copy])
    .stream()
    .pipeThrough(new CompressionStream(codec === "deflate" ? "deflate-raw" : "gzip"));
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

/** テスト用の manifest list を、指定したフィールド名と codec で組み立てる */
async function manifestListFixture(options: {
  readonly countNames: {
    readonly added: string;
    readonly existing: string;
    readonly deleted: string;
  };
  readonly codec: "null" | "deflate";
  readonly keyMetadata?: Uint8Array;
}): Promise<Uint8Array> {
  const { countNames, codec, keyMetadata } = options;
  const schema = {
    type: "record",
    name: "manifest_file",
    fields: [
      { name: "manifest_path", type: "string" },
      { name: "manifest_length", type: "long" },
      { name: "partition_spec_id", type: "int" },
      { name: "content", type: "int" },
      { name: "sequence_number", type: "long" },
      { name: "min_sequence_number", type: "long" },
      { name: "added_snapshot_id", type: "long" },
      { name: countNames.added, type: "int" },
      { name: countNames.existing, type: "int" },
      { name: countNames.deleted, type: "int" },
      { name: "added_rows_count", type: "long" },
      { name: "existing_rows_count", type: "long" },
      { name: "deleted_rows_count", type: "long" },
      {
        name: "partitions",
        type: [
          "null",
          {
            type: "array",
            items: {
              type: "record",
              name: "r508",
              fields: [
                { name: "contains_null", type: "boolean" },
                { name: "contains_nan", type: ["null", "boolean"] },
                { name: "lower_bound", type: ["null", "bytes"] },
                { name: "upper_bound", type: ["null", "bytes"] },
              ],
            },
          },
        ],
      },
      { name: "key_metadata", type: ["null", "bytes"] },
      { name: "first_row_id", type: ["null", "long"] },
    ],
  };
  const record: number[] = [
    ...avroString("s3://warehouse/test/tables/events/metadata/m1.avro"),
    ...avroLong(123n),
    ...avroInt(0),
    ...avroInt(0),
    ...avroLong(1n),
    ...avroLong(1n),
    ...avroLong(1n),
    ...avroInt(2),
    ...avroInt(1),
    ...avroInt(0),
    ...avroLong(5n),
    ...avroLong(3n),
    ...avroLong(1n),
    // partitions は null
    ...avroLong(0n),
    ...(keyMetadata === undefined ? avroLong(0n) : [...avroLong(1n), ...avroBytes(keyMetadata)]),
    // first_row_id は null
    ...avroLong(0n),
  ];
  const block = await compressBlock(new Uint8Array(record), codec);
  const sync = new Uint8Array(16).fill(0x33);
  const schemaBytes = new TextEncoder().encode(JSON.stringify(schema));
  const codecBytes = new TextEncoder().encode(codec);
  return new Uint8Array([
    79,
    0x62,
    106,
    0x01,
    ...avroBytesMap([
      ["avro.schema", schemaBytes],
      ["avro.codec", codecBytes],
    ]),
    ...sync,
    ...avroLong(1n),
    ...avroLong(BigInt(block.length)),
    ...block,
    ...sync,
  ]);
}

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

test("v2/v3 の標準名と旧名のどちらの件数フィールドも読める", async () => {
  for (const countNames of [
    {
      added: "added_files_count",
      existing: "existing_files_count",
      deleted: "deleted_files_count",
    },
    {
      added: "added_data_files_count",
      existing: "existing_data_files_count",
      deleted: "deleted_data_files_count",
    },
  ]) {
    const entries = await readManifestList(
      await manifestListFixture({ countNames, codec: "null" }),
    );
    const [entry] = entries;
    assert.ok(entry !== undefined);
    assert.equal(entry.addedDataFiles, 2);
    assert.equal(entry.existingDataFiles, 1);
    assert.equal(entry.deletedDataFiles, 0);
  }
});

test("deflate で圧縮された manifest list を読める", async () => {
  const entries = await readManifestList(
    await manifestListFixture({
      countNames: {
        added: "added_files_count",
        existing: "existing_files_count",
        deleted: "deleted_files_count",
      },
      codec: "deflate",
    }),
  );
  assert.equal(entries.length, 1);
  assert.equal(entries[0]?.addedRows, "5");
});

test("暗号化された manifest list を拒否する", async () => {
  const rejection = await readManifestList(
    await manifestListFixture({
      countNames: {
        added: "added_files_count",
        existing: "existing_files_count",
        deleted: "deleted_files_count",
      },
      codec: "null",
      keyMetadata: new Uint8Array([1, 2, 3]),
    }),
  ).catch((error: unknown) => error);
  assert.instanceOf(rejection, Error);
  assert.match(rejection.message, /encrypted manifest lists are not supported/u);
});

test("Avro の Object Container File ではない入力を拒否する", async () => {
  const rejection = await readManifestList(new Uint8Array([0, 1, 2, 3])).catch(
    (error: unknown) => error,
  );
  assert.instanceOf(rejection, Error);
  assert.match(rejection.message, /invalid avro object container file magic/u);
});
