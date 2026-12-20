// Iceberg の manifest list を読み、リモートの manifest を引き継ぐ情報を作れることを確かめる。
//
// 実際のエンジンと buildIcebergFromFields が書いた manifest list を入力にする。
// モックは使わず、Ake が生成した Avro の Object Container File をそのまま読む。

// oxlint-disable unicorn/no-null -- Avro の null 値を表現するため

import { assert, test } from "vite-plus/test";

import { tableShapeOf } from "../src/remote/field_ids.ts";
import type { TableShape } from "../src/remote/field_ids.ts";
import { parseTableMetadataBytes } from "../src/remote/iceberg_rest_types.ts";
import { readManifestList } from "../src/remote/manifest_list.ts";
import type { RemoteManifestListEntry } from "../src/remote/manifest_list.ts";
import { partitionSummaryKindsOf } from "../src/remote/push.ts";
import { at, buildTwoPartitionRecord, errorMessageOf } from "./helpers/iceberg_records.ts";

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
function partitionBytesOf(
  summaries:
    | readonly {
        readonly containsNull: boolean;
        readonly lower?: Uint8Array;
        readonly upper?: Uint8Array;
      }[]
    | undefined,
): number[] {
  const bytes: number[] = [];
  if (summaries === undefined) {
    bytes.push(...avroLong(0n));
    return bytes;
  }
  bytes.push(...avroLong(1n), ...avroLong(BigInt(summaries.length)));
  for (const summary of summaries) {
    bytes.push(
      ...avroLong(summary.containsNull ? 1n : 0n),
      ...avroLong(0n),
      ...(summary.lower === undefined
        ? avroLong(0n)
        : [...avroLong(1n), ...avroBytes(summary.lower)]),
      ...(summary.upper === undefined
        ? avroLong(0n)
        : [...avroLong(1n), ...avroBytes(summary.upper)]),
    );
  }
  bytes.push(...avroLong(0n));
  return bytes;
}

/** manifest list のエントリーに書く値。省略した項目は正常な値にする */
interface ManifestListEntryValues {
  readonly content?: number;
  readonly partitionSpecId?: number;
  readonly manifestLength?: bigint;
  readonly sequenceNumber?: bigint;
  readonly minSequenceNumber?: bigint;
  readonly addedSnapshotId?: bigint;
  readonly addedFiles?: number;
  readonly existingFiles?: number;
  readonly deletedFiles?: number;
  readonly addedRows?: bigint;
  readonly existingRows?: bigint;
  readonly deletedRows?: bigint;
  readonly firstRowId?: bigint | null;
}

async function manifestListFixture(options: {
  readonly countNames: {
    readonly added: string;
    readonly existing: string;
    readonly deleted: string;
  };
  readonly codec: "null" | "deflate";
  readonly keyMetadata?: Uint8Array;
  readonly manifestPath?: string;
  readonly partitionSummaries?: readonly {
    readonly containsNull: boolean;
    readonly lower?: Uint8Array;
    readonly upper?: Uint8Array;
  }[];
  readonly entry?: ManifestListEntryValues;
}): Promise<Uint8Array> {
  const { countNames, codec, keyMetadata, manifestPath, partitionSummaries, entry } = options;
  const values = entry ?? {};
  const firstRowId = values.firstRowId === undefined ? null : values.firstRowId;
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
    ...avroString(manifestPath ?? "s3://warehouse/test/tables/events/metadata/m1.avro"),
    ...avroLong(values.manifestLength ?? 123n),
    ...avroInt(values.partitionSpecId ?? 0),
    ...avroInt(values.content ?? 0),
    ...avroLong(values.sequenceNumber ?? 1n),
    ...avroLong(values.minSequenceNumber ?? 1n),
    ...avroLong(values.addedSnapshotId ?? 1n),
    ...avroInt(values.addedFiles ?? 2),
    ...avroInt(values.existingFiles ?? 1),
    ...avroInt(values.deletedFiles ?? 0),
    ...avroLong(values.addedRows ?? 5n),
    ...avroLong(values.existingRows ?? 3n),
    ...avroLong(values.deletedRows ?? 1n),
    ...partitionBytesOf(partitionSummaries),
    ...(keyMetadata === undefined ? avroLong(0n) : [...avroLong(1n), ...avroBytes(keyMetadata)]),
    ...(firstRowId === null ? avroLong(0n) : [...avroLong(1n), ...avroLong(firstRowId)]),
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

/** 正常な manifest list に、指定したエントリーの値だけを入れて読む */
async function readFixtureEntry(
  entry: ManifestListEntryValues,
  manifestPath?: string,
): Promise<readonly RemoteManifestListEntry[]> {
  return readManifestList(
    await manifestListFixture({
      countNames: {
        added: "added_files_count",
        existing: "existing_files_count",
        deleted: "deleted_files_count",
      },
      codec: "null",
      entry,
      ...(manifestPath === undefined ? {} : { manifestPath }),
    }),
  );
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

test("partition 要約の境界を値の型に応じて読める", async () => {
  const lower = new Uint8Array(8);
  const upper = new Uint8Array(8);
  new DataView(lower.buffer).setBigInt64(0, -3n, true);
  new DataView(upper.buffer).setBigInt64(0, 7n, true);
  const entries = await readManifestList(
    await manifestListFixture({
      countNames: {
        added: "added_files_count",
        existing: "existing_files_count",
        deleted: "deleted_files_count",
      },
      codec: "null",
      partitionSummaries: [{ containsNull: true, lower, upper }],
    }),
    { partitionKinds: ["long"] },
  );
  assert.deepEqual(entries[0]?.partitionSummaries, [
    { containsNull: true, kind: "long", minimum: "-3", maximum: "7" },
  ]);
});

test("Ake が書いた partition 要約を、spec の型に合わせて保持できる", async () => {
  const record = await buildTwoPartitionRecord();
  const metadata = parseTableMetadataBytes(record.metadataBytes);
  const shape = tableShapeOf(metadata);
  const entries = await readManifestList(record.manifestListBytes, {
    partitionKinds: partitionSummaryKindsOf(shape),
  });
  const [entry] = entries;
  assert.ok(entry !== undefined);
  assert.equal(entry.partitionSummaries.length, shape.partition.length);
  assert.ok(entry.partitionSummaries.every((summary) => summary.kind !== undefined));
});

test("int と string の partition 要約と、境界を持たない要約を読める", async () => {
  const intLower = new Uint8Array(4);
  const intUpper = new Uint8Array(4);
  new DataView(intLower.buffer).setInt32(0, -2, true);
  new DataView(intUpper.buffer).setInt32(0, 9, true);
  const stringLower = new TextEncoder().encode("a");
  const stringUpper = new TextEncoder().encode("z");
  const entries = await readManifestList(
    await manifestListFixture({
      countNames: {
        added: "added_files_count",
        existing: "existing_files_count",
        deleted: "deleted_files_count",
      },
      codec: "null",
      partitionSummaries: [
        { containsNull: false, lower: intLower, upper: intUpper },
        { containsNull: true, lower: stringLower, upper: stringUpper },
      ],
    }),
    { partitionKinds: ["int", "string"] },
  );
  assert.deepEqual(entries[0]?.partitionSummaries, [
    { containsNull: false, kind: "int", minimum: "-2", maximum: "9" },
    { containsNull: true, kind: "string", minimum: "a", maximum: "z" },
  ]);
  const withoutBounds = await readManifestList(
    await manifestListFixture({
      countNames: {
        added: "added_files_count",
        existing: "existing_files_count",
        deleted: "deleted_files_count",
      },
      codec: "null",
      partitionSummaries: [{ containsNull: true }],
    }),
    { partitionKinds: ["void"] },
  );
  assert.deepEqual(withoutBounds[0]?.partitionSummaries, [{ containsNull: true }]);
});

test("Avro の文字列と文字列パーティション境界の先頭の U+FEFF を保持する", async () => {
  // U+FEFF は UTF-8 で EF BB BF の 3 バイトになる。Avro の string と string パーティションの
  // 境界は任意の文字列を運ぶため、復号で先頭の U+FEFF を除去してはならない。
  const manifestPath = "\uFEFFs3://warehouse/test/tables/events/metadata/m1.avro";
  const lower = new TextEncoder().encode("\uFEFFa");
  const upper = new TextEncoder().encode("\uFEFFz");
  const entries = await readManifestList(
    await manifestListFixture({
      countNames: {
        added: "added_files_count",
        existing: "existing_files_count",
        deleted: "deleted_files_count",
      },
      codec: "null",
      manifestPath,
      partitionSummaries: [{ containsNull: false, lower, upper }],
    }),
    { partitionKinds: ["string"] },
  );
  const [entry] = entries;
  assert.ok(entry !== undefined);
  assert.equal(entry.manifestPath, manifestPath);
  assert.deepEqual(entry.partitionSummaries, [
    { containsNull: false, kind: "string", minimum: "\uFEFFa", maximum: "\uFEFFz" },
  ]);
});

test("partition 要約の個数が spec と合わない場合は拒否する", async () => {
  const rejection = await readManifestList(
    await manifestListFixture({
      countNames: {
        added: "added_files_count",
        existing: "existing_files_count",
        deleted: "deleted_files_count",
      },
      codec: "null",
      partitionSummaries: [{ containsNull: true }],
    }),
    { partitionKinds: ["long", "string"] },
  ).catch((error: unknown) => error);
  assert.instanceOf(rejection, Error);
  assert.match(rejection.message, /partition summary count/u);
});

test("片側だけの境界は境界を保持せず、contains_null だけを残す", async () => {
  const lower = new Uint8Array(8);
  new DataView(lower.buffer).setBigInt64(0, 5n, true);
  const entries = await readManifestList(
    await manifestListFixture({
      countNames: {
        added: "added_files_count",
        existing: "existing_files_count",
        deleted: "deleted_files_count",
      },
      codec: "null",
      partitionSummaries: [{ containsNull: true, lower }],
    }),
    { partitionKinds: ["long"] },
  );
  assert.deepEqual(entries[0]?.partitionSummaries, [{ containsNull: true }]);
});

test("void の partition 要約に境界がある場合は拒否する", async () => {
  const lower = new Uint8Array(8);
  const upper = new Uint8Array(8);
  for (const summary of [
    { containsNull: true, lower },
    { containsNull: true, upper },
    { containsNull: true, lower, upper },
  ]) {
    const rejection = await readManifestList(
      await manifestListFixture({
        countNames: {
          added: "added_files_count",
          existing: "existing_files_count",
          deleted: "deleted_files_count",
        },
        codec: "null",
        partitionSummaries: [summary],
      }),
      { partitionKinds: ["void"] },
    ).catch((error: unknown) => error);
    assert.instanceOf(rejection, Error);
    assert.match(rejection.message, /void partition field must not have bounds/u);
  }
});

test("partition spec の transform とソース型から要約の値の型を決める", () => {
  const shape: TableShape = {
    tableUuid: "00000000-0000-0000-0000-000000000000",
    schema: {
      type: "struct",
      schemaId: 0,
      fields: [
        { id: 1, name: "id", required: false, type: "long" },
        { id: 2, name: "label", required: false, type: "string" },
        { id: 3, name: "_ake_partition_start", required: false, type: "timestamptz" },
      ],
    },
    partitionSpec: {
      specId: 0,
      fields: [
        { sourceId: 1, fieldId: 1000, name: "_ake_partition_1000", transform: "identity" },
        { sourceId: 2, fieldId: 1001, name: "_ake_partition_1001", transform: "identity" },
        { sourceId: 3, fieldId: 1002, name: "_ake_partition_1002", transform: "hour" },
        { sourceId: 1, fieldId: 1003, name: "_ake_partition_1003", transform: "bucket[4]" },
        { sourceId: 1, fieldId: 1004, name: "_ake_partition_1004", transform: "void" },
      ],
    },
    partition: [
      { column: "id", transform: "identity" },
      { column: "label", transform: "identity" },
      { transform: "hour" },
      { column: "id", transform: "bucket[4]" },
      { column: "id", transform: "void" },
    ],
    partitionColumnId: 3,
  };
  assert.deepEqual(partitionSummaryKindsOf(shape), ["long", "string", "int", "int", "void"]);
});

test("Avro の Object Container File ではない入力を拒否する", async () => {
  const rejection = await readManifestList(new Uint8Array([0, 1, 2, 3])).catch(
    (error: unknown) => error,
  );
  assert.instanceOf(rejection, Error);
  assert.match(rejection.message, /invalid avro object container file magic/u);
});

test("manifest list の content、partition spec、パス、長さ、sequence、snapshot ID の不正値を拒否する", async () => {
  // 各項目は Iceberg v3 の manifest list で満たすべき範囲を持つ。
  // 範囲外の値を読み取ると、後続の処理が誤った manifest を引き継ぐ。
  const cases: readonly {
    readonly description: string;
    readonly entry: ManifestListEntryValues;
    readonly manifestPath?: string;
    readonly expected: RegExp;
  }[] = [
    {
      description: "content が 2",
      entry: { content: 2 },
      expected: /invalid manifest list content/u,
    },
    {
      description: "content が -1",
      entry: { content: -1 },
      expected: /invalid manifest list content/u,
    },
    {
      description: "partition_spec_id が負",
      entry: { partitionSpecId: -1 },
      expected: /invalid manifest list partition_spec_id/u,
    },
    {
      description: "manifest_path が空",
      entry: {},
      manifestPath: "",
      expected: /invalid manifest list manifest_path/u,
    },
    {
      description: "manifest_length が負",
      entry: { manifestLength: -1n },
      expected: /invalid manifest list manifest_length/u,
    },
    {
      description: "sequence_number が 0",
      entry: { sequenceNumber: 0n },
      expected: /invalid manifest list sequence_number/u,
    },
    {
      description: "added_snapshot_id が 0",
      entry: { addedSnapshotId: 0n },
      expected: /invalid manifest list added_snapshot_id/u,
    },
  ];
  for (const { description, entry, manifestPath, expected } of cases) {
    const rejection = await readFixtureEntry(entry, manifestPath).catch((error: unknown) => error);
    assert.match(errorMessageOf(rejection), expected, description);
  }
});

test("manifest list のファイル数と行数の負の値を拒否する", async () => {
  const cases: readonly {
    readonly description: string;
    readonly entry: ManifestListEntryValues;
    readonly expected: RegExp;
  }[] = [
    {
      description: "added_data_files が負",
      entry: { addedFiles: -1 },
      expected: /invalid manifest list added_data_files/u,
    },
    {
      description: "existing_data_files が負",
      entry: { existingFiles: -1 },
      expected: /invalid manifest list existing_data_files/u,
    },
    {
      description: "deleted_data_files が負",
      entry: { deletedFiles: -1 },
      expected: /invalid manifest list deleted_data_files/u,
    },
    {
      description: "added_rows_count が負",
      entry: { addedRows: -1n },
      expected: /invalid manifest list added_rows_count/u,
    },
    {
      description: "existing_rows_count が負",
      entry: { existingRows: -1n },
      expected: /invalid manifest list existing_rows_count/u,
    },
    {
      description: "deleted_rows_count が負",
      entry: { deletedRows: -1n },
      expected: /invalid manifest list deleted_rows_count/u,
    },
  ];
  for (const { description, entry, expected } of cases) {
    const rejection = await readFixtureEntry(entry).catch((error: unknown) => error);
    assert.match(errorMessageOf(rejection), expected, description);
  }
});

test("manifest list の min_sequence_number と first_row_id の不正値を拒否し、削除 manifest の null を許す", async () => {
  const cases: readonly {
    readonly description: string;
    readonly entry: ManifestListEntryValues;
    readonly expected: RegExp;
  }[] = [
    {
      description: "min_sequence_number が負",
      entry: { minSequenceNumber: -1n },
      expected: /invalid manifest list min_sequence_number/u,
    },
    {
      description: "min_sequence_number が sequence_number より大きい",
      entry: { sequenceNumber: 2n, minSequenceNumber: 3n },
      expected: /invalid manifest list min_sequence_number/u,
    },
    {
      description: "first_row_id が負",
      entry: { firstRowId: -1n },
      expected: /invalid manifest list first_row_id/u,
    },
    {
      description: "削除 manifest の first_row_id が null ではない",
      entry: { content: 1, firstRowId: 0n },
      expected: /invalid manifest list first_row_id/u,
    },
  ];
  for (const { description, entry, expected } of cases) {
    const rejection = await readFixtureEntry(entry).catch((error: unknown) => error);
    assert.match(errorMessageOf(rejection), expected, description);
  }
  // データ manifest では 0 以上の first_row_id を、削除 manifest では null を読める
  const dataEntry = at(await readFixtureEntry({ firstRowId: 0n }), 0);
  assert.equal(dataEntry.firstRowId, "0");
  const deleteEntry = at(await readFixtureEntry({ content: 1 }), 0);
  assert.equal(deleteEntry.content, 1);
  assert.isUndefined(deleteEntry.firstRowId);
});
