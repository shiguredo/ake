// 実際に書き出した Parquet と metadata を使い、REST Catalog の採番に合わせる経路を通す。

import { assert, test } from "vite-plus/test";

import { buildIcebergTable } from "../src/api/index.ts";
import { readParquetColumns, readParquetFooter } from "../src/api/parquet.ts";
import { toIcebergCatalogRecord } from "../src/iceberg/catalog.ts";
import { buildIcebergFromFields } from "../src/iceberg/export.ts";
import {
  assertSameTableShape,
  remoteBindingOf,
  snapshotWithRemoteIds,
  tableShapeOf,
} from "../src/remote/field_ids.ts";
import {
  createTableRequestToJson,
  parseTableMetadataBytes as metadataOf,
} from "../src/remote/iceberg_rest_types.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import {
  at,
  buildTwoPartitionRecord,
  DIRECTORY,
  SCHEMA,
  snapshotOf,
  snapshotWithAddedColumn,
  startTestEngine,
  TABLE,
} from "./helpers/iceberg_records.ts";

test("再出力では Parquet が揃っていても対象版のカタログがなければ拒否する", async () => {
  const options = await snapshotWithAddedColumn();
  try {
    const rejection: unknown = await buildIcebergTable({
      ...options,
      snapshot: { ...options.snapshot, records: new Map() },
    }).catch((error: unknown) => error);
    assert.instanceOf(rejection, Error);
    assert.match(rejection.message, /missing snapshot catalog record/u);
  } finally {
    await options.snapshot.close();
  }
});

test("再出力では空のテーブルでもカタログと異なる型、必須性、未公開の末尾追加を拒否する", async () => {
  const record = await buildTwoPartitionRecord();
  const snapshot = { ...snapshotOf([], new MemoryStorage()), records: new Map([[TABLE, record]]) };
  try {
    for (const schema of [
      { id: "int64", label: "string" },
      { id: "int32", label: "string?" },
      { id: "int32", label: "string", extra: "boolean?" },
    ] as const) {
      const rejection: unknown = await buildIcebergTable({
        directory: DIRECTORY,
        table: TABLE,
        schema,
        snapshot,
      }).catch((error: unknown) => error);
      assert.instanceOf(rejection, Error);
      assert.match(rejection.message, /snapshot schema mismatch/u);
    }
  } finally {
    await snapshot.close();
  }
});

test("以前の統計とオフセットを再利用しても、カタログにある追加列の ID を保つ", async () => {
  const options = await snapshotWithAddedColumn();
  try {
    const original = await buildIcebergTable(options);
    const metadata = metadataOf(original.metadataBytes);
    assert.deepEqual(
      tableShapeOf(metadata).schema.fields.map((field) => field.id),
      [1, 3, 2],
    );
    const file = at(original.dataFiles, 0);
    const { statistics } = file;
    assert.isDefined(statistics);
    const rebuilt = await buildIcebergTable({
      ...options,
      previousFiles: new Map([[file.relativePath, { ...file, statistics }]]),
      nextRowId: metadata.nextRowId,
      version: 2,
    });
    const rebuiltShape = tableShapeOf(metadataOf(rebuilt.metadataBytes));
    assertSameTableShape(tableShapeOf(metadata), rebuiltShape);
    assert.deepEqual(at(rebuilt.dataFiles, 0).statistics, statistics);
  } finally {
    await options.snapshot.close();
  }
});

test("作成要求では元の ID を送り、採番し直された場合だけ Parquet と manifest を変換する", async () => {
  // 合成列とユーザー列を離れた ID で登録する。
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  const fields = [
    { name: "id", type: "int32", nullable: false, id: 7 },
    { name: "label", type: "string", nullable: false, id: 42 },
  ] as const;
  try {
    runner.createTable(TABLE, fields, "hour", 1_000_000);
    assert.equal(
      runner.append(
        TABLE,
        [
          { type: "int32", values: Int32Array.of(123) },
          { type: "string", values: ["one"] },
        ],
        0,
      ),
      "ok",
    );
    await runner.commit();
    const snapshot = snapshotOf(runner.segments(), storage);
    const original = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      fields,
      snapshot,
      partitionColumnId: 1_000_000,
    });
    const local = tableShapeOf(metadataOf(original.metadataBytes));
    // 公開 API に渡すスキーマには ID がない。ファイルの有無にかかわらず、対象版の
    // カタログだけから元のテーブルの ID を引き継ぐ。
    const records = new Map([[TABLE, toIcebergCatalogRecord(original)]]);
    const options = { directory: DIRECTORY, table: TABLE, schema: SCHEMA };
    const empty = { ...snapshot, records, segments: [] };
    const restoredEmpty = await buildIcebergTable({ ...options, snapshot: empty });
    assertSameTableShape(local, tableShapeOf(metadataOf(restoredEmpty.metadataBytes)));
    const rebuilt = await buildIcebergTable({ ...options, snapshot: { ...snapshot, records } });
    assertSameTableShape(local, tableShapeOf(metadataOf(rebuilt.metadataBytes)));
    assert.deepEqual(
      at(rebuilt.dataFiles, 0).statistics?.valueCounts,
      new Map([
        [7, 1n],
        [42, 1n],
      ]),
    );
    // データに付いた ID を変えずに、スキーマだけを書き換えることはできない。
    const rejection: unknown = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      fields,
      snapshot,
      partitionColumnId: 3,
    }).catch((error: unknown) => error);
    assert.instanceOf(rejection, Error);
    assert.match(rejection.message, /field id/u);
    const request = createTableRequestToJson({
      name: TABLE,
      schema: local.schema,
      partitionSpec: local.partitionSpec,
    });
    assert.deepInclude(request["schema"], {
      fields: [
        { name: "id", id: 7, type: "int", required: true },
        { name: "label", id: 42, type: "string", required: true },
        { name: "_ake_partition_start", id: 1_000_000, type: "timestamptz", required: false },
      ],
    });
    assert.deepEqual(request["partition-spec"], {
      "spec-id": 0,
      fields: [
        {
          "source-id": 1_000_000,
          "field-id": 1000,
          name: "_ake_partition_1000",
          transform: "hour",
        },
      ],
    });
    assert.equal(
      await snapshotWithRemoteIds(snapshot, remoteBindingOf(local, local).fieldIdMapping),
      snapshot,
    );

    // カタログが列を 1 から、partition field を独立して 1500 から採番した定義を使う。
    const target = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      fields: [
        { name: "id", type: "int32", nullable: false, id: 1 },
        { name: "label", type: "string", nullable: false, id: 2 },
      ],
      partitionColumnId: 3,
      partitionFieldIds: [1500],
      snapshot: snapshotOf([], storage),
    });
    const remote = tableShapeOf(metadataOf(target.metadataBytes));
    const binding = remoteBindingOf(local, remote);
    const translated = await snapshotWithRemoteIds(snapshot, binding.fieldIdMapping);
    const pushed = await buildIcebergFromFields({
      directory: DIRECTORY,
      table: TABLE,
      snapshot: translated,
      fields: binding.fields,
      partition: remote.partition,
      partitionColumnId: binding.partitionColumnId,
      partitionFieldIds: binding.partitionFieldIds,
    });
    assertSameTableShape(remote, tableShapeOf(metadataOf(pushed.metadataBytes)));
    const before = at(original.dataFiles, 0);
    const after = at(pushed.dataFiles, 0);
    const footer = await readParquetFooter(after.file);
    assert.deepEqual(
      footer.columns.map((column) => column.fieldId),
      [1, 2, 3],
    );
    assert.isBelow(after.file.size, before.file.size, "小さな ID で可変長整数が短くなる");
    assert.equal(after.sizeInBytes, BigInt(after.file.size));
    assert.deepEqual(after.splitOffsets, before.splitOffsets);
    assert.deepEqual(
      after.statistics?.valueCounts,
      new Map([
        [1, 1n],
        [2, 1n],
      ]),
    );
    assert.deepEqual(await readParquetColumns(after.file), await readParquetColumns(before.file));
    // 列 ID が本当に書き換わっていれば、逆方向も成功して元のファイルと完全一致する。
    const restored = await snapshotWithRemoteIds(
      translated,
      remoteBindingOf(remote, local).fieldIdMapping,
    );
    const restoredFile = await restored.getFile(at(restored.segments, 0));
    assert.deepEqual(
      new Uint8Array(await restoredFile.arrayBuffer()),
      new Uint8Array(await before.file.arrayBuffer()),
    );
  } finally {
    await runner.close();
  }
});

test("列 ID と partition field ID は別々に照合し、不正な ID や対応関係を拒否する", async () => {
  const record = await buildTwoPartitionRecord();
  const metadata = metadataOf(record.metadataBytes);
  const local = tableShapeOf(metadata);
  const spec = local.partitionSpec;
  const partition = at(spec.fields, 0);
  const [id, label, start] = local.schema.fields;
  assert.isDefined(id);
  assert.isDefined(label);
  assert.isDefined(start);
  const remote = {
    ...metadata,
    schemas: [
      {
        ...local.schema,
        fields: [
          { ...id, id: 1500 },
          { ...label, id: 70 },
          { ...start, id: 8 },
        ],
      },
    ],
    partitionSpecs: [
      {
        ...spec,
        fields: [{ ...partition, sourceId: 8, fieldId: 1500, name: "_ake_partition_1500" }],
      },
    ],
  };
  const binding = remoteBindingOf(local, tableShapeOf(remote));
  // 現行スキーマが一意に決まらない場合は先頭の ID を採用しない。
  assert.throws(() => {
    tableShapeOf({ ...metadata, schemas: [local.schema, ...remote.schemas] });
  }, /current schema/u);
  // ID 以外が同じでも、変換前の定義をリモートへ送ることはできない。
  assert.throws(() => {
    assertSameTableShape(tableShapeOf(remote), local);
  }, /field ids differ/u);
  assert.deepEqual(binding.partitionFieldIds, [1500]);
  assert.equal(binding.partitionColumnId, 8);
  assert.deepEqual(
    binding.fieldIdMapping,
    new Map([
      [1, 1500],
      [2, 70],
      [3, 8],
    ]),
  );
  for (const invalid of [0, -1, label.id, 2_147_483_448]) {
    const schema = { ...local.schema, fields: [{ ...id, id: invalid }, label, start] };
    assert.throws(() => {
      tableShapeOf({ ...metadata, schemas: [schema] });
    }, /invalid field id/u);
  }
  // spec の参照先も、単にローカルの ID と比較せずリモート側に対応する列か確認する。
  for (const invalid of [{ sourceId: id.id }, { transform: "day" }, { name: "partition" }]) {
    const partitionSpecs = [{ ...spec, fields: [{ ...partition, ...invalid }] }];
    assert.throws(() => {
      remoteBindingOf(local, tableShapeOf({ ...metadata, partitionSpecs }));
    }, /partition/u);
  }
  assert.throws(() => {
    tableShapeOf({ ...metadata, partitionSpecs: [{ fields: spec.fields }] });
  }, /partition spec/u);
  assert.throws(() => {
    tableShapeOf({ ...metadata, schemas: [{ ...local.schema, fields: [id, label] }] });
  }, /partition column/u);
});
