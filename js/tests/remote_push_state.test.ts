// リモートの名前や列名が変わらなくても、作り直した対象には差分を送れない。
// エンジンが生成した metadata と、IndexedDB が保存する形式の複製を使って確かめる。

import { assert, test } from "vite-plus/test";

import { buildIcebergFromFields } from "../src/iceberg/export.ts";
import { remoteBindingOf, tableShapeOf } from "../src/remote/field_ids.ts";
import { parseTableMetadataBytes } from "../src/remote/iceberg_rest_types.ts";
import { isPushState } from "../src/remote/push_state.ts";
import type { PendingPush } from "../src/remote/push_state.ts";
import { uuidV7 } from "../src/remote/uuid.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import {
  at,
  buildTwoPartitionRecord,
  DIRECTORY,
  snapshotOf,
  TABLE,
} from "./helpers/iceberg_records.ts";

/** ID の異なるテーブルを、空のスナップショットから作る */
async function shapeOf(
  tableUuid: string,
  ids: {
    readonly id?: number;
    readonly label?: number;
    readonly start?: number;
    readonly partition?: number;
    readonly extra?: number;
  } = {},
) {
  const table = await buildIcebergFromFields({
    directory: DIRECTORY,
    table: TABLE,
    tableUuid,
    fields: [
      { id: ids.id ?? 10, name: "id", type: "int32", nullable: false },
      { id: ids.label ?? 20, name: "label", type: "string", nullable: false },
      ...(ids.extra === undefined
        ? []
        : [{ id: ids.extra, name: "extra", type: "string" as const, nullable: true }]),
    ],
    partitionColumnId: ids.start ?? 30,
    partitionFieldIds: [ids.partition ?? 1500],
    snapshot: snapshotOf([], new MemoryStorage()),
  });
  return tableShapeOf(parseTableMetadataBytes(table.metadataBytes));
}

test("初回に確定した両テーブルの UUID と合成列を含む ID 対応を次回も照合する", async () => {
  const record = await buildTwoPartitionRecord();
  const local = tableShapeOf(parseTableMetadataBytes(record.metadataBytes));
  const remote = await shapeOf(crypto.randomUUID());
  const { identity } = remoteBindingOf(local, remote);
  const saved = structuredClone(identity);
  assert.deepEqual(saved.fields, [
    { name: "id", localId: 1, remoteId: 10 },
    { name: "label", localId: 2, remoteId: 20 },
    { name: "_ake_partition_start", localId: 3, remoteId: 30 },
  ]);
  assert.deepEqual(saved.partitionFields, [
    { sourceId: 3, transform: "hour", localId: 1000, remoteId: 1500 },
  ]);
  assert.deepEqual(remoteBindingOf(local, remote, saved).identity, saved);

  // 別のテーブルが同じ ID を使っていても、前のスナップショットは流用できない。
  const recreated = await shapeOf(crypto.randomUUID());
  assert.throws(() => {
    remoteBindingOf(local, recreated, saved);
  }, /remote table uuid/u);
  const otherRecord = await buildTwoPartitionRecord();
  const other = tableShapeOf(parseTableMetadataBytes(otherRecord.metadataBytes));
  assert.throws(() => {
    remoteBindingOf(other, remote, saved);
  }, /local table uuid/u);
});

test("同じ UUID のまま列を再作成した場合と partition field の再採番を拒否する", async () => {
  const local = await shapeOf(crypto.randomUUID());
  const remote = await shapeOf(crypto.randomUUID());
  const { identity } = remoteBindingOf(local, remote);
  // 同名列の取り直し、既存 ID の交換、時間 transform のソースの取り直しは、
  // 型・必須性と列順を比較するだけではいずれも検出できない。
  for (const ids of [{ label: 40 }, { id: 20, label: 10 }, { start: 40 }]) {
    const changed = await shapeOf(remote.tableUuid, ids);
    assert.throws(() => {
      remoteBindingOf(local, changed, identity);
    }, /field id/u);
    const changedLocal = await shapeOf(local.tableUuid, ids);
    assert.throws(() => {
      remoteBindingOf(changedLocal, remote, identity);
    }, /field id/u);
  }
  const changed = await shapeOf(remote.tableUuid, { partition: 1501 });
  assert.throws(() => {
    remoteBindingOf(local, changed, identity);
  }, /partition field id/u);
  const changedLocal = await shapeOf(local.tableUuid, { partition: 1501 });
  assert.throws(() => {
    remoteBindingOf(changedLocal, remote, identity);
  }, /partition field id/u);
});

test("両側で末尾追加した列も次回からは ID の対応を変えられない", async () => {
  const local = await shapeOf(crypto.randomUUID());
  const remote = await shapeOf(crypto.randomUUID());
  const { identity } = remoteBindingOf(local, remote);
  const extendedLocal = await shapeOf(local.tableUuid, { extra: 50 });
  const extendedRemote = await shapeOf(remote.tableUuid, { extra: 60 });
  const extended = remoteBindingOf(extendedLocal, extendedRemote, identity);
  assert.equal(extended.fieldIdMapping.get(50), 60);
  assert.equal(extended.fieldIdMapping.get(30), 30);
  const replaced = await shapeOf(remote.tableUuid, { extra: 70 });
  assert.throws(() => {
    remoteBindingOf(extendedLocal, replaced, extended.identity);
  }, /field id/u);
  assert.throws(() => {
    remoteBindingOf(local, remote, extended.identity);
  }, /field id/u);
});

test("push 先との対応が欠けた状態や、別のテーブルの再送要求を拒否する", async () => {
  const record = await buildTwoPartitionRecord(0n, "s3://warehouse/test");
  const metadata = parseTableMetadataBytes(record.metadataBytes);
  const remote = tableShapeOf(metadata);
  const local = await shapeOf(crypto.randomUUID());
  const { identity: binding } = remoteBindingOf(local, remote);
  const snapshot = at(metadata.snapshots, 0);
  const last = {
    created: true,
    localSnapshotId: snapshot.snapshotId,
    remoteSnapshotId: snapshot.snapshotId,
    files: record.dataFiles.map((file) => file.relativePath),
    tableUuid: metadata.tableUuid,
    location: metadata.location,
  };
  const pending: PendingPush = {
    ...last,
    idempotencyKey: uuidV7(),
    request: {
      requirements: [
        { type: "assert-table-uuid", uuid: metadata.tableUuid },
        // oxlint-disable-next-line unicorn/no-null -- 最初の commit では親スナップショットがない
        { type: "assert-ref-snapshot-id", ref: "main", snapshotId: null },
        { type: "assert-current-schema-id", currentSchemaId: metadata.currentSchemaId },
        { type: "assert-default-spec-id", defaultSpecId: metadata.defaultSpecId },
      ],
      updates: [
        { action: "add-snapshot", snapshot },
        {
          action: "set-snapshot-ref",
          refName: "main",
          snapshotId: snapshot.snapshotId,
          type: "branch",
        },
      ],
    },
  };
  const writerId = uuidV7();
  // 初回の競合で pending だけを消した場合にも、同じ対応を使う。
  const state = { writerId, binding };
  assert.isTrue(isPushState(structuredClone(state)));
  assert.isTrue(isPushState(structuredClone({ ...state, last })));
  assert.isTrue(isPushState(structuredClone({ ...state, pending })));
  // 再送時にテーブル形式を変更する更新が紛れ込んでいても実行しない。
  const upgrade = {
    ...pending.request,
    updates: [{ action: "upgrade-format-version", formatVersion: 3 }, ...pending.request.updates],
  };
  assert.isFalse(isPushState({ ...state, pending: { ...pending, request: upgrade } }));
  assert.isFalse(isPushState({ writerId, last }));
  assert.isFalse(isPushState({ writerId, pending }));
  assert.isFalse(isPushState({ ...state, last: { ...last, tableUuid: crypto.randomUUID() } }));
  assert.isFalse(
    isPushState({ ...state, pending: { ...pending, tableUuid: crypto.randomUUID() } }),
  );
  const { fields, partitionFields } = binding;
  for (const invalid of [
    { ...binding, localTableUuid: "" },
    { ...binding, fields: fields.slice(0, -1) },
    { ...binding, fields: fields.slice(-1) },
    { ...binding, fields: [{ ...at(fields, 0), remoteId: 0 }, ...fields.slice(1)] },
    {
      ...binding,
      fields: [{ ...at(fields, 0), localId: at(fields, 1).localId }, ...fields.slice(1)],
    },
    {
      ...binding,
      fields: [{ ...at(fields, 0), remoteId: at(fields, 1).remoteId }, ...fields.slice(1)],
    },
    { ...binding, partitionFields: [{ ...at(partitionFields, 0), sourceId: 100 }] },
    { ...binding, partitionFields: [{ ...at(partitionFields, 0), transform: "identity" }] },
    { ...binding, partitionFields: [{ ...at(partitionFields, 0), remoteId: 2_147_483_648 }] },
    { ...binding, partitionFields: [...partitionFields, ...partitionFields] },
  ]) {
    assert.isFalse(isPushState({ ...state, binding: invalid }));
  }
  // pending 自体の UUID が正しくても、保存した本文の前提条件が異なれば再送できない。
  const request = {
    ...pending.request,
    requirements: [
      { type: "assert-table-uuid", uuid: crypto.randomUUID() },
      ...pending.request.requirements.slice(1),
    ],
  };
  assert.isFalse(isPushState({ ...state, pending: { ...pending, request } }));
  // 本文の snapshot と保存済みの再送先の ID は必ず一致させる。
  assert.isFalse(
    isPushState({ ...state, pending: { ...pending, remoteSnapshotId: snapshot.snapshotId + 1n } }),
  );
});
