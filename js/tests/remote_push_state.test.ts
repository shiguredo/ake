// リモートの名前や列名が変わらなくても、作り直した対象には差分を送れない。
// エンジンが生成した metadata と、IndexedDB が保存する形式の複製を使って確かめる。

// oxlint-disable unicorn/no-null -- Iceberg REST の main が空の状態を表すため

import { assert, test } from "vite-plus/test";

import { buildIcebergFromFields } from "../src/iceberg/export.ts";
import { remoteBindingOf, tableShapeOf } from "../src/remote/field_ids.ts";
import { parseTableMetadataBytes } from "../src/remote/iceberg_rest_types.ts";
import { PushStateResetRequiredError } from "../src/remote/push_errors.ts";
import {
  assertPushState,
  IndexedDbPushStateStore,
  lastPushStatus,
  pendingCommitStatus,
} from "../src/remote/push_state.ts";
import type { PendingPush } from "../src/remote/push_state.ts";
import { uuidV7 } from "../src/remote/uuid.ts";
import type { PartitionDefinition, PartitionSpec } from "../src/schema.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import {
  at,
  buildTwoPartitionRecord,
  DIRECTORY,
  snapshotOf,
  TABLE,
} from "./helpers/iceberg_records.ts";

/** 保存できないことに加え、検証自体の失敗と予期しない実行時エラーを区別する */
function assertInvalidState(value: unknown): void {
  assert.throws(() => {
    assertPushState(value);
  }, /invalid remote push state/u);
}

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

/** 値 transform の partition spec を持つ、ID の異なるテーブルの形を作る */
async function valueTransformShapeOf(
  tableUuid: string,
  partition: PartitionSpec,
  ids: {
    readonly kind?: number;
    readonly value?: number;
    readonly start?: number;
    readonly partition?: readonly number[];
  } = {},
) {
  const table = await buildIcebergFromFields({
    directory: DIRECTORY,
    table: TABLE,
    tableUuid,
    fields: [
      { id: ids.kind ?? 10, name: "kind", type: "int64", nullable: false },
      { id: ids.value ?? 20, name: "value", type: "int64", nullable: false },
    ],
    partition,
    partitionColumnId: ids.start ?? 30,
    partitionFieldIds: ids.partition ?? [1500],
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

test("対応が変わったときはリセットが必要なエラーを作る", async () => {
  const record = await buildTwoPartitionRecord();
  const local = tableShapeOf(parseTableMetadataBytes(record.metadataBytes));
  const remote = await shapeOf(crypto.randomUUID());
  const { identity } = remoteBindingOf(local, remote);
  const recreated = await shapeOf(crypto.randomUUID());
  let error: unknown;
  try {
    remoteBindingOf(local, recreated, identity);
  } catch (error_) {
    error = error_;
  }
  assert.instanceOf(error, PushStateResetRequiredError);
  assert.match(error.message, /remote table uuid/u);
  assert.match(error.message, /reset the push state/u);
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
  const recordFiles = record.dataFiles.map((file) => file.relativePath);
  const fileIdentities = record.dataFiles.map((file) =>
    JSON.stringify([file.relativePath, file.addedSnapshotId, file.firstRowId]),
  );
  const last = {
    created: true,
    localSnapshotId: snapshot.snapshotId,
    remoteSnapshotId: snapshot.snapshotId,
    files: recordFiles,
    fileIdentities,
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
  assertPushState(structuredClone(state));
  assertPushState(structuredClone({ ...state, last }));
  assertPushState(structuredClone({ ...state, pending }));
  // 保存前の検証なので、IndexedDB を開くより先に何が壊れているか分かる。
  const store = new IndexedDbPushStateStore();
  const writerError = await store
    .put("test", { ...state, writerId: "" })
    .catch((error: unknown) => error);
  assert.instanceOf(writerError, Error);
  assert.match(writerError.message, /writerId: expected=UUID, actual=invalid string/u);
  const bindingError = await store
    .put("test", { ...state, binding: { ...binding, fields: [] } })
    .catch((error: unknown) => error);
  assert.instanceOf(bindingError, Error);
  assert.match(bindingError.message, /binding: expected=.*actual=invalid object/u);
  // 空き要素が 1 個ある配列も、正常なファイル 1 個の記録にはならない。
  const sparse: string[] = [];
  sparse.length = 1;
  for (const invalidFiles of [[], [...last.files, ...last.files], [""], sparse]) {
    assertInvalidState({ ...state, last: { ...last, files: invalidFiles } });
  }
  assertInvalidState({ ...state, last: { ...last, fileIdentities: [] } });
  assertInvalidState({
    ...state,
    last: { ...last, fileIdentities: [...last.fileIdentities, "extra"] },
  });
  assertInvalidState({
    ...state,
    pending: { ...pending, fileIdentities: pending.fileIdentities.slice(0, -1) },
  });
  // 再送時にテーブル形式を変更する更新が紛れ込んでいても実行しない。
  const upgrade = {
    ...pending.request,
    updates: [
      { action: "upgrade-format-version", formatVersion: 3 },
      ...pending.request.updates.slice(1),
    ],
  };
  assertInvalidState({ ...state, pending: { ...pending, request: upgrade } });
  assertInvalidState({ writerId, last });
  assertInvalidState({ writerId, pending });
  assertInvalidState({ ...state, last: { ...last, tableUuid: crypto.randomUUID() } });
  assertInvalidState({ ...state, pending: { ...pending, tableUuid: crypto.randomUUID() } });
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
    assertInvalidState({ ...state, binding: invalid });
  }
  // pending 自体の UUID が正しくても、保存した本文の前提条件が異なれば再送できない。
  const request = {
    ...pending.request,
    requirements: [
      { type: "assert-table-uuid", uuid: crypto.randomUUID() },
      ...pending.request.requirements.slice(1),
    ],
  };
  assertInvalidState({ ...state, pending: { ...pending, request } });
  // 本文の snapshot と保存済みの再送先の ID は必ず一致させる。
  assertInvalidState({
    ...state,
    pending: { ...pending, remoteSnapshotId: snapshot.snapshotId + 1n },
  });

  // UUID と ID が合っていても、v3 の必須値がない本文や main の親と違う本文は送れない。
  const main = at(pending.request.updates, 1);
  for (const change of [
    { sequenceNumber: undefined },
    { sequenceNumber: 0n },
    { timestampMs: "0" },
    { manifestList: "" },
    { manifestList: undefined },
    { firstRowId: undefined },
    { firstRowId: -1n },
    { addedRows: undefined },
    { addedRows: 1n << 63n },
    { summary: undefined },
    { summary: {} },
    { summary: { operation: "append", "added-records": 5 } },
    { parentSnapshotId: snapshot.snapshotId + 1n },
  ]) {
    const invalid = { action: "add-snapshot", snapshot: { ...snapshot, ...change } };
    const body = { ...pending.request, updates: [invalid, main] };
    assertInvalidState({ ...state, pending: { ...pending, request: body } });
  }
  const parentId = snapshot.snapshotId + 1n;
  const [uuid, parent, schema, spec] = pending.request.requirements;
  const withParent = {
    ...pending.request,
    requirements: [uuid, { ...parent, snapshotId: parentId }, schema, spec],
  };
  assertInvalidState({ ...state, pending: { ...pending, request: withParent } });
  const append = { action: "add-snapshot", snapshot: { ...snapshot, parentSnapshotId: parentId } };
  const valid = { ...withParent, updates: [append, main] };
  assertPushState({ ...state, pending: { ...pending, request: valid } });

  // 次の成功で last を上書きしても、前回送ったファイルをもう一度送らないための条件。
  const previous = {
    ...last,
    localSnapshotId: parentId,
    remoteSnapshotId: parentId,
    files: last.files.slice(0, 1),
    fileIdentities: last.fileIdentities.slice(0, 1),
  };
  const next = { ...pending, created: false, request: valid };
  assertPushState({ ...state, last: previous, pending: next });
  assertInvalidState({
    ...state,
    last: { ...previous, remoteSnapshotId: next.remoteSnapshotId },
    pending: next,
  });
  for (const change of [
    { files: previous.files },
    { files: [at(last.files, 1), "new.parquet"] },
    { fileIdentities: previous.fileIdentities },
    { fileIdentities: ["changed", ...next.fileIdentities.slice(1)] },
    { localSnapshotId: previous.localSnapshotId },
  ]) {
    assertInvalidState({ ...state, last: previous, pending: { ...next, ...change } });
  }
});

test("応答を失った commit は main の祖先まで探し、成功と競合を区別する", async () => {
  // A を出した後に B、C が追記した。履歴の配列順ではなく親 ID を辿る必要がある。
  const record = await buildTwoPartitionRecord(0n, "s3://warehouse/test");
  const metadata = parseTableMetadataBytes(record.metadataBytes);
  const first = { ...at(metadata.snapshots, 0), snapshotId: 1n };
  const second = {
    ...first,
    parentSnapshotId: first.snapshotId,
    snapshotId: 2n,
    sequenceNumber: 2n,
    firstRowId: metadata.nextRowId,
  };
  const third = {
    ...second,
    parentSnapshotId: second.snapshotId,
    snapshotId: 3n,
    sequenceNumber: 3n,
    firstRowId: 2n * metadata.nextRowId,
  };
  const empty = {
    ...metadata,
    // oxlint-disable-next-line unicorn/no-null -- 初送時の main にまだスナップショットはない
    currentSnapshotId: null,
    lastSequenceNumber: 0n,
    nextRowId: 0n,
    snapshots: [],
  };
  const initial = { ...metadata, currentSnapshotId: first.snapshotId, snapshots: [first] };
  const latest = {
    ...metadata,
    lastSequenceNumber: 3n,
    currentSnapshotId: third.snapshotId,
    nextRowId: 3n * metadata.nextRowId,
    snapshots: [second, first, third],
  };
  assert.equal(pendingCommitStatus(empty, first), "retry");
  assert.equal(pendingCommitStatus(initial, second), "retry");
  // current の ID が親を指していても、履歴にその親が存在しなければ再送しない。
  assert.throws(() => {
    pendingCommitStatus({ ...initial, snapshots: [] }, second);
  }, /pending snapshot/u);
  // 親と連番が正しくても、別の行 ID から始まる追記をそのまま再送してはならない。
  assert.throws(() => {
    pendingCommitStatus(initial, { ...second, firstRowId: 0n });
  }, /first row id/u);
  assert.equal(
    pendingCommitStatus({ ...initial, currentSchemaId: initial.currentSchemaId + 1 }, second),
    "conflict",
  );
  // 同じ親の下で別の commit がその版を取ったときだけ、最新の履歴から追記し直せる。
  assert.equal(pendingCommitStatus(latest, { ...second, snapshotId: 4n }), "conflict");

  // 履歴の期限切れ、循環、別ブランチの同じ ID は、未送信だった証拠にはならない。
  for (const snapshots of [
    [third],
    [first, third],
    [first, second, third, first],
    [{ ...second, parentSnapshotId: third.snapshotId }, third],
    [{ ...first, manifestList: `${first.manifestList}.other` }, second, third],
    [first, { ...second, parentSnapshotId: 4n }, third, { ...first, snapshotId: 4n }],
  ]) {
    assert.throws(() => {
      pendingCommitStatus({ ...latest, snapshots }, first);
    }, /pending snapshot/u);
  }
});

test("前回の push のスナップショットが main の祖先にあるか、期限切れか、外れたかを区別する", async () => {
  const record = await buildTwoPartitionRecord(0n, "s3://warehouse/test");
  const metadata = parseTableMetadataBytes(record.metadataBytes);
  const first = { ...at(metadata.snapshots, 0), snapshotId: 1n };
  const second = {
    ...first,
    parentSnapshotId: first.snapshotId,
    snapshotId: 2n,
    sequenceNumber: 2n,
    firstRowId: metadata.nextRowId,
  };
  const third = {
    ...second,
    parentSnapshotId: second.snapshotId,
    snapshotId: 3n,
    sequenceNumber: 3n,
    firstRowId: 2n * metadata.nextRowId,
  };
  const latest = {
    ...metadata,
    lastSequenceNumber: 3n,
    currentSnapshotId: third.snapshotId,
    nextRowId: 3n * metadata.nextRowId,
    snapshots: [first, second, third],
  };
  // 現在の版と祖先にある版は、前回の push が main に残っている。
  assert.equal(lastPushStatus(latest, third.snapshotId), "present");
  assert.equal(lastPushStatus(latest, first.snapshotId), "present");
  // main が巻き戻され、前回の版は履歴に残っているが main の祖先ではなくなった。
  assert.equal(
    lastPushStatus({ ...latest, currentSnapshotId: first.snapshotId }, third.snapshotId),
    "removed",
  );
  assert.equal(
    lastPushStatus({ ...latest, currentSnapshotId: second.snapshotId }, third.snapshotId),
    "removed",
  );
  // main が空に戻った場合は、履歴に前回の版が残っていても判定できる。
  assert.equal(lastPushStatus({ ...latest, currentSnapshotId: null }, third.snapshotId), "removed");
  assert.equal(
    lastPushStatus({ ...latest, currentSnapshotId: null, snapshots: [] }, third.snapshotId),
    "removed",
  );
  // 前回の版が履歴から期限切れで消えている場合は判定できない。
  assert.equal(
    lastPushStatus({ ...latest, snapshots: [second, third] }, first.snapshotId),
    "unknown",
  );
  // 途中の祖先が期限切れで欠けている場合も、前回の版がその先にあるか分からない。
  assert.equal(
    lastPushStatus({ ...latest, snapshots: [first, third] }, first.snapshotId),
    "unknown",
  );
  // 履歴の循環は main から外れた証拠にしない。
  assert.equal(
    lastPushStatus(
      {
        ...latest,
        snapshots: [
          first,
          { ...second, parentSnapshotId: third.snapshotId },
          { ...third, parentSnapshotId: second.snapshotId },
        ],
      },
      first.snapshotId,
    ),
    "unknown",
  );
});

test("値 transform と複数フィールドの対応を保存でき、ソースや transform が食い違う状態は拒否する", async () => {
  // 値 transform のソースはユーザーの列であり、時間 transform のソースは合成列である。
  const bucket = await valueTransformShapeOf(
    crypto.randomUUID(),
    [{ column: "kind", transform: "bucket[16]" }],
    { partition: [1000] },
  );
  const remoteBucket = await valueTransformShapeOf(
    crypto.randomUUID(),
    [{ column: "kind", transform: "bucket[16]" }],
    { kind: 40, value: 50, start: 60, partition: [1700] },
  );
  const { identity } = remoteBindingOf(bucket, remoteBucket);
  assert.deepEqual(identity.partitionFields, [
    { sourceId: 10, transform: "bucket[16]", localId: 1000, remoteId: 1700 },
  ]);
  const writerId = uuidV7();
  assertPushState({ writerId, binding: identity });
  const partitionField = at(identity.partitionFields, 0);
  for (const invalid of [
    // 保存する sourceId はローカルの列 ID であり、リモートの列 ID や存在しない ID は使わない。
    { ...partitionField, sourceId: 40 },
    { ...partitionField, sourceId: 999 },
    // 値 transform のソースに合成列を指したり、ユーザーの列に時間 transform を指したりしない。
    { ...partitionField, sourceId: 30 },
    { ...partitionField, transform: "hour" },
    { ...partitionField, transform: "unknown" },
  ]) {
    assertInvalidState({ writerId, binding: { ...identity, partitionFields: [invalid] } });
  }
  // 時間 transform と identity の 2 フィールドも、ソースと transform の対応が正しければ保存できる。
  const compositePartition: PartitionDefinition[] = [
    { transform: "hour" },
    { column: "kind", transform: "identity" },
  ];
  const local = await valueTransformShapeOf(crypto.randomUUID(), compositePartition, {
    partition: [1401, 1402],
  });
  const remote = await valueTransformShapeOf(crypto.randomUUID(), compositePartition, {
    kind: 41,
    value: 51,
    start: 61,
    partition: [1701, 1702],
  });
  const composite = remoteBindingOf(local, remote).identity;
  assert.deepEqual(composite.partitionFields, [
    { sourceId: 30, transform: "hour", localId: 1401, remoteId: 1701 },
    { sourceId: 10, transform: "identity", localId: 1402, remoteId: 1702 },
  ]);
  assertPushState({ writerId, binding: composite });
});
