// ake-wasm との境界を包むクラスを直接動かし、I/O の失敗を表す通知が境界を越えて
// 正しい種類と内容で届くことを確かめる単体テスト。
//
// ストレージは使わない。エンジンが依頼した操作に対して、失敗したという結果だけを通知する。

import { readFile } from "node:fs/promises";

import { assert, test } from "vite-plus/test";

import { AkeEngine } from "../src/wasm.ts";
import type { EngineOptions } from "../src/wasm.ts";

/** テストで使うエンジンの設定。時間やサイズによる書き出しが起きないよう、十分に大きくする */
const OPTIONS: EngineOptions = {
  partitionMs: 3_600_000,
  initialClock: { wallMs: 0, monotonicMs: 0 },
  rowGroupTargetBytes: 1024 * 1024,
  rowGroupIntervalMs: 60_000,
  segmentMaxBytes: 1024 * 1024,
  segmentIntervalMs: 60_000,
  maxPendingIoBytes: 1024 * 1024,
  compactionMinSegments: 0,
  compression: "uncompressed",
  statistics: true,
};

/** エンジンを作る。パニックはテストの失敗として扱う */
async function createEngine(): Promise<AkeEngine> {
  const wasm = await readFile(new URL("../src/wasm/ake_wasm_bg.wasm", import.meta.url));
  const engine = await AkeEngine.create(new Uint8Array(wasm), OPTIONS, (message) => {
    throw new Error(`wasm がパニックした: ${message}`);
  });
  return engine;
}

test("ファイルの列挙の失敗は、復旧の失敗として通知される", async () => {
  const engine = await createEngine();
  // エンジンは最初に、復旧のためのファイルの列挙を依頼する
  const action = engine.pollAction();
  assert.equal(action?.kind, "list");
  assert.isDefined(action);

  engine.ioFailed(action.operation);
  assert.deepEqual(engine.pollNotification(), {
    kind: "recoveryFailed",
    reason: "the store could not be listed",
  });
  assert.isUndefined(engine.pollNotification());
  engine.free();
});

test("書き込み中のファイルの作成の失敗は、セグメントの破棄とコミットの失敗として通知される", async () => {
  const engine = await createEngine();
  const list = engine.pollAction();
  assert.isDefined(list);
  engine.listed(list.operation, []);
  assert.deepEqual(engine.pollNotification(), {
    kind: "ready",
    deletedIncompleteSegments: 0,
    deletedSupersededSegments: 0,
    startupExpiryCandidates: { partitions: 0, segments: 0, bytes: 0n },
  });

  const table = engine.createTable("audio", [{ name: "level", type: "int32", nullable: false }]);
  assert.equal(engine.append(table, [{ type: "int32", values: Int32Array.of(1, 2) }], 0), "ok");
  const commit = engine.commit();

  // コミットにより、ファイルの作成と書き込みが依頼される。作成が失敗したと通知する
  const create = engine.pollAction();
  assert.isDefined(create);
  assert.deepEqual(create, {
    kind: "create",
    operation: create.operation,
    path: "tables/audio/partition_ms=3600000/partition_start_ms=0/000000.parquet.tmp",
  });
  engine.ioFailed(create.operation);

  // 追加済みの 2 行が失われたことと、それを待っていたコミットの失敗が通知される
  assert.deepEqual(engine.pollNotification(), {
    kind: "segmentFailed",
    table,
    path: "tables/audio/partition_ms=3600000/partition_start_ms=0/000000.parquet.tmp",
    lostRows: 2n,
  });
  assert.deepEqual(engine.pollNotification(), { kind: "commitFailed", commit });
  assert.isUndefined(engine.pollNotification());

  // 依頼済みの書き込みに続いて、作成を依頼したファイルの削除が依頼される
  assert.equal(engine.pollAction()?.kind, "write");
  assert.deepEqual(engine.pollAction()?.kind, "delete");
  assert.isUndefined(engine.pollAction());
  engine.free();
});
