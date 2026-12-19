// main の祖先かどうかは履歴配列の順や、スナップショット ID の大小関係に依存しない。

import { fc, test } from "@fast-check/vitest";
import { assert } from "vite-plus/test";

import { parseTableMetadataBytes } from "../src/remote/iceberg_rest_types.ts";
import type { TableMetadata } from "../src/remote/iceberg_rest_types.ts";
import { pendingCommitStatus } from "../src/remote/push_state.ts";
import { at, buildTwoPartitionRecord } from "./helpers/iceberg_records.ts";

/** エンジンと Wasm の構築を 1 回に抑えるため、基底の metadata を使い回す */
let baseMetadata: Promise<TableMetadata> | undefined;
function baseMetadataOf(): Promise<TableMetadata> {
  baseMetadata ??= (async () => {
    const record = await buildTwoPartitionRecord(0n, "s3://warehouse/test");
    return parseTableMetadataBytes(record.metadataBytes);
  })();
  return baseMetadata;
}

// 同じ ID を複数回使わない追記履歴を生成する。保留位置は先頭と末尾も含めて選ぶ。
const history = fc
  .uniqueArray(fc.bigInt({ min: 1n, max: (1n << 63n) - 1n }), { minLength: 1, maxLength: 60 })
  .chain((ids) =>
    fc.record({
      ids: fc.constant(ids),
      order: fc.shuffledSubarray(
        ids.map((_, index) => index),
        { minLength: ids.length },
      ),
      pending: fc.integer({ min: 0, max: ids.length - 1 }),
    }),
  );

test.prop([history])(
  "追記済みの任意の版を main の親子関係から特定できる",
  async ({ ids, order, pending }) => {
    const metadata = await baseMetadataOf();
    const first = at(metadata.snapshots, 0);
    const chain = ids.map((snapshotId, index) => ({
      ...first,
      snapshotId,
      ...(index === 0 ? {} : { parentSnapshotId: at(ids, index - 1) }),
      sequenceNumber: BigInt(index + 1),
      firstRowId: BigInt(index) * metadata.nextRowId,
      manifestList: `${first.manifestList}-${index}`,
    }));
    const latest = {
      ...metadata,
      lastSequenceNumber: BigInt(ids.length),
      currentSnapshotId: at(ids, ids.length - 1),
      nextRowId: BigInt(ids.length) * metadata.nextRowId,
      snapshots: order.map((index) => at(chain, index)),
    };
    assert.equal(pendingCommitStatus(latest, at(chain, pending)), "committed");
  },
);
