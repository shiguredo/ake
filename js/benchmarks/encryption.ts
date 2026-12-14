// ビルド済みの Wasm で実ファイルを作る。実行: node --expose-gc benchmarks/encryption.ts
// Node.js の Web Crypto による変換だけを測り、OPFS や Wasm の I/O は含めない。
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

import { join } from "../src/encryption/compact.ts";
import {
  decryptParquet,
  encryptParquet,
  ParquetEncryptor,
  splitParquet,
} from "../src/encryption/parquet.ts";
import { EngineRunner } from "../src/engine.ts";
import { MemoryStorage } from "../src/storage/memory.ts";

const MIB = 1024 * 1024;

/** 1 行が約 4 MiB のバイナリ列で、指定したサイズに近い非圧縮のセグメントを 1 つ作る */
async function createSegment(sizeMiB: number): Promise<Uint8Array<ArrayBuffer>> {
  const storage = new MemoryStorage();
  const wasm = await readFile(new URL("../src/wasm/ake_wasm_bg.wasm", import.meta.url));
  const { runner } = await EngineRunner.start(
    wasm,
    storage,
    {
      initialClock: { wallMs: 0, monotonicMs: 0 },
      rowGroupTargetBytes: MIB,
      rowGroupIntervalMs: 5000,
      segmentMaxBytes: 128 * MIB,
      segmentIntervalMs: 300_000,
      maxPendingIoBytes: 16 * MIB,
      compactionMinSegments: 0,
      compression: "uncompressed",
      statistics: false,
    },
    {
      onSegmentFailed: () => {
        assert.fail("segment creation failed");
      },
    },
  );
  try {
    runner.createTable("events", [{ name: "event", type: "binary", nullable: false }]);
    // バイナリ列の長さを表す 4 バイトと合わせて 1 ページを 4 MiB にする。
    const payload = new Uint8Array(4 * MIB - 4);
    for (let group = 0; group < sizeMiB / 4; group += 1) {
      payload.fill(group);
      assert.equal(runner.append("events", [{ type: "binary", values: [payload] }], group), "ok");
      await runner.pump();
    }
    await runner.commit();
    const [segment, ...others] = runner.segments();
    assert.ok(segment !== undefined && others.length === 0);
    const bytes = storage.files.get(segment.path);
    assert.ok(bytes !== undefined && bytes.buffer instanceof ArrayBuffer);
    return new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  } finally {
    await runner.close();
  }
}

/**
 * 平文を、エンジンが書き込む単位に分ける。
 *
 * 移行と同じ splitParquet を使う。書き込みの単位が変わると、測っている対象も
 * 変わるため、実際に使う関数を共有する。エンジンは最後のローグループと Footer を
 * 1 回の書き込みで出すため、本番より push が 1 回多い。
 */
function writesOf(plain: Uint8Array<ArrayBuffer>): Promise<Uint8Array<ArrayBuffer>[]> {
  return splitParquet(plain);
}

/** 書き込みの並びを、届いた順に変換する。暗号文は sink へ渡し、呼び出し側で保持しない */
async function stream(
  writes: readonly Uint8Array<ArrayBuffer>[],
  key: CryptoKey,
  sink: (bytes: Uint8Array<ArrayBuffer>) => void,
): Promise<number> {
  const encryptor = new ParquetEncryptor(key);
  for (const write of writes) {
    for (const chunk of await encryptor.push(write)) {
      sink(chunk);
    }
  }
  const { chunks, size } = await encryptor.finish();
  for (const chunk of chunks) {
    sink(chunk);
  }
  return size;
}

/**
 * 書き込みの並びを、暗号化せずにそのまま sink へ渡す。
 *
 * エンジンは暗号化の有無にかかわらず同じ単位で書き出すため、この時間との差が
 * 変換そのもののコストになる。暗号文を作らない分、メモリは増えない。
 */
function plainStream(
  writes: readonly Uint8Array<ArrayBuffer>[],
  sink: (bytes: Uint8Array<ArrayBuffer>) => void,
): number {
  let total = 0;
  for (const write of writes) {
    total += write.byteLength;
    sink(write);
  }
  return total;
}

/**
 * 変換直前の GC 後から、常駐メモリと V8 が把握するヒープ外メモリの増加を測る。
 * どちらも 1 ms ごとと終了時の標本であり、ピークの下限である。RSS は領域の再利用にも左右される。
 */
async function measure(
  name: string,
  inputBytes: number,
  operation: () => Promise<void>,
): Promise<void> {
  if (globalThis.gc === undefined) {
    throw new Error("run Node.js with --expose-gc");
  }
  // 直前の処理で用いた大きな ArrayBuffer の回収が終わってから基準値を読む。
  await globalThis.gc({ type: "major", execution: "async" });
  globalThis.gc();
  const baseline = process.memoryUsage();
  let { rss, external } = baseline;
  const sample = (): void => {
    const current = process.memoryUsage();
    rss = Math.max(rss, current.rss);
    external = Math.max(external, current.external);
  };
  const timer = setInterval(sample, 1);
  try {
    const start = performance.now();
    await operation();
    const elapsed = performance.now() - start;
    sample();
    process.stdout.write(
      `${name} inputBytes=${inputBytes} elapsedMs=${elapsed.toFixed(1)} ` +
        `rssIncreaseMiB=${((rss - baseline.rss) / MIB).toFixed(1)} ` +
        `externalIncreaseMiB=${((external - baseline.external) / MIB).toFixed(1)}\n`,
    );
  } finally {
    clearInterval(timer);
  }
}

const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
  "encrypt",
  "decrypt",
]);
for (const size of [64, 128]) {
  const plain = await createSegment(size);
  const writes = await writesOf(plain);
  // 完成したファイルをまとめて変換する。暗号文を 1 つのバイト列として返す
  await measure("encryptParquet", plain.byteLength, async () => {
    await encryptParquet(plain, key);
  });
  // 平文のまま渡す。暗号化のコストを分離するための基準になる
  await measure("plain", plain.byteLength, () => {
    plainStream(writes, () => {});
    return Promise.resolve();
  });
  // 書き込みのたびに変換する。暗号文は書き込み先へ渡し、呼び出し側では保持しない
  await measure("stream", plain.byteLength, async () => {
    await stream(writes, key, () => {});
  });
  // 同じ変換を、渡し終えた暗号文の回収を進めながら測る。未回収のごみを除いた、
  // 実際に保持しているメモリの増加に近づく
  await measure("stream(gc)", plain.byteLength, async () => {
    let pending = 0;
    await stream(writes, key, (bytes) => {
      pending += bytes.byteLength;
      if (pending >= 4 * MIB) {
        pending = 0;
        globalThis.gc?.();
      }
    });
  });
  // 正しさは、暗号文を保持する経路で確かめる。測定の対象ではない
  const chunks: Uint8Array<ArrayBuffer>[] = [];
  const total = await stream(writes, key, (bytes) => {
    chunks.push(bytes);
  });
  const encrypted = join(chunks);
  assert.equal(total, encrypted.length);
  // 完成したファイルをまとめて変換した場合と同じ大きさになる
  const whole = await encryptParquet(plain, key);
  assert.equal(encrypted.length, whole.length);
  // 平文と暗号文の大きさを比べる。モジュールごとに 32 バイト増える
  process.stdout.write(
    `size inputBytes=${plain.byteLength} encryptedBytes=${encrypted.length} ` +
      `ratio=${(encrypted.length / plain.byteLength).toFixed(4)}\n`,
  );
  assert.equal(Buffer.compare(plain, await decryptParquet(encrypted, key)), 0);
  // 復号は従来どおり、暗号文全体を読み込んでから平文を作る
  await measure("decryptParquet", plain.byteLength, async () => {
    await decryptParquet(encrypted, key);
  });
}
