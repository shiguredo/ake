// 保存直前のバイト列の変換と、書き込みのたびに変換する逐次暗号化を検査する。
// 逐次暗号化では、実際のエンジンに複数のローグループを書かせたセグメントを使う。

import { assert, test } from "vite-plus/test";

import { join } from "../src/encryption/compact.ts";
import {
  decryptParquet,
  encryptParquet,
  ParquetEncryptor,
  splitParquet,
} from "../src/encryption/parquet.ts";
import { MemoryStorage } from "../src/storage/memory.ts";
import { at, startTestEngine, TABLE } from "./helpers/iceberg_records.ts";

/** 16 進数の文字列をバイト列にする。実行する Node.js の版によって使える API が違うため自前で変換する */
function hexBytes(hex: string): Uint8Array<ArrayBuffer> {
  assert.equal(hex.length % 2, 0, "16 進数の桁数が偶数ではない");
  const bytes = new Uint8Array(hex.length / 2);
  for (let index = 0; index < bytes.length; index += 1) {
    bytes[index] = Number.parseInt(hex.slice(index * 2, index * 2 + 2), 16);
  }
  return bytes;
}

// Ake で int64 の列 n に 1 から 4 を追記した、圧縮と統計のない実ファイル。
// 先頭ページの本体は 32 バイト。暗号化すると 64 バイトになり、ヘッダーのサイズ欄が
// 1 バイトから 2 バイトに広がる。その分だけ次の列の開始位置も変わる。
const PARQUET = hexBytes(
  "504152311500154015402c15081500150615060000" +
    "0100000000000000020000000000000003000000000000000400000000000000" +
    "1500154c154c2c15081500150615060000020000000801" +
    "0000000000000000000000000000000000000000000000000000000000000000" +
    "1502193c4806736368656d611504001504250018016e5502001504250218145f616b655f" +
    "706172746974696f6e5f737461727425143580897a1c8c111c2c00000000001608191c" +
    "192c26001c1504192500061918016e15001608166216622608000026001c150419250006" +
    "1918145f616b655f706172746974696f6e5f737461727415001608166e166e266a0000" +
    "16d0011608260816d00100281d616b652076657273696f6e20323032362e312e302d6361" +
    "6e6172792e36192c1c00001c000000c100000050415231",
);

test("Wasm なしで暗号化し、ページヘッダーの長さが変わっても元の Parquet に戻せる", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  // 先頭が ArrayBuffer の先頭とは限らない。変換で入力を書き換えないことも確認する。
  const buffer = new Uint8Array(PARQUET.length + 2);
  buffer.set(PARQUET, 1);
  const plain = buffer.subarray(1, -1);
  const encrypted = await encryptParquet(plain, key);
  assert.deepEqual(plain, PARQUET);
  assert.equal(new TextDecoder().decode(encrypted.subarray(0, 4)), "PARE");
  assert.deepEqual(await decryptParquet(encrypted, key), PARQUET);
});

test("同じ File から繰り返し復号でき、変換の入力も暗号文も変更しない", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  // 平文のバイト列は変換で変更されない
  const original = new Uint8Array(PARQUET);
  const encrypted = await encryptParquet(original, key);
  assert.deepEqual(original, PARQUET);
  const file = new File([encrypted], "segment.parquet");
  assert.deepEqual(await decryptParquet(file, key), PARQUET);
  assert.deepEqual(await decryptParquet(file, key), PARQUET);
  assert.deepEqual(new Uint8Array(await file.arrayBuffer()), encrypted);
});

test("最後のページ本体の認証に失敗したら復号途中の内容を返さず、入力の暗号文も変更しない", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  const encrypted = await encryptParquet(PARQUET, key);
  const view = new DataView(encrypted.buffer);
  // Footer 直前の認証タグだけを壊す。先頭ページは正常に認証できる。
  const last = encrypted.length - 9 - view.getUint32(encrypted.length - 8, true);
  view.setUint8(last, view.getUint8(last) ^ 1);
  const file = new File([encrypted], "segment.parquet");
  for (const input of [encrypted, file]) {
    const result = await decryptParquet(input, key).catch((error: unknown) => error);
    assert.instanceOf(result, DOMException);
    assert.deepEqual(new Uint8Array(await file.arrayBuffer()), encrypted);
  }
});

test("ページの長さが Footer と食い違う場合や Footer が壊れている場合は暗号化しない", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  const footer =
    PARQUET.length - 8 - new DataView(PARQUET.buffer).getUint32(PARQUET.length - 8, true);
  // 最初のページの compressed_page_size を 32 から 31 にする。
  const badPage = new Uint8Array(PARQUET);
  badPage[9] = 31 * 2;
  // Footer の先頭の version を、終端のない可変長整数に置き換える。
  const badFooter = new Uint8Array(PARQUET);
  badFooter.fill(0x80, footer + 1, footer + 12);
  for (const bytes of [badPage, badFooter]) {
    const result = await encryptParquet(bytes, key).catch((error: unknown) => error);
    assert.instanceOf(result, Error);
  }
});

/** 1 行分の列を作る。2 列にして、列の序数が進むことを確かめる */
function columnsOf(ids: readonly number[]) {
  return [
    { type: "int32" as const, values: Int32Array.from(ids) },
    { type: "string" as const, values: ids.map((id) => `row-${id}`) },
  ];
}

/**
 * 実エンジンに複数のローグループを書かせ、確定したセグメントのバイト列を得る。
 *
 * `flushLast` が true なら最後のローグループもコミットの前に書き出させる。この場合、
 * Footer は単独の書き込みになる。false なら最後のローグループは Footer と同じ
 * 書き込みにまとめられる。
 */
async function buildSegment(
  rowGroups: number,
  flushLast: boolean,
  identicalRows = false,
): Promise<Uint8Array<ArrayBuffer>> {
  const storage = new MemoryStorage();
  const runner = await startTestEngine(storage);
  let path: string;
  try {
    runner.createTable(TABLE, [
      { name: "id", type: "int32", nullable: false },
      { name: "label", type: "string", nullable: false },
    ]);
    for (let group = 0; group < rowGroups; group += 1) {
      // 同じ内容のローグループを作ると、ページのモジュールの長さが揃う
      const ids = Array.from(
        { length: 3 },
        (_, index) => (identicalRows ? 0 : group * 3) + index + 1,
      );
      // 単調時刻は戻せないため、書き込みと tick で同じ歩幅だけ進める
      assert.equal(runner.append(TABLE, columnsOf(ids), group * 5001), "ok");
      // 経過時間でローグループを書き出させる。単調時刻は戻せないので進めるだけにする
      if (group + 1 < rowGroups || flushLast) {
        runner.tick((group + 1) * 5001);
        await runner.pump();
      }
    }
    await runner.commit();
    const segments = runner.segments().filter((entry) => entry.table === TABLE);
    assert.lengthOf(segments, 1, "セグメントは 1 つだけ確定する");
    const { path: segmentPath } = at(segments, 0);
    path = segmentPath;
  } finally {
    await runner.close();
  }
  const bytes = storage.files.get(path);
  if (bytes === undefined) {
    assert.fail("セグメントのファイルが無い");
  }
  return new Uint8Array(bytes);
}

/**
 * 平文を、エンジンが書き込む単位に分ける。
 *
 * 本体は splitParquet に任せ、`mergeFooter` が true なら最後のローグループと
 * Footer を 1 つの書き込みにまとめる。
 */
async function writesOf(
  plain: Uint8Array<ArrayBuffer>,
  mergeFooter: boolean,
): Promise<Uint8Array<ArrayBuffer>[]> {
  const pieces = await splitParquet(plain);
  assert.isAtLeast(pieces.length, 2, "ローグループと Footer に分かれていない");
  if (!mergeFooter) {
    return pieces;
  }
  const footer = pieces.pop();
  const last = pieces.pop();
  if (footer === undefined || last === undefined) {
    assert.fail("ローグループと Footer に分かれていない");
  }
  return [...pieces, join([last, footer])];
}

test("ローグループの境界で平文を分け、連結すると元の平文に戻る", async () => {
  // 3 つのローグループを作り、Footer を最後の断片に分ける
  const plain = await buildSegment(3, false);
  const pieces = await splitParquet(plain);
  assert.lengthOf(pieces, 4, "ローグループ 3 つと Footer に分かれていない");
  // 断片は平文のビューであり、先頭から順に並べると元のファイルに戻る
  assert.deepEqual(join(pieces), plain);
  const starts = pieces.map((piece) => piece.byteOffset - plain.byteOffset);
  assert.equal(starts[0], 0, "先頭の断片がファイルの先頭から始まっていない");
  for (let index = 1; index < pieces.length; index += 1) {
    const previous = at(pieces, index - 1);
    assert.equal(
      previous.byteOffset - plain.byteOffset + previous.byteLength,
      at(starts, index),
      "断片の間に隙間か重なりがある",
    );
  }
  // 最後の断片は、Footer の先頭から始まる
  const trailer = plain.byteLength - 8;
  const footerLength = new DataView(plain.buffer, plain.byteOffset + trailer, 4).getUint32(0, true);
  assert.equal(starts[3], trailer - footerLength, "最後の断片が Footer から始まっていない");
});

/** 平文を書き込みの並びに分け、逐次暗号化した結果を 1 つのバイト列にまとめる */
async function encryptWrites(
  key: CryptoKey,
  writes: readonly Uint8Array<ArrayBuffer>[],
): Promise<Uint8Array<ArrayBuffer>> {
  const encryptor = new ParquetEncryptor(key);
  const chunks: Uint8Array<ArrayBuffer>[] = [];
  for (const write of writes) {
    chunks.push(...(await encryptor.push(write)));
  }
  const { chunks: tail, size } = await encryptor.finish();
  chunks.push(...tail);
  const encrypted = join(chunks);
  assert.equal(size, encrypted.length, "返したバイト数と暗号文の長さが一致する");
  return encrypted;
}

test("ローグループごとに届く平文をページ単位で暗号化し、完成したファイルに戻せる", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  // 最後のローグループは Footer と同じ書き込みにまとめられる
  const plain = await buildSegment(3, false);
  const encrypted = await encryptWrites(key, await writesOf(plain, true));
  const whole = await encryptParquet(plain, key);
  // 完成したファイルをまとめて変換した場合と同じ大きさになり、復号すると元に戻る
  assert.equal(encrypted.length, whole.length);
  assert.deepEqual(await decryptParquet(encrypted, key), plain);
});

test("最後のローグループと Footer が別の書き込みでも変換できる", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  const plain = await buildSegment(3, true);
  const separated = await encryptWrites(key, await writesOf(plain, false));
  assert.deepEqual(await decryptParquet(separated, key), plain);
  // Footer だけの書き込みも、最後のローグループに続けて届く書き込みも同じ大きさになる
  const merged = await encryptWrites(key, await writesOf(plain, true));
  assert.equal(merged.length, separated.length);
  assert.deepEqual(await decryptParquet(merged, key), plain);
});

test("ページの途中で書き込みが切れても、端数を次の書き込みと合わせて変換する", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  const plain = await buildSegment(3, true);
  const writes = await writesOf(plain, false);
  const first = at(writes, 0);
  // 先頭の書き込みを、ページヘッダーの途中で 2 つに分ける
  const split = [first.subarray(0, 6), first.subarray(6), ...writes.slice(1)];
  const encrypted = await encryptWrites(key, split);
  assert.deepEqual(await decryptParquet(encrypted, key), plain);
});

test("ローグループの区切りが Footer と合わない場合や、Footer が届いていない場合は完了しない", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  const plain = await buildSegment(2, true);
  // 2 つのローグループを 1 回の push にまとめると、列の序数が Footer の示す値と食い違う
  const merged = new ParquetEncryptor(key);
  await merged.push(plain);
  const mismatch = await merged.finish().catch((error: unknown) => error);
  assert.instanceOf(mismatch, Error);

  // Footer を渡さなければ、末尾の長さと Magic を作れない
  const missing = new ParquetEncryptor(key);
  assert.instanceOf(await missing.finish().catch((error: unknown) => error), Error);

  // 完了した変換へ、さらにページを渡すことはできない
  assert.instanceOf(await missing.push(plain).catch((error: unknown) => error), Error);
});

/** 暗号化したファイルのモジュールの範囲を、先頭から順に返す。フッターの領域は含めない */
function modulesOf(encrypted: Uint8Array<ArrayBuffer>): { start: number; end: number }[] {
  const view = new DataView(encrypted.buffer, encrypted.byteOffset, encrypted.byteLength);
  const trailer = encrypted.length - 8;
  const footerStart = trailer - view.getUint32(trailer, true);
  const modules: { start: number; end: number }[] = [];
  let offset = 4;
  while (offset + 4 <= footerStart) {
    const end = offset + 4 + view.getUint32(offset, true);
    assert.isAtMost(end, footerStart, "モジュールがフッターの領域を越えている");
    modules.push({ start: offset, end });
    offset = end;
  }
  return modules;
}

/** 指定した範囲を、同じ位置の別のバイト列で置き換えた新しいバイト列を返す */
function replaceModule(
  target: Uint8Array<ArrayBuffer>,
  source: Uint8Array<ArrayBuffer>,
  range: { start: number; end: number },
): Uint8Array<ArrayBuffer> {
  const replaced = new Uint8Array(target);
  replaced.set(source.subarray(range.start, range.end), range.start);
  return replaced;
}

test("同じファイルの中で別のローグループのページを入れ替えると、序数の照合で復号に失敗する", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  // 内容の同じローグループを作り、ページのモジュールの長さを揃える
  const plain = await buildSegment(2, true, true);
  const encrypted = await encryptParquet(plain, key);
  const modules = modulesOf(encrypted);
  // 1 つのローグループは 3 列 × ヘッダーと本体の 6 モジュールである。
  // 並びが変わると、入れ替えるモジュールの意味も変わるため、数も確かめる
  assert.lengthOf(modules, 12, "ローグループ 2 つ分のモジュールが無い");
  const first = at(modules, 1);
  const second = at(modules, 7);
  assert.equal(
    first.end - first.start,
    second.end - second.start,
    "入れ替えるモジュールの長さが違う",
  );
  const damaged = new Uint8Array(encrypted);
  damaged.set(encrypted.subarray(second.start, second.end), first.start);
  damaged.set(encrypted.subarray(first.start, first.end), second.start);
  const result = await decryptParquet(damaged, key).catch((error: unknown) => error);
  assert.instanceOf(result, DOMException);
});

test("別のファイルのページを混ぜると、ファイル識別子の照合で復号に失敗する", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  // 同じ平文を 2 回暗号化すると、モジュールの配置は同じでファイル識別子だけが変わる
  const plain = await buildSegment(2, true);
  const first = await encryptParquet(plain, key);
  const second = await encryptParquet(plain, key);
  assert.equal(first.length, second.length, "同じ平文の暗号文の長さが違う");
  const modules = modulesOf(first);
  assert.isAtLeast(modules.length, 2, "モジュールが足りない");
  const damaged = replaceModule(first, second, at(modules, 1));
  const result = await decryptParquet(damaged, key).catch((error: unknown) => error);
  assert.instanceOf(result, DOMException);
});
