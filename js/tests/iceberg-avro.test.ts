// 最小限の Avro 実装 (iceberg/avro.ts) の符号化を確かめる単体テスト。
//
// manifest の符号化の全体は、E2E で DuckDB が manifest を読めることで確かめている。
// ここでは、その土台になるプリミティブと、Object Container File のヘッダーの構造を、
// 既知のバイト列として固定する。
//
// バイト列は 16 進数で書く。oxfmt は 16 進数の英字を小文字に揃え、oxlint の
// unicorn/number-literal-case は大文字を要求するため、このファイルでは後者を無効にする。
// oxlint-disable unicorn/number-literal-case

import { assert, test } from "vite-plus/test";

import { AvroBuffer, writeObjectContainerFile } from "../src/iceberg/avro.ts";

/** 指定した位置から Avro の long を読み、(値, 次の位置) を返す */
function readLongAt(bytes: Uint8Array, start: number): readonly [bigint, number] {
  let offset = start;
  let shift = 0n;
  let value = 0n;
  for (;;) {
    const byte = bytes[offset] ?? 0;
    offset += 1;
    value |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) {
      break;
    }
    shift += 7n;
  }
  // zigzag 符号化を戻す
  return [(value >> 1n) ^ -(value & 1n), offset];
}

/** 指定した位置から Avro の string を読み、(値, 次の位置) を返す */
function readStringAt(bytes: Uint8Array, start: number): readonly [string, number] {
  const [length, afterLength] = readLongAt(bytes, start);
  const end = afterLength + Number(length);
  return [new TextDecoder().decode(bytes.subarray(afterLength, end)), end];
}

/** OCF のヘッダーのメタデータを読み、(キーと値, 次の位置) を返す */
function readMetadata(
  bytes: Uint8Array,
  start: number,
): readonly [ReadonlyMap<string, string>, number] {
  const [count, afterCount] = readLongAt(bytes, start);
  const metadata = new Map<string, string>();
  let offset = afterCount;
  for (let index = 0; index < Number(count); index += 1) {
    const [key, afterKey] = readStringAt(bytes, offset);
    const [value, afterValue] = readStringAt(bytes, afterKey);
    metadata.set(key, value);
    offset = afterValue;
  }
  return [metadata, offset];
}

test("Avro の long は zigzag 符号化と可変長で書かれる", () => {
  const cases: readonly (readonly [bigint, readonly number[]])[] = [
    [0n, [0x00]],
    [1n, [0x02]],
    [-1n, [0x01]],
    [64n, [0x80, 0x01]],
    [-64n, [0x7f]],
  ];
  for (const [value, expected] of cases) {
    const buffer = new AvroBuffer();
    buffer.writeLong(value);
    assert.deepEqual([...buffer.toUint8Array()], [...expected], `value=${value}`);
  }
});

test("Avro の string は長さを書いてから本体を書き、bytes は本体だけを書く", () => {
  const buffer = new AvroBuffer();
  buffer.writeString("ab");
  // bytes のフィールドは、長さを呼び出し側が書く
  buffer.writeBytes(Uint8Array.of(0x01, 0x02));
  // "ab" は 2 バイトなので長さは zigzag で 0x04、その後ろに本体が続く
  assert.deepEqual([...buffer.toUint8Array()], [0x04, 0x61, 0x62, 0x01, 0x02]);
});

test("Avro の array は、要素の数、要素、0 の順に書く", () => {
  const buffer = new AvroBuffer();
  buffer.writeArrayStart(2);
  buffer.writeInt(1);
  buffer.writeInt(2);
  buffer.writeArrayEnd();
  // 個数の 2 は zigzag で 0x04、終端は 0x00
  assert.deepEqual([...buffer.toUint8Array()], [0x04, 0x02, 0x04, 0x00]);
});

test("Object Container File は、magic とメタデータとブロックを持つ", () => {
  const record = Uint8Array.of(0x02, 0x04);
  const schema = '{"type":"record","name":"r","fields":[]}';
  const file = writeObjectContainerFile({
    schema,
    metadata: new Map([["format-version", "3"]]),
    records: [record],
  });

  // magic は "Obj" とバージョン 1 である
  assert.deepEqual([...file.subarray(0, 4)], [0x4f, 0x62, 0x6a, 0x01]);

  // メタデータの map には、スキーマと codec と渡した値が入る
  const [metadata, afterMetadata] = readMetadata(file, 4);
  assert.equal(metadata.get("avro.schema"), schema);
  assert.equal(metadata.get("avro.codec"), "null");
  assert.equal(metadata.get("format-version"), "3");

  // map の終端 (0)、同期マーカー (16 バイト)、レコード数、ブロックの長さが続く
  const [terminator, afterTerminator] = readLongAt(file, afterMetadata);
  assert.equal(terminator, 0n);
  const [records, afterRecords] = readLongAt(file, afterTerminator + 16);
  assert.equal(records, 1n);
  const [blockLength, afterBlockLength] = readLongAt(file, afterRecords);
  assert.equal(blockLength, BigInt(record.length));
  assert.deepEqual(
    [...file.subarray(afterBlockLength, afterBlockLength + record.length)],
    [...record],
  );
  // ブロックのあとに、同期マーカーがもう一度ある
  assert.equal(afterBlockLength + record.length + 16, file.length);
});
