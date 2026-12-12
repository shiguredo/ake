// OPFS の書き込みバッチ化で、ストリームへの write が何回になったかを測る。
//
// OPFS はブラウザのページから直接使えるため、worker を介さずに OpfsStorage を動かす。
// 連続した write が 1 回のストリーム書き込みにまとまることを確かめる。

import { OpfsStorage } from "../src/storage/opfs.ts";

/** 1 つの計測結果 */
export interface OpfsProfileCase {
  /** 計測の名前 */
  readonly name: string;
  /** アプリケーションが依頼した write の回数 */
  readonly writes: number;
  /** ストリームへ書き出した回数 */
  readonly streamWrites: number;
  /** 読み戻したバイト数 */
  readonly bytes: number;
}

/** 計測結果 */
export interface OpfsProfileResult {
  readonly cases: readonly OpfsProfileCase[];
}

declare global {
  interface Window {
    runOpfsProfile?: () => Promise<OpfsProfileResult>;
  }
}

/** 連続した write を 1 つのファイルへ書き、ストリームへの write 回数を測る */
async function runOpfsCase(
  name: string,
  writes: number,
  bytesPerWrite: number,
): Promise<OpfsProfileCase> {
  const directory = `opfs-profile-${crypto.randomUUID()}`;
  const storage = await OpfsStorage.open(directory);
  await storage.create("data");
  let offset = 0;
  for (let index = 0; index < writes; index += 1) {
    const bytes = new Uint8Array(bytesPerWrite);
    bytes.fill(index % 256);
    await storage.write("data", offset, bytes);
    offset += bytes.length;
  }
  await storage.sync("data");
  const streamWrites = storage.streamWriteCalls;
  const data = await storage.read("data");
  await storage.delete("data");
  await storage.close();
  return { name, writes, streamWrites, bytes: data.length };
}

/** 小さな連続 write と、1 MiB の上限を超える大きな連続 write を測る */
async function runOpfsProfile(): Promise<OpfsProfileResult> {
  return {
    cases: [await runOpfsCase("small", 100, 8), await runOpfsCase("large", 512, 6 * 1024)],
  };
}

window.runOpfsProfile = runOpfsProfile;
