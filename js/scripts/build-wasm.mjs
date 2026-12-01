// ake-wasm をビルドし、wasm-bindgen で JavaScript との境界のコードと型定義を生成する。
//
// 生成物は src/wasm/ に置く。
//
// - ake_wasm.js: 境界のコード
// - ake_wasm.d.ts: 境界のコードの型定義
// - ake_wasm_bg.wasm: new URL("./wasm/ake_wasm_bg.wasm", import.meta.url) で参照される
import { execFileSync } from "node:child_process";
import { readFile, rm, stat } from "node:fs/promises";
import { join } from "node:path";

const packageDirectory = join(import.meta.dirname, "..");
const workspaceDirectory = join(packageDirectory, "..");
const outputDirectory = join(packageDirectory, "src/wasm");

/** Cargo.lock に記録されている wasm-bindgen クレートのバージョンを返す */
async function lockedVersion() {
  const lock = await readFile(join(workspaceDirectory, "Cargo.lock"), "utf8");
  const match = /\[\[package\]\]\nname = "wasm-bindgen"\nversion = "(?<version>[^"]+)"/u.exec(lock);
  const version = match?.groups?.version;
  if (version === undefined) {
    throw new Error("wasm-bindgen is not found in Cargo.lock");
  }
  return version;
}

/** インストールされている wasm-bindgen の CLI のバージョンを返す。なければ undefined を返す */
function installedVersion() {
  let version;
  try {
    // 出力は "wasm-bindgen 0.2.100" の形式である
    const output = execFileSync("wasm-bindgen", ["--version"], { encoding: "utf8" });
    version = output.trim().split(" ").at(-1);
  } catch {
    // コマンドが見つからない場合は、インストールされていないものとして扱う
  }
  return version;
}

// wasm-bindgen の CLI は、クレートと完全に同じバージョンでなければ生成に失敗する。
// 時間のかかるビルドの前に確かめ、揃える方法を案内する
const expected = await lockedVersion();
const actual = installedVersion();
if (actual !== expected) {
  console.error(
    `wasm-bindgen CLI version mismatch: expected=${expected}, actual=${actual ?? "not installed"}`,
  );
  console.error(`run: cargo install wasm-bindgen-cli --version ${expected} --locked`);
  process.exit(1);
}

execFileSync(
  "cargo",
  [
    "build",
    "--manifest-path",
    join(workspaceDirectory, "Cargo.toml"),
    "-p",
    "ake-wasm",
    "--target",
    "wasm32-unknown-unknown",
    "--release",
  ],
  { stdio: "inherit" },
);

// 前回の生成物に、今回は生成されないファイルが残らないようにする
await rm(outputDirectory, { recursive: true, force: true });
execFileSync(
  "wasm-bindgen",
  [
    "--target",
    "web",
    // .wasm は呼び出し側が明示的に渡す。境界のコードに既定の URL を埋め込まない
    "--omit-default-module-path",
    "--out-dir",
    outputDirectory,
    join(workspaceDirectory, "target/wasm32-unknown-unknown/release/ake_wasm.wasm"),
  ],
  { stdio: "inherit" },
);

const { size } = await stat(join(outputDirectory, "ake_wasm_bg.wasm"));
console.log(`generated ake_wasm_bg.wasm: ${size} bytes`);
