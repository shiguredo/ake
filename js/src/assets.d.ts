// バンドラーが解決する、ファイルの URL を得るための import の型。
//
// 開発時は Vite が、配布用のビルドでは vite.config.ts のプラグインが解決する。

// ワーカーのエントリを、単独で読み込めるスクリプトの URL にする
declare module "*?worker&url" {
  const url: string;
  export default url;
}

// .wasm のファイルを、その URL にする
declare module "*.wasm?url" {
  const url: string;
  export default url;
}
