// Vite が解決する、ファイルの URL を得るための import の型。
declare module "*?url" {
  const url: string;
  export default url;
}
