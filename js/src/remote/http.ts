// HTTP の送信を差し替えるための型と、既定の fetch の呼び出し。

/** fetch と同じ引数を受け取る関数。テストでは実サービスへ送るためにだけ差し替える */
export type FetchLike = (url: string, init?: RequestInit) => Promise<Response>;

/** 既定の fetch を、this に依存しない関数として返す */
export const defaultFetch: FetchLike = (url, init) => fetch(url, init);
