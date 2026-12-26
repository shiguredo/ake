//! Ake のエンジンと `std::fs` の I/O を、専用スレッドで動かす最小限の例。
//!
//! `ake` は Sans I/O であるため、実行すべき I/O を `Action` として出力する。この例では
//! `std::fs` でその I/O を実行し、エンジンごと 1 本のスレッドに閉じ込める。
//!
//! Parquet のエンコードと Zstd 圧縮は `Engine` の呼び出しの中で同期的に走る。そのため、
//! tokio のワーカースレッドで直接動かすと executor を止めてしまう。エンジンを専用スレッドに
//! 置けば、呼び出し側のランタイムに関係なく同じ仕組みを使える。
//!
//! ハンドルのメソッドは、ワーカーの結果が返るまで呼び出し側をブロックする。非同期
//! ランタイムから使う場合は `spawn_blocking` などで外へ出すこと。
//!
//! 1 つのストアを同時に開けるエンジンは 1 つだけである。この例では排他を行わない。
//!
//! ```bash
//! cargo run --example native_store
//! ```

use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ake::action::Action;
use ake::config::EngineConfig;
use ake::engine::Engine;
use ake::event::{Event, FileEntry};
use ake::id::TableId;
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::schema::{DataType, Field, Schema};

/// スレッドをまたいで返すエラー。
type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// エンジンへ時刻を通知する間隔。
const TICK_INTERVAL: Duration = Duration::from_secs(1);

/// ワーカーが操作の結果を返すための送信側。
type Reply<T> = SyncSender<Result<T, BoxError>>;

/// ワーカーへ送る操作。
enum Command {
    /// テーブルを作る。
    CreateTable {
        /// テーブル名。
        name: String,
        /// スキーマ。
        schema: Schema,
        /// 結果の送信先。
        reply: Reply<TableId>,
    },
    /// 行を追加する。
    Append {
        /// 追加先のテーブル。
        table: TableId,
        /// 追加するバッチ。
        batch: ColumnBatch,
        /// 結果の送信先。
        reply: Reply<()>,
    },
    /// コミットする。
    Commit {
        /// 結果の送信先。
        reply: Reply<()>,
    },
    /// ストアを閉じる。
    Close {
        /// 結果の送信先。
        reply: Reply<()>,
    },
}

/// 専用スレッドでエンジンを動かすハンドル。
struct Store {
    /// ワーカーへのコマンド送信側。
    commands: SyncSender<Command>,
    /// ワーカーのスレッド。
    worker: JoinHandle<()>,
}

impl Store {
    /// ストアを開き、起動時の復旧が完了するまで待つ。
    fn open<P: AsRef<Path>>(root: P, config: EngineConfig) -> Result<Self, BoxError> {
        let root = root.as_ref().to_path_buf();
        let (commands_tx, commands_rx) = mpsc::sync_channel(4);
        let (startup_tx, startup_rx) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("ake-native-store".to_string())
            .spawn(move || match Worker::new(root, config) {
                Ok(mut worker) => {
                    let _ = startup_tx.send(Ok(()));
                    worker.run(commands_rx);
                }
                Err(error) => {
                    let _ = startup_tx.send(Err(error));
                }
            })?;
        match startup_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                commands: commands_tx,
                worker,
            }),
            Ok(Err(error)) => {
                let _ = worker.join();
                Err(error)
            }
            Err(_) => {
                let _ = worker.join();
                Err(worker_error())
            }
        }
    }

    /// テーブルを作る。
    fn create_table(&self, name: &str, schema: Schema) -> Result<TableId, BoxError> {
        self.request(|reply| Command::CreateTable {
            name: name.to_string(),
            schema,
            reply,
        })
    }

    /// 行を追加する。バッチの所有権をワーカーへ渡す。
    fn append(&self, table: TableId, batch: ColumnBatch) -> Result<(), BoxError> {
        self.request(|reply| Command::Append {
            table,
            batch,
            reply,
        })
    }

    /// 追加した行を確定し、公開が終わるまで待つ。
    fn commit(&self) -> Result<(), BoxError> {
        self.request(|reply| Command::Commit { reply })
    }

    /// ストアを閉じる。未コミットの行は保存されない。
    fn close(self) -> Result<(), BoxError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.commands
            .send(Command::Close { reply: reply_tx })
            .map_err(|_| worker_error())?;
        let result = reply_rx.recv().map_err(|_| worker_error())?;
        self.worker.join().map_err(|_| worker_error())?;
        result
    }

    /// ワーカーへコマンドを送り、結果を待つ。
    fn request<T>(&self, command: impl FnOnce(Reply<T>) -> Command) -> Result<T, BoxError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.commands
            .send(command(reply_tx))
            .map_err(|_| closed_error())?;
        reply_rx.recv().map_err(|_| worker_error())?
    }
}

/// エンジンとファイル I/O を所有するワーカーの状態。
struct Worker {
    /// エンジン。
    engine: Engine,
    /// ストアのルート。
    root: PathBuf,
    /// 単調時計の起点。
    started: Instant,
    /// 最後にティックを送った時刻。
    last_tick: Instant,
    /// エンジンへ渡す単調時計の初期値。
    initial_monotonic_ms: u64,
    /// 直近のコミットが成功したかどうか。
    commit_outcome: Option<bool>,
}

impl Worker {
    /// エンジンとファイル操作を作り、起動時の復旧を済ませる。
    fn new(root: PathBuf, config: EngineConfig) -> Result<Self, BoxError> {
        let initial_monotonic_ms = config.initial_monotonic_ms;
        let started = Instant::now();
        let engine = Engine::new(config)?;
        fs::create_dir_all(&root)?;
        let mut worker = Self {
            engine,
            root,
            started,
            last_tick: started,
            initial_monotonic_ms,
            commit_outcome: None,
        };
        worker.recover()?;
        worker.last_tick = Instant::now();
        Ok(worker)
    }

    /// 起動時の復旧を、依頼された I/O がなくなるまで進める。
    fn recover(&mut self) -> Result<(), BoxError> {
        while let Some(action) = self.engine.poll_action() {
            let event = self.execute(action);
            self.engine.handle_event(event).map_err(boxed)?;
        }
        while let Some(notification) = self.engine.poll_notification() {
            match notification {
                Notification::Ready { .. } => return Ok(()),
                Notification::RecoveryFailed { reason } => {
                    return Err(boxed(io::Error::other(format!(
                        "recovery failed: {reason}"
                    ))));
                }
                other => eprintln!("ake: {other:?}"),
            }
        }
        Err(boxed(io::Error::other("engine did not become ready")))
    }

    /// コマンドを処理し、一定間隔でエンジンへ時刻を通知する。
    fn run(&mut self, commands: Receiver<Command>) {
        loop {
            match commands.recv_timeout(TICK_INTERVAL.saturating_sub(self.last_tick.elapsed())) {
                Ok(command) => {
                    if !self.handle_command(command) {
                        break;
                    }
                }
                Err(RecvTimeoutError::Timeout) => self.tick(),
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
        // 送信側が先に消えた場合も、依頼済みの I/O は片付ける
        let _ = self.run_actions();
    }

    /// コマンドを 1 つ処理する。続ける場合は true、終了する場合は false を返す。
    fn handle_command(&mut self, command: Command) -> bool {
        match command {
            Command::CreateTable {
                name,
                schema,
                reply,
            } => {
                let result = self.engine.create_table(&name, schema).map_err(boxed);
                let _ = reply.send(result);
            }
            Command::Append {
                table,
                batch,
                reply,
            } => {
                let now_ms = self.now_ms();
                let result = self
                    .engine
                    .append_owned(table, batch, now_ms)
                    .map_err(boxed);
                let result = match result {
                    Ok(()) => self.run_actions(),
                    Err(error) => Err(error),
                };
                let _ = reply.send(result);
            }
            Command::Commit { reply } => {
                let result = self.commit();
                let _ = reply.send(result);
            }
            Command::Close { reply } => {
                let result = self.run_actions();
                let _ = reply.send(result);
                return false;
            }
        }
        true
    }

    /// コミットを依頼し、完了または失敗の通知が届くまで I/O を進める。
    fn commit(&mut self) -> Result<(), BoxError> {
        self.engine.commit().map_err(boxed)?;
        self.run_actions()?;
        match self.commit_outcome.take() {
            Some(true) => Ok(()),
            Some(false) => Err(boxed(io::Error::other(
                "commit failed: some rows were lost",
            ))),
            None => Err(boxed(io::Error::other(
                "engine did not send a commit result",
            ))),
        }
    }

    /// エンジンが依頼した I/O を、依頼がなくなるまで順に実行する。
    fn run_actions(&mut self) -> Result<(), BoxError> {
        while let Some(action) = self.engine.poll_action() {
            let event = self.execute(action);
            self.engine.handle_event(event).map_err(boxed)?;
            self.drain_notifications();
        }
        self.drain_notifications();
        Ok(())
    }

    /// I/O 操作を 1 つ実行し、エンジンへ返すイベントを作る。
    fn execute(&mut self, action: Action) -> Event {
        let operation = action.operation();
        let result = match action {
            Action::List { .. } => self
                .list()
                .map(|entries| Event::Listed { operation, entries }),
            Action::Read { path, .. } => self
                .read(&path)
                .map(|bytes| Event::ReadCompleted { operation, bytes }),
            Action::Create { path, .. } => self
                .create(&path)
                .map(|()| Event::IoCompleted { operation }),
            Action::Write {
                path,
                offset,
                bytes,
                ..
            } => self
                .write(&path, offset, &bytes)
                .map(|()| Event::IoCompleted { operation }),
            Action::Sync { path, .. } => {
                self.sync(&path).map(|()| Event::IoCompleted { operation })
            }
            Action::Rename { from, to, .. } => self
                .rename(&from, &to)
                .map(|()| Event::IoCompleted { operation }),
            Action::Delete { path, .. } => self
                .delete(&path)
                .map(|()| Event::IoCompleted { operation }),
            Action::DeleteDirectory { path, .. } => self
                .delete_directory(&path)
                .map(|()| Event::IoCompleted { operation }),
        };
        match result {
            Ok(event) => event,
            Err(error) => {
                eprintln!("ake: i/o failed: {error}");
                Event::IoFailed { operation }
            }
        }
    }

    /// エンジンからの通知をすべて取り出して処理する。
    fn drain_notifications(&mut self) {
        while let Some(notification) = self.engine.poll_notification() {
            match notification {
                Notification::CommitCompleted { .. } => self.commit_outcome = Some(true),
                Notification::CommitFailed { .. } => self.commit_outcome = Some(false),
                Notification::SegmentSealed { segment } => {
                    eprintln!(
                        "ake: sealed segment: path={} rows={:?}",
                        segment.path, segment.num_rows
                    );
                }
                Notification::SegmentFailed { lost_rows, .. } => {
                    eprintln!("ake: segment failed: lost_rows={lost_rows}");
                }
                other => eprintln!("ake: {other:?}"),
            }
        }
    }

    /// エンジンへ時刻の経過を通知し、依頼された I/O を進める。
    fn tick(&mut self) {
        self.last_tick = Instant::now();
        let now_ms = self.now_ms();
        if let Err(error) = self.engine.handle_event(Event::Tick { now_ms }) {
            eprintln!("ake: tick failed: {error}");
            return;
        }
        if let Err(error) = self.run_actions() {
            eprintln!("ake: tick failed: {error}");
        }
    }

    /// エンジンへ渡す単調時計の現在値を返す。
    fn now_ms(&self) -> u64 {
        let elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.initial_monotonic_ms.saturating_add(elapsed_ms)
    }

    /// ストアにあるすべてのファイルを列挙する。
    fn list(&self) -> io::Result<Vec<FileEntry>> {
        let mut entries = Vec::new();
        list_directory(&self.root, &self.root, &mut entries)?;
        entries.sort_by(|left, right| left.path.cmp(&right.path));
        Ok(entries)
    }

    /// 空のファイルを作る。既にある場合は中身を空にする。
    fn create(&self, path: &str) -> io::Result<()> {
        let path = self.resolve(path)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        File::create(path)?;
        Ok(())
    }

    /// ファイルの末尾へバイト列を書き込む。
    fn write(&self, path: &str, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let path = self.resolve(path)?;
        let mut file = OpenOptions::new().write(true).open(path)?;
        if file.metadata()?.len() != offset {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "file size does not match the write offset",
            ));
        }
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(bytes)?;
        Ok(())
    }

    /// ファイルの内容をストレージへ同期する。
    fn sync(&self, path: &str) -> io::Result<()> {
        OpenOptions::new()
            .write(true)
            .open(self.resolve(path)?)?
            .sync_all()
    }

    /// ファイルの名前を変える。既にある宛先は上書きしない。
    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let from = self.resolve(from)?;
        let to = self.resolve(to)?;
        if fs::symlink_metadata(&to).is_ok() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("refusing to overwrite: {}", to.display()),
            ));
        }
        if let Some(parent) = to.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::rename(from, to)
    }

    /// ファイルの全体を読む。
    fn read(&self, path: &str) -> io::Result<Vec<u8>> {
        fs::read(self.resolve(path)?)
    }

    /// ファイルを削除する。存在しない場合は成功として扱う。
    fn delete(&self, path: &str) -> io::Result<()> {
        match fs::remove_file(self.resolve(path)?) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// ディレクトリを再帰的に削除する。存在しない場合は成功として扱う。
    fn delete_directory(&self, path: &str) -> io::Result<()> {
        match fs::remove_dir_all(self.resolve(path)?) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// ストアの相対パスを、ルートからの絶対パスにする。
    fn resolve(&self, path: &str) -> io::Result<PathBuf> {
        let mut resolved = self.root.clone();
        for component in path.split('/') {
            if component.is_empty()
                || component == "."
                || component == ".."
                || component.contains('\\')
                || component.contains(':')
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid store path: {path}"),
                ));
            }
            resolved.push(component);
        }
        Ok(resolved)
    }
}

/// ディレクトリを再帰的にたどり、ファイルを追加する。
fn list_directory(root: &Path, directory: &Path, entries: &mut Vec<FileEntry>) -> io::Result<()> {
    let read_dir = match fs::read_dir(directory) {
        Ok(read_dir) => read_dir,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in read_dir {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let path = entry.path();
        if file_type.is_dir() {
            list_directory(root, &path, entries)?;
        } else if file_type.is_file() {
            let relative = path.strip_prefix(root).map_err(io::Error::other)?;
            entries.push(FileEntry {
                path: relative_to_slash(relative),
                size: entry.metadata()?.len(),
            });
        }
        // シンボリックリンクは辿らない
    }
    Ok(())
}

/// パスを `/` 区切りのストア相対パスにする。
fn relative_to_slash(path: &Path) -> String {
    path.components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

/// エラーを `BoxError` にする。
fn boxed(error: impl std::error::Error + Send + Sync + 'static) -> BoxError {
    Box::new(error)
}

/// ストアが閉じていることを表すエラーを作る。
fn closed_error() -> BoxError {
    Box::new(io::Error::other("store is closed"))
}

/// ワーカーが停止したことを表すエラーを作る。
fn worker_error() -> BoxError {
    Box::new(io::Error::other("store worker stopped"))
}

/// 現在の実時刻を、エポックからのミリ秒で返す。
fn now_wall_ms() -> u64 {
    let Ok(elapsed) = SystemTime::now().duration_since(UNIX_EPOCH) else {
        return 0;
    };
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

fn main() -> Result<(), BoxError> {
    // 実行するたびに同じ場所を使い、前回の結果は消す
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/native_store");
    let _ = fs::remove_dir_all(&root);

    let mut config = EngineConfig::new();
    config.initial_wall_ms = now_wall_ms();
    let store = Store::open(&root, config)?;
    let schema = Schema::new(vec![
        Field::new("timestamp_ms", DataType::Int64),
        Field::new("kind", DataType::String),
        Field::new("packets_received", DataType::Int64),
    ])?;
    let table = store.create_table("rtc_stats", schema)?;
    let batch = ColumnBatch::new(vec![
        Column::int64(vec![1_000, 2_000, 3_000]),
        Column::string(vec![
            "audio".to_string(),
            "video".to_string(),
            "audio".to_string(),
        ]),
        Column::int64(vec![100, 200, 300]),
    ])?;
    store.append(table, batch)?;
    store.commit()?;
    store.close()?;
    println!("store: {}", root.display());
    Ok(())
}
