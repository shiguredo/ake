//! エンジンが依頼する I/O 操作の取り出しを提供する。
//!
//! [`Engine::poll_action`] で操作を 1 つ取り出すと、その内容をエンジンのオブジェクトが
//! 保持する。内容は `action` で始まるメソッドで読み出す。

use std::string::String;
use std::vec::Vec;

use ake::action::Action;
use wasm_bindgen::prelude::wasm_bindgen;

use crate::engine::Engine;
use crate::kind::ActionKind;

#[wasm_bindgen]
impl Engine {
    /// 次に実行すべき I/O 操作を取り出し、その種類を返す。
    ///
    /// 実行すべき操作がない場合は `undefined` を返す。
    /// 前回取り出した操作の内容は破棄される。
    #[wasm_bindgen(js_name = pollAction)]
    pub fn poll_action(&mut self) -> Option<ActionKind> {
        self.action = self.engine.poll_action();
        Some(match self.action.as_ref()? {
            Action::List { .. } => ActionKind::List,
            Action::Create { .. } => ActionKind::Create,
            Action::Write { .. } => ActionKind::Write,
            Action::Sync { .. } => ActionKind::Sync,
            Action::Rename { .. } => ActionKind::Rename,
            Action::Delete { .. } => ActionKind::Delete,
            Action::Read { .. } => ActionKind::Read,
            Action::DeleteDirectory { .. } => ActionKind::DeleteDirectory,
        })
    }

    /// 取り出した操作の ID を返す。操作がない場合は 0 を返す。
    #[wasm_bindgen(js_name = actionOperation)]
    pub fn action_operation(&self) -> u64 {
        self.action
            .as_ref()
            .map_or_default(|action| action.operation().get())
    }

    /// 取り出した操作の対象のパスを返す。
    ///
    /// 名前の変更では変更前のパスを返す。パスを持たない操作では空文字列を返す。
    #[wasm_bindgen(js_name = actionPath)]
    pub fn action_path(&self) -> String {
        match &self.action {
            Some(
                Action::Create { path, .. }
                | Action::Write { path, .. }
                | Action::Sync { path, .. }
                | Action::Delete { path, .. }
                | Action::DeleteDirectory { path, .. }
                | Action::Read { path, .. }
                | Action::Rename { from: path, .. },
            ) => path.clone(),
            Some(Action::List { .. }) | None => String::new(),
        }
    }

    /// 取り出した名前の変更の、変更後のパスを返す。
    ///
    /// 名前の変更以外の操作では空文字列を返す。
    #[wasm_bindgen(js_name = actionRenameTarget)]
    pub fn action_rename_target(&self) -> String {
        match &self.action {
            Some(Action::Rename { to, .. }) => to.clone(),
            _ => String::new(),
        }
    }

    /// 取り出した書き込みの、ファイル先頭からの絶対オフセットを返す。
    ///
    /// 書き込み以外の操作では 0 を返す。
    #[wasm_bindgen(js_name = actionOffset)]
    pub fn action_offset(&self) -> u64 {
        match &self.action {
            Some(Action::Write { offset, .. }) => *offset,
            _ => 0,
        }
    }

    /// 取り出した書き込みの、書き込むバイト列を取り出して返す。
    ///
    /// バイト列の所有権は呼び出し側へ移るため、同じ操作に対して 2 回目以降は
    /// 空のバイト列を返す。書き込み以外の操作でも空のバイト列を返す。
    #[wasm_bindgen(js_name = takeActionBytes)]
    pub fn take_action_bytes(&mut self) -> Vec<u8> {
        match &mut self.action {
            Some(Action::Write { bytes, .. }) => core::mem::take(bytes),
            _ => Vec::new(),
        }
    }
}
