//! LINE WORKS への送信。API はこの Worker では叩かず、ippoan/alc-lineworks-worker の
//! `POST /api/internal/lineworks/send` を Service Binding `ALC_LINEWORKS` で呼ぶ (Bot の秘密値はこの Worker に来ない)。
//! Worker の実装は直下の `src/lineworks.rs` (Fetcher)、テストはモックに差し替える
//! (型は ippoan/alc-trouble-worker の `service.rs` から、要る 1 本だけにしたもの)。
//!
//! **送信の口は宛先の行の id から会社を引き、呼び手の会社を見ない。** 渡してよいのは、自分の会社の行だと DB が
//! 保証している id だけ (`maintenance_new_vehicle_notify_targets` の複合の外部キー)。
//! await を `tenant_tx` の閉包の中に入れない。

use std::sync::Arc;

use futures_util::future::BoxFuture;
use serde_json::json;
use uuid::Uuid;

pub const SEND_PATH: &str = "/api/internal/lineworks/send";

/// 届かなかった (fetch の失敗など)。中身はログに出す段の label
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unreachable(pub &'static str);

pub trait Lineworks: Send + Sync {
    /// [`SEND_PATH`] に JSON の `body` を POST し、応答の status を返す
    fn send(&self, body: String) -> BoxFuture<'_, Result<u16, Unreachable>>;
}

pub type SharedLineworks = Arc<dyn Lineworks>;

/// 宛先 (どちらも DB の行の id。LINE WORKS 側の id ではない)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Channel(Uuid),
    Recipient(Uuid),
}

/// 1 通送る。失敗はログに出してよい語 (本文・宛先を含まない) で返す
pub async fn send(lw: &SharedLineworks, target: Target, text: &str) -> Result<(), String> {
    let body = match target {
        Target::Channel(id) => json!({"channel_id": id, "text": text}),
        Target::Recipient(id) => json!({"recipient_id": id, "text": text}),
    };
    match lw.send(body.to_string()).await {
        Ok(s) if (200..300).contains(&s) => Ok(()),
        Ok(s) => Err(format!("status {s}")),
        Err(Unreachable(l)) => Err(l.to_owned()),
    }
}
