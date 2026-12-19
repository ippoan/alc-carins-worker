//! 車両の書類の PDF から登録番号を読む。AI (Gemini) はこの Worker では叩かず、auth-worker の named entrypoint
//! `AlcRedactEntrypoint` の RPC `extractVehicleDocument` (Service Binding `ALC_REDACT`) → ippoan/alc-redact で読む。
//! Worker の実装は直下の `src/redact.rs`、テストはモックに差し替える。

use std::sync::Arc;

use futures_util::future::BoxFuture;
use serde::Deserialize;

use crate::lineworks::Unreachable;

pub trait Redact: Send + Sync {
    /// PDF を渡し、応答の (status, 本文) を返す
    fn extract_vehicle_document(
        &self,
        pdf: Vec<u8>,
    ) -> BoxFuture<'_, Result<(u16, Vec<u8>), Unreachable>>;
}

pub type SharedRedact = Arc<dyn Redact>;

#[derive(Deserialize)]
struct VehicleDocument {
    vehicle_numbers: Vec<String>,
}

/// 書類に書かれた登録番号。失敗はログに出してよい語 (本文・番号を含まない) で返す
pub async fn read_numbers(redact: &SharedRedact, pdf: Vec<u8>) -> Result<Vec<String>, String> {
    let (status, body) = redact
        .extract_vehicle_document(pdf)
        .await
        .map_err(|Unreachable(stage)| stage.to_owned())?;
    if status != 200 {
        return Err(format!("status {status}"));
    }
    serde_json::from_slice::<VehicleDocument>(&body)
        .map(|d| d.vehicle_numbers)
        .map_err(|_| "body".to_owned())
}
