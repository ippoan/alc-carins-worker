//! [`carins::redact::Redact`] の Workers での実装: auth-worker の named entrypoint `AlcRedactEntrypoint` の RPC
//! `extractVehicleDocument(pdf)` (Service Binding `ALC_REDACT`。型は ippoan/alc-notify-worker の `src/redact.rs`)。
//! auth-worker が ID token を作って alc-redact (GCP Cloud Run) を呼ぶ (SA の鍵はこの Worker に配らない)。
//!
//! エラーは段の label だけに落とす (ランタイムの生のエラー文・本文はログに出さない)。
//! このファイルは wasm 専用で、CI のテストと coverage の gate の外 (確かめるのは staging / 本番の実物)。

use carins::lineworks::Unreachable;
use carins::redact::Redact;
use futures_util::future::BoxFuture;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use worker::send::{SendFuture, SendWrapper};
use worker::{js_sys, Fetcher};

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(extends = js_sys::Object)]
    type AlcRedactRpc;

    #[wasm_bindgen(method, catch, js_name = extractVehicleDocument)]
    fn extract_vehicle_document(
        this: &AlcRedactRpc,
        pdf: &js_sys::ArrayBuffer,
    ) -> Result<js_sys::Promise, JsValue>;
}

pub struct RedactBinding(SendWrapper<AlcRedactRpc>);

impl RedactBinding {
    pub fn new(fetcher: Fetcher) -> Self {
        Self(SendWrapper::new(fetcher.into_rpc::<AlcRedactRpc>()))
    }
}

fn get(value: &JsValue, key: &str) -> Result<JsValue, Unreachable> {
    js_sys::Reflect::get(value, &JsValue::from_str(key)).map_err(|_| Unreachable("reply"))
}

impl Redact for RedactBinding {
    fn extract_vehicle_document(
        &self,
        pdf: Vec<u8>,
    ) -> BoxFuture<'_, Result<(u16, Vec<u8>), Unreachable>> {
        Box::pin(SendFuture::new(async move {
            let pdf = js_sys::Uint8Array::from(pdf.as_slice()).buffer();
            let promise = self
                .0
                .extract_vehicle_document(&pdf)
                .map_err(|_| Unreachable("rpc"))?;
            let value = JsFuture::from(promise)
                .await
                .map_err(|_| Unreachable("rpc"))?;
            let status = get(&value, "status")?
                .as_f64()
                .ok_or(Unreachable("reply"))?;
            let body = get(&value, "body")?
                .dyn_into::<js_sys::ArrayBuffer>()
                .map_err(|_| Unreachable("reply"))?;
            Ok((status as u16, js_sys::Uint8Array::new(&body).to_vec()))
        }))
    }
}
