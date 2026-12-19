//! [`carins::lineworks::Lineworks`] の Workers での実装: Service Binding `ALC_LINEWORKS` の Fetcher
//! (ippoan/alc-trouble-worker の `src/service.rs` から、要る 1 本だけにしたもの。Fetcher と future は JS の値で
//! `Send` でないので、`worker::send` の `SendWrapper`・`SendFuture` で包む。Workers は単一 thread)。
//!
//! エラーは段の label だけに落とす (ランタイムの生のエラー文・本文はログに出さない)。
//! このファイルは wasm 専用で、CI のテストと coverage の gate の外 (確かめるのは staging / 本番の実物)。

use carins::lineworks::{Lineworks, Unreachable, SEND_PATH};
use futures_util::future::BoxFuture;
use wasm_bindgen::JsValue;
use worker::send::{SendFuture, SendWrapper};
use worker::{Fetcher, Headers, Method, Request, RequestInit};

/// URL の host は名目の値 (Service Binding は host で経路が決まらない)
const NOMINAL_ORIGIN: &str = "https://service-binding";

pub struct LineworksBinding(SendWrapper<Fetcher>);

impl LineworksBinding {
    pub fn new(fetcher: Fetcher) -> Self {
        Self(SendWrapper::new(fetcher))
    }
}

impl Lineworks for LineworksBinding {
    fn send(&self, body: String) -> BoxFuture<'_, Result<u16, Unreachable>> {
        Box::pin(SendFuture::new(async move {
            let headers = Headers::new();
            headers
                .set("Content-Type", "application/json")
                .map_err(|_| Unreachable("headers"))?;
            let mut init = RequestInit::new();
            init.with_method(Method::Post)
                .with_headers(headers)
                .with_body(Some(JsValue::from_str(&body)));
            let request = Request::new_with_init(&format!("{NOMINAL_ORIGIN}{SEND_PATH}"), &init)
                .map_err(|_| Unreachable("request"))?;
            let resp = self
                .0
                .fetch_request(request)
                .await
                .map_err(|_| Unreachable("fetch"))?;
            Ok(resp.status().as_u16())
        }))
    }
}
