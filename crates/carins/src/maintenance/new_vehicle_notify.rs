//! 新しく登録された車両を LINE WORKS へ知らせる ([`crate::maintenance::new_vehicles`] の続き。rust には無い口)。
//!
//! - `GET /maintenance/new-vehicle-notify` — 今の通知先と選択肢。選択肢は id と名前だけ
//!   (宛先の一覧の口 `/api/notify/recipients` は電話・メールも返すので、画面に使わせない)
//! - `PUT /maintenance/new-vehicle-notify` — `{lineworks_channel_id, notify_recipient_id}` のどちらか一方。どちらも
//!   null なら送らない。204。**管理者だけ** (403)。両方・自分の会社に無い・使えない宛先は 400
//!
//! 送るのは車検証の JSON を取り込んだ直後 ([`notify_new`]。`POST /files` から)。対象は、一覧に出る車両のうち、
//! まだ知らせておらず、除外しておらず、最初の車検証を通知先を決めた後に取り込んだもの。
//!
//! - 先に `notified_at` を付け、付けられた 1 人だけが送る (同時に取り込んでも 2 通にならない)。送れなければ外し、
//!   次の車検証の取り込みで送り直す。付けた後に Worker が落ちると、その車両は知らされない (2 通送らない方を選ぶ)
//! - 1 回の取り込みで最初に失敗したらそこで止める (直らない失敗で、取り込みを台数ぶん待たせない)
//! - 失敗しても取り込みの応答は変えない。ログは固定の語と status だけ

use std::collections::HashMap;

use alc_core_wasm::{AuthUser, TenantId};
use alc_worker_db::{PgClient, TxOutput};
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Extension, Json, Router};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use tokio_postgres::types::Type;
use tokio_postgres::Error;
use uuid::Uuid;

use crate::lineworks::{send, Target};
use crate::maintenance::new_vehicles::{
    certificates, new_vehicles, since, Certificate, NewVehicle,
};
use crate::AppState;

/// 本文に載せる画面
const PAGE_URL: &str = "https://maintenance.ippoan.org/new-vehicles";

pub mod sql {
    pub const GET: &str = "SELECT lineworks_channel_id, notify_recipient_id, notify_from \
         FROM alc_api.maintenance_new_vehicle_notify WHERE tenant_id = $1";

    /// Bot が今いるトークルーム。名前が無ければ LINE WORKS 側の id
    pub const CHANNELS: &str = "SELECT id, COALESCE(NULLIF(btrim(title), ''), channel_id) \
         FROM alc_api.lineworks_channels WHERE tenant_id = $1 AND active ORDER BY 2, id";

    pub const RECIPIENTS: &str = "SELECT id, name FROM alc_api.notify_recipients \
         WHERE tenant_id = $1 AND provider = 'lineworks' AND enabled ORDER BY name, id";

    /// 選択肢に無い宛先なら 0 行。「送らない」から宛先を決めたときに `notify_from` を今にする
    pub const PUT: &str = "INSERT INTO alc_api.maintenance_new_vehicle_notify AS n \
             (tenant_id, lineworks_channel_id, notify_recipient_id) \
         SELECT $1, $2, $3 \
         WHERE ($2 IS NULL OR EXISTS (SELECT 1 FROM alc_api.lineworks_channels \
                 WHERE tenant_id = $1 AND id = $2 AND active)) \
           AND ($3 IS NULL OR EXISTS (SELECT 1 FROM alc_api.notify_recipients \
                 WHERE tenant_id = $1 AND id = $3 AND provider = 'lineworks' AND enabled)) \
         ON CONFLICT (tenant_id) DO UPDATE SET \
             lineworks_channel_id = EXCLUDED.lineworks_channel_id, \
             notify_recipient_id = EXCLUDED.notify_recipient_id, \
             notify_from = CASE WHEN n.lineworks_channel_id IS NULL AND n.notify_recipient_id IS NULL \
                 THEN now() ELSE n.notify_from END";

    /// 既に知らせた車両なら 0 行
    pub const CLAIM: &str = "INSERT INTO alc_api.maintenance_new_vehicles AS nv \
             (tenant_id, car_id, notified_at) VALUES ($1, $2, now()) \
         ON CONFLICT (tenant_id, car_id) DO UPDATE SET notified_at = now() \
         WHERE nv.notified_at IS NULL";

    pub const RELEASE: &str = "UPDATE alc_api.maintenance_new_vehicles SET notified_at = NULL \
         WHERE tenant_id = $1 AND car_id = $2";
}

#[derive(Debug, Clone, Copy)]
pub struct Settings {
    pub lineworks_channel_id: Option<Uuid>,
    pub notify_recipient_id: Option<Uuid>,
    pub notify_from: DateTime<Utc>,
}

impl TxOutput for Settings {}

impl Settings {
    fn target(&self) -> Option<Target> {
        self.lineworks_channel_id
            .map(Target::Channel)
            .or(self.notify_recipient_id.map(Target::Recipient))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Choice {
    pub id: Uuid,
    pub name: String,
}

impl TxOutput for Choice {}

#[derive(Debug, Serialize)]
pub struct NotifyResponse {
    pub lineworks_channel_id: Option<Uuid>,
    pub notify_recipient_id: Option<Uuid>,
    pub channels: Vec<Choice>,
    pub recipients: Vec<Choice>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
pub struct NotifyRequest {
    pub lineworks_channel_id: Option<Uuid>,
    pub notify_recipient_id: Option<Uuid>,
}

async fn settings(pg: &mut PgClient, tenant_id: Uuid) -> Result<Option<Settings>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let row = tx
                .query_typed_opt(sql::GET, &[(&tenant_id, Type::UUID)])
                .await?;
            Ok(row.map(|r| Settings {
                lineworks_channel_id: r.get(0),
                notify_recipient_id: r.get(1),
                notify_from: r.get(2),
            }))
        })
    })
    .await
}

async fn choices(
    pg: &mut PgClient,
    tenant_id: Uuid,
    stmt: &'static str,
) -> Result<Vec<Choice>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx.query_typed(stmt, &[(&tenant_id, Type::UUID)]).await?;
            Ok(rows
                .iter()
                .map(|r| Choice {
                    id: r.get(0),
                    name: r.get(1),
                })
                .collect())
        })
    })
    .await
}

async fn read(pg: &mut PgClient, tenant_id: Uuid) -> Result<NotifyResponse, Error> {
    let current = settings(pg, tenant_id).await?;
    Ok(NotifyResponse {
        lineworks_channel_id: current.and_then(|s| s.lineworks_channel_id),
        notify_recipient_id: current.and_then(|s| s.notify_recipient_id),
        channels: choices(pg, tenant_id, sql::CHANNELS).await?,
        recipients: choices(pg, tenant_id, sql::RECIPIENTS).await?,
    })
}

async fn save(pg: &mut PgClient, tenant_id: Uuid, req: NotifyRequest) -> Result<bool, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let n = tx
                .execute_typed(
                    sql::PUT,
                    &[
                        (&tenant_id, Type::UUID),
                        (&req.lineworks_channel_id, Type::UUID),
                        (&req.notify_recipient_id, Type::UUID),
                    ],
                )
                .await?;
            Ok(n > 0)
        })
    })
    .await
}

/// `stmt` は [`sql::CLAIM`] か [`sql::RELEASE`]
async fn mark(
    pg: &mut PgClient,
    tenant_id: Uuid,
    car_id: String,
    stmt: &'static str,
) -> Result<bool, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let n = tx
                .execute_typed(stmt, &[(&tenant_id, Type::UUID), (&car_id, Type::TEXT)])
                .await?;
            Ok(n > 0)
        })
    })
    .await
}

/// まだ知らせていない車両 (登録年月日の古い順)
pub fn unnotified(
    certs: Vec<Certificate>,
    since: NaiveDate,
    notify_from: DateTime<Utc>,
) -> Vec<NewVehicle> {
    let mut skip: HashMap<String, bool> = HashMap::new();
    for c in &certs {
        *skip.entry(c.vehicle.car_id.clone()).or_default() |=
            c.notified || c.vehicle.excluded_at.is_some() || c.imported_at < notify_from;
    }
    let mut out = new_vehicles(certs, since);
    out.retain(|v| !skip[&v.car_id]);
    out.reverse();
    out
}

pub fn message(v: &NewVehicle) -> String {
    let registered = v.registered_on.map(|d| d.to_string()).unwrap_or_default();
    format!(
        "新しい車両が登録されました。\n登録番号: {}\n車体の形状: {}\n車名: {}\n登録年月日: {registered}\n\n\
         書類がそろったら「受付完了」を押してください。\n{PAGE_URL}",
        v.registration_number, v.car_shape, v.car_name
    )
}

/// 車検証の JSON を取り込んだ後に呼ぶ。失敗はログに出すだけ
pub async fn notify_new(state: &AppState, pg: &mut PgClient, tenant_id: Uuid) {
    if let Err(e) = notify_all(state, pg, tenant_id).await {
        state.db_fail("new-vehicle notify", &e);
    }
}

async fn notify_all(state: &AppState, pg: &mut PgClient, tenant_id: Uuid) -> Result<(), Error> {
    let Some(lw) = &state.lineworks else {
        return Ok(());
    };
    let Some(current) = settings(pg, tenant_id).await? else {
        return Ok(());
    };
    let Some(target) = current.target() else {
        return Ok(());
    };
    let certs = certificates(pg, tenant_id).await?;
    for v in unnotified(certs, since(), current.notify_from) {
        if mark(pg, tenant_id, v.car_id.clone(), sql::CLAIM).await? {
            if let Err(why) = send(lw, target, &message(&v)).await {
                (state.log)(&format!(
                    "carins: new-vehicle notify failed: lineworks ({why})"
                ));
                mark(pg, tenant_id, v.car_id, sql::RELEASE).await?;
                break;
            }
        }
    }
    Ok(())
}

pub fn router() -> Router<AppState> {
    Router::new().route(
        "/maintenance/new-vehicle-notify",
        get(get_handler).put(put_handler),
    )
}

async fn get_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
) -> Result<Json<NotifyResponse>, StatusCode> {
    let mut pg = state.pg.lock().await;
    read(&mut pg, tenant_id)
        .await
        .map(Json)
        .map_err(|e| state.db_fail("new-vehicle notify get", &e))
}

async fn put_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Json(req): Json<NotifyRequest>,
) -> Result<StatusCode, StatusCode> {
    if user.is_none_or(|Extension(u)| u.role != "admin") {
        return Err(StatusCode::FORBIDDEN);
    }
    if req.lineworks_channel_id.is_some() && req.notify_recipient_id.is_some() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut pg = state.pg.lock().await;
    let saved = save(&mut pg, tenant_id, req)
        .await
        .map_err(|e| state.db_fail("new-vehicle notify put", &e))?;
    if saved {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(StatusCode::BAD_REQUEST)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn excluded_notified_or_earlier_vehicles_are_skipped() {
        let at = |s: i64| DateTime::from_timestamp(s, 0).unwrap();
        let day = |d| NaiveDate::from_ymd_opt(2026, 11, d);
        let cert = |car_id: &str, d, imported: i64, notified, excluded: bool| Certificate {
            granted: day(d),
            imported_at: at(imported),
            notified,
            vehicle: NewVehicle {
                car_id: car_id.into(),
                registration_number: String::new(),
                car_name: String::new(),
                car_shape: String::new(),
                car_use: String::new(),
                private_business: String::new(),
                owner_name: String::new(),
                user_name: String::new(),
                registered_on: day(d),
                accepted_at: None,
                accepted_by: None,
                excluded_at: excluded.then(|| at(0)),
                excluded_by: None,
            },
        };
        let got = unnotified(
            vec![
                cert("later", 9, 100, false, false),
                cert("earlier", 2, 101, false, false),
                cert("before", 3, 99, false, false),
                // 最初の車検証は決める前、2 枚目は後
                cert("renewed", 4, 99, false, false),
                cert("renewed", 5, 100, false, false),
                cert("notified", 6, 100, true, false),
                cert("excluded", 7, 100, false, true),
            ],
            since(),
            at(100),
        );
        let ids: Vec<_> = got.iter().map(|v| v.car_id.as_str()).collect();
        assert_eq!(ids, ["earlier", "later"]);
    }
}
