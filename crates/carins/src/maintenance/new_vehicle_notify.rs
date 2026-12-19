//! 新しく登録された車両を LINE WORKS へ知らせる ([`crate::maintenance::new_vehicles`] の続き。rust には無い口)。
//!
//! - `GET /maintenance/new-vehicle-notify` — 今の通知先と選択肢。選択肢は id と名前だけ
//!   (宛先の一覧の口 `/api/notify/recipients` は電話・メールも返すので、画面に使わせない)
//! - `PUT /maintenance/new-vehicle-notify` — `{lineworks_channel_ids, notify_recipient_ids}` (全部を置き換える)。
//!   どちらも空なら送らない。204。**管理者だけ** (403)。自分の会社に無い・使えない宛先が 1 つでもあれば 400 で何も変えない
//!
//! もう 1 つ、平日 (土日と祝日を除く) の朝 7 時 (日本時間、[`DAILY_CRON`]) に、受付完了も除外も終了もしていない車両を同じ通知先へ 1 台 1 通で送り、
//! 最後にまとめを 1 通送る ([`send_daily`])。残りが無い会社・通知先の無い会社には送らない。`notify_from` は見ない (残っているものを全部出す)。
//! 送れなくても送り直さない (次の平日の朝に出る)。
//!
//! - `POST /maintenance/new-vehicle-notify/test` — 本文は PUT と同じ。保存せずに、その宛先へ毎朝と同じ中身をいま送る
//!   (残りが無ければ、無いことを知らせる 1 通)。200 `{sent, failed}` (通数)。管理者だけ・使えない宛先は 400
//!
//! 登録の知らせは、車検証の JSON を取り込んだ直後 ([`notify_new`]。`POST /files` から)。対象は、一覧に出る車両のうち、
//! まだ知らせておらず、除外も終了もしておらず、最初の車検証を通知先を決めた後に取り込んだもの。
//!
//! - 先に `notified_at` を付け、付けられた 1 人だけが送る (同時に取り込んでも 2 通にならない)。送れなければ外し、
//!   次の車検証の取り込みで送り直す。付けた後に Worker が落ちると、その車両は知らされない (2 通送らない方を選ぶ)
//! - 通知先が複数なら全部へ送り、1 つでも届けば知らせたことにする (届いた人へ 2 通目を送らないため。届かなかった
//!   宛先はログだけ)。送り直すのは、どこにも届かなかったときだけ
//! - 1 回の取り込みでどこにも届かない車両が出たらそこで止める (直らない失敗で、取り込みを台数ぶん待たせない)
//! - 失敗しても取り込みの応答は変えない。ログは固定の語と status だけ

use std::collections::{BTreeSet, HashMap};

use alc_core_wasm::{AuthUser, TenantId};
use alc_worker_db::{PgClient, TenantTx, TxOutput};
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::Error;
use uuid::Uuid;

use crate::jp_holiday::is_weekday;
use crate::lineworks::{send, SharedLineworks, Target};
use crate::maintenance::new_vehicles::{
    certificates, dtako_last, list, new_vehicles, plate_key, since, with_dtako, Certificate,
    ListItem, NewVehicle,
};
use crate::AppState;

/// 本文に載せる画面
const PAGE_URL: &str = "https://maintenance.ippoan.org/new-vehicles";

pub mod sql {
    /// 会社の全部 (tenants は RLS の無い表)
    pub const TENANTS: &str = "SELECT id FROM alc_api.tenants ORDER BY id";

    /// トークルームが先、個人が後 (NULL は最後に並ぶ)
    pub const TARGETS: &str =
        "SELECT t.lineworks_channel_id, t.notify_recipient_id, n.notify_from \
         FROM alc_api.maintenance_new_vehicle_notify_targets t \
         JOIN alc_api.maintenance_new_vehicle_notify n ON n.tenant_id = t.tenant_id \
         WHERE t.tenant_id = $1 ORDER BY t.lineworks_channel_id, t.notify_recipient_id";

    /// Bot が今いるトークルーム。名前が無ければ LINE WORKS 側の id
    pub const CHANNELS: &str = "SELECT id, COALESCE(NULLIF(btrim(title), ''), channel_id) \
         FROM alc_api.lineworks_channels WHERE tenant_id = $1 AND active ORDER BY 2, id";

    pub const RECIPIENTS: &str = "SELECT id, name FROM alc_api.notify_recipients \
         WHERE tenant_id = $1 AND provider = 'lineworks' AND enabled ORDER BY name, id";

    /// 選択肢に在る宛先の数 (`$2` = トークルーム、`$3` = 個人)
    pub const COUNT_VALID: &str = "SELECT \
         (SELECT count(*) FROM alc_api.lineworks_channels \
           WHERE tenant_id = $1 AND active AND id = ANY($2)) \
         + (SELECT count(*) FROM alc_api.notify_recipients \
           WHERE tenant_id = $1 AND provider = 'lineworks' AND enabled AND id = ANY($3))";

    /// 「送らない」から宛先を決めるときだけ `notify_from` を今にする ([`CLEAR`] の前に流す)
    pub const START: &str = "INSERT INTO alc_api.maintenance_new_vehicle_notify (tenant_id) VALUES ($1) \
         ON CONFLICT (tenant_id) DO UPDATE SET notify_from = now() \
         WHERE NOT EXISTS (SELECT 1 FROM alc_api.maintenance_new_vehicle_notify_targets WHERE tenant_id = $1)";

    pub const CLEAR: &str =
        "DELETE FROM alc_api.maintenance_new_vehicle_notify_targets WHERE tenant_id = $1";

    pub const ADD: &str = "INSERT INTO alc_api.maintenance_new_vehicle_notify_targets \
             (tenant_id, lineworks_channel_id, notify_recipient_id) \
         SELECT $1, x, NULL::uuid FROM unnest($2) x \
         UNION ALL SELECT $1, NULL::uuid, x FROM unnest($3) x";

    /// 既に知らせた車両なら 0 行
    pub const CLAIM: &str = "INSERT INTO alc_api.maintenance_new_vehicles AS nv \
             (tenant_id, car_id, notified_at) VALUES ($1, $2, now()) \
         ON CONFLICT (tenant_id, car_id) DO UPDATE SET notified_at = now() \
         WHERE nv.notified_at IS NULL";

    pub const RELEASE: &str = "UPDATE alc_api.maintenance_new_vehicles SET notified_at = NULL \
         WHERE tenant_id = $1 AND car_id = $2";
}

/// 通知先 1 つ。`notify_from` は会社で 1 つ (どの行も同じ)
#[derive(Debug, Clone, Copy)]
pub struct NotifyTarget {
    pub target: Target,
    pub notify_from: DateTime<Utc>,
}

impl TxOutput for NotifyTarget {}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Choice {
    pub id: Uuid,
    pub name: String,
}

impl TxOutput for Choice {}

#[derive(Debug, Serialize)]
pub struct NotifyResponse {
    pub lineworks_channel_ids: Vec<Uuid>,
    pub notify_recipient_ids: Vec<Uuid>,
    pub channels: Vec<Choice>,
    pub recipients: Vec<Choice>,
}

/// 同じ宛先を 2 回書いても 1 つに数える
#[derive(Debug, Clone, Deserialize)]
pub struct NotifyRequest {
    pub lineworks_channel_ids: BTreeSet<Uuid>,
    pub notify_recipient_ids: BTreeSet<Uuid>,
}

async fn targets(pg: &mut PgClient, tenant_id: Uuid) -> Result<Vec<NotifyTarget>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(sql::TARGETS, &[(&tenant_id, Type::UUID)])
                .await?;
            Ok(rows
                .iter()
                .filter_map(|r| {
                    let channel = r.get::<_, Option<Uuid>>(0).map(Target::Channel);
                    let recipient = r.get::<_, Option<Uuid>>(1).map(Target::Recipient);
                    Some(NotifyTarget {
                        target: channel.or(recipient)?,
                        notify_from: r.get(2),
                    })
                })
                .collect())
        })
    })
    .await
}

impl NotifyRequest {
    fn into_ids(self) -> (Vec<Uuid>, Vec<Uuid>) {
        (
            self.lineworks_channel_ids.into_iter().collect(),
            self.notify_recipient_ids.into_iter().collect(),
        )
    }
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
    let mut out = NotifyResponse {
        lineworks_channel_ids: Vec::new(),
        notify_recipient_ids: Vec::new(),
        channels: choices(pg, tenant_id, sql::CHANNELS).await?,
        recipients: choices(pg, tenant_id, sql::RECIPIENTS).await?,
    };
    for t in targets(pg, tenant_id).await? {
        match t.target {
            Target::Channel(id) => out.lineworks_channel_ids.push(id),
            Target::Recipient(id) => out.notify_recipient_ids.push(id),
        }
    }
    Ok(out)
}

/// 宛先が全部、今の選択肢に在るか
async fn all_valid(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    channels: &Vec<Uuid>,
    recipients: &Vec<Uuid>,
) -> Result<bool, Error> {
    let valid: i64 = tx
        .query_typed_one(
            sql::COUNT_VALID,
            &[
                (&tenant_id, Type::UUID),
                (channels, Type::UUID_ARRAY),
                (recipients, Type::UUID_ARRAY),
            ],
        )
        .await?
        .get(0);
    Ok(valid == (channels.len() + recipients.len()) as i64)
}

/// 使えない宛先が混ざっていれば何も変えずに false
async fn save(pg: &mut PgClient, tenant_id: Uuid, req: NotifyRequest) -> Result<bool, Error> {
    let (channels, recipients) = req.into_ids();
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            if !all_valid(tx, tenant_id, &channels, &recipients).await? {
                return Ok(false);
            }
            let tenant = [(&tenant_id as &(dyn ToSql + Sync), Type::UUID)];
            tx.execute_typed(sql::START, &tenant).await?;
            tx.execute_typed(sql::CLEAR, &tenant).await?;
            tx.execute_typed(
                sql::ADD,
                &[
                    (&tenant_id, Type::UUID),
                    (&channels, Type::UUID_ARRAY),
                    (&recipients, Type::UUID_ARRAY),
                ],
            )
            .await?;
            Ok(true)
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
        *skip.entry(c.vehicle.car_id.clone()).or_default() |= c.notified
            || c.vehicle.excluded_at.is_some()
            || c.vehicle.finished_at.is_some()
            || c.imported_at < notify_from;
    }
    let mut out = new_vehicles(certs, since);
    out.retain(|v| !skip[&v.car_id]);
    out.reverse();
    out
}

/// 車両 1 台の本文。LINE WORKS のテキストは表を描けないので、項目の幅を全角の空白でそろえて表の形にする
pub fn message(heading: &str, item: &ListItem) -> String {
    let v = &item.vehicle;
    let registered = v.registered_on.map(|d| d.to_string()).unwrap_or_default();
    let dtako = match &item.dtako_last_at {
        // RFC 3339 の分まで
        Some(at) => at.chars().take(16).collect::<String>().replace('T', " "),
        None if item.dtako_registered => "登録済み (受信なし)".to_owned(),
        None => "未登録".to_owned(),
    };
    let rows = [
        ("登録番号", plate_key(&v.registration_number)),
        ("登録年月日", registered),
        ("車体の形状", v.car_shape.clone()),
        ("用途", v.car_use.clone()),
        ("区分", v.private_business.clone()),
        ("車名", v.car_name.clone()),
        ("使用者", v.user_name.clone()),
        ("所有者", v.owner_name.clone()),
        ("デジタコ", dtako),
    ];
    let mut text = format!("【{heading}】\n");
    for (label, value) in rows {
        text.push_str(&format!("{label:　<5}：{value}\n"));
    }
    text + PAGE_URL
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
    let targets = targets(pg, tenant_id).await?;
    let Some(from) = targets.first().map(|t| t.notify_from) else {
        return Ok(());
    };
    let new = unnotified(certificates(pg, tenant_id).await?, since(), from);
    if new.is_empty() {
        return Ok(());
    }
    for item in with_dtako(new, dtako_last(pg, tenant_id).await?) {
        let car_id = item.vehicle.car_id.clone();
        if mark(pg, tenant_id, car_id.clone(), sql::CLAIM).await? {
            let text = message("新しい車両が登録されました", &item);
            let mut reached = false;
            for t in &targets {
                match send(lw, t.target, &text).await {
                    Ok(()) => reached = true,
                    Err(why) => (state.log)(&format!(
                        "carins: new-vehicle notify failed: lineworks ({why})"
                    )),
                }
            }
            if !reached {
                mark(pg, tenant_id, car_id, sql::RELEASE).await?;
                break;
            }
        }
    }
    Ok(())
}

/// 毎朝の分の定時実行 (毎日 22:00 UTC = 07:00 日本時間。休みの日は [`send_daily`] が送らない)。wrangler.toml の `[triggers]` と揃える
pub const DAILY_CRON: &str = "0 22 * * *";

/// 1 回に送る台数の上限 (1 台 1 通)。超えた分は最後のまとめに台数だけを書く
const PENDING_MAX: usize = 20;

/// 受付完了も除外も終了もしていない車両の本文 (1 台 1 通と、最後にまとめ)。残りが無ければ空
pub fn pending_messages(heading: &str, items: &[ListItem]) -> Vec<String> {
    let pending: Vec<&ListItem> = items
        .iter()
        .filter(|i| {
            let v = &i.vehicle;
            v.accepted_at.is_none() && v.excluded_at.is_none() && v.finished_at.is_none()
        })
        .collect();
    let total = pending.len();
    if total == 0 {
        return Vec::new();
    }
    let mut out: Vec<String> = pending
        .iter()
        .take(PENDING_MAX)
        .enumerate()
        .map(|(n, i)| message(&format!("{heading} {}/{total}", n + 1), i))
        .collect();
    let mut summary = format!("【{heading} まとめ】\n全部で {total} 台\n");
    for (n, i) in pending.iter().take(PENDING_MAX).enumerate() {
        let v = &i.vehicle;
        let parts = [
            plate_key(&v.registration_number),
            v.car_shape.clone(),
            v.private_business.clone(),
        ];
        let parts: Vec<String> = parts.into_iter().filter(|p| !p.is_empty()).collect();
        summary.push_str(&format!("{}. {}\n", n + 1, parts.join("　")));
    }
    if total > PENDING_MAX {
        summary.push_str(&format!("ほかに {} 台あります。\n", total - PENDING_MAX));
    }
    out.push(summary + PAGE_URL);
    out
}

/// 送った通数
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub sent: usize,
    pub failed: usize,
}

/// 全部の宛先へ全部の本文を送る。失敗はログに出して続ける
async fn send_all(
    state: &AppState,
    lw: &SharedLineworks,
    targets: &[Target],
    texts: &[String],
    counts: &mut Counts,
) {
    for target in targets {
        for text in texts {
            match send(lw, *target, text).await {
                Ok(()) => counts.sent += 1,
                Err(why) => {
                    counts.failed += 1;
                    (state.log)(&format!(
                        "carins: new-vehicle pending failed: lineworks ({why})"
                    ));
                }
            }
        }
    }
}

/// 毎朝の分を会社ごとに送る。`scheduled_ms` (予定の時刻、UNIX ミリ秒) が
/// 日本時間で土日か祝日なら何もしない。1 社・1 宛先の失敗でほかを止めない (DB の失敗は 1 社で 1 と数える)
pub async fn send_daily(state: &AppState, scheduled_ms: i64) -> Counts {
    let mut counts = Counts::default();
    let today = DateTime::from_timestamp_millis(scheduled_ms)
        .map(|t| (t + TimeDelta::hours(9)).date_naive());
    if !today.is_some_and(is_weekday) {
        return counts;
    }
    let Some(lw) = &state.lineworks else {
        return counts;
    };
    let mut pg = state.pg.lock().await;
    let tenants = tenant_ids(&mut pg).await.unwrap_or_else(|e| {
        state.db_fail("new-vehicle daily tenants", &e);
        Vec::new()
    });
    for tenant_id in tenants {
        match daily(&mut pg, tenant_id).await {
            Ok((targets, texts)) => send_all(state, lw, &targets, &texts, &mut counts).await,
            Err(e) => {
                state.db_fail("new-vehicle daily", &e);
                counts.failed += 1;
            }
        }
    }
    counts
}

async fn tenant_ids(pg: &mut PgClient) -> Result<Vec<Uuid>, Error> {
    pg.tenant_tx(Uuid::nil(), move |tx| {
        Box::pin(async move {
            let rows = tx.query_typed(sql::TENANTS, &[]).await?;
            Ok(rows.iter().map(|r| r.get(0)).collect())
        })
    })
    .await
}

/// 宛先と本文。通知先が無ければ車両は読まない
async fn daily(pg: &mut PgClient, tenant_id: Uuid) -> Result<(Vec<Target>, Vec<String>), Error> {
    let targets: Vec<Target> = targets(pg, tenant_id)
        .await?
        .iter()
        .map(|t| t.target)
        .collect();
    if targets.is_empty() {
        return Ok((targets, Vec::new()));
    }
    let texts = pending_messages("受付がまだの車両", &list(pg, tenant_id).await?);
    Ok((targets, texts))
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/maintenance/new-vehicle-notify",
            get(get_handler).put(put_handler),
        )
        .route("/maintenance/new-vehicle-notify/test", post(test_handler))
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

/// 車両の情報の送り先を決める口は管理者だけ
fn require_admin(user: Option<Extension<AuthUser>>) -> Result<(), StatusCode> {
    match user {
        Some(Extension(u)) if u.role == "admin" => Ok(()),
        _ => Err(StatusCode::FORBIDDEN),
    }
}

/// テストの本文。使えない宛先が混ざっていれば None
async fn test_texts(
    pg: &mut PgClient,
    tenant_id: Uuid,
    channels: Vec<Uuid>,
    recipients: Vec<Uuid>,
) -> Result<Option<Vec<String>>, Error> {
    let valid = pg
        .tenant_tx(tenant_id, move |tx| {
            Box::pin(async move { all_valid(tx, tenant_id, &channels, &recipients).await })
        })
        .await?;
    if !valid {
        return Ok(None);
    }
    let mut texts = pending_messages("テスト：受付がまだの車両", &list(pg, tenant_id).await?);
    if texts.is_empty() {
        texts.push(format!(
            "【テスト】\n受付がまだの車両はありません。\n{PAGE_URL}"
        ));
    }
    Ok(Some(texts))
}

async fn test_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Json(req): Json<NotifyRequest>,
) -> Result<Json<Counts>, StatusCode> {
    require_admin(user)?;
    let lw = state
        .lineworks
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let (channels, recipients) = req.into_ids();
    let targets: Vec<Target> = (channels.iter().copied().map(Target::Channel))
        .chain(recipients.iter().copied().map(Target::Recipient))
        .collect();
    let texts = {
        let mut pg = state.pg.lock().await;
        test_texts(&mut pg, tenant_id, channels, recipients).await
    }
    .map_err(|e| state.db_fail("new-vehicle notify test", &e))?
    .ok_or(StatusCode::BAD_REQUEST)?;
    let mut counts = Counts::default();
    send_all(&state, lw, &targets, &texts, &mut counts).await;
    Ok(Json(counts))
}

async fn put_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Json(req): Json<NotifyRequest>,
) -> Result<StatusCode, StatusCode> {
    require_admin(user)?;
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
                finished_at: None,
                finished_by: None,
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

    #[test]
    fn pending_vehicles_get_one_table_each() {
        let item =
            |no: &str, accepted: bool, excluded: bool, dtako: Option<Option<&str>>| ListItem {
                vehicle: NewVehicle {
                    car_id: no.into(),
                    registration_number: format!("試験　１００　か　{no}"),
                    car_name: "試験車".into(),
                    car_shape: "トラクタ".into(),
                    car_use: "貨物".into(),
                    private_business: "事業用".into(),
                    owner_name: "試験リース".into(),
                    user_name: "試験運輸".into(),
                    registered_on: NaiveDate::from_ymd_opt(2026, 11, 1),
                    accepted_at: accepted.then_some(DateTime::UNIX_EPOCH),
                    accepted_by: None,
                    excluded_at: excluded.then_some(DateTime::UNIX_EPOCH),
                    excluded_by: None,
                    finished_at: None,
                    finished_by: None,
                },
                dtako_registered: dtako.is_some(),
                dtako_last_at: dtako.flatten().map(str::to_owned),
            };
        let got = pending_messages(
            "見出し",
            &[
                item("１", true, false, None),
                item("２", false, true, None),
                item("３", false, false, Some(Some("2026-12-18T15:37:00+09:00"))),
                item("４", false, false, Some(None)),
                item("５", false, false, None),
            ],
        );
        assert_eq!(got.len(), 4);
        assert_eq!(
            got[3],
            "【見出し まとめ】\n\
             全部で 3 台\n\
             1. 試験100か3　トラクタ　事業用\n\
             2. 試験100か4　トラクタ　事業用\n\
             3. 試験100か5　トラクタ　事業用\n\
             https://maintenance.ippoan.org/new-vehicles"
        );
        assert!(pending_messages("見出し", &[item("１", true, false, None)]).is_empty());
        assert_eq!(
            got[0],
            "【見出し 1/3】\n\
             登録番号　：試験100か3\n\
             登録年月日：2026-11-01\n\
             車体の形状：トラクタ\n\
             用途　　　：貨物\n\
             区分　　　：事業用\n\
             車名　　　：試験車\n\
             使用者　　：試験運輸\n\
             所有者　　：試験リース\n\
             デジタコ　：2026-12-18 15:37\n\
             https://maintenance.ippoan.org/new-vehicles"
        );
        assert!(got[1].contains("デジタコ　：登録済み (受信なし)\n"));
        assert!(got[2].contains("デジタコ　：未登録\n"));

        let many: Vec<_> = (0..25).map(|_| item("６", false, false, None)).collect();
        let got = pending_messages("見出し", &many);
        assert_eq!(got.len(), PENDING_MAX + 1);
        assert!(got[PENDING_MAX].contains("全部で 25 台\n"));
        assert!(got[PENDING_MAX].contains("\n20. 試験100か6"));
        assert!(!got[PENDING_MAX].contains("\n21. "));
        assert!(got[PENDING_MAX].contains("\nほかに 5 台あります。\n"));
    }
}
