//! 新しく登録された車両の一覧と、手続きの印 (受付完了・除外・終了)。rust には無い口。nuxt-vehicle-maintenance が呼ぶ。
//!
//! - `GET /maintenance/new-vehicles` — 登録年月日が [`since`] 以降で、それより前の車検証が無い車両を、登録年月日の
//!   新しい順に全部。印 (`maintenance_new_vehicles`) を付けて返す。除外した車両も返す (画面が分ける)
//! - `PUT /maintenance/new-vehicles/{car_id}` — `{accepted?, excluded?, finished?}` の印を付ける (`true`) / 外す (`false`)。
//!   送らなかった印は変えない。204。車検証に無い車両は 404、どちらも無ければ 400
//!
//! 一覧には、デジタコの最終更新も付ける (dtako-scraper-relay が取り込む車両の現在地のログ `dtakologs` から。書くのは
//! ippoan/alc-dtako-worker)。登録番号で突き合わせるので、同じ番号の車両がデジタコに無ければ `dtako_registered` が false。
//!
//! 終了 = 記入済みの書類を取り込んで手続きを終えた印 (付けるのは主に [`crate::maintenance::new_vehicle_documents`])。
//! 受付完了 = 書類がそろった印。付けた日時と、付けた人 (auth-worker が渡すメール。無ければ null) を残す。
//! 付いている印をもう一度付けても最初の日時のまま。外すと日時も消え、付け直すと新しい日時になる。
//!
//! 対象の車両は毎回 car_inspection から求める (印の表に写しを持たない)。所有者や使用者の変更で登録年月日だけ
//! 新しくなった車両は、前の車検証が在るので入らない。登録年月日の無い車検証 (軽自動車など) しか無い車両も入らない。
//! 所有者と使用者は名前だけ返す。住所・車台番号は返さない。

use std::collections::{BTreeMap, HashMap};

use alc_core_wasm::{AuthUser, TenantId};
use alc_worker_db::{PgClient, TenantTx, TxOutput};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, put};
use axum::{Extension, Json, Router};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use tokio_postgres::types::Type;
use tokio_postgres::Error;
use uuid::Uuid;

use crate::maintenance::vehicles::normalize_registration_number;
use crate::plate_history::grant_date;
use crate::AppState;

/// この日以降に登録された車両を追う
pub fn since() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 10, 1).expect("固定の日付")
}

pub mod sql {
    /// tenant の車検証の全部と、車両の印
    pub const ROWS: &str = r#"SELECT ci."CarId", ci."EntryNoCarNo", ci."CarName",
            ci."ReggrantdateE", ci."ReggrantdateY", ci."ReggrantdateM", ci."ReggrantdateD",
            ci."GrantdateE", ci."GrantdateY", ci."GrantdateM", ci."GrantdateD",
            nv.accepted_at, nv.accepted_by, nv.excluded_at, nv.excluded_by,
            ci."CarShape", ci."Use", ci."PrivateBusiness",
            ci.created_at, nv.notified_at IS NOT NULL,
            ci."OwnernameLowLevelChar", ci."UsernameLowLevelChar",
            nv.finished_at, nv.finished_by
        FROM alc_api.car_inspection ci
        LEFT JOIN alc_api.maintenance_new_vehicles nv
          ON nv.tenant_id = ci.tenant_id AND nv.car_id = ci."CarId"
        WHERE ci.tenant_id = $1 AND ci."CarId" <> ''
        ORDER BY ci.created_at, ci.id"#;

    /// デジタコの車両の名前 (登録番号) ごとの最後のデータの日時 (TEXT。どの行も `+09:00`)
    pub const DTAKO_LAST: &str = "SELECT vehicle_name, max(data_date_time) \
         FROM alc_api.dtakologs WHERE tenant_id = $1 GROUP BY vehicle_name";

    /// `$3` = 受付完了、`$4` = 除外 (NULL は変えない)、`$5` = 付けた人、`$6` = 終了。車検証に無い車両なら 0 行
    pub const MARK: &str = r#"INSERT INTO alc_api.maintenance_new_vehicles AS nv
            (tenant_id, car_id, accepted_at, accepted_by, excluded_at, excluded_by, finished_at, finished_by)
        SELECT $1, $2,
            CASE WHEN $3 THEN now() END, CASE WHEN $3 THEN $5 END,
            CASE WHEN $4 THEN now() END, CASE WHEN $4 THEN $5 END,
            CASE WHEN $6 THEN now() END, CASE WHEN $6 THEN $5 END
        WHERE EXISTS (SELECT 1 FROM alc_api.car_inspection WHERE tenant_id = $1 AND "CarId" = $2)
        ON CONFLICT (tenant_id, car_id) DO UPDATE SET
            accepted_at = CASE WHEN $3 IS NULL OR ($3 AND nv.accepted_at IS NOT NULL)
                THEN nv.accepted_at ELSE EXCLUDED.accepted_at END,
            accepted_by = CASE WHEN $3 IS NULL OR ($3 AND nv.accepted_at IS NOT NULL)
                THEN nv.accepted_by ELSE EXCLUDED.accepted_by END,
            excluded_at = CASE WHEN $4 IS NULL OR ($4 AND nv.excluded_at IS NOT NULL)
                THEN nv.excluded_at ELSE EXCLUDED.excluded_at END,
            excluded_by = CASE WHEN $4 IS NULL OR ($4 AND nv.excluded_at IS NOT NULL)
                THEN nv.excluded_by ELSE EXCLUDED.excluded_by END,
            finished_at = CASE WHEN $6 IS NULL OR ($6 AND nv.finished_at IS NOT NULL)
                THEN nv.finished_at ELSE EXCLUDED.finished_at END,
            finished_by = CASE WHEN $6 IS NULL OR ($6 AND nv.finished_at IS NOT NULL)
                THEN nv.finished_by ELSE EXCLUDED.finished_by END"#;
}

/// 車両 1 台。登録番号・車名・形状などは、交付日の最も新しい車検証のもの
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct NewVehicle {
    pub car_id: String,
    pub registration_number: String,
    pub car_name: String,
    /// 車体の形状 (トラクタ・セミトレーラ・ダンプなど。車検証の値のまま)
    pub car_shape: String,
    /// 用途 (貨物・特種・乗用など)
    pub car_use: String,
    /// 自家用・事業用の別
    pub private_business: String,
    pub owner_name: String,
    /// 車検証が `＊＊＊` (所有者に同じ) なら所有者の名前
    pub user_name: String,
    /// 登録年月日。一覧では最も古い車検証のもので、必ず在る
    pub registered_on: Option<NaiveDate>,
    pub accepted_at: Option<DateTime<Utc>>,
    pub accepted_by: Option<String>,
    pub excluded_at: Option<DateTime<Utc>>,
    pub excluded_by: Option<String>,
    pub finished_at: Option<DateTime<Utc>>,
    pub finished_by: Option<String>,
}

/// 一覧の 1 行
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ListItem {
    #[serde(flatten)]
    pub vehicle: NewVehicle,
    pub dtako_registered: bool,
    /// デジタコの最後のデータの日時 (RFC 3339)。登録だけで受信がまだなら null
    pub dtako_last_at: Option<String>,
}

/// デジタコの取り込みが、受信の無い車両に入れる日時 (ippoan/alc-dtako-worker の `DEFAULT_DATA_DATE_TIME`)
const DTAKO_NO_DATA: &str = "2020-01-01T00:00:00+09:00";

/// 登録番号の突き合わせの形 (車検証は全角・空白入り、デジタコは半角・空白なし)
pub fn plate_key(s: &str) -> String {
    normalize_registration_number(s)
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '・')
        .collect()
}

/// 車両にデジタコの最終更新を付ける。`dtako` は (名前, 日時)
pub fn with_dtako(vehicles: Vec<NewVehicle>, dtako: Vec<(String, String)>) -> Vec<ListItem> {
    let mut last: HashMap<String, String> = HashMap::new();
    for (name, at) in dtako {
        let newest = last.entry(plate_key(&name)).or_default();
        if at > *newest {
            *newest = at;
        }
    }
    vehicles
        .into_iter()
        .map(|vehicle| {
            let at = last.get(&plate_key(&vehicle.registration_number));
            ListItem {
                dtako_registered: at.is_some(),
                dtako_last_at: at.filter(|a| *a != DTAKO_NO_DATA).cloned(),
                vehicle,
            }
        })
        .collect()
}

/// 車検証 1 枚 (読めない日付は None)。`vehicle.registered_on` はその 1 枚の登録年月日
#[derive(Debug, Clone, PartialEq)]
pub struct Certificate {
    pub granted: Option<NaiveDate>,
    /// 取り込んだ日時 (同じ車検証を取り込み直しても変わらない)
    pub imported_at: DateTime<Utc>,
    /// この車両を LINE WORKS で知らせたか ([`crate::maintenance::new_vehicle_notify`])
    pub notified: bool,
    pub vehicle: NewVehicle,
}

impl TxOutput for Certificate {}

/// 使用者の名前。`＊＊＊` は所有者に同じ
pub fn user_name(user: &str, owner: &str) -> String {
    let user = user.trim();
    let same = !user.is_empty() && user.chars().all(|c| matches!(c, '＊' | '*'));
    if same { owner.trim() } else { user }.to_owned()
}

/// 車検証 (取り込んだ順) を車両ごとにまとめ、`since` 以降に初めて登録された車両を登録年月日の新しい順に返す。
/// 登録年月日の読めない車検証は交付日で前のものかを見る (前の車検証を見落として新しい車両にしないため)
pub fn new_vehicles(certs: Vec<Certificate>, since: NaiveDate) -> Vec<NewVehicle> {
    let mut by_car: BTreeMap<String, Vec<Certificate>> = BTreeMap::new();
    for c in certs {
        by_car.entry(c.vehicle.car_id.clone()).or_default().push(c);
    }
    let mut out: Vec<NewVehicle> = by_car
        .into_values()
        .filter_map(|cars| {
            let registered_on = cars.iter().filter_map(|c| c.vehicle.registered_on).min()?;
            let is_old = |c: &Certificate| {
                c.vehicle
                    .registered_on
                    .or(c.granted)
                    .is_some_and(|d| d < since)
            };
            if cars.iter().any(is_old) {
                return None;
            }
            // 同じ交付日なら後から取り込んだ方 (max_by_key は最後の最大を返す)
            let latest = cars.into_iter().max_by_key(|c| c.granted)?;
            Some(NewVehicle {
                registered_on: Some(registered_on),
                ..latest.vehicle
            })
        })
        .collect();
    out.sort_by_key(|v| std::cmp::Reverse(v.registered_on));
    out
}

pub async fn certificates(pg: &mut PgClient, tenant_id: Uuid) -> Result<Vec<Certificate>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(sql::ROWS, &[(&tenant_id, Type::UUID)])
                .await?;
            Ok(rows
                .iter()
                .map(|r| Certificate {
                    granted: grant_date(r.get(7), r.get(8), r.get(9), r.get(10)),
                    imported_at: r.get(18),
                    notified: r.get(19),
                    vehicle: NewVehicle {
                        car_id: r.get(0),
                        registration_number: r.get(1),
                        car_name: r.get(2),
                        car_shape: r.get(15),
                        car_use: r.get(16),
                        private_business: r.get(17),
                        owner_name: r.get::<_, String>(20).trim().to_owned(),
                        user_name: user_name(r.get(21), r.get(20)),
                        registered_on: grant_date(r.get(3), r.get(4), r.get(5), r.get(6)),
                        accepted_at: r.get(11),
                        accepted_by: r.get(12),
                        excluded_at: r.get(13),
                        excluded_by: r.get(14),
                        finished_at: r.get(22),
                        finished_by: r.get(23),
                    },
                })
                .collect())
        })
    })
    .await
}

pub async fn dtako_last(
    pg: &mut PgClient,
    tenant_id: Uuid,
) -> Result<Vec<(String, String)>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(sql::DTAKO_LAST, &[(&tenant_id, Type::UUID)])
                .await?;
            Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
        })
    })
    .await
}

pub async fn list(pg: &mut PgClient, tenant_id: Uuid) -> Result<Vec<ListItem>, Error> {
    let vehicles = new_vehicles(certificates(pg, tenant_id).await?, since());
    Ok(with_dtako(vehicles, dtako_last(pg, tenant_id).await?))
}

#[derive(Debug, Clone, Copy, Deserialize)]
pub struct MarkRequest {
    pub accepted: Option<bool>,
    pub excluded: Option<bool>,
    pub finished: Option<bool>,
}

/// 印を書く。車検証に無い車両なら false
pub async fn mark(
    pg: &mut PgClient,
    tenant_id: Uuid,
    car_id: String,
    req: MarkRequest,
    by: Option<String>,
) -> Result<bool, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move { mark_in(tx, tenant_id, &car_id, req, &by).await })
    })
    .await
}

/// [`mark`] を、呼び手の transaction の中で
pub(super) async fn mark_in(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    car_id: &String,
    req: MarkRequest,
    by: &Option<String>,
) -> Result<bool, Error> {
    let n = tx
        .execute_typed(
            sql::MARK,
            &[
                (&tenant_id, Type::UUID),
                (car_id, Type::TEXT),
                (&req.accepted, Type::BOOL),
                (&req.excluded, Type::BOOL),
                (by, Type::TEXT),
                (&req.finished, Type::BOOL),
            ],
        )
        .await?;
    Ok(n > 0)
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/maintenance/new-vehicles", get(list_handler))
        .route("/maintenance/new-vehicles/{car_id}", put(mark_handler))
}

async fn list_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
) -> Result<Json<Vec<ListItem>>, StatusCode> {
    let mut pg = state.pg.lock().await;
    list(&mut pg, tenant_id)
        .await
        .map(Json)
        .map_err(|e| state.db_fail("maintenance new-vehicles list", &e))
}

async fn mark_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(car_id): Path<String>,
    Json(req): Json<MarkRequest>,
) -> Result<StatusCode, StatusCode> {
    if req.accepted.is_none() && req.excluded.is_none() && req.finished.is_none() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let by = user.map(|Extension(u)| u.email);
    let mut pg = state.pg.lock().await;
    let marked = mark(&mut pg, tenant_id, car_id, req, by)
        .await
        .map_err(|e| state.db_fail("maintenance new-vehicles mark", &e))?;
    if marked {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(y: i32, m: u32, day: u32) -> Option<NaiveDate> {
        NaiveDate::from_ymd_opt(y, m, day)
    }

    fn cert(
        car_id: &str,
        no: &str,
        registered: Option<NaiveDate>,
        granted: Option<NaiveDate>,
    ) -> Certificate {
        Certificate {
            granted,
            imported_at: DateTime::UNIX_EPOCH,
            notified: false,
            vehicle: NewVehicle {
                car_id: car_id.into(),
                registration_number: no.into(),
                car_name: String::new(),
                car_shape: String::new(),
                car_use: String::new(),
                private_business: String::new(),
                owner_name: String::new(),
                user_name: String::new(),
                registered_on: registered,
                accepted_at: None,
                accepted_by: None,
                excluded_at: None,
                excluded_by: None,
                finished_at: None,
                finished_by: None,
            },
        }
    }

    #[test]
    fn dtako_is_matched_by_the_plate() {
        let vehicle = |no: &str| cert("c", no, None, None).vehicle;
        let row = |name: &str, at: &str| (name.to_owned(), at.to_owned());
        let newer = "2026-12-18T15:37:00+09:00";
        let got = with_dtako(
            vec![
                vehicle("試験　１００　か　４７２１"),
                vehicle("試験　８００　え　・１２４"),
                vehicle("試験　３００　め　２９６８"),
            ],
            vec![
                row("試験100か4721", newer),
                // 同じ番号が 2 つ在れば新しい方
                row("試験 100 か 4721", DTAKO_NO_DATA),
                row("試験800え124", DTAKO_NO_DATA),
            ],
        );
        let got: Vec<_> = got
            .iter()
            .map(|i| (i.dtako_registered, i.dtako_last_at.as_deref()))
            .collect();
        assert_eq!(got, [(true, Some(newer)), (true, None), (false, None)]);
    }

    #[test]
    fn user_is_the_owner_when_the_certificate_says_so() {
        assert_eq!(user_name("＊＊＊", "所有者　"), "所有者");
        assert_eq!(user_name("使用者 ", "所有者"), "使用者");
        assert_eq!(user_name("", "所有者"), "");
    }

    #[test]
    fn only_vehicles_first_registered_since_the_date() {
        let got = new_vehicles(
            vec![
                // 当日は入る
                cert("first-day", "1", d(2026, 10, 1), d(2026, 10, 1)),
                // 前日は入らない
                cert("day-before", "2", d(2026, 9, 30), d(2026, 10, 5)),
                // 前の車検証が在る (登録年月日だけ新しくなった)
                cert("re-registered", "3", d(2022, 9, 1), d(2022, 9, 1)),
                cert("re-registered", "3", d(2026, 10, 5), d(2026, 10, 5)),
                // 登録年月日の読めない前の車検証が在る
                cert("unreadable-old", "4", None, d(2025, 1, 1)),
                cert("unreadable-old", "4", d(2026, 10, 5), d(2026, 10, 5)),
                // 登録年月日がどれにも無い
                cert("no-registration", "5", None, d(2026, 11, 1)),
                // 2 枚とも新しい: 登録年月日は古い方、番号は交付日の新しい方
                cert("two", "new", d(2026, 12, 1), d(2026, 12, 1)),
                cert("two", "old", d(2026, 11, 1), d(2026, 11, 1)),
            ],
            since(),
        );
        let got: Vec<_> = got
            .iter()
            .map(|v| {
                (
                    v.car_id.as_str(),
                    v.registration_number.as_str(),
                    v.registered_on,
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                ("two", "new", d(2026, 11, 1)),
                ("first-day", "1", d(2026, 10, 1)),
            ]
        );
    }
}
