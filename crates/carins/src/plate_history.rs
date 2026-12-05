//! ナンバーの一連番号 (末尾の数字) から、車両 (`CarId`) ごとのナンバーの移り変わりを返す
//! (Refs ETC の引き継ぎ: 旧システム nginx の etc-check)。
//!
//! - `GET /car-inspections/plate-history?suffix=1234` — **今のナンバー** (交付日が最も新しい車検証の
//!   `EntryNoCarNo`) の一連番号が `suffix` の車両を全部、ナンバーの履歴 (交付日の新しい順) 付きで返す
//!
//! 呼び手は無人のサーバー (nginx の PHP) で、auth-worker の `/device-data-proxy` (device JWT、role は
//! 車検証の読み取り専用) を通って来る。ナンバー交換で `CarId` (車台番号相当) は変わらず `EntryNoCarNo` だけが
//! 変わるので、同じ `CarId` の旧ナンバーが ETC カードの引き継ぎ元の候補になる。
//!
//! 一連番号は先頭の 0 を落とした数で比べる (`・・12` も `0012` も 12)。nginx の車輌コード
//! (一連番号 × 100) と同じ形。返すのはナンバーと交付日だけ (所有者・住所・車台番号以外の項目は返さない)。
//!
//! 交付日は `GrantdateE` (元号。`令 和` のように空白が入ることがある)・`Y`・`M`・`D` (どれも TEXT) なので、
//! 文字列の順では並べず西暦の日付にしてから並べる (`"10" < "8"` になるため)。

use alc_core_wasm::TenantId;
use alc_worker_db::PgClient;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Extension, Json, Router};
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};
use tokio_postgres::types::Type;
use tokio_postgres::Error;
use uuid::Uuid;

use crate::maintenance::vehicles::normalize_registration_number;
use crate::AppState;

pub mod sql {
    /// tenant の車検証の全部 (`CarId` の無い行は除く)。同じ交付日の行は新しく登録した方を先にする
    pub const ROWS: &str = r#"SELECT "CarId", "EntryNoCarNo", "GrantdateE", "GrantdateY", "GrantdateM", "GrantdateD"
        FROM alc_api.car_inspection
        WHERE tenant_id = $1 AND "CarId" <> ''
        ORDER BY created_at DESC, id DESC"#;
}

/// DB の 1 行 (交付日は元号のまま)
#[derive(Debug, Clone, PartialEq)]
pub struct PlateRow {
    pub car_id: String,
    pub entry_no: String,
    pub grant_era: String,
    pub grant_y: String,
    pub grant_m: String,
    pub grant_d: String,
}

impl alc_worker_db::TxOutput for PlateRow {}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PlateEntry {
    #[serde(rename = "EntryNoCarNo")]
    pub entry_no: String,
    /// "YYYY-MM-DD"。元号・日付が読めなければ null (並びは最後)
    pub grantdate: Option<NaiveDate>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PlateVehicle {
    #[serde(rename = "CarId")]
    pub car_id: String,
    /// 交付日の新しい順。先頭が今のナンバー。同じナンバー・同じ交付日の重複は 1 つにする
    pub history: Vec<PlateEntry>,
}

#[derive(Debug, Serialize)]
pub struct PlateHistoryResponse {
    pub vehicles: Vec<PlateVehicle>,
}

#[derive(Debug, Deserialize)]
pub struct PlateHistoryQuery {
    #[serde(default)]
    pub suffix: Option<String>,
}

/// `suffix` を数にする。数字 1〜4 桁 (全角も可) だけ受ける
pub fn parse_suffix(raw: &str) -> Option<u32> {
    let s = normalize_registration_number(raw.trim());
    if s.is_empty() || s.len() > 4 || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// ナンバーの一連番号 (末尾の数字。`・`・`-`・空白は飛ばす)。末尾が数字でなければ None
pub fn plate_serial(entry_no: &str) -> Option<u32> {
    let s = normalize_registration_number(entry_no);
    let mut digits: Vec<char> = Vec::new();
    for c in s.chars().rev() {
        match c {
            '0'..='9' => digits.push(c),
            '・' | '･' | '.' | '-' | ' ' | '　' => {
                if digits.len() >= 4 {
                    break;
                }
            }
            _ => break,
        }
    }
    if digits.is_empty() || digits.len() > 4 {
        return None;
    }
    digits.iter().rev().collect::<String>().parse().ok()
}

/// 元号の交付日を西暦にする。読めなければ None
pub fn grant_date(era: &str, y: &str, m: &str, d: &str) -> Option<NaiveDate> {
    let era: String = era.chars().filter(|c| !c.is_whitespace()).collect();
    let base = match era.as_str() {
        "令和" => 2018,
        "平成" => 1988,
        "昭和" => 1925,
        _ => return None,
    };
    let num = |s: &str| -> Option<u32> {
        let s = normalize_registration_number(s.trim());
        if s == "元" {
            return Some(1);
        }
        s.parse().ok()
    };
    NaiveDate::from_ymd_opt(base + num(y)? as i32, num(m)?, num(d)?)
}

/// 行 (登録の新しい順) を車両ごとにまとめ、今のナンバーの一連番号が `suffix` の車両だけ返す (`CarId` の順)
pub fn build_vehicles(rows: &[PlateRow], suffix: u32) -> Vec<PlateVehicle> {
    let mut by_car: std::collections::BTreeMap<&str, Vec<PlateEntry>> = Default::default();
    for r in rows {
        by_car
            .entry(r.car_id.as_str())
            .or_default()
            .push(PlateEntry {
                entry_no: r.entry_no.clone(),
                grantdate: grant_date(&r.grant_era, &r.grant_y, &r.grant_m, &r.grant_d),
            });
    }
    by_car
        .into_iter()
        .filter_map(|(car_id, mut history)| {
            // 交付日の新しい順 (None は最後。`Option` は None が小さいので逆順で最後に来る)。
            // 安定な並べ替えなので、同じ日は行の順 (登録の新しい順) のまま
            history.sort_by_key(|e| std::cmp::Reverse(e.grantdate));
            history.dedup();
            let current = history.first()?;
            (plate_serial(&current.entry_no) == Some(suffix)).then(|| PlateVehicle {
                car_id: car_id.to_owned(),
                history,
            })
        })
        .collect()
}

pub async fn rows(pg: &mut PgClient, tenant_id: Uuid) -> Result<Vec<PlateRow>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(sql::ROWS, &[(&tenant_id, Type::UUID)])
                .await?;
            Ok(rows
                .iter()
                .map(|r| PlateRow {
                    car_id: r.get(0),
                    entry_no: r.get(1),
                    grant_era: r.get(2),
                    grant_y: r.get(3),
                    grant_m: r.get(4),
                    grant_d: r.get(5),
                })
                .collect())
        })
    })
    .await
}

pub fn router() -> Router<AppState> {
    Router::new().route("/car-inspections/plate-history", get(plate_history))
}

/// `suffix` が無い・数字 1〜4 桁でない → 400
async fn plate_history(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Query(q): Query<PlateHistoryQuery>,
) -> Result<Json<PlateHistoryResponse>, StatusCode> {
    let suffix = q
        .suffix
        .as_deref()
        .and_then(parse_suffix)
        .ok_or(StatusCode::BAD_REQUEST)?;
    let all = {
        let mut pg = state.pg.lock().await;
        rows(&mut pg, tenant_id)
            .await
            .map_err(|e| state.db_fail("plate_history", &e))?
    };
    Ok(Json(PlateHistoryResponse {
        vehicles: build_vehicles(&all, suffix),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(car: &str, no: &str, y: &str, m: &str, d: &str) -> PlateRow {
        PlateRow {
            car_id: car.into(),
            entry_no: no.into(),
            grant_era: "令和".into(),
            grant_y: y.into(),
            grant_m: m.into(),
            grant_d: d.into(),
        }
    }

    #[test]
    fn serial_takes_trailing_digits() {
        assert_eq!(plate_serial("品川　１００　あ　１２３４"), Some(1234));
        assert_eq!(plate_serial("横浜 100 あ 5678"), Some(5678));
        assert_eq!(plate_serial("多摩 100 か ・・１２"), Some(12));
        assert_eq!(plate_serial("多摩 100 か １２－３４"), Some(1234));
        assert_eq!(plate_serial("多摩 100 か"), None);
        assert_eq!(plate_serial(""), None);
    }

    #[test]
    fn suffix_accepts_1_to_4_digits() {
        assert_eq!(parse_suffix("1234"), Some(1234));
        assert_eq!(parse_suffix("0012"), Some(12));
        assert_eq!(parse_suffix("１２３４"), Some(1234));
        assert_eq!(parse_suffix(""), None);
        assert_eq!(parse_suffix("12345"), None);
        assert_eq!(parse_suffix("61a2"), None);
    }

    #[test]
    fn grant_date_handles_era_spaces_and_gannen() {
        assert_eq!(
            grant_date("令 和", "8", "12", "3"),
            NaiveDate::from_ymd_opt(2026, 12, 3)
        );
        assert_eq!(
            grant_date("令和", "元", "5", "1"),
            NaiveDate::from_ymd_opt(2019, 5, 1)
        );
        assert_eq!(
            grant_date("平成", "31", "4", "30"),
            NaiveDate::from_ymd_opt(2019, 4, 30)
        );
        assert_eq!(grant_date("R", "8", "1", "1"), None);
        assert_eq!(grant_date("令和", "8", "13", "1"), None);
    }

    #[test]
    fn plate_change_returns_new_plate_vehicle_with_old_plate_in_history() {
        // 登録の新しい順。R6 (YY=6) と R8 を文字列で並べると逆転しうるので、年 10 も混ぜる
        let rows = vec![
            row("CAR_A", "品川 100 あ 1234", "8", "12", "3"),
            row("CAR_A", "横浜 100 あ 5678", "8", "11", "19"),
            row("CAR_A", "横浜 100 あ 5678", "6", "12", "23"),
            row("CAR_A", "横浜 100 あ 5678", "8", "11", "19"), // 同じ車検証の重複登録
            row("CAR_B", "横浜 100 あ 1234", "10", "1", "5"),
            row("CAR_C", "品川 100 あ 1234", "5", "1", "1"), // 今は別ナンバーの車両 (下で上書き)
            row("CAR_C", "品川 100 あ 7777", "7", "1", "1"),
        ];
        let v = build_vehicles(&rows, 1234);
        assert_eq!(v.len(), 2, "{v:?}");
        assert_eq!(v[0].car_id, "CAR_A");
        let a: Vec<_> = v[0]
            .history
            .iter()
            .map(|e| (e.entry_no.as_str(), e.grantdate.unwrap().to_string()))
            .collect();
        assert_eq!(
            a,
            vec![
                ("品川 100 あ 1234", "2026-12-03".to_string()),
                ("横浜 100 あ 5678", "2026-11-19".to_string()),
                ("横浜 100 あ 5678", "2024-12-23".to_string()),
            ]
        );
        // R10 は R8 より新しい (文字列順なら逆)
        assert_eq!(v[1].car_id, "CAR_B");
        assert_eq!(
            v[1].history[0].grantdate,
            NaiveDate::from_ymd_opt(2028, 1, 5)
        );
        // 旧ナンバーで引いても、今のナンバーが違う車両は返さない
        assert!(build_vehicles(&rows, 5678).is_empty());
    }

    #[test]
    fn unreadable_grant_date_sorts_last() {
        let mut bad = row("CAR_A", "品川 100 あ 1234", "8", "12", "3");
        bad.grant_era = "?".into();
        let rows = vec![bad, row("CAR_A", "横浜 100 あ 5678", "8", "11", "19")];
        // 読めない行は最後なので、今のナンバーは 5678
        assert!(build_vehicles(&rows, 1234).is_empty());
        let v = build_vehicles(&rows, 5678);
        assert_eq!(v[0].history[1].grantdate, None);
    }
}
