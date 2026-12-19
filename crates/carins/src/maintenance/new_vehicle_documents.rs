//! 新しく登録された車両の記入済み書類 (PDF) の取り込み ([`crate::maintenance::new_vehicles`] の続き。rust には無い口)。
//!
//! - `POST /maintenance/new-vehicle-documents[?car_id=]` — multipart の最初の 1 つ (PDF) を取り込む (201)。車両が決まれば
//!   その車両に付けて手続きを終了にし、決まらなければ未振り分け (`car_id` が null) で残す
//! - `GET /maintenance/new-vehicle-documents` — 取り込んだ書類の全部 (新しい順)
//! - `PUT /maintenance/new-vehicle-documents/{id}` — `{car_id}` の車両に付け (付け替えもできる)、その車両を終了にする (204)
//! - `GET /maintenance/new-vehicle-documents/{id}/download` — 本体
//! - `DELETE /maintenance/new-vehicle-documents/{id}` — 論理削除 (204)。R2 の実体と、車両の終了の印は残す
//!
//! 車両の決め方: `car_id` があればその車両 (PDF は読まない)。無ければ PDF に書かれた登録番号を AI で読み ([`crate::redact`])、
//! 番号が 1 つだけで、それを持つ車両 (除外していないもの) が 1 台だけのときに決まる。1 つの PDF は 1 台分とみなす。
//! 読み取りに失敗しても取り込みは成功にする (未振り分けで残り、人が選ぶ)。
//!
//! PDF でなければ 415、同じ PDF が既に在れば 409、新しい車両に無い `car_id` は 404、R2 の binding が無ければ 503。
//! R2 と AI を待つ間は DB の接続を握らない。ログは固定の語だけ (ファイル名・登録番号・キーを出さない)。

use std::collections::BTreeSet;

use alc_core_wasm::{AuthUser, TenantId};
use alc_worker_db::{PgClient, TxOutput};
use axum::extract::{Multipart, Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, put};
use axum::{Extension, Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_postgres::types::Type;
use tokio_postgres::{Error, Row};
use uuid::Uuid;

use crate::maintenance::files::by_id;
use crate::maintenance::new_vehicles::{
    certificates, mark_in, new_vehicles, plate_key, since, MarkRequest, NewVehicle,
};
use crate::redact::read_numbers;
use crate::store::content_disposition;
use crate::{is_unique_violation, AppState};

const PDF: &str = "application/pdf";

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Document {
    pub id: Uuid,
    /// null = 未振り分け
    pub car_id: Option<String>,
    pub filename: String,
    /// PDF から読んだ登録番号。null = 読んでいない (車両を選んで取り込んだ) か、読み取りに失敗した
    pub read_numbers: Option<Vec<String>>,
    pub uploaded_by: Option<String>,
    pub created_at: DateTime<Utc>,
}

impl TxOutput for Document {}

macro_rules! columns {
    () => {
        "id, car_id, filename, read_numbers, uploaded_by, created_at"
    };
}

pub mod sql {
    /// 新しい書類の id と、同じ PDF が既に在るか
    pub const NEW_ID: &str = "SELECT gen_random_uuid(), EXISTS(SELECT 1 \
         FROM alc_api.maintenance_new_vehicle_documents \
         WHERE tenant_id = $1 AND sha256 = $2 AND deleted_at IS NULL)";

    pub const INSERT: &str = concat!(
        "INSERT INTO alc_api.maintenance_new_vehicle_documents \
         (id, tenant_id, car_id, filename, storage_key, sha256, read_numbers, uploaded_by) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING ",
        columns!()
    );

    pub const LIST: &str = concat!(
        "SELECT ",
        columns!(),
        " FROM alc_api.maintenance_new_vehicle_documents \
         WHERE tenant_id = $1 AND deleted_at IS NULL ORDER BY created_at DESC, id"
    );

    pub const GET_FOR_DOWNLOAD: &str = "SELECT filename, storage_key \
         FROM alc_api.maintenance_new_vehicle_documents \
         WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL";

    pub const ASSIGN: &str = "UPDATE alc_api.maintenance_new_vehicle_documents SET car_id = $3 \
         WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL";

    pub const SOFT_DELETE: &str = "UPDATE alc_api.maintenance_new_vehicle_documents \
         SET deleted_at = now() WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL RETURNING id";
}

fn document(r: &Row) -> Document {
    Document {
        id: r.get(0),
        car_id: r.get(1),
        filename: r.get(2),
        read_numbers: r.get(3),
        uploaded_by: r.get(4),
        created_at: r.get(5),
    }
}

/// 書類に書かれた登録番号の突き合わせの形 (一連番号のハイフンも落とす)
fn read_key(number: &str) -> String {
    plate_key(number)
        .chars()
        .filter(|c| !matches!(c, '-' | '‐' | '−' | '－' | 'ー'))
        .collect()
}

/// 読んだ番号から車両を 1 台に決める。番号が 1 つでない・持つ車両が 1 台でなければ None
pub fn match_vehicle(numbers: &[String], vehicles: &[NewVehicle]) -> Option<String> {
    let keys: BTreeSet<String> = numbers.iter().map(|n| read_key(n)).collect();
    if keys.len() != 1 {
        return None;
    }
    let mut found = vehicles
        .iter()
        .filter(|v| v.excluded_at.is_none() && keys.contains(&plate_key(&v.registration_number)));
    match (found.next(), found.next()) {
        (Some(v), None) => Some(v.car_id.clone()),
        _ => None,
    }
}

async fn vehicles(pg: &mut PgClient, tenant_id: Uuid) -> Result<Vec<NewVehicle>, Error> {
    Ok(new_vehicles(certificates(pg, tenant_id).await?, since()))
}

struct NewDocument {
    id: Uuid,
    car_id: Option<String>,
    filename: String,
    storage_key: String,
    sha256: String,
    read_numbers: Option<Vec<String>>,
    by: Option<String>,
}

const FINISH: MarkRequest = MarkRequest {
    accepted: None,
    excluded: None,
    finished: Some(true),
};

/// 行を作り、車両が決まっていれば終了にする (1 つの transaction)
async fn insert(pg: &mut PgClient, tenant_id: Uuid, new: NewDocument) -> Result<Document, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let n = &new;
            let row = tx
                .query_typed_one(
                    sql::INSERT,
                    &[
                        (&n.id, Type::UUID),
                        (&tenant_id, Type::UUID),
                        (&n.car_id, Type::TEXT),
                        (&n.filename, Type::TEXT),
                        (&n.storage_key, Type::TEXT),
                        (&n.sha256, Type::TEXT),
                        (&n.read_numbers, Type::TEXT_ARRAY),
                        (&n.by, Type::TEXT),
                    ],
                )
                .await?;
            if let Some(car_id) = &n.car_id {
                mark_in(tx, tenant_id, car_id, FINISH, &n.by).await?;
            }
            Ok(document(&row))
        })
    })
    .await
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/maintenance/new-vehicle-documents",
            get(list_handler).post(upload_handler),
        )
        .route(
            "/maintenance/new-vehicle-documents/{id}",
            put(assign_handler).delete(delete_handler),
        )
        .route(
            "/maintenance/new-vehicle-documents/{id}/download",
            get(download_handler),
        )
}

async fn list_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
) -> Result<Json<Vec<Document>>, StatusCode> {
    let mut pg = state.pg.lock().await;
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(sql::LIST, &[(&tenant_id, Type::UUID)])
                .await?;
            Ok(rows.iter().map(document).collect::<Vec<_>>())
        })
    })
    .await
    .map(Json)
    .map_err(|e| state.db_fail("new-vehicle documents list", &e))
}

#[derive(Deserialize)]
struct UploadQuery {
    car_id: Option<String>,
}

async fn upload_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Query(query): Query<UploadQuery>,
    mut multipart: Multipart,
) -> Result<(StatusCode, Json<Document>), StatusCode> {
    let field = multipart
        .next_field()
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?
        .ok_or(StatusCode::BAD_REQUEST)?;
    let filename = field.file_name().unwrap_or("unknown.pdf").to_owned();
    let pdf = field
        .bytes()
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?
        .to_vec();
    let by = user.map(|Extension(u)| u.email);
    ingest(&state, tenant_id, query.car_id, filename, pdf, by)
        .await
        .map(|d| (StatusCode::CREATED, Json(d)))
}

/// 取り込みの本体。同じ PDF が既に在れば 409
pub async fn ingest(
    state: &AppState,
    tenant_id: Uuid,
    car_id: Option<String>,
    filename: String,
    pdf: Vec<u8>,
    by: Option<String>,
) -> Result<Document, StatusCode> {
    if !pdf.starts_with(b"%PDF-") {
        return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let store = state
        .maintenance_files
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let sha256: String = Sha256::digest(&pdf)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let db_fail = |e: Error| state.db_fail("new-vehicle document prepare", &e);
    let (id, vehicles) = {
        let mut pg = state.pg.lock().await;
        let sha = sha256.clone();
        let (id, exists): (Uuid, bool) = pg
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    let params = [(&tenant_id as _, Type::UUID), (&sha as _, Type::TEXT)];
                    let row = tx.query_typed_one(sql::NEW_ID, &params).await?;
                    Ok((row.get(0), row.get(1)))
                })
            })
            .await
            .map_err(db_fail)?;
        if exists {
            return Err(StatusCode::CONFLICT);
        }
        (id, vehicles(&mut pg, tenant_id).await.map_err(db_fail)?)
    };
    if let Some(car_id) = &car_id {
        if !vehicles.iter().any(|v| v.car_id == *car_id) {
            return Err(StatusCode::NOT_FOUND);
        }
    }

    let storage_key = format!("{tenant_id}/maintenance/new-vehicles/{id}.pdf");
    store
        .put(&storage_key, pdf.clone(), PDF)
        .await
        .map_err(|e| state.store_fail("new-vehicle document upload", e))?;

    let (car_id, read_numbers) = if car_id.is_some() {
        (car_id, None)
    } else {
        let read = match &state.redact {
            Some(redact) => read_numbers(redact, pdf).await,
            None => Err("no binding".to_owned()),
        };
        match read {
            Ok(numbers) => (match_vehicle(&numbers, &vehicles), Some(numbers)),
            Err(why) => {
                (state.log)(&format!(
                    "carins: new-vehicle document read failed: redact ({why})"
                ));
                (None, None)
            }
        }
    };
    let new = NewDocument {
        id,
        car_id,
        filename,
        storage_key,
        sha256,
        read_numbers,
        by,
    };
    let mut pg = state.pg.lock().await;
    insert(&mut pg, tenant_id, new).await.map_err(|e| {
        if is_unique_violation(&e) {
            StatusCode::CONFLICT
        } else {
            state.db_fail("new-vehicle document create", &e)
        }
    })
}

#[derive(Deserialize)]
struct AssignRequest {
    car_id: String,
}

async fn assign_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
    Json(AssignRequest { car_id }): Json<AssignRequest>,
) -> Result<StatusCode, StatusCode> {
    let by = user.map(|Extension(u)| u.email);
    let fail = |e: Error| state.db_fail("new-vehicle document assign", &e);
    let mut pg = state.pg.lock().await;
    let known = vehicles(&mut pg, tenant_id).await.map_err(fail)?;
    if !known.iter().any(|v| v.car_id == car_id) {
        return Err(StatusCode::NOT_FOUND);
    }
    let assigned = pg
        .tenant_tx(tenant_id, move |tx| {
            Box::pin(async move {
                let n = tx
                    .execute_typed(
                        sql::ASSIGN,
                        &[
                            (&id, Type::UUID),
                            (&tenant_id, Type::UUID),
                            (&car_id, Type::TEXT),
                        ],
                    )
                    .await?;
                if n > 0 {
                    mark_in(tx, tenant_id, &car_id, FINISH, &by).await?;
                }
                Ok(n > 0)
            })
        })
        .await
        .map_err(fail)?;
    if assigned {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

async fn download_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, StatusCode> {
    let found = {
        let mut pg = state.pg.lock().await;
        by_id(&mut pg, tenant_id, sql::GET_FOR_DOWNLOAD, id, |r| {
            r.map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        })
        .await
    };
    let (filename, key) = found
        .map_err(|e| state.db_fail("new-vehicle document download", &e))?
        .ok_or(StatusCode::NOT_FOUND)?;
    let store = state
        .maintenance_files
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let data = store
        .get(&key)
        .await
        .map_err(|e| state.store_fail("new-vehicle document download", e))?;
    Ok((
        [
            (header::CONTENT_TYPE, PDF.to_owned()),
            (header::CONTENT_DISPOSITION, content_disposition(&filename)),
        ],
        data,
    ))
}

async fn delete_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, StatusCode> {
    let mut pg = state.pg.lock().await;
    let deleted = by_id(&mut pg, tenant_id, sql::SOFT_DELETE, id, |r| r.is_some())
        .await
        .map_err(|e| state.db_fail("new-vehicle document delete", &e))?;
    if deleted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vehicle(car_id: &str, no: &str, excluded: bool) -> NewVehicle {
        NewVehicle {
            car_id: car_id.into(),
            registration_number: no.into(),
            car_name: String::new(),
            car_shape: String::new(),
            car_use: String::new(),
            private_business: String::new(),
            owner_name: String::new(),
            user_name: String::new(),
            registered_on: None,
            accepted_at: None,
            accepted_by: None,
            excluded_at: excluded.then_some(DateTime::UNIX_EPOCH),
            excluded_by: None,
            finished_at: None,
            finished_by: None,
        }
    }

    #[test]
    fn one_number_and_one_vehicle_decide() {
        let vehicles = [
            vehicle("a", "試験　１００　か　４７２１", false),
            vehicle("b", "試験　１００　い　・・１２", false),
            vehicle("twin-1", "試験　１００　う　３", false),
            vehicle("twin-2", "試験　１００　う　３", false),
            vehicle("out", "試験　１００　え　４", true),
        ];
        let got = |numbers: &[&str]| {
            let numbers: Vec<String> = numbers.iter().map(|n| n.to_string()).collect();
            match_vehicle(&numbers, &vehicles)
        };
        assert_eq!(got(&["試験 100 か 47-21"]).as_deref(), Some("a"));
        assert_eq!(got(&["試験100い12"]).as_deref(), Some("b"));
        // 同じ番号の書き方ちがいは 1 つ
        assert_eq!(
            got(&["試験100か4721", "試験 100 か 47-21"]).as_deref(),
            Some("a")
        );
        for undecided in [
            &[][..],
            &["試験 100 か 9999"],
            &["試験 100 か 4721", "試験 100 い 12"],
            &["試験 100 う 3"],
            &["試験 100 え 4"],
        ] {
            assert_eq!(got(undecided), None, "{undecided:?}");
        }
    }
}
