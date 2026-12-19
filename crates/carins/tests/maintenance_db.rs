//! 車両整備の口 (車両・カテゴリ・整備記録・添付) を、実 DB (`alc_api_rt` で接続) と R2 のモックで通す。
//! 期待値は rust-alc-api の tests/maintenance_*_test.rs に合わせる。
//! 接続先は `CARINS_TEST_ADMIN_DATABASE_URL` (無ければ失敗する。tests/support)。

mod support;

use std::sync::atomic::Ordering;

use axum::http::header;
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde_json::{json, Value};
use support::*;
use uuid::Uuid;

const VEHICLE_KEYS: &[&str] = &[
    "car_id",
    "carins_linked_at",
    "created_at",
    "deleted_at",
    "display_name",
    "id",
    "note",
    "registration_number",
    "tenant_id",
    "updated_at",
];

const RECORD_KEYS: &[&str] = &[
    "category_id",
    "cost",
    "created_at",
    "created_by",
    "deleted_at",
    "description",
    "id",
    "next_due_on",
    "odometer_km",
    "performed_on",
    "tenant_id",
    "updated_at",
    "vehicle_id",
    "vendor",
];

const FILE_KEYS: &[&str] = &[
    "content_type",
    "created_at",
    "deleted_at",
    "filename",
    "id",
    "record_id",
    "size_bytes",
    "storage_key",
    "tenant_id",
];

fn keys(v: &Value) -> Vec<String> {
    let mut k: Vec<String> = v.as_object().unwrap().keys().cloned().collect();
    k.sort();
    k
}

async fn ok(app: &App, method: &str, uri: &str, t: Uuid, body: Option<Value>, want: u16) -> Value {
    let got = call(app, method, uri, Some(t), body).await;
    assert_eq!(
        got.status,
        want,
        "{method} {uri}: {}",
        String::from_utf8_lossy(&got.body)
    );
    if got.body.is_empty() {
        Value::Null
    } else {
        got.json()
    }
}

async fn status(app: &App, method: &str, uri: &str, t: Uuid, body: Option<Value>) -> u16 {
    call(app, method, uri, Some(t), body).await.status
}

async fn vehicle(app: &App, t: Uuid, reg: &str) -> String {
    let v = ok(
        app,
        "POST",
        "/api/maintenance/vehicles",
        t,
        Some(json!({"registration_number": reg})),
        201,
    )
    .await;
    v["id"].as_str().unwrap().to_owned()
}

/// 車検証の JSON を登録して car_inspection の行を作る (口を通す)
async fn inspection(
    app: &App,
    t: Uuid,
    mg_no: &str,
    car_id: &str,
    d: &str,
    entry_no: &str,
    car_no: &str,
) {
    let v = json!({"CertInfo": {
        "ElectCertMgNo": mg_no, "CarId": car_id, "GrantdateE": "令和", "GrantdateY": "8", "GrantdateM": "2",
        "GrantdateD": d, "TwodimensionCodeInfoValidPeriodExpirdate": "991231", "EntryNoCarNo": entry_no, "CarNo": car_no
    }});
    let body = json!({"filename": "c.json", "type": "application/json", "content": STANDARD.encode(v.to_string())});
    ok(app, "POST", "/api/files", t, Some(body), 201).await;
}

#[tokio::test]
async fn vehicles_crud_and_list() {
    let app = app().await;
    let t = tenant().await;
    let v = ok(
        &app,
        "POST",
        "/api/maintenance/vehicles",
        t,
        Some(
            json!({"registration_number": "品川500あ1234", "display_name": "1 号車", "note": "n"}),
        ),
        201,
    )
    .await;
    assert_eq!(keys(&v), VEHICLE_KEYS);
    assert_eq!(v["tenant_id"], t.to_string());
    let id = v["id"].as_str().unwrap().to_owned();
    vehicle(&app, t, "足立100い1").await;
    ok(
        &app,
        "POST",
        "/api/maintenance/vehicles",
        t,
        Some(json!({"registration_number": "練馬", "car_id": "CARID000000099"})),
        201,
    )
    .await;
    assert_eq!(
        status(
            &app,
            "POST",
            "/api/maintenance/vehicles",
            t,
            Some(json!({"registration_number": " "}))
        )
        .await,
        400
    );
    // 同じ car_id の車両 → 409
    assert_eq!(
        status(
            &app,
            "POST",
            "/api/maintenance/vehicles",
            t,
            Some(json!({"registration_number": "x", "car_id": "CARID000000099"}))
        )
        .await,
        409
    );

    let list = ok(&app, "GET", "/api/maintenance/vehicles", t, None, 200).await;
    assert_eq!(
        (
            list["total"].clone(),
            list["page"].clone(),
            list["per_page"].clone()
        ),
        (json!(3), json!(1), json!(20))
    );
    assert_eq!(list["items"][0]["registration_number"], "練馬");
    let found = ok(
        &app,
        "GET",
        "/api/maintenance/vehicles?q=1%20%E5%8F%B7",
        t,
        None,
        200,
    )
    .await;
    assert_eq!(found["items"].as_array().unwrap().len(), 1);
    let linked = ok(
        &app,
        "GET",
        "/api/maintenance/vehicles?linked=true",
        t,
        None,
        200,
    )
    .await;
    assert_eq!(linked["total"], 1);
    let page = ok(
        &app,
        "GET",
        "/api/maintenance/vehicles?linked=false&page=2&per_page=1",
        t,
        None,
        200,
    )
    .await;
    assert_eq!(
        (
            page["total"].clone(),
            page["items"].as_array().unwrap().len()
        ),
        (json!(2), 1)
    );

    let uri = format!("/api/maintenance/vehicles/{id}");
    assert_eq!(
        ok(&app, "GET", &uri, t, None, 200).await["display_name"],
        "1 号車"
    );
    let updated = ok(&app, "PUT", &uri, t, Some(json!({"note": "更新"})), 200).await;
    assert_eq!(
        (updated["note"].clone(), updated["display_name"].clone()),
        (json!("更新"), json!("1 号車"))
    );
    assert_eq!(
        status(
            &app,
            "PUT",
            &uri,
            t,
            Some(json!({"registration_number": ""}))
        )
        .await,
        400
    );
    // 別の会社からは見えない
    let other = tenant().await;
    assert_eq!(status(&app, "GET", &uri, other, None).await, 404);
    assert_eq!(status(&app, "PUT", &uri, other, Some(json!({}))).await, 404);
    assert_eq!(status(&app, "DELETE", &uri, other, None).await, 404);
    assert_eq!(status(&app, "DELETE", &uri, t, None).await, 204);
    assert_eq!(status(&app, "GET", &uri, t, None).await, 404);
    assert_eq!(status(&app, "DELETE", &uri, t, None).await, 404);
    assert!(app.logs().is_empty(), "{:?}", app.logs());
}

#[tokio::test]
async fn link_unlink_and_candidates() {
    let app = app().await;
    let t = tenant().await;
    inspection(
        &app,
        t,
        "700000000001",
        "CARID000000101",
        "1",
        "品川500あ1234",
        "",
    )
    .await;
    inspection(&app, t, "700000000002", "", "1", "", "").await;
    let a = vehicle(&app, t, "品川５００あ１２３４").await;
    let b = vehicle(&app, t, "足立").await;
    let link = |id: &str| format!("/api/maintenance/vehicles/{id}/carins");

    // 候補 (全角を半角にして車検証の登録番号を含むか)
    let c = ok(
        &app,
        "GET",
        &format!("/api/maintenance/vehicles/{a}/carins-candidates"),
        t,
        None,
        200,
    )
    .await;
    assert_eq!(
        c,
        json!([{"car_id": "CARID000000101", "cert_no": "700000000001", "car_no": "品川500あ1234"}])
    );
    assert_eq!(
        ok(
            &app,
            "GET",
            &format!("/api/maintenance/vehicles/{b}/carins-candidates"),
            t,
            None,
            200
        )
        .await,
        json!([])
    );
    let blank = Uuid::new_v4();
    admin()
        .await
        .execute("INSERT INTO alc_api.maintenance_vehicles (id, tenant_id, registration_number) VALUES ($1, $2, ' ')", &[&blank, &t])
        .await
        .unwrap();
    assert_eq!(
        ok(
            &app,
            "GET",
            &format!("/api/maintenance/vehicles/{blank}/carins-candidates"),
            t,
            None,
            200
        )
        .await,
        json!([])
    );
    assert_eq!(
        status(
            &app,
            "GET",
            &format!(
                "/api/maintenance/vehicles/{}/carins-candidates",
                Uuid::new_v4()
            ),
            t,
            None
        )
        .await,
        404
    );

    // 管理番号だけで紐づけ (CarId を引く)
    let v = ok(
        &app,
        "PUT",
        &link(&a),
        t,
        Some(json!({"cert_no": "700000000001"})),
        200,
    )
    .await;
    assert_eq!(v["car_id"], "CARID000000101");
    assert!(!v["carins_linked_at"].is_null());
    // 別の車両に同じ car_id → 409
    assert_eq!(
        status(
            &app,
            "PUT",
            &link(&b),
            t,
            Some(json!({"car_id": "CARID000000101"}))
        )
        .await,
        409
    );
    // 一致しない・CarId が空・形が違う → 400、車両が無い → 404
    assert_eq!(
        status(
            &app,
            "PUT",
            &link(&b),
            t,
            Some(json!({"cert_no": "799999999999"}))
        )
        .await,
        400
    );
    assert_eq!(
        status(
            &app,
            "PUT",
            &link(&b),
            t,
            Some(json!({"cert_no": "700000000002"}))
        )
        .await,
        400
    );
    assert_eq!(
        status(&app, "PUT", &link(&b), t, Some(json!({"car_id": "x"}))).await,
        400
    );
    assert_eq!(
        status(&app, "PUT", &link(&b), t, Some(json!({}))).await,
        400
    );
    assert_eq!(
        status(
            &app,
            "PUT",
            &link(&Uuid::new_v4().to_string()),
            t,
            Some(json!({"car_id": "CARID000000101"}))
        )
        .await,
        404
    );

    // 外して、車両 ID で付け直す
    assert_eq!(status(&app, "DELETE", &link(&a), t, None).await, 204);
    assert!(ok(
        &app,
        "GET",
        &format!("/api/maintenance/vehicles/{a}"),
        t,
        None,
        200
    )
    .await["car_id"]
        .is_null());
    let v = ok(
        &app,
        "PUT",
        &link(&b),
        t,
        Some(json!({"car_id": "CARID000000101"})),
        200,
    )
    .await;
    assert_eq!(v["car_id"], "CARID000000101");
    assert_eq!(
        status(&app, "DELETE", &link(&Uuid::new_v4().to_string()), t, None).await,
        404
    );
}

#[tokio::test]
async fn carins_import_links_creates_and_skips() {
    let app = app().await;
    let t = tenant().await;
    // linked: 登録番号の一致する未紐づけの車両が在る / created: 無い / taken: 一致する車両が別の車検証に紐づき済み
    inspection(&app, t, "800000000001", "CARID000000201", "1", "品川1", "").await;
    inspection(&app, t, "800000000002", "CARID000000202", "1", "", "足立2").await;
    inspection(&app, t, "800000000003", "CARID000000203", "1", "練馬3", "").await;
    inspection(&app, t, "800000000004", "CARID000000204", "1", "", "").await;
    vehicle(&app, t, "品川１").await;
    let taken = vehicle(&app, t, "練馬3").await;
    admin()
        .await
        .execute("UPDATE alc_api.maintenance_vehicles SET car_id = 'CARID000000299' WHERE id = $1::text::uuid", &[&taken])
        .await
        .unwrap();

    let candidates = ok(
        &app,
        "GET",
        "/api/maintenance/vehicles/carins-import-candidates",
        t,
        None,
        200,
    )
    .await;
    let cs = candidates.as_array().unwrap();
    assert_eq!(cs.len(), 3);
    assert_eq!(cs[0]["car_id"], "CARID000000201");
    assert!(!cs[0]["existing_vehicle_id"].is_null());
    assert!(cs[1]["existing_vehicle_id"].is_null());

    let body = json!({"car_ids": ["CARID000000201", "CARID000000202", "CARID000000203", "CARID000000204", " ", "CARID000000999"]});
    let got = ok(
        &app,
        "POST",
        "/api/maintenance/vehicles/carins-import",
        t,
        Some(body.clone()),
        200,
    )
    .await;
    assert_eq!(got, json!({"created": 1, "linked": 1, "skipped": 4}));
    // もう一度は全部飛ばす (冪等)
    let got = ok(
        &app,
        "POST",
        "/api/maintenance/vehicles/carins-import",
        t,
        Some(body),
        200,
    )
    .await;
    assert_eq!(got, json!({"created": 0, "linked": 0, "skipped": 6}));
    assert_eq!(
        ok(
            &app,
            "GET",
            "/api/maintenance/vehicles?linked=true",
            t,
            None,
            200
        )
        .await["total"],
        3
    );

    assert_eq!(
        status(
            &app,
            "POST",
            "/api/maintenance/vehicles/carins-import",
            t,
            Some(json!({"car_ids": []}))
        )
        .await,
        400
    );
    let many: Vec<String> = (0..501).map(|i| format!("{i}")).collect();
    assert_eq!(
        status(
            &app,
            "POST",
            "/api/maintenance/vehicles/carins-import",
            t,
            Some(json!({"car_ids": many}))
        )
        .await,
        400
    );
}

#[tokio::test]
async fn carins_import_survives_concurrent_writes() {
    // tests/support の trigger: RACE-DUP は同じ car_id の行を先に作られて一意制約の違反、RACE-NONE は 0 行、RACE-BOOM は例外
    let app = app().await;
    let t = tenant().await;
    inspection(
        &app,
        t,
        "900000000001",
        "CARID000000301",
        "1",
        "RACE-DUP-new",
        "",
    )
    .await;
    inspection(
        &app,
        t,
        "900000000002",
        "CARID000000302",
        "1",
        "RACE-DUP-old",
        "",
    )
    .await;
    inspection(
        &app,
        t,
        "900000000003",
        "CARID000000303",
        "1",
        "RACE-NONE-new",
        "",
    )
    .await;
    inspection(
        &app,
        t,
        "900000000004",
        "CARID000000304",
        "1",
        "RACE-NONE-old",
        "",
    )
    .await;
    inspection(&app, t, "900000000005", "CARID000000305", "1", "品川9", "").await;
    for reg in ["RACE-DUP-old", "RACE-NONE-old"] {
        admin()
            .await
            .execute("INSERT INTO alc_api.maintenance_vehicles (tenant_id, registration_number) VALUES ($1, $2)", &[&t, &reg])
            .await
            .unwrap();
    }
    let body = json!({"car_ids": ["CARID000000301", "CARID000000302", "CARID000000303", "CARID000000304", "CARID000000305"]});
    let got = ok(
        &app,
        "POST",
        "/api/maintenance/vehicles/carins-import",
        t,
        Some(body),
        200,
    )
    .await;
    // ぶつかった 4 件は戻して飛ばし、ほかの行は取り込む
    assert_eq!(got, json!({"created": 1, "linked": 0, "skipped": 4}));

    // 一意制約の違反でない失敗は 500 (取り込みは全部戻る)
    inspection(
        &app,
        t,
        "900000000006",
        "CARID000000306",
        "1",
        "RACE-BOOM",
        "",
    )
    .await;
    inspection(&app, t, "900000000007", "CARID000000307", "1", "品川10", "").await;
    let body = json!({"car_ids": ["CARID000000307", "CARID000000306"]});
    assert_eq!(
        status(
            &app,
            "POST",
            "/api/maintenance/vehicles/carins-import",
            t,
            Some(body)
        )
        .await,
        500
    );
    assert_eq!(
        app.logs(),
        ["carins: maintenance vehicles import failed: db (P0001)"]
    );
    let n: i64 = admin()
        .await
        .query_one("SELECT count(*) FROM alc_api.maintenance_vehicles WHERE tenant_id = $1 AND car_id = 'CARID000000307'", &[&t])
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 0);
}

#[tokio::test]
async fn categories_seed_create_sort_delete() {
    let app = app().await;
    let t = tenant().await;
    let seeded = ok(&app, "GET", "/api/maintenance/categories", t, None, 200).await;
    let names: Vec<&str> = seeded
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        ["定期点検", "修理", "部品交換", "タイヤ交換", "オイル交換"]
    );
    assert_eq!(
        keys(&seeded[0]),
        ["created_at", "id", "name", "sort_order", "tenant_id"]
    );
    assert_eq!(
        ok(&app, "GET", "/api/maintenance/categories", t, None, 200)
            .await
            .as_array()
            .unwrap()
            .len(),
        5
    );

    let c = ok(
        &app,
        "POST",
        "/api/maintenance/categories",
        t,
        Some(json!({"name": "洗車"})),
        201,
    )
    .await;
    assert_eq!(c["sort_order"], 0);
    assert_eq!(
        status(
            &app,
            "POST",
            "/api/maintenance/categories",
            t,
            Some(json!({"name": " "}))
        )
        .await,
        400
    );
    assert_eq!(
        status(
            &app,
            "POST",
            "/api/maintenance/categories",
            t,
            Some(json!({"name": "洗車"}))
        )
        .await,
        409
    );
    let uri = format!("/api/maintenance/categories/{}", c["id"].as_str().unwrap());
    assert_eq!(
        ok(&app, "PUT", &uri, t, Some(json!({"sort_order": 9})), 200).await["sort_order"],
        9
    );
    let other = tenant().await;
    assert_eq!(
        status(&app, "PUT", &uri, other, Some(json!({"sort_order": 1}))).await,
        404
    );
    assert_eq!(status(&app, "DELETE", &uri, other, None).await, 404);
    assert_eq!(status(&app, "DELETE", &uri, t, None).await, 204);
    assert_eq!(status(&app, "DELETE", &uri, t, None).await, 404);

    // 既定の行を作れない (書けないロール) → 空を返し、ログだけ
    let ro = build(client_as(READ_ONLY_ROLE).await);
    assert_eq!(
        ok(
            &ro,
            "GET",
            "/api/maintenance/categories",
            tenant().await,
            None,
            200
        )
        .await,
        json!([])
    );
    assert_eq!(ro.logs().len(), 5);
    assert!(ro
        .logs()
        .iter()
        .all(|l| l == "carins: maintenance categories auto-seed failed: db (42501)"));
}

#[tokio::test]
async fn records_crud_filters_and_tenant_checks() {
    let app = app().await;
    let t = tenant().await;
    let v1 = vehicle(&app, t, "品川1").await;
    let v2 = vehicle(&app, t, "品川2").await;
    let cats = ok(&app, "GET", "/api/maintenance/categories", t, None, 200).await;
    let c1 = cats[0]["id"].as_str().unwrap().to_owned();
    let c2 = cats[1]["id"].as_str().unwrap().to_owned();
    let other = tenant().await;
    let ov = vehicle(&app, other, "他社").await;
    let oc = ok(&app, "GET", "/api/maintenance/categories", other, None, 200).await[0]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let r = ok(
        &app,
        "POST",
        "/api/maintenance/records",
        t,
        Some(json!({"vehicle_id": v1, "category_id": c1, "performed_on": "2026-10-01", "odometer_km": 120000,
                    "vendor": "東京整備", "description": "12 か月点検", "cost": 12345.6, "next_due_on": "2027-10-01"})),
        201,
    )
    .await;
    assert_eq!(keys(&r), RECORD_KEYS);
    assert_eq!(
        (r["cost"].clone(), r["performed_on"].clone()),
        (json!("12345.60"), json!("2026-10-01"))
    );
    assert!(r["created_by"].is_null());
    ok(
        &app,
        "POST",
        "/api/maintenance/records",
        t,
        Some(json!({"vehicle_id": v2, "category_id": c2, "performed_on": "2026-09-01"})),
        201,
    )
    .await;
    // 別の会社の車両・カテゴリ → 400
    for body in [
        json!({"vehicle_id": ov, "category_id": c1, "performed_on": "2026-10-01"}),
        json!({"vehicle_id": v1, "category_id": oc, "performed_on": "2026-10-01"}),
    ] {
        assert_eq!(
            status(&app, "POST", "/api/maintenance/records", t, Some(body)).await,
            400
        );
    }

    let list = |q: &str| {
        let app = &app;
        let uri = format!("/api/maintenance/records{q}");
        async move { ok(app, "GET", &uri, t, None, 200).await }
    };
    let all = list("").await;
    assert_eq!(
        (
            all["total"].clone(),
            all["records"][0]["performed_on"].clone()
        ),
        (json!(2), json!("2026-10-01"))
    );
    assert_eq!(list(&format!("?vehicle_id={v2}")).await["total"], 1);
    assert_eq!(list(&format!("?category_id={c1}")).await["total"], 1);
    assert_eq!(list("?date_from=2026-09-15").await["total"], 1);
    assert_eq!(list("?date_to=2026-09-15").await["total"], 1);
    assert_eq!(list("?q=%E6%9D%B1%E4%BA%AC").await["total"], 1);
    assert_eq!(list("?q=%E7%82%B9%E6%A4%9C").await["total"], 1);
    let page = list("?page=2&per_page=1").await;
    assert_eq!(
        (
            page["page"].clone(),
            page["records"].as_array().unwrap().len()
        ),
        (json!(2), 1)
    );

    let uri = format!("/api/maintenance/records/{}", r["id"].as_str().unwrap());
    assert_eq!(
        ok(&app, "GET", &uri, t, None, 200).await["vendor"],
        "東京整備"
    );
    let u = ok(
        &app,
        "PUT",
        &uri,
        t,
        Some(json!({"vehicle_id": v2, "cost": 100})),
        200,
    )
    .await;
    assert_eq!(
        (
            u["vehicle_id"].clone(),
            u["cost"].clone(),
            u["vendor"].clone()
        ),
        (json!(v2), json!("100.00"), json!("東京整備"))
    );
    assert_eq!(
        status(&app, "PUT", &uri, t, Some(json!({"vehicle_id": ov}))).await,
        400
    );
    assert_eq!(
        status(&app, "PUT", &uri, t, Some(json!({"category_id": oc}))).await,
        400
    );
    assert_eq!(status(&app, "GET", &uri, other, None).await, 404);
    assert_eq!(status(&app, "PUT", &uri, other, Some(json!({}))).await, 404);
    assert_eq!(status(&app, "DELETE", &uri, t, None).await, 204);
    assert_eq!(status(&app, "GET", &uri, t, None).await, 404);
    assert_eq!(status(&app, "DELETE", &uri, t, None).await, 404);
}

const BOUNDARY: &str = "carins-test-boundary";

fn multipart(filename: Option<&str>, content_type: Option<&str>, data: &[u8]) -> Vec<u8> {
    let mut head = format!("--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"file\"");
    if let Some(f) = filename {
        head.push_str(&format!("; filename=\"{f}\""));
    }
    head.push_str("\r\n");
    if let Some(ct) = content_type {
        head.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    head.push_str("\r\n");
    let mut body = head.into_bytes();
    body.extend_from_slice(data);
    body.extend_from_slice(format!("\r\n--{BOUNDARY}--\r\n").as_bytes());
    body
}

async fn upload(app: &App, t: Uuid, uri: &str, body: Vec<u8>) -> Got {
    let ct = format!("multipart/form-data; boundary={BOUNDARY}");
    call_raw(app, "POST", uri, Some(t), Some(&ct), body).await
}

async fn record(app: &App, t: Uuid) -> String {
    let v = vehicle(app, t, "添付").await;
    let c = ok(app, "GET", "/api/maintenance/categories", t, None, 200).await[0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let r = ok(
        app,
        "POST",
        "/api/maintenance/records",
        t,
        Some(json!({"vehicle_id": v, "category_id": c, "performed_on": "2026-10-01"})),
        201,
    )
    .await;
    r["id"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn record_files_upload_list_download_delete() {
    let app = app().await;
    let t = tenant().await;
    let r = record(&app, t).await;
    let files = format!("/api/maintenance/records/{r}/files");
    assert_eq!(ok(&app, "GET", &files, t, None, 200).await, json!([]));

    let got = upload(
        &app,
        t,
        &files,
        multipart(Some("点検 写真.jpg"), Some("image/jpeg"), b"JPEG"),
    )
    .await;
    assert_eq!(got.status, 201);
    let f = got.json();
    assert_eq!(keys(&f), FILE_KEYS);
    assert_eq!(
        (f["size_bytes"].clone(), f["content_type"].clone()),
        (json!(4), json!("image/jpeg"))
    );
    let key = f["storage_key"].as_str().unwrap();
    assert!(key.starts_with(&format!("{t}/maintenance/{r}/")) && key.ends_with(".jpg"));
    assert_eq!(
        app.maintenance.object(key).unwrap(),
        (b"JPEG".to_vec(), "image/jpeg".to_owned())
    );
    // 名前・Content-Type が無ければ既定の値
    let got = upload(&app, t, &files, multipart(None, None, b"x")).await;
    assert_eq!(
        (
            got.json()["filename"].clone(),
            got.json()["content_type"].clone()
        ),
        (json!("unknown"), json!("application/octet-stream"))
    );
    assert_eq!(
        ok(&app, "GET", &files, t, None, 200)
            .await
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let id = f["id"].as_str().unwrap();
    let got = call(
        &app,
        "GET",
        &format!("/api/maintenance/files/{id}/download"),
        Some(t),
        None,
    )
    .await;
    assert_eq!((got.status, got.body.as_slice()), (200, b"JPEG".as_slice()));
    assert_eq!(got.headers[header::CONTENT_TYPE], "image/jpeg");
    assert!(got.headers[header::CONTENT_DISPOSITION]
        .to_str()
        .unwrap()
        .ends_with("; filename=\"__ __.jpg\""));

    // 別の会社・無い記録 → 404
    let other = tenant().await;
    assert_eq!(status(&app, "GET", &files, other, None).await, 404);
    assert_eq!(
        upload(&app, other, &files, multipart(Some("a"), None, b"a"))
            .await
            .status,
        404
    );
    assert_eq!(
        status(
            &app,
            "GET",
            &format!("/api/maintenance/files/{id}/download"),
            other,
            None
        )
        .await,
        404
    );
    assert_eq!(
        status(
            &app,
            "DELETE",
            &format!("/api/maintenance/files/{id}"),
            other,
            None
        )
        .await,
        404
    );

    // 論理削除 → 一覧から消え、落とせない
    assert_eq!(
        status(
            &app,
            "DELETE",
            &format!("/api/maintenance/files/{id}"),
            t,
            None
        )
        .await,
        204
    );
    assert_eq!(
        status(
            &app,
            "DELETE",
            &format!("/api/maintenance/files/{id}"),
            t,
            None
        )
        .await,
        404
    );
    assert_eq!(
        ok(&app, "GET", &files, t, None, 200)
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        status(
            &app,
            "GET",
            &format!("/api/maintenance/files/{id}/download"),
            t,
            None
        )
        .await,
        404
    );

    // multipart が読めない・空 → 400
    assert_eq!(
        upload(&app, t, &files, b"garbage".to_vec()).await.status,
        400
    );
    assert_eq!(
        upload(&app, t, &files, format!("--{BOUNDARY}--\r\n").into_bytes())
            .await
            .status,
        400
    );
    assert!(app.logs().is_empty(), "{:?}", app.logs());
}

#[tokio::test]
async fn record_files_r2_failures() {
    let t = tenant().await;
    let app = app().await;
    let r = record(&app, t).await;
    let files = format!("/api/maintenance/records/{r}/files");
    let id = upload(&app, t, &files, multipart(Some("a.jpg"), None, b"a"))
        .await
        .json()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let download = format!("/api/maintenance/files/{id}/download");

    app.maintenance.fail_put.store(true, Ordering::SeqCst);
    assert_eq!(
        upload(&app, t, &files, multipart(Some("b.jpg"), None, b"b"))
            .await
            .status,
        500
    );
    app.maintenance.fail_get.store(true, Ordering::SeqCst);
    assert_eq!(status(&app, "GET", &download, t, None).await, 500);
    assert_eq!(
        app.logs(),
        [
            "carins: maintenance file upload failed: r2 (put)",
            "carins: maintenance file download failed: r2 (get)"
        ]
    );

    // R2 の binding が無い → 503 (記録の確かめの後)
    let no_store = build_with(rt_client().await, true, false);
    assert_eq!(
        upload(&no_store, t, &files, multipart(Some("c"), None, b"c"))
            .await
            .status,
        503
    );
    assert_eq!(status(&no_store, "GET", &download, t, None).await, 503);
    assert_eq!(
        upload(
            &no_store,
            t,
            &format!("/api/maintenance/records/{}/files", Uuid::new_v4()),
            multipart(None, None, b"")
        )
        .await
        .status,
        404
    );

    // 行を作れない → 500 (R2 には置いた後)
    let ro = build(client_as(READ_ONLY_ROLE).await);
    assert_eq!(
        upload(&ro, t, &files, multipart(Some("d"), None, b"d"))
            .await
            .status,
        500
    );
    assert_eq!(
        ro.logs(),
        ["carins: maintenance file create failed: db (42501)"]
    );
}

/// 登録年月日 (令和 8 年 `m` 月 1 日) のある車検証を登録する。交付日も同じ日
async fn registered(app: &App, t: Uuid, mg_no: &str, car_id: &str, m: &str) {
    let v = json!({"CertInfo": {
        "ElectCertMgNo": mg_no, "CarId": car_id, "EntryNoCarNo": "試験 100 あ 1", "CarName": "試験車",
        "CarShape": "トラクタ", "Use": "貨物", "PrivateBusiness": "事業用",
        "OwnernameLowLevelChar": "試験運輸", "UsernameLowLevelChar": "＊＊＊",
        "GrantdateE": "令和", "GrantdateY": "8", "GrantdateM": m, "GrantdateD": "1",
        "ReggrantdateE": "令 和", "ReggrantdateY": "８", "ReggrantdateM": m, "ReggrantdateD": "1"
    }});
    let body = json!({"filename": "c.json", "type": "application/json", "content": STANDARD.encode(v.to_string())});
    ok(app, "POST", "/api/files", t, Some(body), 201).await;
}

async fn mark_as(app: &App, t: Uuid, car_id: &str, email: &str, body: Value) -> u16 {
    put_as(
        app,
        t,
        &format!("{NEW_VEHICLES}/{car_id}"),
        email,
        "admin",
        body,
    )
    .await
}

/// 利用者のヘッダを付けて PUT する
async fn put_as(app: &App, t: Uuid, uri: &str, email: &str, role: &str, body: Value) -> u16 {
    user_call(app, "PUT", t, uri, email, role, body)
        .await
        .status
}

async fn user_call(
    app: &App,
    method: &str,
    t: Uuid,
    uri: &str,
    email: &str,
    role: &str,
    body: Value,
) -> Got {
    let req = axum::http::Request::builder()
        .method(method)
        .uri(uri)
        .header("X-Tenant-ID", t.to_string())
        .header("X-User-ID", Uuid::new_v4().to_string())
        .header("X-User-Email", email)
        .header("X-User-Role", role)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    send(app, req).await
}

const NEW_VEHICLES: &str = "/api/maintenance/new-vehicles";
const NOTIFY: &str = "/api/maintenance/new-vehicle-notify";

/// 通知先の行を作る (トークルーム、LINE WORKS の個人、メールの個人)
async fn destinations(t: Uuid) -> (Uuid, Uuid, Uuid) {
    let (bot, channel, person, mail) = (
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
    );
    let su = admin().await;
    su.execute(
        "INSERT INTO alc_api.bot_configs (id, tenant_id, provider, name, client_id, client_secret_encrypted, \
             service_account, bot_id) VALUES ($1, $2, 'lineworks', 'b', '', '', '', ($1::uuid)::text)",
        &[&bot, &t],
    )
    .await
    .unwrap();
    su.execute(
        "INSERT INTO alc_api.lineworks_channels (id, tenant_id, bot_config_id, channel_id, title) \
             VALUES ($1, $2, $3, $4, '車両'), (gen_random_uuid(), $2, $3, 'gone', NULL)",
        &[&channel, &t, &bot, &channel.to_string()],
    )
    .await
    .unwrap();
    su.execute(
        "UPDATE alc_api.lineworks_channels SET active = false WHERE tenant_id = $1 AND channel_id = 'gone'",
        &[&t],
    )
    .await
    .unwrap();
    su.execute(
        "INSERT INTO alc_api.notify_recipients (id, tenant_id, name, provider, lineworks_user_id, email) \
             VALUES ($1, $3, '担当', 'lineworks', 'u', NULL), ($2, $3, 'メール', 'email', NULL, 'm@example.com')",
        &[&person, &mail, &t],
    )
    .await
    .unwrap();
    (channel, person, mail)
}

/// 管理者として、保存していない宛先へテストを送る
async fn test_notify(
    app: &App,
    t: Uuid,
    role: &str,
    channels: &[Uuid],
    recipients: &[Uuid],
) -> Got {
    let body = json!({"lineworks_channel_ids": channels, "notify_recipient_ids": recipients});
    user_call(
        app,
        "POST",
        t,
        &format!("{NOTIFY}/test"),
        "a@example.com",
        role,
        body,
    )
    .await
}

#[tokio::test]
async fn notify_test_sends_the_real_tables() {
    let app = app().await;
    let t = tenant().await;
    let other = tenant().await;
    let (channel, person, _) = destinations(t).await;
    let (other_channel, _, _) = destinations(other).await;
    let take = || std::mem::take(&mut *app.lineworks.sent.lock().unwrap());

    // 残りが無ければ、無いことを 1 通
    let got = test_notify(&app, t, "admin", &[channel], &[]).await;
    assert_eq!(
        (got.status, got.json()),
        (200, json!({"sent": 1, "failed": 0}))
    );
    assert!(take()[0]["text"]
        .as_str()
        .unwrap()
        .contains("受付がまだの車両はありません"));

    // 残っている車両を 1 台 1 通と最後のまとめで、宛先の全部へ。保存はしない
    registered(&app, t, "600000000001", "T-1", "11").await;
    registered(&app, t, "600000000002", "T-2", "12").await;
    app.lineworks.fail_channels.store(true, Ordering::SeqCst);
    let got = test_notify(&app, t, "admin", &[channel], &[person]).await;
    assert_eq!(got.json(), json!({"sent": 3, "failed": 3}));
    let sent = take();
    assert_eq!(sent.len(), 6);
    let text = sent[0]["text"].as_str().unwrap();
    assert!(text.starts_with("【テスト：受付がまだの車両 1/2】\n登録番号　：試験100あ1\n"));
    let saved = ok(&app, "GET", NOTIFY, t, None, 200).await;
    assert_eq!(saved["lineworks_channel_ids"], json!([]));

    // 管理者だけ・自分の会社の宛先だけ
    assert_eq!(
        test_notify(&app, t, "viewer", &[channel], &[]).await.status,
        403
    );
    assert_eq!(
        test_notify(&app, t, "admin", &[other_channel], &[])
            .await
            .status,
        400
    );
    assert!(take().is_empty());
    let broken = build(broken_client().await);
    assert_eq!(
        test_notify(&broken, t, "admin", &[channel], &[])
            .await
            .status,
        500
    );
    assert_logs_clean(&app, &[t.to_string(), "試験".into()]);
}

async fn set_notify(app: &App, t: Uuid, channels: &[Uuid], recipients: &[Uuid]) -> u16 {
    let body = json!({"lineworks_channel_ids": channels, "notify_recipient_ids": recipients});
    put_as(app, t, NOTIFY, "a@example.com", "admin", body).await
}

#[tokio::test]
async fn new_vehicle_notify_settings() {
    let app = app().await;
    let t = tenant().await;
    let other = tenant().await;
    let (channel, person, mail) = destinations(t).await;
    let (other_channel, other_person, _) = destinations(other).await;

    // 選択肢は、今いるトークルームと LINE WORKS の個人の、id と名前だけ
    let empty = json!({
        "lineworks_channel_ids": [], "notify_recipient_ids": [],
        "channels": [{"id": channel, "name": "車両"}], "recipients": [{"id": person, "name": "担当"}]
    });
    assert_eq!(ok(&app, "GET", NOTIFY, t, None, 200).await, empty);

    // 管理者だけ
    let body = json!({"lineworks_channel_ids": [channel], "notify_recipient_ids": []});
    assert_eq!(
        put_as(&app, t, NOTIFY, "a@example.com", "viewer", body.clone()).await,
        403
    );
    assert_eq!(status(&app, "PUT", NOTIFY, t, Some(body)).await, 403);

    // 選べない宛先 (別の会社の行・LINE WORKS でない個人) が 1 つでも混ざれば 400 で、何も変わらない
    assert_eq!(set_notify(&app, t, &[other_channel], &[]).await, 400);
    assert_eq!(set_notify(&app, t, &[channel], &[other_person]).await, 400);
    assert_eq!(set_notify(&app, t, &[channel], &[person, mail]).await, 400);
    assert_eq!(ok(&app, "GET", NOTIFY, t, None, 200).await, empty);
    // 口を通さなくても、DB が別の会社の行を止める
    let direct = admin()
        .await
        .execute(
            "INSERT INTO alc_api.maintenance_new_vehicle_notify_targets (tenant_id, lineworks_channel_id) VALUES ($1, $2)",
            &[&t, &other_channel],
        )
        .await;
    assert_eq!(direct.unwrap_err().code().unwrap().code(), "23503");

    // 複数を選べて、保存するたびに全部を置き換える (同じ宛先を重ねても 1 つ)
    assert_eq!(
        set_notify(&app, t, &[channel, channel], &[person]).await,
        204
    );
    let got = ok(&app, "GET", NOTIFY, t, None, 200).await;
    assert_eq!(got["lineworks_channel_ids"], json!([channel]));
    assert_eq!(got["notify_recipient_ids"], json!([person]));
    assert_eq!(set_notify(&app, t, &[], &[person]).await, 204);
    let got = ok(&app, "GET", NOTIFY, t, None, 200).await;
    assert_eq!(got["lineworks_channel_ids"], json!([]));
    assert_eq!(got["notify_recipient_ids"], json!([person]));
    assert_eq!(set_notify(&app, t, &[], &[]).await, 204);
    assert_eq!(ok(&app, "GET", NOTIFY, t, None, 200).await, empty);

    let broken = build(broken_client().await);
    assert_eq!(set_notify(&broken, t, &[], &[]).await, 500);
    assert_logs_clean(&broken, &[t.to_string()]);
}

#[tokio::test]
async fn new_vehicles_are_notified_once() {
    let app = app().await;
    let t = tenant().await;
    let (channel, person, _) = destinations(t).await;
    let take = || std::mem::take(&mut *app.lineworks.sent.lock().unwrap());
    let reply = |r| *app.lineworks.reply.lock().unwrap() = r;

    // 通知先が無ければ送らない。「送らない」を保存しただけでも同じ
    registered(&app, t, "400000000001", "BEFORE-1", "11").await;
    assert_eq!(set_notify(&app, t, &[], &[]).await, 204);
    registered(&app, t, "400000000002", "BEFORE-2", "11").await;
    assert!(take().is_empty());

    // 決めた後に取り込んだ新しい車両だけを、1 回だけ送る (前の 2 台と、古い車両は送らない)
    assert_eq!(set_notify(&app, t, &[channel], &[]).await, 204);
    registered(&app, t, "400000000003", "OLD", "9").await;
    registered(&app, t, "400000000004", "NEW-1", "12").await;
    registered(&app, t, "400000000004", "NEW-1", "12").await;
    let sent = take();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["channel_id"], json!(channel));
    assert_eq!(
        sent[0]["text"],
        "【新しい車両が登録されました】\n登録番号　：試験100あ1\n登録年月日：2026-12-01\n\
         車体の形状：トラクタ\n用途　　　：貨物\n区分　　　：事業用\n車名　　　：試験車\n\
         使用者　　：試験運輸\n所有者　　：試験運輸\nデジタコ　：未登録\n\
         https://maintenance.ippoan.org/new-vehicles"
    );

    // 同時に走った別の取り込みが先に知らせた車両は、こちらからは送らない
    registered(&app, t, "400000000007", "RACE-NONE", "12").await;
    assert!(take().is_empty());

    // 宛先を変えても、前の 2 台は送らない。送れなければ取り込みは成功のまま、次の取り込みで送り直す
    assert_eq!(set_notify(&app, t, &[], &[person]).await, 204);
    reply(Ok(502));
    registered(&app, t, "400000000005", "NEW-2", "10").await;
    assert_eq!(take().len(), 1);
    reply(Err(carins::lineworks::Unreachable("fetch")));
    // 失敗が続く間は、1 回の取り込みで 1 通だけ試す
    registered(&app, t, "400000000006", "NEW-3", "11").await;
    assert_eq!(take().len(), 1);
    reply(Ok(200));
    registered(&app, t, "400000000003", "OLD", "9").await;
    let sent = take();
    assert_eq!(sent.len(), 2);
    assert!(sent.iter().all(|s| s["recipient_id"] == json!(person)));

    // 通知先が複数なら全部へ送る。片方にだけ届いたら知らせたことにし、送り直さない
    assert_eq!(set_notify(&app, t, &[channel], &[person]).await, 204);
    app.lineworks.fail_channels.store(true, Ordering::SeqCst);
    registered(&app, t, "400000000008", "NEW-4", "12").await;
    assert_eq!(take().len(), 2);
    app.lineworks.fail_channels.store(false, Ordering::SeqCst);
    registered(&app, t, "400000000003", "OLD", "9").await;
    assert!(take().is_empty());
    assert_eq!(
        app.logs(),
        [
            "carins: new-vehicle notify failed: lineworks (status 502)",
            "carins: new-vehicle notify failed: lineworks (fetch)",
            "carins: new-vehicle notify failed: lineworks (status 404)"
        ]
    );

    // binding が無ければ何もしない。DB の失敗はログだけ
    use carins::maintenance::new_vehicle_notify::notify_new;
    let mut state = app.state.clone();
    notify_new(&state, &mut broken_client().await, t).await;
    assert!(app.logs()[3].starts_with("carins: new-vehicle notify failed: db ("));
    state.lineworks = None;
    notify_new(&state, &mut broken_client().await, t).await;
    assert_eq!(app.logs().len(), 4);
    // notify_from の行が無ければ送らない
    admin()
        .await
        .execute(
            "DELETE FROM alc_api.maintenance_new_vehicle_notify WHERE tenant_id = $1",
            &[&t],
        )
        .await
        .unwrap();
    registered(&app, t, "400000000009", "NEW-5", "12").await;
    assert!(take().is_empty());
    assert_logs_clean(&app, &[t.to_string(), "試験".into()]);
}

#[tokio::test]
async fn new_vehicles_list_and_marks() {
    let app = app().await;
    let t = tenant().await;
    let other = tenant().await;
    registered(&app, t, "300000000001", "NEW-1", "11").await;
    registered(&app, t, "300000000002", "NEW-2", "12").await;
    registered(&app, t, "300000000003", "OLD", "9").await;
    registered(&app, t, "300000000004", "OLD", "10").await;
    registered(&app, other, "300000000005", "OTHER", "11").await;

    let fresh = json!({
        "car_id": "NEW-1", "registration_number": "試験 100 あ 1", "car_name": "試験車",
        "car_shape": "トラクタ", "car_use": "貨物", "private_business": "事業用",
        "owner_name": "試験運輸", "user_name": "試験運輸", "registered_on": "2026-11-01", "accepted_at": null, "accepted_by": null,
        "excluded_at": null, "excluded_by": null, "finished_at": null, "finished_by": null,
        "dtako_registered": true, "dtako_last_at": "2026-12-18T15:37:00+09:00"
    });
    // 最後の 1 件だけを見る。別の会社のログは見ない
    for (tenant, at) in [
        (t, "2026-12-17T09:00:00+09:00"),
        (t, "2026-12-18T15:37:00+09:00"),
        (other, "2026-12-19T00:00:00+09:00"),
    ] {
        admin()
            .await
            .execute(
                "INSERT INTO alc_api.dtakologs (tenant_id, data_date_time, vehicle_cd, vehicle_name) \
                     VALUES ($1, $2, 1, '試験100あ1')",
                &[&tenant, &at],
            )
            .await
            .unwrap();
    }
    let list = ok(&app, "GET", NEW_VEHICLES, t, None, 200).await;
    assert_eq!(list.as_array().unwrap().len(), 2);
    assert_eq!(list[0]["car_id"], "NEW-2");
    assert_eq!(list[1], fresh);

    // 受付完了。付けた人と日時が残り、もう一度付けても変わらない
    let one = || async { ok(&app, "GET", NEW_VEHICLES, t, None, 200).await[1].clone() };
    let accept = json!({"accepted": true});
    assert_eq!(
        mark_as(&app, t, "NEW-1", "a@example.com", accept.clone()).await,
        204
    );
    let accepted = one().await;
    assert_eq!(accepted["accepted_by"], "a@example.com");
    assert!(accepted["accepted_at"].is_string());
    assert!(accepted["excluded_at"].is_null());
    assert_eq!(
        mark_as(&app, t, "NEW-1", "b@example.com", accept.clone()).await,
        204
    );
    assert_eq!(one().await, accepted);

    // 除外しても受付完了は残る。外せば除外だけ消える
    let exclude = json!({"excluded": true});
    assert_eq!(
        mark_as(&app, t, "NEW-1", "b@example.com", exclude).await,
        204
    );
    let excluded = one().await;
    assert_eq!(excluded["accepted_at"], accepted["accepted_at"]);
    assert_eq!(excluded["accepted_by"], "a@example.com");
    assert_eq!(excluded["excluded_by"], "b@example.com");
    assert!(excluded["excluded_at"].is_string());
    let uri = format!("{NEW_VEHICLES}/NEW-1");
    ok(&app, "PUT", &uri, t, Some(json!({"excluded": false})), 204).await;
    assert_eq!(one().await, accepted);

    // 受付完了を外すと元どおり。付け直すと今の人になる (利用者のヘッダが無ければ null)
    ok(&app, "PUT", &uri, t, Some(json!({"accepted": false})), 204).await;
    assert_eq!(one().await, fresh);
    ok(&app, "PUT", &uri, t, Some(accept.clone()), 204).await;
    let again = one().await;
    assert!(again["accepted_at"].is_string());
    assert!(again["accepted_by"].is_null());

    // 印が無い本文は 400。車検証に無い車両と、別の会社の車両は 404
    assert_eq!(status(&app, "PUT", &uri, t, Some(json!({}))).await, 400);
    for car_id in ["NONE", "OTHER"] {
        let uri = format!("{NEW_VEHICLES}/{car_id}");
        assert_eq!(
            status(&app, "PUT", &uri, t, Some(accept.clone())).await,
            404
        );
    }
    let others = ok(&app, "GET", NEW_VEHICLES, other, None, 200).await;
    assert_eq!(others.as_array().unwrap().len(), 1);
    assert!(others[0]["accepted_at"].is_null());
}

#[tokio::test]
async fn daily_pending_list() {
    use carins::maintenance::new_vehicle_notify::{send_daily, Counts};
    let app = app().await;
    let t = tenant().await;
    let silent = tenant().await;
    let done = tenant().await;
    let (channel, person, _) = destinations(t).await;
    let (done_channel, _, _) = destinations(done).await;
    // 会社は全部を回るので、ほかのテストの会社へ送った分は見ない
    let take = || {
        let mine = [json!(channel), json!(person), json!(done_channel)];
        let mut sent = std::mem::take(&mut *app.lineworks.sent.lock().unwrap());
        sent.retain(|s| mine.contains(&s["channel_id"]) || mine.contains(&s["recipient_id"]));
        sent
    };
    // 通知先を決める前に取り込んだ車両も、残っていれば出す
    registered(&app, t, "500000000001", "D-1", "11").await;
    registered(&app, t, "500000000002", "D-2", "12").await;
    registered(&app, silent, "500000000003", "D-3", "11").await;
    registered(&app, done, "500000000004", "D-4", "11").await;
    assert_eq!(set_notify(&app, t, &[channel], &[person]).await, 204);
    assert_eq!(set_notify(&app, done, &[done_channel], &[]).await, 204);
    let accept = json!({"accepted": true});
    assert_eq!(
        mark_as(&app, t, "D-2", "a@example.com", accept.clone()).await,
        204
    );
    assert_eq!(
        mark_as(&app, done, "D-4", "a@example.com", accept).await,
        204
    );

    // 12/20 22:00 UTC = 12/21 (月) 7:00。日本時間で土曜・日曜・祝日 (文化の日) の朝は送らない
    let at = |s: &str| {
        s.parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap()
            .timestamp_millis()
    };
    let monday = at("2026-12-20T22:00:00Z");
    for off in [
        "2026-12-18T22:00:00Z",
        "2026-12-19T22:00:00Z",
        "2026-11-02T22:00:00Z",
    ] {
        assert_eq!(send_daily(&app.state, at(off)).await, Counts::default());
    }
    assert!(take().is_empty());

    // 通知先の全部へ 1 台 1 通とまとめ。通知先の無い会社・残りの無い会社には送らない
    assert!(send_daily(&app.state, monday).await.sent >= 4);
    let got = take();
    assert_eq!(got.len(), 4);
    assert!(got[..2].iter().all(|s| s["channel_id"] == json!(channel)));
    assert!(got[2..].iter().all(|s| s["recipient_id"] == json!(person)));
    assert!(got[1]["text"]
        .as_str()
        .unwrap()
        .starts_with("【受付がまだの車両 まとめ】\n全部で 1 台\n"));
    let text = got[0]["text"].as_str().unwrap();
    assert!(text
        .starts_with("【受付がまだの車両 1/1】\n登録番号　：試験100あ1\n登録年月日：2026-11-01\n"));

    // 片方に届かなくても、もう片方へは送る。失敗はログだけ
    app.lineworks.fail_channels.store(true, Ordering::SeqCst);
    assert!(send_daily(&app.state, monday).await.failed >= 2);
    assert_eq!(take().len(), 4);
    assert!(app
        .logs()
        .contains(&"carins: new-vehicle pending failed: lineworks (status 404)".to_owned()));

    // DB の失敗・binding が無いとき。会社の一覧は読めるが車両を読めないロールなら、会社ごとに失敗を数える
    let broken = build(broken_client().await);
    assert_eq!(send_daily(&broken.state, monday).await, Counts::default());
    assert!(broken.logs()[0].starts_with("carins: new-vehicle daily tenants failed: db ("));
    let su = admin().await;
    let denied = build(client_as(NO_INSPECTION_ROLE).await);
    su.batch_execute(&format!(
        "GRANT SELECT ON alc_api.tenants TO {NO_INSPECTION_ROLE};
         REVOKE SELECT ON alc_api.maintenance_new_vehicle_notify FROM {NO_INSPECTION_ROLE};"
    ))
    .await
    .unwrap();
    let counts = send_daily(&denied.state, monday).await;
    assert_eq!(counts.sent, 0);
    assert!(counts.failed >= 3);
    assert_logs_clean(&denied, &[t.to_string()]);
    let mut state = app.state.clone();
    state.lineworks = None;
    assert_eq!(send_daily(&state, monday).await, Counts::default());
    assert_logs_clean(&app, &[t.to_string(), "試験".into()]);
}

#[tokio::test]
async fn db_failures_are_500_with_fixed_logs() {
    let app = build(broken_client().await);
    let t = tenant().await;
    let id = Uuid::new_v4();
    let calls: Vec<(&str, String, Option<Value>)> = vec![
        ("GET", "/api/maintenance/vehicles".into(), None),
        (
            "POST",
            "/api/maintenance/vehicles".into(),
            Some(json!({"registration_number": "a"})),
        ),
        ("GET", format!("/api/maintenance/vehicles/{id}"), None),
        (
            "PUT",
            format!("/api/maintenance/vehicles/{id}"),
            Some(json!({})),
        ),
        ("DELETE", format!("/api/maintenance/vehicles/{id}"), None),
        (
            "PUT",
            format!("/api/maintenance/vehicles/{id}/carins"),
            Some(json!({"car_id": "CARID000000001"})),
        ),
        (
            "DELETE",
            format!("/api/maintenance/vehicles/{id}/carins"),
            None,
        ),
        (
            "GET",
            format!("/api/maintenance/vehicles/{id}/carins-candidates"),
            None,
        ),
        (
            "GET",
            "/api/maintenance/vehicles/carins-import-candidates".into(),
            None,
        ),
        (
            "POST",
            "/api/maintenance/vehicles/carins-import".into(),
            Some(json!({"car_ids": ["a"]})),
        ),
        ("GET", "/api/maintenance/categories".into(), None),
        (
            "POST",
            "/api/maintenance/categories".into(),
            Some(json!({"name": "a"})),
        ),
        (
            "PUT",
            format!("/api/maintenance/categories/{id}"),
            Some(json!({"sort_order": 1})),
        ),
        ("DELETE", format!("/api/maintenance/categories/{id}"), None),
        ("GET", "/api/maintenance/records".into(), None),
        (
            "POST",
            "/api/maintenance/records".into(),
            Some(json!({"vehicle_id": id, "category_id": id, "performed_on": "2026-01-01"})),
        ),
        ("GET", format!("/api/maintenance/records/{id}"), None),
        (
            "PUT",
            format!("/api/maintenance/records/{id}"),
            Some(json!({})),
        ),
        ("DELETE", format!("/api/maintenance/records/{id}"), None),
        ("GET", format!("/api/maintenance/records/{id}/files"), None),
        ("GET", format!("/api/maintenance/files/{id}/download"), None),
        ("DELETE", format!("/api/maintenance/files/{id}"), None),
        ("GET", "/api/maintenance/new-vehicles".into(), None),
        (
            "PUT",
            "/api/maintenance/new-vehicles/a".into(),
            Some(json!({"accepted": true})),
        ),
        ("GET", NOTIFY.into(), None),
        ("GET", DOCUMENTS.into(), None),
        (
            "PUT",
            format!("{DOCUMENTS}/{id}"),
            Some(json!({"car_id": "a"})),
        ),
        ("GET", format!("{DOCUMENTS}/{id}/download"), None),
        ("DELETE", format!("{DOCUMENTS}/{id}"), None),
    ];
    let n = calls.len();
    for (method, uri, body) in calls {
        assert_eq!(
            call(&app, method, &uri, Some(t), body).await.status,
            500,
            "{method} {uri}"
        );
    }
    let ct = format!("multipart/form-data; boundary={BOUNDARY}");
    let got = call_raw(
        &app,
        "POST",
        &format!("/api/maintenance/records/{id}/files"),
        Some(t),
        Some(&ct),
        multipart(None, None, b""),
    )
    .await;
    assert_eq!(got.status, 500);
    assert_eq!(import(&app, t, "", b"%PDF-1").await.status, 500);
    assert_eq!(app.logs().len(), n + 2);
    assert_logs_clean(&app, &[t.to_string(), id.to_string()]);
    assert!(app.logs().iter().all(|l| l.contains("failed: db (")));
}

const DOCUMENTS: &str = "/api/maintenance/new-vehicle-documents";

/// PDF を取り込む。`query` は `?car_id=…` か空
async fn import(app: &App, t: Uuid, query: &str, pdf: &[u8]) -> Got {
    let body = multipart(Some("書類.pdf"), Some("application/pdf"), pdf);
    upload(app, t, &format!("{DOCUMENTS}{query}"), body).await
}

/// 終了した車両の car_id
async fn finished(app: &App, t: Uuid) -> Vec<String> {
    let list = ok(app, "GET", NEW_VEHICLES, t, None, 200).await;
    let mut ids: Vec<String> = list
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["finished_at"].is_string())
        .map(|v| v["car_id"].as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn documents_finish_the_vehicle_whose_number_is_read() {
    let app = app().await;
    let t = tenant().await;
    let other = tenant().await;
    registered(&app, t, "700000000001", "DOC-1", "11").await;
    registered(&app, other, "700000000002", "DOC-OTHER", "11").await;

    // 番号が 1 つで、持つ車両が 1 台 → 付いて終了になる
    app.redact.reads(&["試験 １００ あ ・・-１"]);
    let got = import(&app, t, "", b"%PDF-1 a").await;
    assert_eq!(got.status, 201);
    let doc = got.json();
    assert_eq!(
        keys(&doc),
        [
            "car_id",
            "created_at",
            "filename",
            "id",
            "read_numbers",
            "uploaded_by"
        ]
    );
    assert_eq!(doc["car_id"], "DOC-1");
    assert_eq!(doc["filename"], "書類.pdf");
    assert_eq!(doc["read_numbers"], json!(["試験 １００ あ ・・-１"]));
    assert_eq!(finished(&app, t).await, ["DOC-1"]);
    let id = doc["id"].as_str().unwrap();
    let key = format!("{t}/maintenance/new-vehicles/{id}.pdf");
    assert_eq!(
        app.maintenance.object(&key),
        Some((b"%PDF-1 a".to_vec(), "application/pdf".into()))
    );

    // 同じ PDF は 409 (読まない・置かない)。別の会社なら取り込める
    assert_eq!(import(&app, t, "", b"%PDF-1 a").await.status, 409);
    assert_eq!(app.redact.calls.load(Ordering::SeqCst), 1);
    assert_eq!(app.maintenance.keys().len(), 1);
    let theirs = import(&app, other, "", b"%PDF-1 a").await;
    assert_eq!(theirs.json()["car_id"], "DOC-OTHER");

    // 一覧と本体は自分の会社のものだけ
    let list = ok(&app, "GET", DOCUMENTS, t, None, 200).await;
    assert_eq!(list, json!([doc]));
    let uri = format!("{DOCUMENTS}/{id}");
    let got = call(&app, "GET", &format!("{uri}/download"), Some(t), None).await;
    assert_eq!((got.status, got.body), (200, b"%PDF-1 a".to_vec()));
    assert_eq!(got.headers[header::CONTENT_TYPE], "application/pdf");
    assert!(got.headers[header::CONTENT_DISPOSITION].to_str().is_ok());
    for (method, uri) in [("GET", format!("{uri}/download")), ("DELETE", uri.clone())] {
        assert_eq!(status(&app, method, &uri, other, None).await, 404);
    }

    // 終了は外せる。消しても終了の印は変わらず、同じ PDF をまた取り込める
    let vehicle = format!("{NEW_VEHICLES}/DOC-1");
    let undo = json!({"finished": false});
    ok(&app, "PUT", &vehicle, t, Some(undo), 204).await;
    assert!(finished(&app, t).await.is_empty());
    ok(&app, "DELETE", &uri, t, None, 204).await;
    assert_eq!(status(&app, "DELETE", &uri, t, None).await, 404);
    assert_eq!(ok(&app, "GET", DOCUMENTS, t, None, 200).await, json!([]));
    let query = "?car_id=DOC-1";
    let again = import(&app, t, query, b"%PDF-1 a").await;
    assert_eq!(again.status, 201);
    // 車両を選んだときは読まない (2 回 = 最初と別の会社)
    assert!(again.json()["read_numbers"].is_null());
    assert_eq!(app.redact.calls.load(Ordering::SeqCst), 2);
    assert_eq!(finished(&app, t).await, ["DOC-1"]);
    assert_logs_clean(&app, &[t.to_string(), "試験".into(), "書類".into()]);
    assert!(app.logs().is_empty());
}

#[tokio::test]
async fn undecided_documents_wait_for_a_person() {
    let app = app().await;
    let t = tenant().await;
    registered(&app, t, "710000000001", "WAIT-1", "11").await;

    // 読めない 4 通り (RPC の失敗・エラーの応答・形が違う・binding が無い) は、番号なしで残る
    let mut no_binding = app.state.clone();
    no_binding.redact = None;
    let got = carins::maintenance::new_vehicle_documents::ingest(
        &no_binding,
        t,
        None,
        "a.pdf".into(),
        b"%PDF-none".to_vec(),
        None,
    )
    .await
    .unwrap();
    assert_eq!((got.car_id, got.read_numbers), (None, None));
    let replies = [
        Err(carins::lineworks::Unreachable("rpc")),
        Ok((502, "{}".to_owned())),
        Ok((200, "{}".to_owned())),
    ];
    for (i, reply) in replies.into_iter().enumerate() {
        *app.redact.reply.lock().unwrap() = reply;
        let got = import(&app, t, "", format!("%PDF-{i}").as_bytes()).await;
        assert_eq!(got.status, 201);
        let doc = got.json();
        assert!(doc["car_id"].is_null() && doc["read_numbers"].is_null());
    }
    let failed = |why: &str| format!("carins: new-vehicle document read failed: redact ({why})");
    assert_eq!(
        app.logs(),
        ["no binding", "rpc", "status 502", "body"].map(failed)
    );

    // 番号は読めたが、持つ車両が無い
    app.redact.reads(&["試験 100 あ 2"]);
    let doc = import(&app, t, "", b"%PDF-other").await.json();
    assert!(doc["car_id"].is_null());
    assert_eq!(doc["read_numbers"], json!(["試験 100 あ 2"]));
    assert!(finished(&app, t).await.is_empty());

    // 人が車両を選ぶと付いて終了になる
    let uri = format!("{DOCUMENTS}/{}", doc["id"].as_str().unwrap());
    let to = |car_id: &str| json!({ "car_id": car_id });
    assert_eq!(status(&app, "PUT", &uri, t, Some(to("NONE"))).await, 404);
    let none = format!("{DOCUMENTS}/{}", Uuid::new_v4());
    assert_eq!(status(&app, "PUT", &none, t, Some(to("WAIT-1"))).await, 404);
    assert!(finished(&app, t).await.is_empty());
    assert_eq!(
        put_as(&app, t, &uri, "a@example.com", "viewer", to("WAIT-1")).await,
        204
    );
    assert_eq!(finished(&app, t).await, ["WAIT-1"]);
    let list = ok(&app, "GET", DOCUMENTS, t, None, 200).await;
    assert_eq!(list.as_array().unwrap().len(), 5);
    assert_eq!(list[0]["car_id"], "WAIT-1");
    let vehicles = ok(&app, "GET", NEW_VEHICLES, t, None, 200).await;
    assert_eq!(vehicles[0]["finished_by"], "a@example.com");
}

#[tokio::test]
async fn documents_are_refused() {
    let app = app().await;
    let t = tenant().await;
    registered(&app, t, "720000000001", "BAD-1", "11").await;
    assert_eq!(import(&app, t, "", b"JPEG").await.status, 415);
    assert_eq!(import(&app, t, "?car_id=NONE", b"%PDF-1").await.status, 404);
    let ct = format!("multipart/form-data; boundary={BOUNDARY}");
    for body in [
        b"broken".to_vec(),
        format!("--{BOUNDARY}--\r\n").into_bytes(),
    ] {
        let got = call_raw(&app, "POST", DOCUMENTS, Some(t), Some(&ct), body).await;
        assert_eq!(got.status, 400);
    }
    assert!(app.maintenance.keys().is_empty());

    // R2 の失敗。行は作らない
    app.maintenance.fail_put.store(true, Ordering::SeqCst);
    let pick = "?car_id=BAD-1";
    assert_eq!(import(&app, t, pick, b"%PDF-1").await.status, 500);
    app.maintenance.fail_put.store(false, Ordering::SeqCst);
    assert_eq!(ok(&app, "GET", DOCUMENTS, t, None, 200).await, json!([]));
    let doc = import(&app, t, pick, b"%PDF-1").await.json();
    let uri = format!("{DOCUMENTS}/{}/download", doc["id"].as_str().unwrap());
    app.maintenance.fail_get.store(true, Ordering::SeqCst);
    assert_eq!(status(&app, "GET", &uri, t, None).await, 500);

    // R2 の binding が無い
    let no_store = build_with(rt_client().await, true, false);
    assert_eq!(import(&no_store, t, "", b"%PDF-2").await.status, 503);
    assert_eq!(status(&no_store, "GET", &uri, t, None).await, 503);

    // 行を作れない
    let ro = build(client_as(READ_ONLY_ROLE).await);
    assert_eq!(import(&ro, t, pick, b"%PDF-3").await.status, 500);
    assert_eq!(
        ro.logs(),
        ["carins: new-vehicle document create failed: db (42501)"]
    );
}

/// 同時に取り込んだ同じ PDF は、後から書いた方が 409
#[tokio::test]
async fn the_same_document_twice_at_once() {
    let t = tenant().await;
    let a = app().await;
    let b = app().await;
    registered(&a, t, "730000000001", "TWICE-1", "11").await;
    // 2 つとも「まだ無い」を確かめた後に、そろって行を作らせる
    let gate = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    for app in [&a, &b] {
        *app.redact.gate.lock().unwrap() = Some(gate.clone());
    }
    let (x, y) = tokio::join!(
        import(&a, t, "", b"%PDF-same"),
        import(&b, t, "", b"%PDF-same")
    );
    let mut got = [x.status, y.status];
    got.sort();
    assert_eq!(got, [201, 409]);
}
