//! 高危动作审批闸门的端到端（进程内 HTTP 之外）测试。
//!
//! 覆盖改造的核心承诺：**浏览器会话的高危动作也要审批**，而且是
//! "动作 + 参数哈希 + 目标"三者绑定、单次有效。不需要真实集群：
//! 只测闸门本身（K8s 调用在闸门之后）。
use std::collections::HashMap;
use std::sync::Arc;

use axum::http::{HeaderMap, HeaderValue};
use flinkops_api::approval::{self, Outcome};
use flinkops_api::{AppState, Config};
use serde_json::json;

async fn state() -> Arc<AppState> {
    flinkops_tls::install();
    let path = std::env::temp_dir().join(format!("flinkops-apv-{}.db", uuid::Uuid::new_v4()));
    let dsn = format!(
        "sqlite:///{}?mode=rwc",
        path.display().to_string().replace('\\', "/")
    );
    let store = flinkops_store::Store::connect(&dsn).await.expect("connect");
    store.migrate().await.expect("migrate");
    let cfg = Config {
        bind: "127.0.0.1:0".parse().unwrap(),
        store_dsn: dsn,
        web_dir: ".".into(),
        clusters: vec![],
        audit_retention_days: 90,
        db_max_mb: 512,
        prometheus_url: None,
        admin_user: "admin".into(),
        admin_password: "admin".into(),
        readonly: false,
        clusters_dir: std::env::temp_dir().join("flinkops-test-clusters"),
        cookie_secure: Some(false),
        open_browser: false,
        approval: true,
        approval_self: true,
        allow_multi_instance: true,
        lease_ttl_secs: 30,
        savepoint_fresh_hours: 24,
        notify_webhook_url: None,
    };
    let (approvals_tx, _rx) = tokio::sync::broadcast::channel(8);
    Arc::new(AppState {
        cfg,
        store,
        clusters: tokio::sync::RwLock::new(HashMap::new()),
        cluster_sources: tokio::sync::RwLock::new(HashMap::new()),
        sql_sessions: tokio::sync::RwLock::new(HashMap::new()),
        sessions: tokio::sync::RwLock::new(HashMap::new()),
        http: reqwest::Client::new(),
        rest_cache: tokio::sync::RwLock::new(HashMap::new()),
        prom_cache: tokio::sync::RwLock::new(None),
        throughput_cache: tokio::sync::RwLock::new(HashMap::new()),
        mcp_rate: tokio::sync::RwLock::new(HashMap::new()),
        sso_states: tokio::sync::RwLock::new(HashMap::new()),
        approvals_tx,
        sync_lock: tokio::sync::Mutex::new(()),
        heavy_cache: tokio::sync::RwLock::new(HashMap::new()),
        actual_parallelism: std::sync::Mutex::new(HashMap::new()),
        login_throttle: std::sync::Mutex::new(HashMap::new()),
        last_index_at: std::sync::Mutex::new(None),
        inflight: std::sync::Mutex::new(HashMap::new()),
        watchers: std::sync::Mutex::new(HashMap::new()),
        heavy_locks: std::sync::Mutex::new(HashMap::new()),
    })
}

fn approval_id(err: &flinkops_types::Error) -> String {
    let msg = err.message();
    msg.strip_prefix("approval_required:")
        .unwrap_or_else(|| panic!("期望 approval_required，实际：{msg}"))
        .to_string()
}

async fn approve(st: &Arc<AppState>, id: &str, by: &str) {
    let ok = st
        .store
        .approve_mcp_approval(id, by, &format!("apv_{id}"))
        .await
        .expect("approve");
    assert!(ok, "pending → approved 应该成功");
}

#[tokio::test]
async fn web_delete_requires_approval_then_single_use() {
    let st = state().await;
    let headers = HeaderMap::new();
    let args = json!({ "name": "orders", "force": false });

    // 1) 第一次：建单，409 semantics
    let err = approval::require(
        &st,
        &headers,
        "alice",
        "job.delete",
        "flink/orders",
        &args,
        true,
    )
    .await
    .expect_err("未审批时必须拦下");
    let id = approval_id(&err);

    // 2) 同参数再点一次：复用同一张单，不重复建
    let err2 = approval::require(
        &st,
        &headers,
        "alice",
        "job.delete",
        "flink/orders",
        &args,
        true,
    )
    .await
    .expect_err("仍未审批");
    assert_eq!(approval_id(&err2), id, "重复点击不该产生第二张审批单");

    // 3) 批准后重放 → 放行
    approve(&st, &id, "bob").await;
    assert_eq!(
        approval::require(
            &st,
            &headers,
            "alice",
            "job.delete",
            "flink/orders",
            &args,
            true
        )
        .await
        .expect("批准后应放行"),
        Outcome::Consumed
    );

    // 4) 再放一次 → 又变成待审（一次性）
    let err3 = approval::require(
        &st,
        &headers,
        "alice",
        "job.delete",
        "flink/orders",
        &args,
        true,
    )
    .await
    .expect_err("审批必须一次性");
    assert_ne!(approval_id(&err3), id);
}

#[tokio::test]
async fn approval_is_bound_to_exact_arguments() {
    let st = state().await;
    let headers = HeaderMap::new();
    let args = json!({ "name": "orders", "force": false });
    let id = approval_id(
        &approval::require(
            &st,
            &headers,
            "alice",
            "job.delete",
            "flink/orders",
            &args,
            true,
        )
        .await
        .expect_err("需要审批"),
    );
    approve(&st, &id, "bob").await;

    // 换成 force=true：这是另一件事（真的会丢状态），不能拿旧批准顶上
    let forced = json!({ "name": "orders", "force": true });
    let err = approval::require(
        &st,
        &headers,
        "alice",
        "job.delete",
        "flink/orders",
        &forced,
        true,
    )
    .await
    .expect_err("参数变了必须重新审批");
    assert_ne!(approval_id(&err), id);
}

#[tokio::test]
async fn approval_is_bound_to_target_job() {
    let st = state().await;
    let headers = HeaderMap::new();
    let args = json!({ "name": "orders" });
    let id = approval_id(
        &approval::require(
            &st,
            &headers,
            "alice",
            "job.restore",
            "flink/orders",
            &args,
            true,
        )
        .await
        .expect_err("需要审批"),
    );
    approve(&st, &id, "bob").await;

    let err = approval::require(
        &st,
        &headers,
        "alice",
        "job.restore",
        "flink/payments",
        &args,
        true,
    )
    .await
    .expect_err("换了作业必须重新审批");
    assert_ne!(approval_id(&err), id);
}

#[tokio::test]
async fn low_risk_actions_pass_without_approval() {
    let st = state().await;
    let headers = HeaderMap::new();
    // needed=false（例如并行度只动 10%）→ 不建单
    assert_eq!(
        approval::require(
            &st,
            &headers,
            "alice",
            "job.scale",
            "flink/orders",
            &json!({}),
            false
        )
        .await
        .expect("低危动作应放行"),
        Outcome::NotNeeded
    );
    // 打快照不在高危表里
    assert_eq!(
        approval::require(
            &st,
            &headers,
            "alice",
            "job.savepoint",
            "flink/orders",
            &json!({}),
            true
        )
        .await
        .expect("savepoint 不该被拦"),
        Outcome::NotNeeded
    );
}

#[tokio::test]
async fn mcp_bearer_only_goes_through_its_own_gate() {
    let st = state().await;
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        HeaderValue::from_static("Bearer fko_pat_abc_secret"),
    );
    // MCP 通道由 mcp_guard 判审批，这里必须直接放行，否则同一动作要批两次
    assert_eq!(
        approval::require(
            &st,
            &headers,
            "mcp:bot",
            "job.delete",
            "flink/orders",
            &json!({}),
            true
        )
        .await
        .expect("MCP 请求不该被 Web 闸门二次拦截"),
        Outcome::NotNeeded
    );
}
