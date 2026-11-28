//! 运维动作：VACUUM、备份信息、集群凭据（脱敏）。
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::Json;
use serde_json::{json, Value};

use crate::error::ApiResult;
use crate::extract::AuthUser;
use crate::state::AppState;

/// POST /api/admin/vacuum —— SQLite 空间回收
pub async fn vacuum(State(st): State<Arc<AppState>>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    let user = st.require_user(&headers).await?;
    let before = st.store.db_bytes();
    let done = st.store.vacuum().await?;
    let after = st.store.db_bytes();
    st.audit(&user, "admin.vacuum", "*", "", "", "ok", None, None);
    Ok(Json(json!({
        "ok": true,
        "vacuumed": done,
        "beforeBytes": before,
        "afterBytes": after,
        "note": if done { "已执行 VACUUM" } else { "当前存储后端不是 SQLite，已跳过" },
    })))
}

/// GET /api/admin/backup —— 备份信息（SQLite 给文件路径，远程库给提示）
pub async fn backup(State(st): State<Arc<AppState>>, _u: AuthUser) -> ApiResult<Json<Value>> {
    match st.store.backup_info() {
        Some((path, size)) => Ok(Json(json!({
            "kind": "sqlite",
            "path": path,
            "sizeBytes": size,
            "hint": "在宿主机上直接拷贝这个文件即可（WAL 模式下建议先停服务或用 sqlite3 .backup）",
        }))),
        None => Ok(Json(json!({
            "kind": "remote",
            "hint": "远程数据库请用 pg_dump / mysqldump 备份；本平台不托管备份",
        }))),
    }
}

/// GET /api/clusters/{id}/credential —— 集群接入信息（**不返回任何私钥**）
pub async fn credential(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let AuthUser { .. } = u;
    let c = st.cluster(&id).await?;
    let jobs = c.list_jobs(None).await.map(|v| v.len()).unwrap_or(0);
    Ok(Json(json!({
        "cluster": id,
        "inCluster": c.in_cluster,
        "apiServer": c.api_host,
        "readonly": c.readonly,
        "jobCount": jobs,
        "note": "平台只保存 kubeconfig 路径（或 in-cluster 环境），不会外传证书与私钥",
    })))
}
/// GET /api/admin/diagnostic —— 一键诊断包（JSON，可直接发给别人排障）
///
/// 原则：**不导出任何凭据**。DSN 只保留 scheme，kubeconfig 只给 api-server host。
pub async fn diagnostic(State(st): State<Arc<AppState>>, u: AuthUser) -> ApiResult<Json<Value>> {
    let AuthUser { .. } = u;

    let store_kind = if st.cfg.store_dsn.starts_with("sqlite") {
        "sqlite"
    } else if st.cfg.store_dsn.starts_with("postgres") {
        "postgres"
    } else if st.cfg.store_dsn.starts_with("mysql") {
        "mysql"
    } else {
        "unknown"
    };

    let mut clusters = Vec::new();
    for (id, c) in &st.cluster_entries().await {
        let kinds = c.supported_kinds().await.unwrap_or_default();
        let jobs = c.list_jobs(None).await.map(|v| v.len()).unwrap_or(0);
        clusters.push(json!({
            "id": id,
            "inCluster": c.in_cluster,
            "apiServer": c.api_host,
            "readonly": c.readonly,
            "supportedKinds": kinds,
            // apiserver 限流观测：total/peak 能看出是不是把 apiserver 打满了
            "throttle": c.throttle.stats(),
            "jobCount": jobs,
        }));
    }

    let jobs = st.store.list_jobs(None).await?;
    let by_health = json!({
        "green": jobs.iter().filter(|j| j.health_level() == "green").count(),
        "yellow": jobs.iter().filter(|j| j.health_level() == "yellow").count(),
        "red": jobs.iter().filter(|j| j.health_level() == "red").count(),
    });
    let running = jobs
        .iter()
        .filter(|j| j.state.eq_ignore_ascii_case("RUNNING"))
        .count();

    let rules = st.store.list_rules().await.unwrap_or_default();
    let open_events = st.store.list_events(Some("OPEN")).await.unwrap_or_default();
    let audit = st.store.list_audit(20).await.unwrap_or_default();

    let prom = match st.prometheus_base().await {
        Ok(base) => {
            json!({ "configured": st.cfg.prometheus_url.clone(), "reachable": true, "base": base })
        }
        Err(_) => json!({ "configured": st.cfg.prometheus_url.clone(), "reachable": false }),
    };

    Ok(Json(json!({
        "generatedAt": flinkops_types::now_rfc3339(),
        "platform": {
            "version": env!("CARGO_PKG_VERSION"),
            "bind": st.cfg.bind.to_string(),
            "webDir": st.cfg.web_dir,
            "readonly": st.cfg.readonly,
            "auditRetentionDays": st.cfg.audit_retention_days,
            "dbMaxMb": st.cfg.db_max_mb,
        },
        "store": { "kind": store_kind, "bytes": st.store.db_bytes() },
        "prometheus": prom,
        "clusters": clusters,
        "jobs": { "total": jobs.len(), "running": running, "byHealth": by_health },
        "alerts": { "rules": rules.len(), "openEvents": open_events.len() },
        "recentAudit": audit,
        "note": "不包含 kubeconfig、私钥、密码、DSN 细节；可安全分享",
    })))
}
/// GET /api/admin/crd-schema/{crdName} —— 打印 CRD 的 spec 字段（排字段名用）
pub async fn crd_schema(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Path(crd_name): Path<String>,
) -> ApiResult<Json<Value>> {
    let AuthUser { .. } = u;
    let cluster_id = st
        .cluster_ids()
        .await
        .into_iter()
        .next()
        .unwrap_or_default();
    let (keys, required, detail) = st
        .cluster(&cluster_id)
        .await?
        .crd_spec_schema(&crd_name)
        .await?;
    Ok(Json(json!({
        "crd": crd_name,
        "specKeys": keys,
        "required": required,
        "specSchema": detail,
    })))
}

// ---------------------------------------------------------------- 诊断包

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiagQuery {
    pub cluster: Option<String>,
    pub namespace: Option<String>,
    pub name: Option<String>,
    /// 只取最近多少条审计（默认 200，上限 2000）
    pub audit_limit: Option<i64>,
}

/// GET /api/admin/diagnostic/package?cluster=&namespace=&name= —— 一键诊断包（zip）。
///
/// 以前是"点一下拿一坨 JSON，再自己复制日志/事件/异常"。现在一次给全，
/// 而且**每块单独 try**：某一块拿不到只写一个 error 文件，不让整包失败
/// （线上排障时 JM 挂了恰恰是最常见的情况，那时更要拿到 CRD / 事件 / 审计）。
pub async fn diagnostic_package(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    axum::extract::Query(q): axum::extract::Query<DiagQuery>,
) -> ApiResult<axum::response::Response> {
    use axum::http::{header, StatusCode};
    use axum::response::IntoResponse;

    let AuthUser { user, .. } = u;
    let mut z = crate::zipstore::ZipBuilder::new();

    z.add_json(
        "meta/build.json",
        &json!({
            "version": env!("CARGO_PKG_VERSION"),
            "generatedAt": flinkops_types::now_rfc3339(),
            "generatedBy": user,
            "scope": { "cluster": q.cluster, "namespace": q.namespace, "name": q.name },
            "store": if st.cfg.store_dsn.starts_with("sqlite") { "sqlite" }
                     else if st.cfg.store_dsn.starts_with("postgres") { "postgres" }
                     else if st.cfg.store_dsn.starts_with("mysql") { "mysql" } else { "unknown" },
        }),
    );

    // ---- 集群与作业清单
    let mut clusters = Vec::new();
    for (id, c) in &st.cluster_entries().await {
        clusters.push(json!({
            "id": id,
            "inCluster": c.in_cluster,
            "apiServer": c.api_host,
            "readonly": c.readonly,
            "supportedKinds": c.supported_kinds().await.unwrap_or_default(),
        }));
    }
    z.add_json("cluster/clusters.json", &json!(clusters));

    if let Ok(jobs) = st.store.list_jobs(None).await {
        z.add_json("cluster/jobs-index.json", &json!(jobs));
    }

    // ---- 单个作业：CRD / 事件 / 异常 / 指标 / 日志（每块独立 try）
    if let (Some(cluster), Some(ns), Some(name)) =
        (q.cluster.clone(), q.namespace.clone(), q.name.clone())
    {
        if let Ok(c) = st.cluster(&cluster).await {
            match c
                .get_raw(flinkops_types::crd::KIND_DEPLOYMENT, &ns, &name)
                .await
            {
                Ok(obj) => {
                    // 原始 CRD（打码后），最关键的证据
                    let mut redacted = obj.clone();
                    flinkops_types::crd::redact_sensitive(&mut redacted);
                    z.add_json(&format!("job/{name}/crd.json"), &redacted);
                }
                Err(e) => z.add(
                    &format!("job/{name}/crd.error.txt"),
                    e.message().into_bytes(),
                ),
            }
            match c
                .list_events(&ns, flinkops_types::crd::KIND_DEPLOYMENT, &name)
                .await
            {
                Ok(v) => z.add_json(&format!("job/{name}/events.json"), &json!(v)),
                Err(e) => z.add(
                    &format!("job/{name}/events.error.txt"),
                    e.message().into_bytes(),
                ),
            }
            if let Ok(rest) = st.rest_for(&cluster, &ns, &name).await {
                let job_id = flinkops_types::crd::s(
                    &c.get_raw(flinkops_types::crd::KIND_DEPLOYMENT, &ns, &name)
                        .await
                        .unwrap_or_default(),
                    &["status", "jobStatus", "jobId"],
                );
                if let Some(jid) = job_id {
                    if let Ok(v) = rest.exceptions(&jid).await {
                        z.add_json(&format!("job/{name}/exceptions.json"), &v);
                    }
                    if let Ok(v) = rest.checkpoints_report(&jid).await {
                        z.add_json(&format!("job/{name}/checkpoints.json"), &json!(v));
                    }
                    if let Ok(v) = rest.metrics(&jid, flinkops_flink_rest::LIVE_METRICS).await {
                        z.add_json(&format!("job/{name}/metrics.json"), &json!(v));
                    }
                }
                for target in [
                    flinkops_flink_rest::LogTarget::JobManagerMain,
                    flinkops_flink_rest::LogTarget::JobManagerStdout,
                ] {
                    let fname = match &target {
                        flinkops_flink_rest::LogTarget::JobManagerMain => "jm-main.log",
                        flinkops_flink_rest::LogTarget::JobManagerStdout => "jm-stdout.log",
                        flinkops_flink_rest::LogTarget::TaskManager(_) => "tm.log",
                    };
                    if let Ok(text) = rest.log(target).await {
                        z.add(&format!("job/{name}/{fname}"), text.into_bytes());
                    }
                }
            } else {
                z.add(
                    &format!("job/{name}/rest.error.txt"),
                    b"JobManager REST unreachable (job suspended or service missing)".to_vec(),
                );
            }
        }
    }

    // ---- 审计（按范围过滤）
    let limit = q.audit_limit.unwrap_or(200).clamp(1, 2000);
    let filter = flinkops_store::AuditFilter {
        namespace: q.namespace.clone(),
        limit,
        ..Default::default()
    };
    match st.store.list_audit_filtered(&filter).await {
        Ok((items, total)) => z.add_json(
            "audit/audit.json",
            &json!({ "total": total, "items": items }),
        ),
        Err(e) => z.add("audit/audit.error.txt", e.to_string().into_bytes()),
    }

    // ---- 平台设置（去掉令牌类字段）
    if let Ok(saved) = st.store.get_settings().await {
        let mut safe = saved.clone();
        for k in ["alert_ingest_token", "notify_webhook_url"] {
            if safe.contains_key(k) {
                safe.insert(k.to_string(), "<omitted>".to_string());
            }
        }
        z.add_json("platform/settings.json", &json!(safe));
    }

    let count = z.len();
    let bytes = z.finish();
    let fname = format!(
        "flinkops-diag-{}-{}.zip",
        q.name.clone().unwrap_or_else(|| "platform".into()),
        chrono::Utc::now().format("%Y%m%d-%H%M%S")
    );
    st.audit(
        &user,
        "admin.diagnostic",
        &q.name.clone().unwrap_or_else(|| "*".into()),
        &q.cluster.clone().unwrap_or_default(),
        &q.namespace.clone().unwrap_or_default(),
        "ok",
        Some(format!("files={count} bytes={}", bytes.len())),
        None,
    );
    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/zip".to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{fname}\""),
            ),
        ],
        bytes,
    )
        .into_response())
}
