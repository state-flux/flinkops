//! 运行期可调配置。
//!
//! 只放**能热生效**的项（后台循环与 Prometheus 解析每次都读库），
//! 不放 bind / web_dir / admin 密码这类必须重启的项——避免"存了不生效"的假功能。
use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::Json;
use flinkops_types::Error;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::{ApiError, ApiResult};
use crate::extract::AuthUser;
use crate::state::AppState;

/// 可热改的键 + 默认值说明
const KEYS: [(&str, &str); 15] = [
    ("audit_retention_days", "审计保留天数（每小时清理时生效）"),
    ("db_max_mb", "数据库体积告警阈值 MB（每小时检查时生效）"),
    ("prometheus_url", "Prometheus 地址（留空则自动发现）"),
    (
        "sql_runner_jar",
        "SQL runner jar（application/sessionjob 模式用；留空则只能用 gateway）",
    ),
    (
        "sql_runner_args_style",
        "runner 参数风格：sql-file（默认，配 ConfigMap）或 inline",
    ),
    (
        "alert_ingest_token",
        "Alertmanager 回推令牌（X-FlinkOps-Alert-Token）；留空则接收端拒绝服务",
    ),
    (
        "notify_webhook_url",
        "告警出站 webhook（钉钉/飞书/企微/Slack 机器人）；留空则不推",
    ),
    (
        "notify_min_severity",
        "出站通知的最低级别：info / warn / critical（默认 warn）",
    ),
    ("price_cpu_core_month", "成本单价：每 CPU 核每月（元）"),
    ("price_mem_gib_month", "成本单价：每 GiB 内存每月（元）"),
    (
        "price_storage_gb_month",
        "成本单价：每 GB 存储每月（元，0=不计）",
    ),
    ("price_currency", "成本单价币种符号（默认 ¥）"),
    (
        "idle_reclaim_enabled",
        "空闲回收自动挂起：true/false（默认 false）",
    ),
    (
        "idle_reclaim_dry_run",
        "空闲回收只出清单不挂起：true/false（默认 true）",
    ),
    ("idle_reclaim_days", "空闲判定阈值（天，默认 7）"),
];

pub async fn get(State(st): State<Arc<AppState>>, u: AuthUser) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    // 设置页含告警令牌、出站 webhook 等敏感项：只有 admin 能看
    st.require_admin(&headers).await.map_err(ApiError)?;
    let mut saved = st.store.get_settings().await.unwrap_or_default();
    // **令牌绝不回显**：只报"配没配"，否则拿到它就能伪造 Alertmanager 事件
    let token_configured = saved
        .get("alert_ingest_token")
        .map(|v| !v.is_empty())
        .unwrap_or(false)
        || std::env::var("FLINKOPS_ALERT_TOKEN")
            .ok()
            .map(|v| !v.trim().is_empty())
            .unwrap_or(false);
    if saved.contains_key("alert_ingest_token") {
        saved.insert(
            "alert_ingest_token".into(),
            if token_configured {
                "****（已配置）".into()
            } else {
                String::new()
            },
        );
    }

    let effective = json!({
        "audit_retention_days": saved.get("audit_retention_days").cloned()
            .unwrap_or_else(|| st.cfg.audit_retention_days.to_string()),
        "db_max_mb": saved.get("db_max_mb").cloned()
            .unwrap_or_else(|| st.cfg.db_max_mb.to_string()),
        "prometheus_url": saved.get("prometheus_url").cloned()
            .unwrap_or_else(|| st.cfg.prometheus_url.clone().unwrap_or_default()),
        "sql_runner_jar": saved.get("sql_runner_jar").cloned().unwrap_or_default(),
        "sql_runner_args_style": saved.get("sql_runner_args_style").cloned()
            .unwrap_or_else(|| "sql-file".to_string()),
        // 同样是打码值：effective 里也不要出现真令牌
        "alert_ingest_token": if token_configured { "****（已配置）" } else { "" },
        "notify_webhook_url": saved.get("notify_webhook_url").cloned()
            .unwrap_or_else(|| st.cfg.notify_webhook_url.clone().unwrap_or_default()),
        "notify_min_severity": saved.get("notify_min_severity").cloned()
            .unwrap_or_else(|| "warn".to_string()),
        // 成本单价：成本页的"口径"文字里提到了设置项，这里必须真的能读出来
        "price_cpu_core_month": saved.get("price_cpu_core_month").cloned()
            .unwrap_or_else(|| "100".to_string()),
        "price_mem_gib_month": saved.get("price_mem_gib_month").cloned()
            .unwrap_or_else(|| "20".to_string()),
        "price_storage_gb_month": saved.get("price_storage_gb_month").cloned()
            .unwrap_or_else(|| "0".to_string()),
        "price_currency": saved.get("price_currency").cloned()
            .unwrap_or_else(|| "¥".to_string()),
        "idle_reclaim_enabled": saved.get("idle_reclaim_enabled").cloned()
            .unwrap_or_else(|| "false".to_string()),
        "idle_reclaim_dry_run": saved.get("idle_reclaim_dry_run").cloned()
            .unwrap_or_else(|| "true".to_string()),
        "idle_reclaim_days": saved.get("idle_reclaim_days").cloned()
            .unwrap_or_else(|| "7".to_string()),
    });

    Ok(Json(json!({
        "effective": effective,
        "saved": saved,
        "keys": KEYS.iter().map(|(k, d)| json!({ "key": k, "hint": d })).collect::<Vec<_>>(),
        "note": "这里只有能热生效的项；bind / webDir / admin 密码改了要重启",
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveBody {
    pub audit_retention_days: Option<i64>,
    pub db_max_mb: Option<u64>,
    pub prometheus_url: Option<String>,
    pub sql_runner_jar: Option<String>,
    pub sql_runner_args_style: Option<String>,
    /// Alertmanager 回推令牌（留空 = 关闭接收端）
    pub alert_ingest_token: Option<String>,
    /// 告警出站 webhook（留空 = 不推）
    pub notify_webhook_url: Option<String>,
    /// info | warn | critical
    pub notify_min_severity: Option<String>,
    /// 空闲回收：开关 / 预演 / 阈值天数
    pub idle_reclaim_enabled: Option<bool>,
    pub idle_reclaim_dry_run: Option<bool>,
    pub idle_reclaim_days: Option<f64>,
    /// 成本单价（元）：每 CPU 核 / 每 GiB 内存 / 每 GB 存储 每月
    pub price_cpu_core_month: Option<f64>,
    pub price_mem_gib_month: Option<f64>,
    pub price_storage_gb_month: Option<f64>,
    pub price_currency: Option<String>,
}

pub async fn save(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Json(body): Json<SaveBody>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    st.require_admin(&headers).await.map_err(ApiError)?;

    let mut kv: HashMap<String, String> = HashMap::new();

    if let Some(d) = body.audit_retention_days {
        if !(1..=3650).contains(&d) {
            return Err(ApiError(Error::BadRequest(
                "audit_retention_days 需在 1–3650".into(),
            )));
        }
        kv.insert("audit_retention_days".into(), d.to_string());
    }
    if let Some(m) = body.db_max_mb {
        if !(16..=102_400).contains(&m) {
            return Err(ApiError(Error::BadRequest(
                "db_max_mb 需在 16–102400".into(),
            )));
        }
        kv.insert("db_max_mb".into(), m.to_string());
    }
    if let Some(u) = &body.prometheus_url {
        let u = u.trim();
        if !u.is_empty() && !(u.starts_with("http://") || u.starts_with("https://")) {
            return Err(ApiError(Error::BadRequest(
                "prometheus_url 必须以 http(s):// 开头".into(),
            )));
        }
        kv.insert("prometheus_url".into(), u.to_string());
    }
    if let Some(j) = &body.sql_runner_jar {
        kv.insert("sql_runner_jar".into(), j.trim().to_string());
    }
    if let Some(s) = &body.sql_runner_args_style {
        if s != "inline" && s != "sql-file" {
            return Err(ApiError(Error::BadRequest(
                "sql_runner_args_style 只能是 sql-file 或 inline".into(),
            )));
        }
        kv.insert("sql_runner_args_style".into(), s.clone());
    }
    if let Some(t) = &body.alert_ingest_token {
        let t = t.trim();
        // 太短的令牌等于没有：告警接收端是公网可达的写入口
        if !t.is_empty() && t.len() < 16 {
            return Err(ApiError(Error::BadRequest(
                "alert_ingest_token 至少 16 个字符（留空表示关闭接收端）".into(),
            )));
        }
        kv.insert("alert_ingest_token".into(), t.to_string());
    }
    if let Some(u) = &body.notify_webhook_url {
        let u = u.trim();
        if !u.is_empty() && !(u.starts_with("http://") || u.starts_with("https://")) {
            return Err(ApiError(Error::BadRequest(
                "notify_webhook_url 必须以 http(s):// 开头".into(),
            )));
        }
        kv.insert("notify_webhook_url".into(), u.to_string());
    }
    if let Some(s) = &body.notify_min_severity {
        let s = s.trim().to_ascii_lowercase();
        if !["info", "warn", "critical"].contains(&s.as_str()) {
            return Err(ApiError(Error::BadRequest(
                "notify_min_severity 只能是 info / warn / critical".into(),
            )));
        }
        kv.insert("notify_min_severity".into(), s);
    }
    // 成本单价：负数和 NaN 会让整页报表变成 nan/负数，直接拒绝
    for (field, key) in [
        ("priceCpuCoreMonth", "price_cpu_core_month"),
        ("priceMemGibMonth", "price_mem_gib_month"),
        ("priceStorageGbMonth", "price_storage_gb_month"),
    ] {
        let v = match field {
            "priceCpuCoreMonth" => body.price_cpu_core_month,
            "priceMemGibMonth" => body.price_mem_gib_month,
            _ => body.price_storage_gb_month,
        };
        if let Some(v) = v {
            if !v.is_finite() || v < 0.0 || v > 1_000_000.0 {
                return Err(ApiError(Error::BadRequest(format!(
                    "{field} 需在 0–1000000 之间"
                ))));
            }
            kv.insert(key.to_string(), v.to_string());
        }
    }
    if let Some(c) = &body.price_currency {
        let c = c.trim();
        if c.chars().count() > 8 {
            return Err(ApiError(Error::BadRequest(
                "price_currency 最多 8 个字符（如 ¥ / $ / RMB）".into(),
            )));
        }
        kv.insert("price_currency".into(), c.to_string());
    }
    if let Some(v) = body.idle_reclaim_enabled {
        kv.insert("idle_reclaim_enabled".into(), v.to_string());
    }
    if let Some(v) = body.idle_reclaim_dry_run {
        kv.insert("idle_reclaim_dry_run".into(), v.to_string());
    }
    if let Some(d) = body.idle_reclaim_days {
        if !(0.5..=365.0).contains(&d) {
            return Err(ApiError(Error::BadRequest(
                "idle_reclaim_days 需在 0.5–365 之间".into(),
            )));
        }
        kv.insert("idle_reclaim_days".into(), d.to_string());
    }
    if kv.is_empty() {
        return Err(ApiError(Error::BadRequest("没有要保存的项".into())));
    }

    st.store.set_settings(&kv).await?;
    // Prometheus 地址变了：让自动发现缓存失效
    *st.prom_cache.write().await = None;
    st.audit(
        &user,
        "settings.save",
        "*",
        "",
        "",
        "ok",
        Some(format!("{:?}", kv.keys().collect::<Vec<_>>())),
        None,
    );
    Ok(Json(json!({ "ok": true, "saved": kv })))
}

pub async fn reset(State(st): State<Arc<AppState>>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    let user = st.require_admin(&headers).await?.user;
    st.store.delete_settings().await?;
    *st.prom_cache.write().await = None;
    st.audit(&user, "settings.reset", "*", "", "", "ok", None, None);
    Ok(Json(
        json!({ "ok": true, "note": "已恢复为环境变量 / 默认值" }),
    ))
}
