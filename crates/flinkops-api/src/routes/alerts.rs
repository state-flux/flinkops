//! 告警规则与事件。
//!
//! 规则类型刻意只做"用现有数据就能算"的四种，不假装支持任意 PromQL：
//! - job_not_running：state != RUNNING
//! - `job_not_running`：state != RUNNING（FAILED / SUSPENDED / 反复重启）
//! - `restarts_high`：`restartNonce` > threshold（注意：这是**人工重启**的累计次数，
//!   不是崩溃重启；崩溃重启数在 REST 的 `fullRestarts` 里，见 `/health`）
//! - `nodeport_exposed`：REST 用 NodePort 暴露（安全项）
//! - `slots_over`：并行度 > 槽位总量
use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, Query, State};

use axum::Json;
use flinkops_types::{now_rfc3339, Error};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::{ApiError, ApiResult};
use crate::extract::AuthUser;

use crate::state::AppState;

pub const KINDS: [&str; 4] = [
    "job_not_running",
    "restarts_high",
    "nodeport_exposed",
    "slots_over",
];

pub async fn list_rules(State(st): State<Arc<AppState>>, u: AuthUser) -> ApiResult<Json<Value>> {
    let AuthUser { .. } = u;
    let items = st.store.list_rules().await?;
    Ok(Json(json!({ "items": items, "kinds": KINDS })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuleBody {
    pub id: Option<String>,
    pub name: String,
    pub kind: String,
    pub threshold: Option<i64>,
    pub severity: Option<String>,
    pub enabled: Option<bool>,
}

pub async fn save_rule(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Json(body): Json<RuleBody>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, .. } = u;

    if !KINDS.contains(&body.kind.as_str()) {
        return Err(ApiError(Error::BadRequest(format!(
            "kind 只能是 {}",
            KINDS.join(" / ")
        ))));
    }
    let id = body.id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let rule = json!({
        "id": id,
        "name": body.name,
        "kind": body.kind,
        "threshold": body.threshold,
        "severity": body.severity.unwrap_or_else(|| "warn".into()),
        "enabled": body.enabled.unwrap_or(true),
    });
    st.store.save_rule(&rule).await?;
    st.audit(&user, "alert.rule.save", &id, "", "", "ok", None, None);
    Ok(Json(json!({ "ok": true, "rule": rule })))
}

pub async fn delete_rule(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, .. } = u;

    st.store.delete_rule(&id).await?;
    st.audit(&user, "alert.rule.delete", &id, "", "", "ok", None, None);
    Ok(Json(json!({ "ok": true })))
}

pub async fn list_events(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<Value>> {
    let AuthUser { .. } = u;
    let items = st
        .store
        .list_events(q.get("state").map(String::as_str))
        .await?;
    let open = items.iter().filter(|e| e["state"] == "OPEN").count();
    Ok(Json(json!({ "items": items, "open": open })))
}

pub async fn ack_event(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, .. } = u;

    st.store.ack_event(&id).await?;
    st.audit(&user, "alert.ack", &id, "", "", "ok", None, None);
    Ok(Json(json!({ "ok": true })))
}

/// "NodePort 暴露"是否算问题：**只有平台以 in-cluster 身份接入时才成立**。
///
/// 平台在集群外时 ClusterIP 根本连不上（反代实测 502），NodePort 是唯一可行的路，
/// 这时报"建议改 ClusterIP"只会制造噪音。
pub fn nodeport_alert_applies(rest_exposed: Option<&str>, in_cluster: bool) -> bool {
    in_cluster && rest_exposed == Some("NodePort")
}

/// 求值：读作业索引 + 规则，产出/刷新事件。由后台循环每 60s 调用一次。
pub async fn evaluate(st: &Arc<AppState>) -> usize {
    let rules = match st.store.list_rules().await {
        Ok(r) => r,
        Err(_) => return 0,
    };
    let enabled: Vec<&Value> = rules.iter().filter(|r| r["enabled"] == true).collect();
    if enabled.is_empty() {
        return 0;
    }
    let jobs = st.store.list_jobs(None).await.unwrap_or_default();
    let mut n = 0;

    // 平台是以 in-cluster 身份接入的吗？只有 in-cluster 时"NodePort 暴露"才是**可优化项**
    // （改 ClusterIP 后反代仍可打开 WebUI）；平台在集群外时 NodePort 是唯一可行的路，
    // 报这条只会制造噪音，反代根本连不到 ClusterIP（实测 502）。
    let mut in_cluster: std::collections::HashMap<String, bool> = std::collections::HashMap::new();
    for cid in st.cluster_ids().await {
        if let Ok(c) = st.cluster(&cid).await {
            in_cluster.insert(cid, c.in_cluster);
        }
    }

    for r in enabled {
        let kind = r["kind"].as_str().unwrap_or_default();
        let rule_id = r["id"].as_str().unwrap_or_default().to_string();
        let threshold = r["threshold"].as_i64().unwrap_or(0);
        let severity = r["severity"].as_str().unwrap_or("warn");

        // 不适用的集群：NodePort 建议不成立，顺手把历史 OPEN 事件关掉
        let suppressed: Vec<String> = if kind == "nodeport_exposed" {
            in_cluster
                .iter()
                .filter(|(_, v)| !**v)
                .map(|(k, _)| k.clone())
                .collect()
        } else {
            Vec::new()
        };

        // 本轮命中的 (cluster, job)：其余 OPEN 事件视为已恢复，收尾统一关闭
        let mut hits: Vec<(String, String)> = Vec::new();

        for j in &jobs {
            let hit = match kind {
                "job_not_running" => !j.state.eq_ignore_ascii_case("RUNNING"),
                "restarts_high" => j.restart_nonce.unwrap_or(0) > threshold,
                "nodeport_exposed" => nodeport_alert_applies(
                    j.rest_exposed.as_deref(),
                    *in_cluster.get(&j.cluster).unwrap_or(&false),
                ),
                "slots_over" => {
                    let total =
                        (j.task_manager_replicas.unwrap_or(0)) * (j.slots_per_tm.unwrap_or(0));
                    total > 0 && j.parallelism.unwrap_or(0) > total
                }
                _ => false,
            };
            if !hit {
                continue;
            }
            let msg = match kind {
                "job_not_running" => format!("{} 当前状态 {}", j.name, j.state),
                "restarts_high" => format!(
                    "{} 被人工重启 {} 次（restartNonce 累计值，超过阈值 {}）；崩溃重启请看作业健康里的 RESTART_LOOP",
                    j.name,
                    j.restart_nonce.unwrap_or(0),
                    threshold
                ),
                "nodeport_exposed" => format!(
                    "{} 的 REST 用 NodePort 暴露；平台已在集群内（in-cluster），可改 ClusterIP + 反代收敛入口",
                    j.name
                ),
                _ => format!(
                    "{} 并行度 {} 超过槽位总量 {}×{}",
                    j.name,
                    j.parallelism.unwrap_or(0),
                    j.task_manager_replicas.unwrap_or(0),
                    j.slots_per_tm.unwrap_or(0)
                ),
            };
            let e = json!({
                "ruleId": r["id"], "ruleName": r["name"], "kind": kind,
                "cluster": j.cluster, "namespace": j.namespace, "job": j.name,
                "severity": severity, "message": msg,
            });
            if let Ok(is_new) = st.store.upsert_event(&e).await {
                n += 1;
                // 只在"新开一条 OPEN"时往外推：否则每个评估周期都会推一次同样的告警
                if is_new {
                    crate::notify::send(st, &e).await;
                }
                hits.push((j.cluster.clone(), j.name.clone()));
            }
        }

        // 告警自愈：本轮没命中的（作业已恢复 / 已不适用）一律 CLOSED
        if let Ok(closed) = st.store.close_stale_events(&rule_id, &hits).await {
            if closed > 0 {
                tracing::debug!(rule = %rule_id, closed, "stale alert events closed");
            }
        }
        for c in &suppressed {
            let _ = st.store.close_events(&rule_id, Some(c)).await;
        }
    }
    let _ = now_rfc3339();
    n
}

/// Alertmanager 的一条告警（已摊平）。
pub struct IncomingAlert {
    pub fingerprint: String,
    pub name: String,
    pub ns: String,
    pub job: String,
    pub severity: String,
    pub message: String,
    pub firing: bool,
}

/// 把 Alertmanager v4 webhook 的 payload 摊平成事件列表。
///
/// 兼容点（都是真实会遇到的）：
/// - `status` 既可能在顶层也可能在每条 alert 上（resolved 的条目会带自己的 status）；
/// - 作业名可能落在 `job` / `deployment` / `flinkdeployment` 标签上；
/// - 有的告警没有 `fingerprint`（手写测试、非标准发送方）→ 用 labels 的稳定组合推导，
///   否则重复投递会刷出一屏重复事件。
pub fn parse_alertmanager(body: &Value, cluster: &str) -> Vec<IncomingAlert> {
    let default_status = body
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("firing");
    body.get("alerts")
        .and_then(|a| a.as_array())
        .map(|arr| {
            arr.iter()
                .map(|a| {
                    let labels = a.get("labels").cloned().unwrap_or(json!({}));
                    let lab = |k: &str| {
                        labels
                            .get(k)
                            .and_then(|v| v.as_str())
                            .map(str::to_string)
                            .filter(|s| !s.is_empty())
                    };
                    let name = lab("alertname").unwrap_or_else(|| "AlertmanagerAlert".into());
                    let ns = lab("namespace").unwrap_or_default();
                    let job = lab("job")
                        .or_else(|| lab("deployment"))
                        .or_else(|| lab("flinkdeployment"))
                        .unwrap_or_default();
                    let severity = lab("severity")
                        .unwrap_or_else(|| "warn".into())
                        .to_ascii_lowercase();
                    let message = a
                        .pointer("/annotations/summary")
                        .or_else(|| a.pointer("/annotations/description"))
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| format!("{name}（{cluster}/{ns}）"));
                    let status = a
                        .get("status")
                        .and_then(|v| v.as_str())
                        .unwrap_or(default_status);
                    let fingerprint = a
                        .get("fingerprint")
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| {
                            crate::mcp_guard::args_hash(&json!({
                                "cluster": cluster,
                                "labels": labels,
                            }))
                            .chars()
                            .take(16)
                            .collect()
                        });
                    IncomingAlert {
                        fingerprint,
                        name,
                        ns,
                        job,
                        severity,
                        message,
                        firing: !status.eq_ignore_ascii_case("resolved"),
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

/// POST /api/alerts/ingest —— Alertmanager webhook 接收端。
///
/// 鉴权用**共享令牌**（`X-FlinkOps-Alert-Token`）：Alertmanager 不会有平台会话，
/// 也不能走 CSRF。令牌来自设置页的 `alert_ingest_token` 或环境变量
/// `FLINKOPS_ALERT_TOKEN`；两者都为空时**拒绝服务（503）**并说明怎么配——
/// 无鉴权的公网 webhook 等于给任何人一个往告警列表里写东西的口子。
pub async fn ingest(
    State(st): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    body: String,
) -> ApiResult<Json<Value>> {
    let expected = st
        .store
        .get_setting("alert_ingest_token")
        .await
        .filter(|v| !v.trim().is_empty())
        .or_else(|| {
            std::env::var("FLINKOPS_ALERT_TOKEN")
                .ok()
                .filter(|v| !v.trim().is_empty())
        });
    let Some(expected) = expected else {
        return Err(ApiError(Error::Forbidden(
            "未配置告警接收令牌：请在设置页写入 alert_ingest_token（或设 FLINKOPS_ALERT_TOKEN）"
                .into(),
        )));
    };
    let got = headers
        .get("x-flinkops-alert-token")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if !crate::mcp_guard::constant_time_eq(got.trim(), expected.trim()) {
        return Err(ApiError(Error::Unauthorized));
    }

    let payload: Value = serde_json::from_str(&body)
        .map_err(|e| ApiError(Error::BadRequest(format!("payload 不是合法 JSON：{e}"))))?;
    // 集群标签：Alertmanager 不知道我们的集群 id，由 URL 参数或 externalLabels 给
    let cluster = q
        .get("cluster")
        .cloned()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            payload
                .pointer("/externalLabels/cluster")
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .unwrap_or_else(|| "unknown".to_string());

    let incoming = parse_alertmanager(&payload, &cluster);
    let mut opened = 0;
    let mut resolved = 0;
    for a in &incoming {
        match st
            .store
            .upsert_external_alert(
                &a.fingerprint,
                &a.name,
                &cluster,
                &a.ns,
                &a.job,
                &a.severity,
                &a.message,
                a.firing,
            )
            .await
        {
            Ok(true) if a.firing => {
                opened += 1;
                crate::notify::send(
                    &st,
                    &json!({
                        "source": "alertmanager",
                        "severity": a.severity,
                        "cluster": cluster,
                        "namespace": a.ns,
                        "job": a.job,
                        "message": a.message,
                        "alertname": a.name,
                    }),
                )
                .await;
            }
            Ok(true) => resolved += 1,
            Ok(false) => {}
            Err(e) => tracing::warn!(error = %e, alert = %a.name, "ingest alert failed"),
        }
    }
    tracing::info!(
        cluster = %cluster,
        received = incoming.len(),
        opened,
        resolved,
        "alertmanager webhook ingested"
    );
    Ok(Json(json!({
        "ok": true,
        "received": incoming.len(),
        "opened": opened,
        "resolved": resolved,
        "cluster": cluster,
    })))
}

#[cfg(test)]
mod tests {
    use super::{nodeport_alert_applies, parse_alertmanager};

    #[test]
    fn nodeport_alert_only_when_platform_is_in_cluster() {
        // 平台在集群内：NodePort 是可优化项 → 报
        assert!(nodeport_alert_applies(Some("NodePort"), true));
        // 平台在集群外：NodePort 是唯一的路 → 不报
        assert!(!nodeport_alert_applies(Some("NodePort"), false));
        // 本来就是 ClusterIP / 没有 REST：两种情况都不报
        assert!(!nodeport_alert_applies(Some("ClusterIP"), true));
        assert!(!nodeport_alert_applies(None, true));
    }

    /// Alertmanager v4 webhook 的最小形态：`alerts[]` + labels/annotations。
    #[test]
    fn alertmanager_payload_is_flattened_into_events() {
        let body = serde_json::json!({
            "status": "firing",
            "alerts": [
                {
                    "status": "firing",
                    "fingerprint": "abc123",
                    "labels": {
                        "alertname": "FlinkCheckpointFailing",
                        "severity": "critical",
                        "namespace": "flink",
                        "job": "orders"
                    },
                    "annotations": { "summary": "checkpoint 连续失败 5 次" },
                    "startsAt": "2026-11-28T12:00:00Z"
                },
                {
                    "status": "resolved",
                    "fingerprint": "def456",
                    "labels": { "alertname": "FlinkRestartsHigh", "namespace": "flink", "deployment": "payments" },
                    "annotations": {}
                }
            ]
        });
        let out = parse_alertmanager(&body, "prod");
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].fingerprint, "abc123");
        assert_eq!(out[0].severity, "critical");
        assert_eq!(out[0].ns, "flink");
        assert_eq!(out[0].job, "orders");
        assert!(out[0].firing);
        assert!(out[0].message.contains("checkpoint"));
        // resolved + 没有 job 标签 → 用 deployment 兜底，注释为空时用 alertname
        assert!(!out[1].firing);
        assert_eq!(out[1].job, "payments");
        assert_eq!(out[1].severity, "warn", "缺 severity 按 warn");
        assert!(out[1].message.contains("FlinkRestartsHigh"));
    }

    #[test]
    fn missing_fingerprint_is_derived_from_labels() {
        let body = serde_json::json!({
            "alerts": [{ "status": "firing",
                         "labels": { "alertname": "X", "namespace": "flink", "job": "j" } }]
        });
        let out = parse_alertmanager(&body, "prod");
        // 没有 fingerprint 时必须自己造一个稳定的：否则重复投递会刷出一屏重复告警
        assert!(!out[0].fingerprint.is_empty());
        let again = parse_alertmanager(&body, "prod");
        assert_eq!(out[0].fingerprint, again[0].fingerprint);
    }
}
