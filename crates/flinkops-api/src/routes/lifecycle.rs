//! 生命周期治理：空闲回收（6.3）、模板档位（6.4）、SLO（4.7）、事件因果链（3.6）。
//!
//! 四项共用"作业索引 + Flink REST + 审计/审批/版本记录"这几份数据，
//! 所以放在一个模块里；每一项的算法都在 `flinkops-core` 里（可单测），这里只做接线。
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::Json;
use flinkops_types::{Error, Finding};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::{ApiError, ApiResult};
use crate::extract::{AuthUser, JobTarget, RequireWrite};
use crate::state::AppState;

// ---------------------------------------------------------------- 6.4 模板档位

/// GET /api/tiers —— 四个档位（S/M/L/XL）及其 spec 片段
pub async fn list_tiers(State(_st): State<Arc<AppState>>, _u: AuthUser) -> ApiResult<Json<Value>> {
    Ok(Json(json!({
        "tiers": flinkops_core::tiers::list(),
        "note": "档位只给起点：并行度 = TM 副本 × 每 TM 槽位，避免出现「并行度超过槽位总量」这类必然卡住的配置",
    })))
}

/// GET /api/tiers/detect?parallelism=&slotsTotal= —— 反查现有配置属于哪个档
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DetectQuery {
    pub parallelism: Option<i64>,
    pub slots_total: Option<i64>,
}

pub async fn detect_tier(
    State(_st): State<Arc<AppState>>,
    _u: AuthUser,
    Query(q): Query<DetectQuery>,
) -> ApiResult<Json<Value>> {
    let hit = flinkops_core::tiers::detect(q.parallelism, q.slots_total);
    Ok(Json(json!({
        "tier": hit.map(|t| t.id),
        "label": hit.map(|t| t.label),
    })))
}

// ---------------------------------------------------------------- 6.3 空闲回收

/// 从设置项取回收策略（默认：关闭 + dry-run + 7 天）。
async fn reclaim_config(st: &Arc<AppState>) -> (bool, bool, f64) {
    let saved = st.store.get_settings().await.unwrap_or_default();
    let get = |k: &str, d: &str| saved.get(k).cloned().unwrap_or_else(|| d.to_string());
    (
        get("idle_reclaim_enabled", "false") == "true",
        get("idle_reclaim_dry_run", "true") == "true",
        get("idle_reclaim_days", "7").parse::<f64>().unwrap_or(7.0),
    )
}

async fn reclaim_candidates(
    st: &Arc<AppState>,
    days: f64,
) -> ApiResult<Vec<flinkops_core::reclaim::ReclaimCandidate>> {
    let rows = st.store.list_jobs(None).await?;
    let mut inputs = Vec::with_capacity(rows.len());
    for j in &rows {
        // 成本用同一套口径（索引里的 request），与 /api/cost 保持一致
        let price = flinkops_types::PriceTable::default();
        let cpu = flinkops_core::quantity_cpu(j.job_manager_cpu.as_deref().unwrap_or(""))
            + flinkops_core::quantity_cpu(j.task_manager_cpu.as_deref().unwrap_or(""))
                * j.task_manager_replicas.unwrap_or(0) as f64;
        let mem = flinkops_core::quantity_mem_gib(j.job_manager_memory.as_deref().unwrap_or(""))
            + flinkops_core::quantity_mem_gib(j.task_manager_memory.as_deref().unwrap_or(""))
                * j.task_manager_replicas.unwrap_or(0) as f64;
        let cost = cpu * price.cpu_core_month + mem * price.mem_gib_month;
        let slots_total = match (j.task_manager_replicas, j.slots_per_tm) {
            (Some(r), Some(s)) => Some(r * s),
            _ => None,
        };
        inputs.push(flinkops_core::reclaim::ReclaimInput {
            name: j.name.clone(),
            namespace: j.namespace.clone(),
            cluster: j.cluster.clone(),
            state: j.state.clone(),
            slots_used: st.actual_parallelism(&format!("{}/{}/{}", j.cluster, j.namespace, j.name)),
            slots_total,
            // 索引里的 last_seen 最可信；退到 startedAt
            last_active: j.updated_at.clone().or_else(|| j.started_at.clone()),
            monthly_cost: (cost * 100.0).round() / 100.0,
        });
    }
    Ok(flinkops_core::reclaim::candidates(
        &inputs,
        chrono::Utc::now(),
        days,
    ))
}

/// GET /api/reclaim —— 空闲回收预览（默认 dry-run，只看不改）
pub async fn reclaim_preview(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Query(q): Query<DetectQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    if crate::mcp_guard::is_mcp(&headers) {
        return Err(ApiError(Error::Forbidden(
            "空闲回收涉及跨命名空间清单，不对 Token 开放".into(),
        )));
    }
    let (enabled, dry_run, days_cfg) = reclaim_config(&st).await;
    let days = q.parallelism.map(|v| v as f64).unwrap_or(days_cfg);
    let cands = reclaim_candidates(&st, days).await?;
    let mut body = flinkops_core::reclaim::summary(&cands, days, enabled, dry_run);
    if !st
        .principal(&headers)
        .await
        .map(|p| p.is_admin())
        .unwrap_or(false)
    {
        // 非 admin：只保留自己命名空间的条目
        let p = st.principal(&headers).await;
        if let Some(p) = p {
            if let Some(items) = body["items"].as_array_mut() {
                items.retain(|it| {
                    it["namespace"]
                        .as_str()
                        .map(|ns| p.ns_ok(ns))
                        .unwrap_or(false)
                });
            }
        }
    }
    Ok(Json(body))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReclaimApplyBody {
    /// 只处理这些作业（空 = 全部候选）；每项 `cluster/namespace/name`
    #[serde(default)]
    pub targets: Vec<String>,
    /// true 才真的挂起；false = 只返回"将要做什么"
    #[serde(default)]
    pub apply: bool,
}

/// POST /api/reclaim/apply —— 执行挂起（admin + 审批；`apply=false` 仍是预演）
pub async fn reclaim_apply(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    Json(body): Json<ReclaimApplyBody>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    st.require_admin(&headers).await.map_err(ApiError)?;
    let (_, _, days) = reclaim_config(&st).await;
    let cands = reclaim_candidates(&st, days).await?;
    let mut chosen: Vec<_> = if body.targets.is_empty() {
        cands
    } else {
        cands
            .into_iter()
            .filter(|c| {
                body.targets
                    .contains(&format!("{}/{}/{}", c.cluster, c.namespace, c.name))
            })
            .collect()
    };
    // 只挂起"可逆"的那类；delete 永远留给人工
    chosen.retain(|c| c.suggestion == "suspend");
    if !body.apply {
        return Ok(Json(json!({
            "applied": false,
            "wouldSuspend": chosen.iter().map(|c| format!("{}/{}/{}", c.cluster, c.namespace, c.name)).collect::<Vec<_>>(),
            "note": "apply=false：这是预演，没有任何作业被改动",
        })));
    }
    crate::approval::require(
        &st,
        &headers,
        &user,
        "reclaim.apply",
        "reclaim",
        &json!({ "targets": body.targets }),
        true,
    )
    .await
    .map_err(ApiError)?;

    let mut ok = Vec::new();
    let mut failed = Vec::new();
    for c in &chosen {
        match st.cluster(&c.cluster).await {
            Ok(cl) => match cl
                .set_job_state_kind(
                    flinkops_types::crd::KIND_DEPLOYMENT,
                    &c.namespace,
                    &c.name,
                    false,
                )
                .await
            {
                Ok(()) => ok.push(format!("{}/{}/{}", c.cluster, c.namespace, c.name)),
                Err(e) => failed.push(json!({
                    "job": format!("{}/{}/{}", c.cluster, c.namespace, c.name),
                    "error": e.message(),
                })),
            },
            Err(e) => failed.push(json!({ "job": format!("{}/{}/{}", c.cluster, c.namespace, c.name), "error": e.message() })),
        }
    }
    st.audit(
        &user,
        "reclaim.apply",
        "reclaim",
        "",
        "",
        "ok",
        Some(format!("suspended={} failed={}", ok.len(), failed.len())),
        None,
    );
    Ok(Json(json!({
        "applied": true,
        "suspended": ok,
        "failed": failed,
        "note": "挂起是可逆的：需要时在作业详情页「启动」即可恢复（upgradeMode 决定是否从 state 恢复）",
    })))
}

// ---------------------------------------------------------------- 4.7 SLO

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SloQuery {
    /// 窗口小时数（默认 24，上限 24*30）
    pub hours: Option<i64>,
    /// 覆写 checkpoint 成功率目标（0–1）
    pub target: Option<f64>,
}

/// GET /api/jobs/{c}/{ns}/{n}/slo —— checkpoint 维度的 SLO 与预算燃烧
pub async fn job_slo(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    j: JobTarget,
    Query(q): Query<SloQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    let JobTarget { cluster, ns, name } = j;
    crate::mcp_guard::check_job_scope(&st, &headers, &ns, &name)
        .await
        .map_err(ApiError)?;
    let c = st.cluster(&cluster).await?;
    let obj = c
        .get_raw(flinkops_types::crd::KIND_DEPLOYMENT, &ns, &name)
        .await?;
    let hours = q.hours.unwrap_or(24).clamp(1, 24 * 30);
    let interval = flinkops_types::crd::s(
        &obj,
        &[
            "spec",
            "flinkConfiguration",
            "execution.checkpointing.interval",
        ],
    )
    .and_then(parse_interval_secs);

    let job_id = flinkops_types::crd::s(&obj, &["status", "jobStatus", "jobId"]);
    let (completed, failed, consecutive, last_age) = match job_id.as_deref() {
        Some(jid) => {
            let rest = st.rest_for(&cluster, &ns, &name).await?;
            match rest.checkpoints_report(jid).await {
                Ok(r) => (
                    r.completed,
                    r.failed,
                    r.consecutive_failures,
                    r.last_completed_ts
                        .map(|ms| ((chrono::Utc::now().timestamp_millis() - ms) / 1000).max(0)),
                ),
                Err(_) => (0, 0, 0, None),
            }
        }
        None => (0, 0, 0, None),
    };
    let restarts = flinkops_types::crd::i(&obj, &["spec", "restartNonce"]).unwrap_or(0);
    let win = flinkops_core::slo::CheckpointWindow {
        completed,
        failed,
        total: completed + failed,
        consecutive_failed: consecutive,
        last_success_age_secs: last_age,
        window_secs: hours * 3600,
        interval_secs: interval,
    };
    let target = flinkops_core::slo::SloTarget {
        checkpoint_success: q.target.unwrap_or(0.99).clamp(0.5, 1.0),
        ..Default::default()
    };
    let result = flinkops_core::slo::evaluate(&win, &target, restarts);
    let mut body = flinkops_core::slo::render(&win, &result);
    body["job"] = json!(format!("{cluster}/{ns}/{name}"));
    body["windowHours"] = json!(hours);
    Ok(Json(body))
}

fn parse_interval_secs(v: String) -> Option<i64> {
    let t = v.trim().to_ascii_lowercase();
    let digits: String = t.chars().take_while(|c| c.is_ascii_digit()).collect();
    let n: i64 = digits.parse().ok()?;
    let unit = &t[digits.len()..];
    Some(match unit.trim() {
        "ms" => n / 1000,
        "s" | "" => n,
        "m" | "min" => n * 60,
        "h" => n * 3600,
        _ => n,
    })
}

// ---------------------------------------------------------------- 3.6 事件因果链

/// GET /api/jobs/{c}/{ns}/{n}/timeline —— 把 k8s 事件、平台操作、审批、快照串成一条链
///
/// **诚实边界**：这里给的是"时间上相邻 + 语义上相关"的**线索**，不是因果证明。
/// 每条都标出 `source` 与 `evidence`，让人自己判断。
pub async fn job_timeline(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    j: JobTarget,
    Query(q): Query<SloQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    let JobTarget { cluster, ns, name } = j;
    crate::mcp_guard::check_job_scope(&st, &headers, &ns, &name)
        .await
        .map_err(ApiError)?;
    let hours = q.hours.unwrap_or(24).clamp(1, 24 * 30);
    let since = chrono::Utc::now() - chrono::Duration::hours(hours);

    let mut items: Vec<Value> = Vec::new();
    let c = st.cluster(&cluster).await?;

    // 1) k8s 事件（调度失败、探针失败、OOM…）
    if let Ok(events) = c
        .list_events(&ns, flinkops_types::crd::KIND_DEPLOYMENT, &name)
        .await
    {
        for e in events {
            items.push(json!({
                "ts": e.last_timestamp,
                "source": "k8s-event",
                "kind": e.reason,
                "message": e.message,
                "severity": if e.kind == "Warning" { "warn" } else { "info" },
            }));
        }
    }

    // 2) 平台操作（审计里针对该作业的写操作）
    let filter = flinkops_store::AuditFilter {
        namespace: Some(ns.clone()),
        limit: 200,
        ..Default::default()
    };
    if let Ok((rows, _)) = st.store.list_audit_filtered(&filter).await {
        for a in rows.iter().filter(|a| a.target == name) {
            items.push(json!({
                "ts": a.ts,
                "source": "platform",
                "kind": a.action,
                "message": a.detail.clone().unwrap_or_default(),
                "severity": if a.result == "ok" { "info" } else { "warn" },
            }));
        }
    }

    // 3) 版本变更（谁改了什么）
    if let Ok(revs) = st.store.list_job_revisions(&cluster, &ns, &name, 50).await {
        for r in revs {
            items.push(json!({
                "ts": r.created_at,
                "source": "revision",
                "kind": format!("rev#{}", r.rev),
                "message": format!("{} {}", r.action, r.image.clone().unwrap_or_default()),
                "severity": "info",
            }));
        }
    }

    // 4) 审批（谁批准了高危动作）
    if let Ok(apprs) = st.store.list_mcp_approvals(None).await {
        for a in apprs
            .iter()
            .filter(|a| a.target == format!("{ns}/{name}") || a.target == name)
        {
            items.push(json!({
                "ts": a.created_at,
                "source": "approval",
                "kind": a.tool,
                "message": format!("{} by {} ({})", a.status, a.actor, a.channel),
                "severity": if a.status == "denied" { "warn" } else { "info" },
            }));
        }
    }

    // 5) 只保留窗口内 + 按时间排序
    let since_s = since.to_rfc3339();
    items.retain(|i| {
        i["ts"]
            .as_str()
            .map(|t| t >= since_s.as_str())
            .unwrap_or(true)
    });
    items.sort_by(|a, b| {
        a["ts"]
            .as_str()
            .unwrap_or("")
            .cmp(b["ts"].as_str().unwrap_or(""))
    });

    // 6) 关联线索：相邻 5 分钟内的"操作 → 事件"配对（只提示，不下结论）
    let mut links = Vec::new();
    for (idx, it) in items.iter().enumerate() {
        if it["source"] != "platform" && it["source"] != "revision" {
            continue;
        }
        let Some(ts) = it["ts"].as_str() else {
            continue;
        };
        for nxt in items.iter().skip(idx + 1) {
            if nxt["source"] != "k8s-event" {
                continue;
            }
            let (Some(a), Some(b)) = (
                ts.parse::<chrono::DateTime<chrono::Utc>>().ok(),
                nxt["ts"]
                    .as_str()
                    .and_then(|s| s.parse::<chrono::DateTime<chrono::Utc>>().ok()),
            ) else {
                continue;
            };
            let gap = (b - a).num_seconds();
            if (0..=300).contains(&gap) {
                links.push(json!({
                    "action": it["kind"],
                    "event": nxt["kind"],
                    "gapSeconds": gap,
                    "hint": "操作后 5 分钟内出现了该事件（时间相邻，不等于因果）"
                }));
            }
            break;
        }
    }

    Ok(Json(json!({
        "job": format!("{cluster}/{ns}/{name}"),
        "windowHours": hours,
        "count": items.len(),
        "items": items,
        "links": links,
        "note": "这是线索不是证明：来源分 k8s-event / platform / revision / approval，时间相邻不代表因果",
    })))
}

// ---------------------------------------------------------------- 顺带：给 /api/validate 复用

/// 把 SLO 结论转成 Finding（可选接进校验）。
pub fn slo_findings(v: &Value) -> Vec<Finding> {
    let mut out = Vec::new();
    if v["slo"]["attained"] == false {
        out.push(Finding::warn(
            "SLO_NOT_ATTAINED",
            "slo",
            format!(
                "checkpoint 成功率 {:.2}% 低于目标 {:.0}%",
                v["sli"]["checkpointSuccess"].as_f64().unwrap_or(0.0) * 100.0,
                v["slo"]["checkpointSuccessTarget"].as_f64().unwrap_or(0.99) * 100.0
            ),
        ));
    }
    out
}
