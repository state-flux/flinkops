//! 集群底座治理：网络隔离（3.4）、存储生命周期（3.5）、准入配额（5.6）、节点容量（3.7）。
//!
//! 这四项共用一个事实：它们看的都是 **k8s 原生对象**（NetworkPolicy / PVC / ResourceQuota /
//! Node），不是 Flink CRD。所以放在一起，走 `flinkops-k8s::infra` 那套强类型 API。
use std::collections::HashSet;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::Json;
use flinkops_types::{Error, Finding};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::{ApiError, ApiResult};
use crate::extract::{AuthUser, RequireWrite};
use crate::state::AppState;

fn ns_target(cluster: &str, ns: &str) -> (String, String) {
    (cluster.to_string(), ns.to_string())
}

// ---------------------------------------------------------------- 3.4 NetworkPolicy

/// GET /api/namespaces/{cluster}/{ns}/network-policy —— 现有策略 + 建议（不写）
pub async fn get_network_policy(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Path((cluster, ns)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    let (_c, _n) = ns_target(&cluster, &ns);
    crate::mcp_guard::check_job_scope(&st, &headers, &ns, "")
        .await
        .map_err(ApiError)?;
    let c = st.cluster(&cluster).await?;
    let existing = c.get_network_policies(&ns).await?;
    let platform_ns = std::env::var("POD_NAMESPACE").ok();
    let proposed = flinkops_core::netpol::build(flinkops_core::netpol::NetpolInput {
        namespace: &ns,
        platform_namespace: platform_ns.as_deref(),
        extra_egress_cidrs: &[],
    });
    Ok(Json(json!({
        "cluster": cluster,
        "namespace": ns,
        "existing": existing,
        "alreadyApplied": flinkops_core::netpol::has_ours(&existing),
        "proposed": proposed,
        "note": if existing.is_empty() {
            "该命名空间没有任何 NetworkPolicy：Pod 之间默认全通（含其他命名空间）"
        } else {
            ""
        },
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NetpolBody {
    /// 额外放行的出方向 CIDR（对象存储、Kafka 等）；不填只放行 DNS
    #[serde(default)]
    pub extra_egress_cidrs: Vec<String>,
}

/// POST /api/namespaces/{cluster}/{ns}/network-policy —— 下发建议的策略（admin）
pub async fn apply_network_policy(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    Path((cluster, ns)): Path<(String, String)>,
    Json(body): Json<NetpolBody>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    // 下发 NetworkPolicy 是**改集群**：admin 角色 + MCP gate + 审批。
    // 之前只过了 check_job_scope（那是 read 级检查），read Token 也能装一条 deny-all 策略。
    st.require_admin(&headers).await.map_err(ApiError)?;
    crate::mcp_guard::gate(
        &st,
        &headers,
        "flinkops_apply_netpol",
        &ns,
        "",
        json!({ "cluster": cluster, "ns": ns, "cidrs": body.extra_egress_cidrs }),
        true,
    )
    .await
    .map_err(ApiError)?;
    crate::approval::require(
        &st,
        &headers,
        &user,
        "namespace.network_policy",
        &ns,
        &json!({ "cluster": cluster, "ns": ns, "cidrs": body.extra_egress_cidrs }),
        true,
    )
    .await
    .map_err(ApiError)?;
    let c = st.cluster(&cluster).await?;
    let platform_ns = std::env::var("POD_NAMESPACE").ok();
    let obj = flinkops_core::netpol::build(flinkops_core::netpol::NetpolInput {
        namespace: &ns,
        platform_namespace: platform_ns.as_deref(),
        extra_egress_cidrs: &body.extra_egress_cidrs,
    });
    let applied = c.apply_network_policy(&ns, obj).await?;
    st.audit(
        &user,
        "namespace.network_policy",
        &ns,
        &cluster,
        &ns,
        "ok",
        Some(format!("cidrs={:?}", body.extra_egress_cidrs)),
        None,
    );
    Ok(Json(json!({
        "ok": true,
        "name": flinkops_core::netpol::NETPOL_NAME,
        "applied": applied.pointer("/metadata/name"),
        "note": "已 server-side apply；重复下发是幂等覆盖",
    })))
}

// ---------------------------------------------------------------- 3.5 存储生命周期

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageQuery {
    pub cluster: Option<String>,
    pub namespace: Option<String>,
}

/// GET /api/storage —— PVC 概览 + 孤儿（有 Flink 归属标签但对应作业已不存在）
pub async fn storage_overview(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Query(q): Query<StorageQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    if let Some(ns) = q.namespace.as_deref() {
        crate::mcp_guard::check_job_scope(&st, &headers, ns, "")
            .await
            .map_err(ApiError)?;
    }
    let rows = st.store.list_jobs(None).await?;
    let live: HashSet<(String, String)> = rows
        .iter()
        .map(|j| (j.cluster.clone(), j.name.clone()))
        .collect();

    let mut items = Vec::new();
    let mut orphans = Vec::new();
    // 总量在按租户过滤后重算（见下方），这里不累加
    let mut clusters_checked = Vec::new();
    for (id, c) in st.cluster_entries().await {
        if q.cluster.as_deref().map(|x| x != id).unwrap_or(false) {
            continue;
        }
        clusters_checked.push(id.clone());
        let pvcs = match q.namespace.as_deref() {
            Some(ns) => c.list_pvcs(ns).await.unwrap_or_default(),
            None => c.list_all_pvcs().await.unwrap_or_default(),
        };
        for p in pvcs {
            let ns = p
                .get("namespace")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let name = p
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            // 孤儿：带 Flink 归属标签（flinkops.io/job 或 app.kubernetes.io/name），
            // 但平台索引里已经没有这个作业了
            let owner = p
                .get("ownerJob")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let is_orphan = owner
                .as_ref()
                .map(|o| !live.contains(&(id.clone(), o.clone())))
                .unwrap_or(false);
            let gib = p.get("capacityGiB").and_then(|v| v.as_f64()).unwrap_or(0.0);
            let entry = json!({
                "cluster": id,
                "namespace": ns,
                "name": name,
                "ownerJob": owner,
                "phase": p.get("phase").cloned().unwrap_or(Value::Null),
                "capacity": p.get("capacity").cloned().unwrap_or(Value::Null),
                "capacityGiB": gib,
                "storageClass": p.get("storageClass").cloned().unwrap_or(Value::Null),
                "createdAt": p.get("createdAt").cloned().unwrap_or(Value::Null),
                "orphan": is_orphan,
            });
            if is_orphan {
                orphans.push(entry.clone());
            }
            items.push(entry);
        }
    }

    // 租户隔离：非 admin 只能看到自己白名单里的命名空间
    // （security-audit：聚合读接口曾不过 allow_ns，viewer 能列全集群 PVC）
    if let Some(p) = st.principal(&headers).await {
        if !p.is_admin() {
            items.retain(|i| {
                i.get("namespace")
                    .and_then(|v| v.as_str())
                    .map(|ns| p.ns_ok(ns))
                    .unwrap_or(false)
            });
            orphans.retain(|i| {
                i.get("namespace")
                    .and_then(|v| v.as_str())
                    .map(|ns| p.ns_ok(ns))
                    .unwrap_or(false)
            });
        }
    }
    let total_gib: f64 = items
        .iter()
        .filter_map(|i| i.get("capacityGiB").and_then(|v| v.as_f64()))
        .sum();

    Ok(Json(json!({
        "clusters": clusters_checked,
        "count": items.len(),
        "totalGiB": (total_gib * 100.0).round() / 100.0,
        "items": items,
        "orphans": orphans,
        "orphanCount": orphans.len(),
        "note": "孤儿判定依据：PVC 带 Flink 归属标签（flinkops.io/job 或 app.kubernetes.io/name），但索引里没有同名作业。删除前请确认 PV 的回收策略（Retain 会留下云盘）",
    })))
}

/// DELETE /api/storage/{cluster}/{ns}/{name} —— 删一个 PVC（需审批）
pub async fn delete_pvc(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    Path((cluster, ns, name)): Path<(String, String, String)>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    crate::mcp_guard::check_job_scope(&st, &headers, &ns, &name)
        .await
        .map_err(ApiError)?;
    crate::approval::require(
        &st,
        &headers,
        &user,
        "storage.delete",
        &format!("{ns}/{name}"),
        &json!({ "cluster": cluster, "ns": ns, "name": name }),
        true,
    )
    .await
    .map_err(ApiError)?;
    let c = st.cluster(&cluster).await?;
    c.delete_pvc(&ns, &name).await?;
    st.audit(
        &user,
        "storage.delete",
        &name,
        &cluster,
        &ns,
        "ok",
        None,
        None,
    );
    Ok(Json(json!({
        "ok": true,
        "note": "PVC 已删除；若 PV 的 persistentVolumeReclaimPolicy=Retain，云盘仍会被保留，需要另行处理",
    })))
}

// ---------------------------------------------------------------- 5.6 准入配额

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdmissionQuery {
    /// 新作业需要的核数（不填则用 spec 里的 JM/TM 配置推算）
    pub cpu_cores: Option<f64>,
    pub mem_gib: Option<f64>,
    pub pods: Option<i64>,
}

/// GET /api/namespaces/{cluster}/{ns}/admission —— 提交前配额预检
///
/// 传 `cpuCores/memGiB/pods` 就按这三个判；都不传则按 `?job=<name>` 现有作业的
/// 资源配置判（"我还能不能再起一个同样大小的"）。
pub async fn admission_check(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Path((cluster, ns)): Path<(String, String)>,
    Query(q): Query<AdmissionQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    crate::mcp_guard::check_job_scope(&st, &headers, &ns, "")
        .await
        .map_err(ApiError)?;
    let c = st.cluster(&cluster).await?;
    let (quotas_raw, limits_raw) = c.list_quotas(&ns).await.unwrap_or_default();
    let quota_views: Vec<flinkops_core::quota::QuotaView> = quotas_raw
        .iter()
        .map(flinkops_core::quota::parse_quota)
        .collect();
    let actual = c
        .pod_usage(&ns)
        .await
        .ok()
        .map(|v| flinkops_core::quota::ActualUsage {
            cpu: v.get("cpuCores").and_then(|x| x.as_f64()).unwrap_or(0.0),
            mem: v.get("memGiB").and_then(|x| x.as_f64()).unwrap_or(0.0),
            pods: v.get("activePods").and_then(|x| x.as_i64()).unwrap_or(0),
        });
    let input = flinkops_core::quota::AdmissionInput {
        namespace: ns.clone(),
        need_cpu: q.cpu_cores.unwrap_or(2.0),
        need_mem: q.mem_gib.unwrap_or(4.0),
        need_pods: q.pods.unwrap_or(3),
        quotas: quota_views,
        actual,
    };
    let findings = flinkops_core::quota::check(&input);
    let mut body = flinkops_core::quota::summary(&input, &findings);
    body["cluster"] = json!(cluster);
    body["limitRanges"] = json!(limits_raw);
    body["note"] =
        json!("不传 cpuCores/memGiB/pods 时按「一个中等作业」（2 核 / 4 GiB / 3 Pod）估算");
    Ok(Json(body))
}

// ---------------------------------------------------------------- 3.7 节点容量

/// GET /api/clusters/{id}/capacity —— 每个节点的 allocatable / 已分配 / 余量
pub async fn cluster_capacity(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    if crate::mcp_guard::is_mcp(&headers) {
        return Err(ApiError(Error::Forbidden(
            "节点容量属于集群级信息，不对 Token 开放".into(),
        )));
    }
    let key = format!("capacity/{id}");
    if let Some(cached) = st.heavy_get(&key, std::time::Duration::from_secs(30)).await {
        return Ok(Json(cached));
    }
    let c = st.cluster(&id).await?;
    let cap = c.node_capacity().await?;
    st.heavy_put(&key, cap.clone()).await;
    Ok(Json(cap))
}

/// 给"校验"用的帮助函数：把配额结论转成 Finding（供 submit 流程复用）。
pub fn findings_of(v: &Value) -> Vec<Finding> {
    let mut out = Vec::new();
    if let Some(arr) = v.get("findings").and_then(|f| f.as_array()) {
        for f in arr {
            let msg = f.get("message").and_then(|m| m.as_str()).unwrap_or("");
            let code = f.get("code").and_then(|c| c.as_str()).unwrap_or("QUOTA");
            match f.get("level").and_then(|l| l.as_str()) {
                Some("error") => out.push(Finding::error(code, "spec.resources", msg)),
                Some("warn") => out.push(Finding::warn(code, "spec.resources", msg)),
                _ => out.push(Finding::info(code, "spec.resources", msg)),
            }
        }
    }
    out
}
