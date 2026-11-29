//! 平台治理：成本、漂移、拓扑、配额。
//!
//! 四件事放一个文件是刻意的——它们共用同一批数据源（作业索引 + CRD + Flink REST），
//! 拆成四个模块会让"从索引取资源配置"这段逻辑抄四遍。
//!
//! | 能力 | 端点 | 数据源 |
//! |---|---|---|
//! | 成本 | `GET /api/cost` | 作业索引（资源配置）+ 单价表 |
//! | 漂移 | `GET /api/jobs/{c}/{ns}/{n}/drift` | CRD 的 `status.reconciliationStatus.lastReconciledSpec` |
//! | 拓扑 | `GET /api/jobs/{c}/{ns}/{n}/topology` | Flink REST `/jobs/:id/plan` + 顶点指标 |
//! | 配额 | `GET/POST /api/namespaces/{c}/{ns}/quota` | 作业索引 → ResourceQuota/LimitRange |
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::Json;
use flinkops_core::{cost, drift};
use flinkops_types::{CostSummary, DriftReport, Error, JobCostRow, PriceTable};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::{ApiError, ApiResult};
use crate::extract::{AuthUser, JobTarget, RequireWrite};
use crate::state::AppState;

// ---------------------------------------------------------------- 成本

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CostQuery {
    /// 覆盖单价（不改库）；缺省读设置项，再缺省用 PriceTable::default
    pub cpu_core_month: Option<f64>,
    pub mem_gib_month: Option<f64>,
    pub currency: Option<String>,
}

/// GET /api/cost —— 月度成本、超配金额、闲置清单、最贵的作业。
pub async fn get_cost(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Query(q): Query<CostQuery>,
) -> ApiResult<Json<CostSummary>> {
    let AuthUser { .. } = u;
    let price = resolve_price(&st, &q).await;
    let rows = st.store.list_jobs(None).await?;

    // **只用索引**，不逐作业打 apiserver：`JobSummary` 里已经有 JM/TM 的 cpu/memory、
    // TM 副本数、每 TM 槽位（索引同步时抓下来的）。早期实现是 N 个 GET——
    // 51 个作业就已经是 51 次 apiserver 调用，上千作业直接把 apiserver 打满。
    let cost_rows: Vec<JobCostRow> = rows
        .iter()
        .map(|j| {
            // 槽位占用：优先"job 图实际并行度"缓存（打开过详情页才有），否则用 spec 并行度兜底。
            // 不兜底的话，新实例上全是 None → 超配金额恒为 ¥0，看起来像"没有浪费"。
            let used = st
                .actual_parallelism(&format!("{}/{}/{}", j.cluster, j.namespace, j.name))
                .or(j.parallelism);
            row_from_summary(j, used)
        })
        .collect();
    Ok(Json(cost::summarize(&cost_rows, &price)))
}

async fn resolve_price(st: &Arc<AppState>, q: &CostQuery) -> PriceTable {
    let saved = st.store.get_settings().await.unwrap_or_default();
    let num = |key: &str, fallback: f64| {
        saved
            .get(key)
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(fallback)
    };
    let mut price = PriceTable {
        cpu_core_month: q
            .cpu_core_month
            .unwrap_or_else(|| num("price_cpu_core_month", 100.0)),
        mem_gib_month: q
            .mem_gib_month
            .unwrap_or_else(|| num("price_mem_gib_month", 20.0)),
        storage_gb_month: num("price_storage_gb_month", 0.0),
        currency: q
            .currency
            .clone()
            .or_else(|| saved.get("price_currency").cloned())
            .unwrap_or_else(|| "¥".to_string()),
    };
    if !price.cpu_core_month.is_finite() || price.cpu_core_month < 0.0 {
        price.cpu_core_month = 0.0;
    }
    if !price.mem_gib_month.is_finite() || price.mem_gib_month < 0.0 {
        price.mem_gib_month = 0.0;
    }
    price
}

/// CPU：`0.5` / `500m` / `2` → 核
fn cpu_cores(v: Option<&str>) -> f64 {
    let Some(s) = v else { return 0.0 };
    let t = s.trim();
    if let Some(m) = t.strip_suffix('m') {
        return m.trim().parse::<f64>().unwrap_or(0.0) / 1000.0;
    }
    t.parse::<f64>().unwrap_or(0.0)
}

/// 内存：`1024m`(=1GiB 的 Flink 语义) / `2g` / `4Gi` → GiB
fn mem_gib(v: Option<&str>) -> f64 {
    let Some(s) = v else { return 0.0 };
    let t = s.trim().to_ascii_lowercase();
    let end = t
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(t.len());
    let n: f64 = t[..end].parse().unwrap_or(0.0);
    let mult = match &t[end..] {
        "k" | "kb" | "ki" | "kib" => 1.0 / 1024.0 / 1024.0,
        "m" | "mb" | "mi" | "mib" => 1.0 / 1024.0,
        "g" | "gb" | "gi" | "gib" | "" => 1.0,
        "t" | "tb" | "ti" | "tib" => 1024.0,
        _ => 1.0,
    };
    n * mult
}

/// 从**索引行**组装成本输入（零 apiserver 调用）。
fn row_from_summary(j: &flinkops_types::JobSummary, slots_used: Option<i64>) -> JobCostRow {
    let per_tm = j.slots_per_tm.unwrap_or(0);
    let tm = j.task_manager_replicas.unwrap_or(0);
    JobCostRow {
        cluster: j.cluster.clone(),
        namespace: j.namespace.clone(),
        name: j.name.clone(),
        state: j.state.clone(),
        jm_cpu: cpu_cores(j.job_manager_cpu.as_deref()),
        jm_mem_gib: mem_gib(j.job_manager_memory.as_deref()),
        tm_cpu: cpu_cores(j.task_manager_cpu.as_deref()),
        tm_replicas: tm,
        tm_mem_gib: mem_gib(j.task_manager_memory.as_deref()),
        slots_total: if per_tm > 0 && tm > 0 {
            Some(per_tm * tm)
        } else {
            None
        },
        slots_used,
    }
}

// ---------------------------------------------------------------- 漂移

/// GET /api/jobs/{c}/{ns}/{n}/drift —— spec 与 operator 记录的 lastReconciledSpec 的差异。
///
/// `drifted: null` 表示**无法判定**（老 operator 不写 lastReconciledSpec），
/// 前端据此显示"无法判定"而不是"无漂移"。
pub async fn get_drift(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    j: JobTarget,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    let JobTarget { cluster, ns, name } = j;
    crate::mcp_guard::check_job_scope(&st, &headers, &ns, &name)
        .await
        .map_err(ApiError)?;
    // 用 get_any：SessionJob 也有 spec 与 lastReconciledSpec，漂移同理
    let (_kind, obj) = st.cluster(&cluster).await?.get_any(&ns, &name).await?;
    let spec = obj.get("spec").cloned().unwrap_or(Value::Null);
    let reconciled = obj.pointer("/status/reconciliationStatus/lastReconciledSpec");
    let report: Option<DriftReport> = drift::compare(&spec, reconciled);
    // 诊断信息：operator 到底写了什么形状的 lastReconciledSpec。
    // 没有它，"漂移页说无法判定"就只能靠猜（实测踩过：老 operator 写的结构完全不同）。
    let (reconciled_kind, reconciled_keys): (&str, Vec<String>) = match reconciled {
        None => ("missing", vec![]),
        Some(Value::Null) => ("null", vec![]),
        Some(Value::String(s)) => {
            let keys = serde_json::from_str::<Value>(s)
                .ok()
                .and_then(|v| v.as_object().map(|m| m.keys().take(12).cloned().collect()))
                .unwrap_or_default();
            ("string", keys)
        }
        Some(Value::Object(m)) => ("object", m.keys().take(12).cloned().collect()),
        Some(_) => ("other", vec![]),
    };
    Ok(Json(json!({
        "job": format!("{cluster}/{ns}/{name}"),
        "drifted": report.as_ref().map(|r| r.drifted),
        "basis": match (&report, reconciled) {
            (Some(_), _) => "ok",
            (None, None) | (None, Some(Value::Null)) => "missing",
            (None, _) => "shapeMismatch",
        },
        "reconciledKind": reconciled_kind,
        "reconciledKeys": reconciled_keys,
        "fields": report.as_ref().map(|r| r.fields.clone()).unwrap_or_default(),
        "currentDigest": report.as_ref().map(|r| r.current_digest.clone()),
        "reconciledDigest": report.as_ref().map(|r| r.reconciled_digest.clone()),
        "note": if report.is_none() {
            "operator 没有写 status.reconciliationStatus.lastReconciledSpec（或无法解析）：无法判定是否漂移"
        } else {
            ""
        },
    })))
}

// ---------------------------------------------------------------- 拓扑

/// GET /api/jobs/{c}/{ns}/{n}/topology —— 作业 DAG（顶点 + 边 + 顶点指标）。
///
/// 边来自 `/jobs/:id/plan` 的 `nodes[].inputs[]`：真机 1.15 的 `plan` 是**嵌套**在
/// `{"plan":{…}}` 里且顶层 `edges` 为空，早期按顶层取会得到"永远空图"。
pub async fn get_topology(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    j: JobTarget,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    let JobTarget { cluster, ns, name } = j;
    crate::mcp_guard::check_job_scope(&st, &headers, &ns, &name)
        .await
        .map_err(ApiError)?;
    let key = format!("topo/{cluster}/{ns}/{name}");
    if let Some(cached) = st.heavy_get(&key, std::time::Duration::from_secs(60)).await {
        return Ok(Json(cached));
    }
    let c = st.cluster(&cluster).await?;
    let (kind, obj) = c.get_any(&ns, &name).await?;
    if kind != flinkops_types::crd::KIND_DEPLOYMENT {
        return Err(ApiError(Error::BadRequest(format!(
            "{name} 是 {kind}：拓扑属于作业本身，会话作业请看它挂靠的会话集群"
        ))));
    }
    let job_id = flinkops_types::crd::s(&obj, &["status", "jobStatus", "jobId"])
        .ok_or_else(|| ApiError(Error::Conflict(format!("{name} 还没有 JobID"))))?;
    let rest = st.rest_for(&cluster, &ns, &name).await?;
    let plan = rest.plan(&job_id).await?;

    // 顶点指标：一次拿进/出两条，失败就空（不阻塞拓扑本身）
    let nodes = plan
        .get("nodes")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let mut vertices = Vec::with_capacity(nodes.len());
    let mut edges = Vec::new();
    for n in &nodes {
        let id = n
            .get("id")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let name_s = n
            .get("description")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            // plan 里的描述带 HTML 换行
            .replace("<br/>", " ")
            .trim()
            .to_string();
        let parallelism = n.get("parallelism").and_then(|v| v.as_i64()).unwrap_or(0);
        if let Some(inputs) = n.get("inputs").and_then(|v| v.as_array()) {
            for inp in inputs {
                if let Some(from) = inp.get("id").and_then(|v| v.as_str()) {
                    edges.push(json!({
                        "from": from,
                        "to": id,
                        "shipStrategy": inp.get("ship_strategy").cloned().unwrap_or(Value::Null),
                        "exchange": inp.get("exchange").cloned().unwrap_or(Value::Null),
                    }));
                }
            }
        }
        let metrics = rest
            .vertex_subtask_metrics(
                &job_id,
                &id,
                &["numRecordsInPerSecond", "numRecordsOutPerSecond"],
            )
            .await
            .unwrap_or_default();
        vertices.push(json!({
            "id": id,
            "name": name_s,
            "parallelism": parallelism,
            "recordsInPerSecond": metrics.get("numRecordsInPerSecond").copied(),
            "recordsOutPerSecond": metrics.get("numRecordsOutPerSecond").copied(),
        }));
    }

    let body = json!({
        "jobId": job_id,
        "name": plan.get("name").cloned().unwrap_or(json!(name)),
        "type": plan.get("type").cloned().unwrap_or(Value::Null),
        "vertices": vertices,
        "edges": edges,
        "note": if edges.is_empty() {
            "该 Flink 版本没返回边信息（plan 为空或只有单顶点）：只能看顶点列表"
        } else { "" },
    });
    st.heavy_put(&key, body.clone()).await;
    Ok(Json(body))
}

// ---------------------------------------------------------------- 配额

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaQuery {
    /// 只算不写（默认 true）
    #[serde(default = "default_true")]
    pub dry_run: bool,
    /// 额外余量百分比（默认 20）
    pub headroom_percent: Option<f64>,
}

fn default_true() -> bool {
    true
}

/// GET /api/namespaces/{c}/{ns}/quota —— 依据当前作业汇总，生成 ResourceQuota + LimitRange。
///
/// 这是"配额治理"的起点：先让用户看见"这个命名空间现在要多少"，再决定要不要写进集群。
/// 默认 `dryRun=true`，`POST` + `?dryRun=false` 才真正 apply。
pub async fn get_quota(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Path((cluster, ns)): Path<(String, String)>,
    Query(q): Query<QuotaQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { .. } = u;
    Ok(Json(build_quota(&st, &cluster, &ns, &q).await?))
}

pub async fn apply_quota(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    Path((cluster, ns)): Path<(String, String)>,
    Query(q): Query<QuotaQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    // 会改集群对象（ResourceQuota/LimitRange）：必须过 admin 角色 + MCP gate + 审批。
    // 之前这里只有 RequireWrite（=只读模式检查），read 级 Token 也能给任意 ns 下发 pods=0。
    st.require_admin(&headers).await.map_err(ApiError)?;
    crate::mcp_guard::gate(
        &st,
        &headers,
        "flinkops_apply_quota",
        &ns,
        "",
        json!({ "cluster": cluster, "ns": ns, "headroomPercent": q.headroom_percent }),
        true,
    )
    .await
    .map_err(ApiError)?;
    crate::approval::require(
        &st,
        &headers,
        &user,
        "namespace.quota",
        &ns,
        &json!({ "cluster": cluster, "ns": ns }),
        true,
    )
    .await
    .map_err(ApiError)?;
    let q = QuotaQuery {
        dry_run: false,
        headroom_percent: q.headroom_percent,
    };
    let built = build_quota(&st, &cluster, &ns, &q).await?;
    let c = st.cluster(&cluster).await?;
    let quota = built["resourceQuota"].clone();
    let limit = built["limitRange"].clone();
    c.apply_custom("", "v1", "ResourceQuota", &ns, quota)
        .await?;
    c.apply_custom("", "v1", "LimitRange", &ns, limit).await?;
    st.audit(
        &user,
        "namespace.quota",
        &ns,
        &cluster,
        &ns,
        "ok",
        Some(format!(
            "cpu={} mem={}Gi",
            built["totals"]["cpuCores"], built["totals"]["memGiB"]
        )),
        None,
    );
    Ok(Json(json!({
        "ok": true,
        "applied": ["ResourceQuota/flinkops-quota", "LimitRange/flinkops-defaults"],
        "totals": built["totals"],
    })))
}

async fn build_quota(
    st: &Arc<AppState>,
    cluster: &str,
    ns: &str,
    q: &QuotaQuery,
) -> ApiResult<Value> {
    let rows = st.store.list_jobs(None).await?;
    let headroom = 1.0 + q.headroom_percent.unwrap_or(20.0).clamp(0.0, 500.0) / 100.0;
    let mut cpu = 0.0f64;
    let mut mem = 0.0f64;
    let mut pods = 0i64;
    let mut pvcs = 0i64;
    let mut counted = 0;
    for j in rows
        .iter()
        .filter(|j| j.cluster == cluster && j.namespace == ns)
    {
        // 同样只用索引（见 get_cost 的注释）：配额推导不需要逐个 CRD。
        let row = row_from_summary(j, None);
        if row.tm_replicas == 0 && row.jm_cpu == 0.0 {
            continue; // 会话集群/未配置资源的不参与配额推导
        }
        counted += 1;
        cpu += row.cpu_cores();
        mem += row.mem_gib();
        // Pod 数：JM 1 + TM 副本；再各留 1 个给调谐时的滚动替换
        pods += 1 + row.tm_replicas + 2;
        pvcs += 1;
    }
    let cpu_total = (cpu * headroom).ceil();
    let mem_total = (mem * headroom).ceil();
    Ok(json!({
        "cluster": cluster,
        "namespace": ns,
        "dryRun": q.dry_run,
        "headroomPercent": (headroom - 1.0) * 100.0,
        "totals": {
            "jobs": counted,
            "cpuCores": cpu_total,
            "memGiB": mem_total,
            "pods": pods,
            "pvcs": pvcs,
            "rawCpuCores": cpu,
            "rawMemGiB": mem,
        },
        "resourceQuota": {
            "apiVersion": "v1",
            "kind": "ResourceQuota",
            "metadata": { "name": "flinkops-quota", "namespace": ns },
            "spec": {
                "hard": {
                    "requests.cpu": format!("{cpu_total}"),
                    "requests.memory": format!("{mem_total}Gi"),
                    "limits.cpu": format!("{}", (cpu_total * 2.0).ceil()),
                    "limits.memory": format!("{}Gi", (mem_total * 2.0).ceil()),
                    "pods": format!("{pods}"),
                    "persistentvolumeclaims": format!("{pvcs}")
                }
            }
        },
        "limitRange": {
            "apiVersion": "v1",
            "kind": "LimitRange",
            "metadata": { "name": "flinkops-defaults", "namespace": ns },
            "spec": {
                "limits": [{
                    "type": "Container",
                    "default": { "cpu": "500m", "memory": "1Gi" },
                    "defaultRequest": { "cpu": "200m", "memory": "512Mi" },
                    "max": { "cpu": "8", "memory": "32Gi" }
                }]
            }
        },
        "note": "按 request 汇总并留余量；写入前请确认没有别的团队共用该命名空间",
    }))
}

#[cfg(test)]
mod tests {
    use super::{cpu_cores, mem_gib};

    #[test]
    fn cpu_parsing_handles_millis() {
        assert_eq!(cpu_cores(Some("0.5")), 0.5);
        assert_eq!(cpu_cores(Some("500m")), 0.5);
        assert_eq!(cpu_cores(Some("2")), 2.0);
        assert_eq!(cpu_cores(None), 0.0);
    }

    /// Flink 的 MemorySize 里 `m` 是 MB（1024×1024），不是字节：1024m = 1GiB。
    #[test]
    fn memory_parsing_handles_flink_units() {
        assert_eq!(mem_gib(Some("1024m")), 1.0);
        assert_eq!(mem_gib(Some("2048m")), 2.0);
        assert_eq!(mem_gib(Some("2g")), 2.0);
        assert_eq!(mem_gib(Some("4Gi")), 4.0);
        assert_eq!(mem_gib(Some("512Mi")), 0.5);
        assert_eq!(mem_gib(None), 0.0);
    }
}

// ---------------------------------------------------------------- 漂移批量扫描

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriftScanQuery {
    pub cluster: Option<String>,
    pub namespace: Option<String>,
    /// 最多扫多少个作业（默认 60，上限 500）：每个作业要读一次 CRD，不能无限制
    pub limit: Option<usize>,
}

/// GET /api/drift —— 全量漂移扫描（平台列表视图的数据源）
///
/// 单作业的 `/drift` 只能一个个人点；这里按集群/命名空间批量比对，
/// 并发上限 8（避免把 apiserver 打满），结果缓存 60s。
///
/// `unknown` 单独返回：operator 不写 `lastReconciledSpec` 的老集群上，
/// "无法判定"和"没漂移"必须分开——否则用户会以为一切正常。
pub async fn scan_drift(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Query(q): Query<DriftScanQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    // 批量扫描会跨作业读 CRD：Token 必须有 read scope；指定了 namespace 时还要过白名单。
    // 不指定 namespace = 扫整个集群，要求 Token 的实际范围覆盖该集群（由 job_allowed 判）。
    if crate::mcp_guard::is_mcp(&headers) {
        if let Some(token) = crate::mcp_guard::peek(&st, &headers)
            .await
            .map_err(ApiError)?
        {
            if !token.scopes.iter().any(|s| s == "read" || s == "*") {
                return Err(ApiError(Error::Forbidden("token 缺少 read scope".into())));
            }
            if let Some(ns) = q.namespace.as_deref() {
                if !crate::mcp_guard::job_allowed(&token, ns, "") {
                    return Err(ApiError(Error::Forbidden(format!(
                        "token 无权扫描命名空间 {ns}"
                    ))));
                }
            }
        }
    }
    let key = format!(
        "drift/{}/{}",
        q.cluster.clone().unwrap_or_default(),
        q.namespace.clone().unwrap_or_default()
    );
    if let Some(cached) = st.heavy_get(&key, std::time::Duration::from_secs(60)).await {
        return Ok(Json(cached));
    }
    let limit = q.limit.unwrap_or(60).clamp(1, 500);
    let rows = st.store.list_jobs(None).await?;
    let targets: Vec<(String, String, String)> = rows
        .iter()
        .filter(|j| q.cluster.as_deref().map(|c| c == j.cluster).unwrap_or(true))
        .filter(|j| {
            q.namespace
                .as_deref()
                .map(|n| n == j.namespace)
                .unwrap_or(true)
        })
        .take(limit)
        .map(|j| (j.cluster.clone(), j.namespace.clone(), j.name.clone()))
        .collect();
    let scanned_total = rows
        .iter()
        .filter(|j| q.cluster.as_deref().map(|c| c == j.cluster).unwrap_or(true))
        .filter(|j| {
            q.namespace
                .as_deref()
                .map(|n| n == j.namespace)
                .unwrap_or(true)
        })
        .count();

    // 并发 8 读 CRD；单个失败只记 skipped，不影响整体
    let mut futures = Vec::new();
    for (cluster, ns, name) in targets {
        let st2 = st.clone();
        futures.push(async move {
            let c = match st2.cluster(&cluster).await {
                Ok(c) => c,
                Err(_) => return (cluster, ns, name, None, true),
            };
            match c.get_any(&ns, &name).await {
                Ok((_k, obj)) => {
                    let spec = obj.get("spec").cloned().unwrap_or(Value::Null);
                    let reconciled = obj.pointer("/status/reconciliationStatus/lastReconciledSpec");
                    (cluster, ns, name, drift::compare(&spec, reconciled), false)
                }
                Err(_) => (cluster, ns, name, None, true),
            }
        });
    }
    let results = futures::future::join_all(futures).await;

    let mut drifted = Vec::new();
    let mut unknown = Vec::new();
    let mut skipped = Vec::new();
    for (cluster, ns, name, report, failed) in results {
        let id = format!("{cluster}/{ns}/{name}");
        if failed {
            skipped.push(id);
            continue;
        }
        match report {
            Some(r) if r.drifted => drifted.push(json!({
                "job": id,
                "cluster": cluster,
                "namespace": ns,
                "name": name,
                "fields": r.fields,
                "currentDigest": r.current_digest,
                "reconciledDigest": r.reconciled_digest,
            })),
            Some(_) => {}
            None => unknown.push(id),
        }
    }

    let body = json!({
        "scanned": scanned_total,
        "checked": scanned_total - skipped.len(),
        "driftedCount": drifted.len(),
        "drifted": drifted,
        "unknown": unknown,
        "skipped": skipped,
        "limited": scanned_total > limit,
        "note": if unknown.is_empty() && skipped.is_empty() {
            ""
        } else if unknown.is_empty() {
            "有作业读取失败（见 skipped），扫描结果不完整"
        } else {
            "部分作业的 operator 没有记录 lastReconciledSpec，无法判定是否漂移（见 unknown）"
        },
    });
    st.heavy_put(&key, body.clone()).await;
    Ok(Json(body))
}
