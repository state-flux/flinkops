//! 版本兼容矩阵：`GET /api/compat`。
//!
//! 回答一个问题：**在这个集群、这个 Flink 版本下，平台的哪些入口真的能用**。
//! 前端拿 `features[].available` 灰化（SQL 工作台 / 火焰图 / 快照 / 蓝绿），
//! 后端拿它决定给不给入口——两边同一个事实源，避免"前端能点、后端 400"。
//!
//! 三件事刻意分开：
//! - **Flink 版本门槛**：来自 Flink 官方发布说明（SQL Gateway 1.16、profiler 1.18…）；
//! - **CRD 类能力**：看集群里实际有没有这个 CRD（`supported_kinds`），不猜 operator 版本；
//! - **operator 版本**：只展示（镜像 / 副本 / 是否找到），不参与门禁——猜错版本的代价
//!   比"多给一个入口"更大。
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::Json;
use flinkops_core::compat;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::ApiResult;
use crate::extract::AuthUser;
use crate::state::AppState;

#[derive(Deserialize)]
pub struct CompatQuery {
    /// 集群 id；给了才能查 CRD 与 operator 信息
    pub cluster: Option<String>,
    /// Flink 版本：`v1_19` 或 `1.19.1` 都认
    pub flink: Option<String>,
}

pub async fn get(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Query(q): Query<CompatQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { .. } = u;
    let kinds = match q.cluster.as_deref() {
        Some(c) if !c.is_empty() => st.cluster_kinds(c).await,
        _ => Vec::new(),
    };
    let flink = q.flink.as_deref().filter(|s| !s.trim().is_empty());
    let features = compat::evaluate(flink, &kinds);

    // operator 信息只做展示：找不到（RBAC 没给 apps/v1 deployments）也只是少一栏
    let operator = match q.cluster.as_deref() {
        Some(c) if !c.is_empty() => match st.cluster(c).await {
            Ok(cluster) => match cluster.find_operator().await {
                Ok(items) => json!({
                    "found": !items.is_empty(),
                    "items": items,
                }),
                Err(e) => json!({ "found": false, "error": e.message() }),
            },
            Err(e) => json!({ "found": false, "error": e.message() }),
        },
        _ => json!({ "found": false, "error": "未指定集群" }),
    };

    Ok(Json(json!({
        "flinkVersion": flink,
        "flinkMinor": flink.and_then(compat::flink_minor),
        "features": features,
        "crds": kinds,
        "operator": operator,
        "table": compat::FEATURES.iter().map(|f| json!({
            "id": f.id,
            "label": f.label,
            "minFlinkMinor": f.min_flink_minor,
            "requiresKind": f.requires_kind,
            "note": f.note,
        })).collect::<Vec<_>>(),
    })))
}
