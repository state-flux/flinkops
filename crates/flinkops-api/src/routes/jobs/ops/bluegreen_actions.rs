//! 蓝绿发布的中止 / 手动切换语义。
//!
//! ## 上游事实（逐条对着 operator 源码核过）
//!
//! - `FlinkBlueGreenDeploymentStatus` 是**扁平**结构：`blueGreenState`、`abortTimestamp`、
//!   `deploymentReadyTimestamp`、`savepointTriggerId`、`error`、`jobStatus`。
//! - 状态机（`FlinkBlueGreenDeploymentState`）：
//!   `INITIALIZING_BLUE → ACTIVE_BLUE → SAVEPOINTING_BLUE → TRANSITIONING_TO_GREEN → ACTIVE_GREEN`，
//!   回滚方向对称（`SAVEPOINTING_GREEN → TRANSITIONING_TO_BLUE`）。
//! - **中止** = `status.abortTimestamp` 被设成一个时刻；operator 调谐时若"到点仍未就绪"就放弃
//!   新部署、保留旧的（`BlueGreenUtils.setAbortTimestamp` 就是自增 grace period 后写这个字段）。
//!   所以我们写一个**过去的时刻** = 立刻中止。
//! - **没有 promote**：全仓库 grep `promote` 零命中。切绿是"绿色就绪 + savepoint 完成"后自动发生的。
//!   与其造一个点了没反应的按钮，不如把真实可选动作说清楚。

#![allow(unused_imports)]
use super::super::*;

/// POST /api/jobs/{c}/{ns}/{n}/blue-green/abort —— 中止蓝绿，保留当前在跑的版本
pub async fn abort_blue_green(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    j: JobTarget,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    let JobTarget { cluster, ns, name } = j;
    gate(
        &st,
        &headers,
        "flinkops_blue_green_abort",
        &ns,
        &name,
        json!({ "job": name }),
        true,
    )
    .await?;
    crate::approval::require(
        &st,
        &headers,
        &user,
        "job.bluegreen.abort",
        &format!("{ns}/{name}"),
        &json!({ "job": name }),
        true,
    )
    .await
    .map_err(ApiError)?;

    let c = st.cluster(&cluster).await?;
    let bg_name = format!("{name}-bg");
    let obj = c
        .get_raw(flinkops_types::crd::KIND_BLUE_GREEN, &ns, &bg_name)
        .await
        .map_err(|_| {
            ApiError(Error::Conflict(format!(
                "{ns}/{bg_name} 不存在：没有进行中的蓝绿部署可中止"
            )))
        })?;
    let state = flinkops_types::crd::s(&obj, &["status", "blueGreenState"]).unwrap_or_default();
    if state == "ACTIVE_GREEN" {
        return Err(ApiError(Error::Conflict(format!(
            "蓝绿已切到绿色（blueGreenState={state}），中止没有意义；如需回退请用「从 savepoint 恢复」"
        ))));
    }

    // 过去的时刻 = 立即中止（operator 判"到点仍未就绪"，放弃新部署）
    let past = chrono::Utc::now() - chrono::Duration::seconds(1);
    c.patch_status_merge(
        flinkops_types::crd::KIND_BLUE_GREEN,
        &ns,
        &bg_name,
        json!({ "status": { "abortTimestamp": past.to_rfc3339() } }),
    )
    .await?;

    st.audit(
        &user,
        "job.bluegreen.abort",
        &name,
        &cluster,
        &ns,
        "ok",
        Some(format!("bg={bg_name} fromState={state}")),
        None,
    );
    Ok(Json(json!({
        "ok": true,
        "name": bg_name,
        "fromState": state,
        "note": "已写入 status.abortTimestamp（过去时刻）：operator 下一次调谐会放弃新部署、保留当前在跑的版本",
    })))
}

/// POST /api/jobs/{c}/{ns}/{n}/blue-green/promote —— 本版本没有 promote 语义（如实拒绝，不假装成功）
pub async fn promote_blue_green(
    State(_st): State<Arc<AppState>>,
    _u: AuthUser,
    _w: RequireWrite,
    j: JobTarget,
) -> ApiResult<Json<Value>> {
    Err(ApiError(Error::BadRequest(format!(
        "{}/{}：operator 的蓝绿切换是自动的（绿色就绪 + savepoint 完成后自动切），没有 promote 接口。想提前结束只能 abort（回蓝色）",
        j.ns, j.name
    ))))
}

/// GET /api/jobs/{c}/{ns}/{n}/blue-green/steps —— 状态机里"现在在哪一步、还剩几步"
///
/// 给前端画进度条用：只返回有序状态与当前位置，不在前端硬编码状态名。
pub async fn blue_green_steps(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    j: JobTarget,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    let JobTarget { cluster, ns, name } = j;
    crate::mcp_guard::check_job_scope(&st, &headers, &ns, &name)
        .await
        .map_err(ApiError)?;
    let c = st.cluster(&cluster).await?;
    let bg_name = format!("{name}-bg");
    let state = c
        .get_raw(flinkops_types::crd::KIND_BLUE_GREEN, &ns, &bg_name)
        .await
        .ok()
        .and_then(|o| flinkops_types::crd::s(&o, &["status", "blueGreenState"]))
        .unwrap_or_default();
    // 顺序来自 operator 的状态机定义
    const FORWARD: [&str; 5] = [
        "INITIALIZING_BLUE",
        "ACTIVE_BLUE",
        "SAVEPOINTING_BLUE",
        "TRANSITIONING_TO_GREEN",
        "ACTIVE_GREEN",
    ];
    let idx = FORWARD.iter().position(|s| *s == state);
    Ok(Json(json!({
        "state": if state.is_empty() { Value::Null } else { json!(state) },
        "steps": FORWARD,
        "stepIndex": idx,
        "remaining": idx.map(|i| FORWARD.len() - 1 - i),
        "note": if state.is_empty() {
            "没有进行中的蓝绿部署"
        } else if state == "ACTIVE_GREEN" {
            "已完成：绿色在跑"
        } else {
            "切换由 operator 自动推进，无需人工 promote"
        },
    })))
}
