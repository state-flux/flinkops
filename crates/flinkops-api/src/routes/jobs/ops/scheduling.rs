//! 调度面：`podTemplate` 的受控读写。
//!
//! `GET  /api/jobs/{c}/{ns}/{n}/scheduling` —— 三层 podTemplate 的调度视图（env 只露来源）
//! `PUT  /api/jobs/{c}/{ns}/{n}/scheduling` —— 白名单字段写入（merge patch）
//! `GET  /api/jobs/{c}/{ns}/{n}/scheduling/recommended?target=tm|jm` —— 推荐模板
//!
//! 设计取舍：
//! - **只放行调度/资源字段**，其余字段连同路径一起拒（不静默丢弃）；
//! - `env` 只接受 `valueFrom`，明文 `value` 直接 400——这是原来"整段屏蔽 podTemplate"
//!   的根因，靠屏蔽解决不了，只能靠拒绝；
//! - 写入是 merge patch，不清空用户手写的其它字段；
//! - 变更记 revision（回滚能查），但不进审批：它是可逆的 spec 编辑，
//!   走审批只会让"给 TM 加个反亲和"这种日常操作被卡住。
use super::super::*;
use flinkops_core::scheduling;

/// GET …/scheduling —— 调度视图
pub async fn get_scheduling(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    j: JobTarget,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    let JobTarget { cluster, ns, name } = j;
    crate::mcp_guard::check_job_scope(&st, &headers, &ns, &name)
        .await
        .map_err(ApiError)?;
    let obj = st
        .cluster(&cluster)
        .await?
        .get_raw(crd::KIND_DEPLOYMENT, &ns, &name)
        .await?;
    let (view, editable) = scheduling::view_with_editable(&obj);
    Ok(Json(json!({
        "ok": true,
        "view": view,
        // 可直接 PUT 回去的 patch（已剔除明文 env、已剔掉展示字段）——
        // 前端"载入当前"必须用这份，不能用 view
        "editable": editable,
        "recommended": {
            "jobManager": scheduling::recommend("jobManager", &name),
            "taskManager": scheduling::recommend("taskManager", &name),
        },
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchedulingBody {
    /// base | jobManager | taskManager
    #[serde(default = "default_target")]
    pub target: String,
    /// `{ "spec": { … } }`：只写要改的字段（merge patch）
    pub patch: Value,
}

fn default_target() -> String {
    "taskManager".to_string()
}

/// PUT …/scheduling —— 白名单写入
pub async fn put_scheduling(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    j: JobTarget,
    Json(body): Json<SchedulingBody>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    let JobTarget { cluster, ns, name } = j;
    let target = body.target.trim().to_string();
    if !["base", "jobManager", "taskManager"].contains(&target.as_str()) {
        return Err(ApiError(Error::BadRequest(format!(
            "target 只能是 base / jobManager / taskManager，收到 {target}"
        ))));
    }
    // 白名单先过：拒绝时把**具体字段路径**还回去，用户才知道该删哪一行
    if let Err(rejected) = scheduling::validate_patch(&body.patch) {
        return Err(ApiError(Error::BadRequest(format!(
            "podTemplate 只允许调度与资源字段，以下内容被拒绝：{}",
            rejected.join("；")
        ))));
    }

    gate(
        &st,
        &headers,
        "flinkops_scheduling",
        &ns,
        &name,
        json!({ "target": target, "fields": body.patch.clone() }),
        false,
    )
    .await?;

    let c = st.cluster(&cluster).await?;
    let (kind, obj) = c.get_any(&ns, &name).await?;
    if kind != crd::KIND_DEPLOYMENT {
        return Err(ApiError(Error::BadRequest(format!(
            "{name} 是 {kind}：podTemplate 属于 FlinkDeployment（会话作业的调度跟它挂靠的集群）"
        ))));
    }
    let spec_before = obj.get("spec").cloned().unwrap_or(Value::Null);
    let patch = scheduling::build_patch(&target, &body.patch);
    patch_cas(&c, crd::KIND_DEPLOYMENT, &ns, &name, patch.clone()).await?;
    refresh_index(&st, &cluster, &ns, &name).await;
    let rev = record_revision(
        &st,
        &cluster,
        &ns,
        &name,
        "scheduling",
        &user,
        "ok",
        &spec_before,
        Some(&spec_after(&spec_before, &patch)),
    )
    .await;
    st.audit(
        &user,
        "job.scheduling",
        &name,
        &cluster,
        &ns,
        "ok",
        Some(format!(
            "target={target} fields={}",
            patch
                .pointer("/spec")
                .and_then(|s| s.as_object())
                .map(|m| m.keys().cloned().collect::<Vec<_>>().join(","))
                .unwrap_or_default()
        )),
        None,
    );
    Ok(Json(json!({
        "ok": true,
        "target": target,
        "revision": rev,
        "note": "已写入 CRD；operator 会在下一次 reconcile 重建 Pod（滚动重启该组件）",
    })))
}
