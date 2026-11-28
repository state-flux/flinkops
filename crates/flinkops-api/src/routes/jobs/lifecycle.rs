//! 作业生命周期：状态切换 / 重启 / savepoint / 取消 / 回滚 / 从 savepoint 恢复 / 删除。

// 子模块通过父模块拿到全部共享 import 与 helper（child 可见父的私有项）
#![allow(unused_imports)]
use super::*;

// ---------------------------------------------------------------- 状态丢失守卫

/// 删除 / 取消前的"会不会丢状态"判定。
///
/// 为什么必须有：`DELETE` 的语义是"CR 与 operator 记录的检查点/快照历史一起消失"
/// （operator 文档 `job-management.md` 明确写了），而平台的删除按钮以前连
/// "要不要先打个 savepoint"都不问一句。这是整个平台最容易造成不可逆损失的入口。
///
/// 判定顺序（宁可拦错，不可放错）：
/// 1. session 集群（没有 `spec.job`）→ 没有作业状态，放行；
/// 2. `upgradeMode=stateless` → 本来就不带状态，放行；
/// 3. 最近一次 savepoint 在窗口内 → 状态已落盘，放行；
/// 4. 其余 → 拦下，要求 `?force=true` 并说明原因。
pub fn state_loss_risk(obj: &Value, fresh_hours: i64) -> Option<String> {
    // session 集群没有 spec.job：没有作业状态可丢
    obj.get("spec").and_then(|s| s.get("job"))?;
    let mode = crd::s(obj, &["spec", "job", "upgradeMode"]).unwrap_or_else(|| "stateless".into());
    if mode.eq_ignore_ascii_case("stateless") {
        return None;
    }
    match last_savepoint_age_hours(obj) {
        Some(h) if h <= fresh_hours as f64 => None,
        Some(h) => Some(format!(
            "最近一次 savepoint 是 {h:.1} 小时前（超过 {fresh_hours}h 窗口），现在删除/取消会丢掉这段时间的状态"
        )),
        None => Some(format!(
            "upgradeMode={mode}，但 operator 没记录到任何 savepoint：删除后无法从这个作业的状态恢复"
        )),
    }
}

/// 最近一次 savepoint 距今几小时。CRD 里没有就用 `None`。
///
/// operator 写的是 `status.jobStatus.savepointInfo.lastSavepoint`，
/// 时间戳字段名是 `timeStamp`（大写 S，老版本还可能是 `timestamp`），值是毫秒串。
fn last_savepoint_age_hours(obj: &Value) -> Option<f64> {
    let ts = crd::i(
        obj,
        &[
            "status",
            "jobStatus",
            "savepointInfo",
            "lastSavepoint",
            "timeStamp",
        ],
    )
    .or_else(|| {
        crd::i(
            obj,
            &[
                "status",
                "jobStatus",
                "savepointInfo",
                "lastSavepoint",
                "timestamp",
            ],
        )
    })?;
    if ts <= 0 {
        return None;
    }
    let now_ms = chrono::Utc::now().timestamp_millis();
    Some(((now_ms - ts) as f64 / 3_600_000.0).max(0.0))
}

/// `?force=true`：用户已经知情并确认"丢状态也继续"。
#[derive(Deserialize, Default)]
pub struct ForceOpts {
    #[serde(default)]
    pub force: bool,
}

#[derive(Deserialize)]
pub struct StateRequest {
    pub running: bool,
}

pub async fn set_state(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    j: JobTarget,
    Json(req): Json<StateRequest>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    let JobTarget { cluster, ns, name } = j;

    gate(
        &st,
        &headers,
        if req.running {
            "flinkops_resume"
        } else {
            "flinkops_suspend"
        },
        &ns,
        &name,
        json!({ "running": req.running }),
        !req.running, // 挂起要审批；启动不需要
    )
    .await?;
    let c = st.cluster(&cluster).await?;
    // 启动前先清残留：suspend 会留下 `<name>-rest` Service，JM Deployment 已删；
    // operator 随后报 `The Flink cluster <name> already exists` 并重试到天荒地老
    // （线上实测过：重启卡 6 分钟，operator 一直重试）。残留清掉再起。
    let (kind, obj) = c.get_any(&ns, &name).await?;
    let target_state = if req.running { "running" } else { "suspended" };
    // 已经在目标状态：不重复 patch（避免无意义的 generation+1 与一轮调谐）
    if crd::s(&obj, &["spec", "job", "state"])
        .map(|s| s.eq_ignore_ascii_case(target_state))
        .unwrap_or(false)
    {
        return Ok(Json(json!({
            "ok": true,
            "state": target_state,
            "clearedStale": Vec::<String>::new(),
            "note": "已经是目标状态，未做任何改动",
        })));
    }
    // 用读到的 resourceVersion 做 CAS：与并发改动（另一个窗口/另一个实例）冲突时
    // 返回 409，而不是"后写覆盖前写"。
    let rv = crd::s(&obj, &["metadata", "resourceVersion"]).unwrap_or_default();
    let cleared = if req.running {
        c.clear_stale_before_start(&ns, &name)
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let target_state = if req.running { "running" } else { "suspended" };
    c.patch_merge_cas(
        &kind,
        &ns,
        &name,
        &rv,
        json!({ "spec": { "job": { "state": target_state } } }),
    )
    .await?;
    refresh_index(&st, &cluster, &ns, &name).await;
    st.audit(
        &user,
        if req.running { "job.start" } else { "job.stop" },
        &name,
        &cluster,
        &ns,
        "ok",
        Some(format!(
            "state→{target_state}{}",
            if cleared.is_empty() {
                String::new()
            } else {
                format!("；清理残留：{}", cleared.join(","))
            }
        )),
        None,
    );
    Ok(Json(json!({
        "ok": true,
        "state": if req.running { "running" } else { "suspended" },
        "clearedStale": cleared
    })))
}

pub async fn restart(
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
        "flinkops_restart",
        &ns,
        &name,
        json!({}),
        false,
    )
    .await?;
    let c = st.cluster(&cluster).await?;
    let (kind, obj) = c.get_any(&ns, &name).await?;
    // 挂起态 bump nonce 什么也不会发生；返回 200 只会让运维以为"重启了"。
    if crd::s(&obj, &["spec", "job", "state"])
        .map(|s| s.eq_ignore_ascii_case("suspended"))
        .unwrap_or(false)
    {
        return Err(ApiError(Error::Conflict(format!(
            "{name} 处于挂起状态，重启没有意义；请先「启动」"
        ))));
    }
    let nonce = c.bump_restart_nonce_kind(&kind, &ns, &name).await?;
    refresh_index(&st, &cluster, &ns, &name).await;
    st.audit(
        &user,
        "job.restart",
        &name,
        &cluster,
        &ns,
        "ok",
        Some(format!("restartNonce={nonce}")),
        None,
    );
    Ok(Json(json!({ "ok": true, "restartNonce": nonce })))
}

#[derive(Deserialize)]
pub struct SavepointRequest {
    #[serde(default)]
    pub path: Option<String>,
}

pub async fn savepoint(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    j: JobTarget,
    // body 必填（可以是 `{}`）：用 Option<Json<T>> 时，缺 Content-Type 的请求
    // 会被 axum 直接判成 None，用户传的 path 静默丢失却仍返回成功。
    Json(body): Json<SavepointRequest>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    let JobTarget { cluster, ns, name } = j;

    let path = body.path;
    gate(
        &st,
        &headers,
        "flinkops_savepoint",
        &ns,
        &name,
        json!({ "path": path }),
        false, // savepoint 不改变运行状态，不需要审批
    )
    .await?;
    let c = st.cluster(&cluster).await?;

    // 前置状态守卫：对已挂起/无 JobID 的作业打快照，CR 会被 operator 判成
    // ABANDONED（"secondary resource is not running"），接口却返回 ok。
    let (kind, obj) = c.get_any(&ns, &name).await?;
    if kind != crd::KIND_DEPLOYMENT {
        return Err(ApiError(Error::BadRequest(format!(
            "{name} 是 {kind}；SessionJob 没有自己的 savepoint，请到所属 session 集群（Flink UI / kubectl）操作"
        ))));
    }
    if crd::s(&obj, &["spec", "job", "state"]).as_deref() == Some("suspended") {
        return Err(ApiError(Error::Conflict(format!(
            "{name} 处于挂起状态（spec.job.state=suspended），先启动再打 savepoint"
        ))));
    }
    if crd::s(&obj, &["status", "jobStatus", "jobId"]).is_none() {
        return Err(ApiError(Error::Conflict(format!(
            "{name} 还没有运行中的 JobID，无法触发 savepoint"
        ))));
    }
    // 作业在重启/调谐中时打快照，operator 只会把它判成 ABANDONED。
    // 与其等几秒后报错，不如直接说清楚现在什么状态。
    if let Some(js) = crd::s(&obj, &["status", "jobStatus", "state"]) {
        if !js.eq_ignore_ascii_case("RUNNING") {
            return Err(ApiError(Error::Conflict(format!(
                "{name} 当前 jobStatus.state={js}（不是 RUNNING），等作业稳定后再打 savepoint"
            ))));
        }
    }
    let path = match path {
        Some(p) => Some(normalize_savepoint_path(&p)?),
        None => None,
    };

    // 优先建 FlinkStateSnapshot（可追溯）；若 CR 被 webhook 拒绝，降级为直接打 JM REST。
    // 降级必须在响应与审计里显式标注：CR 不存在 → 平台"快照"页看不到这一条，
    // 恢复入口也选不到它，运维不能以为拿到了正式快照。
    match c.create_savepoint(&ns, &name, path.as_deref()).await {
        Ok(snapshot) => {
            // FlinkStateSnapshot 是异步的：短暂等一下读 status.state，
            // 只为抓住"立刻失败"的情况（作业刚重启 → ABANDONED）。
            // 正常执行通常要几十秒，不能在这里同步等，否则每次触发都卡 6s。
            let (state, err) = wait_snapshot_state(&c, &ns, &snapshot, 2_000).await;
            if matches!(state.as_str(), "FAILED" | "ABANDONED") {
                st.audit(
                    &user,
                    "savepoint.trigger",
                    &name,
                    &cluster,
                    &ns,
                    "error",
                    Some(format!(
                        "cr:{snapshot} state={state} err={}",
                        err.as_deref().unwrap_or("-")
                    )),
                    None,
                );
                return Err(ApiError(Error::Upstream {
                    target: format!("{ns}/{name} savepoint {snapshot}"),
                    message: format!(
                        "快照 CR 已创建但执行失败（state={state}）：{}",
                        err.unwrap_or_else(|| "operator 未给出原因，见快照详情".into())
                    ),
                }));
            }
            st.audit(
                &user,
                "savepoint.trigger",
                &name,
                &cluster,
                &ns,
                "ok",
                Some(format!("cr:{snapshot} state={state}")),
                None,
            );
            Ok(Json(json!({
                "ok": true,
                "mode": "cr",
                "snapshot": snapshot,
                "state": state,
                "degraded": false,
            })))
        }
        Err(e @ (Error::Forbidden(_) | Error::NotFound(_))) => {
            let msg = e.message();
            let obj = c.get_raw(crd::KIND_DEPLOYMENT, &ns, &name).await?;
            let job_id = crd::s(&obj, &["status", "jobStatus", "jobId"])
                .ok_or_else(|| ApiError(Error::Conflict(format!("{name} 还没有 JobID"))))?;
            let rest = st.rest_for(&cluster, &ns, &name).await?;
            let resp = rest.trigger_savepoint(&job_id, path.as_deref()).await?;
            let trigger = resp
                .get("request-id")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            st.audit(
                &user,
                "savepoint.trigger",
                &name,
                &cluster,
                &ns,
                "ok",
                Some(format!(
                    "degraded:rest:{trigger}（CR 被 webhook 拒绝：{msg}）"
                )),
                None,
            );
            Ok(Json(json!({
                "ok": true,
                "mode": "rest",
                "snapshot": Value::Null,
                "degraded": true,
                "requestId": trigger,
                "note": "FlinkStateSnapshot CR 被 webhook 拒绝，已改用 JobManager REST 触发；该快照不会出现在平台的快照列表/恢复下拉里",
            })))
        }
        Err(e) => Err(ApiError(e)),
    }
}
// ---------------------------------------------------------------- 提交作业

/// DELETE /api/jobs/{c}/{ns}/{n} —— 删除 FlinkDeployment（不可逆）
///
/// 两道新闸门（改造前都没有）：
/// 1. **状态守卫**：非 stateless 且没有新鲜 savepoint 时，必须 `?force=true`；
/// 2. **审批**：高危动作走 `approval::require`（MCP 仍由 token 闸门负责）。
pub async fn delete_job(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    j: JobTarget,
    Query(opts): Query<ForceOpts>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    let JobTarget { cluster, ns, name } = j;

    let c = st.cluster(&cluster).await?;
    // 先读再闸门：审批单要绑定"这个作业当前是什么状态"，否则批完再改状态就能绕过
    let (kind, obj) = c.get_any(&ns, &name).await?;
    let spec = obj.get("spec").cloned().unwrap_or(Value::Null);
    let risk = state_loss_risk(&obj, st.cfg.savepoint_fresh_hours);

    gate(
        &st,
        &headers,
        "flinkops_delete_job",
        &ns,
        &name,
        json!({ "name": name, "force": opts.force }),
        true,
    )
    .await?;
    crate::approval::require(
        &st,
        &headers,
        &user,
        "job.delete",
        &format!("{ns}/{name}"),
        &json!({ "name": name, "force": opts.force, "stateLossRisk": risk.is_some() }),
        true,
    )
    .await
    .map_err(ApiError)?;

    if let Some(reason) = &risk {
        if !opts.force {
            st.audit(
                &user,
                "job.delete",
                &name,
                &cluster,
                &ns,
                "denied",
                Some(format!("state_loss_risk: {reason}")),
                None,
            );
            return Err(ApiError(Error::Conflict(format!(
                "state_loss_risk:拒绝删除 {name}：{reason}。\n\
                 先打一个 savepoint（POST …/savepoint），或确认可以丢状态后改用 ?force=true"
            ))));
        }
    }

    c.delete_object(&kind, &ns, &name).await?;
    // 删完立刻清索引：否则列表里会留一条点进去 404 的"幽灵行"
    let _ = st.store.delete_job(&cluster, &ns, &name).await;
    // 删除也是一次"变更"：留下 spec 指纹，事后能查到"删掉的是什么"
    record_revision(
        &st, &cluster, &ns, &name, "delete", &user, "ok", &spec, None,
    )
    .await;
    st.audit(
        &user,
        "job.delete",
        &name,
        &cluster,
        &ns,
        "ok",
        Some(format!(
            "force={} risk={}",
            opts.force,
            risk.as_deref().unwrap_or("none")
        )),
        None,
    );
    Ok(Json(json!({
        "ok": true,
        "deleted": name,
        "forced": opts.force,
        "stateLossAcknowledged": risk.is_some() && opts.force,
    })))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct RestoreBody {
    /// 从哪个 savepoint 恢复；留空用 operator 记录的最近一次
    #[serde(default)]
    pub path: Option<String>,
    /// 允许跳过 savepoint 里存在、但当前作业图里已经没有的算子状态。
    ///
    /// 默认 false：**默默允许**会让"改了作业逻辑后恢复"看起来成功，
    /// 实际丢掉了那部分 keyed state（累计值/去重集合），事后极难发现。
    /// 必须由人显式打开，并且会在响应里原样回显。
    #[serde(default)]
    pub allow_non_restored_state: bool,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct RollbackBody {
    /// 目标镜像；留空则从审计历史里找"上一个不同的镜像"
    #[serde(default)]
    pub image: Option<String>,
}

/// POST /api/jobs/{c}/{ns}/{n}/cancel —— 立即取消（**不保留状态**）
///
/// 与"挂起"的区别：`upgradeMode=savepoint` 的作业挂起时会先打一份 savepoint
/// （占 HDFS、慢几十秒），而 cancel 的语义是"这个作业我不要了/先止损"，
/// 所以先把 `upgradeMode` 切成 stateless 再 suspend，确保不产生新快照。
///
/// 正因为"确保不产生新快照"，它天然是丢状态的动作：非 stateless 作业必须
/// `?force=true` 才能执行，且同样要过审批。
pub async fn cancel_job(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    j: JobTarget,
    Query(opts): Query<ForceOpts>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    let JobTarget { cluster, ns, name } = j;

    let c = st.cluster(&cluster).await?;
    let (kind, obj) = c.get_any(&ns, &name).await?;
    let risk = state_loss_risk(&obj, st.cfg.savepoint_fresh_hours);

    gate(
        &st,
        &headers,
        "flinkops_suspend",
        &ns,
        &name,
        json!({ "cancel": true, "force": opts.force }),
        true,
    )
    .await?;
    crate::approval::require(
        &st,
        &headers,
        &user,
        "job.cancel",
        &format!("{ns}/{name}"),
        &json!({ "cancel": true, "force": opts.force, "stateLossRisk": risk.is_some() }),
        true,
    )
    .await
    .map_err(ApiError)?;

    if let Some(reason) = &risk {
        if !opts.force {
            st.audit(
                &user,
                "job.cancel",
                &name,
                &cluster,
                &ns,
                "denied",
                Some(format!("state_loss_risk: {reason}")),
                None,
            );
            return Err(ApiError(Error::Conflict(format!(
                "state_loss_risk:拒绝取消 {name}：{reason}。\n\
                 要保留状态请改用「挂起」（会先打 savepoint），或确认丢状态后加 ?force=true"
            ))));
        }
    }

    let spec_before = obj.get("spec").cloned().unwrap_or(Value::Null);
    let rv = crd::s(&obj, &["metadata", "resourceVersion"]).unwrap_or_default();
    let before = crd::s(&obj, &["spec", "job", "upgradeMode"]).unwrap_or_default();
    c.patch_merge_cas(
        &kind,
        &ns,
        &name,
        &rv,
        json!({ "spec": { "job": { "state": "suspended", "upgradeMode": "stateless" } } }),
    )
    .await?;
    refresh_index(&st, &cluster, &ns, &name).await;
    record_revision(
        &st,
        &cluster,
        &ns,
        &name,
        "cancel",
        &user,
        "ok",
        &spec_before,
        Some(&spec_after(
            &spec_before,
            &json!({ "spec": { "job": { "state": "suspended", "upgradeMode": "stateless" } } }),
        )),
    )
    .await;
    st.audit(
        &user,
        "job.cancel",
        &name,
        &cluster,
        &ns,
        "ok",
        Some(format!(
            "cancel: state→suspended, upgradeMode {before}→stateless（不保留状态）force={} risk={}",
            opts.force,
            risk.as_deref().unwrap_or("none")
        )),
        None,
    );
    Ok(Json(json!({
        "ok": true,
        "state": "suspended",
        "upgradeMode": "stateless",
        "previousUpgradeMode": before,
        "stateLossAcknowledged": risk.is_some() && opts.force,
        "note": "已取消：不会产生新的 savepoint；要保留状态请改用「挂起」",
    })))
}

/// POST /api/jobs/{c}/{ns}/{n}/rollback —— 回滚镜像
///
/// 不传 `image` 时从**变更版本表**（`flinkops_job_revisions`）里找"上一个不同的镜像"。
/// 改造前是翻审计 detail 的 `image=` 文本：按 500 条截断、改文案就断链、
/// 换个说法（比如 `rollback` 自己写的 detail）就查不到。现在查的是结构化事实。
pub async fn rollback(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    j: JobTarget,
    Json(body): Json<RollbackBody>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    let JobTarget { cluster, ns, name } = j;

    gate(
        &st,
        &headers,
        "flinkops_upgrade_image",
        &ns,
        &name,
        json!({ "rollback": body.image }),
        true,
    )
    .await?;
    let c = st.cluster(&cluster).await?;
    let obj = c.get_raw(crd::KIND_DEPLOYMENT, &ns, &name).await?;
    let cur_image = crd::s(&obj, &["spec", "image"]).unwrap_or_default();
    let cur_mode = crd::s(&obj, &["spec", "job", "upgradeMode"]).unwrap_or_default();
    if cur_mode == "stateless" {
        return Err(ApiError(Error::BadRequest(format!(
            "{name} 的 upgradeMode=stateless，回滚镜像不会保留状态；如确认要继续，请显式传 image 并改用 savepoint 模式"
        ))));
    }

    let target = match body
        .image
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(img) => img.to_string(),
        None => st
            .store
            .previous_image(&cluster, &ns, &name, &cur_image)
            .await?
            .ok_or_else(|| {
                ApiError(Error::Conflict(format!(
                    "{name} 没有可回滚的历史镜像（版本表里没有更早的成功变更），请显式传 image"
                )))
            })?,
    };
    if target == cur_image {
        return Err(ApiError(Error::Conflict(format!(
            "{name} 已经是 {cur_image}，无需回滚"
        ))));
    }

    crate::approval::require(
        &st,
        &headers,
        &user,
        "job.rollback",
        &format!("{ns}/{name}"),
        &json!({ "image": body.image, "resolved": target }),
        true,
    )
    .await
    .map_err(ApiError)?;

    let spec_before = obj.get("spec").cloned().unwrap_or(Value::Null);
    patch_cas(
        &c,
        crd::KIND_DEPLOYMENT,
        &ns,
        &name,
        json!({ "spec": { "image": target.clone(), "job": { "upgradeMode": "savepoint" } } }),
    )
    .await?;
    refresh_index(&st, &cluster, &ns, &name).await;
    record_revision(
        &st,
        &cluster,
        &ns,
        &name,
        "rollback",
        &user,
        "ok",
        &spec_before,
        Some(&spec_after(
            &spec_before,
            &json!({ "spec": { "image": target, "job": { "upgradeMode": "savepoint" } } }),
        )),
    )
    .await;
    st.audit(
        &user,
        "job.rollback",
        &name,
        &cluster,
        &ns,
        "ok",
        Some(format!(
            "from={cur_image} to={target} upgradeMode=savepoint"
        )),
        None,
    );
    Ok(Json(json!({
        "ok": true,
        "from": cur_image,
        "to": target,
        "upgradeMode": "savepoint",
        "note": "已回滚镜像；operator 会按 savepoint 升级流程重建作业",
    })))
}

/// POST /api/jobs/{c}/{ns}/{n}/restore —— 从 savepoint 恢复
///
/// 规则（都是踩过的坑）：
/// - 不改写 `upgradeMode`：`stateless` 作业从 savepoint 恢复等于"有状态却不读状态"，
///   必须由用户显式改模式，而不是平台替他改；
/// - `path` 必须是绝对 URI 目录（`hdfs://.../sp-1/`），否则 operator 运行期才报错；
/// - 不传 path 时用 operator 记录的最近一次 savepoint，而不是"现场再打一个"。
pub async fn restore(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    j: JobTarget,
    // body 必填（可为 `{}`）：Option<Json<T>> 会在缺 Content-Type 时静默吞掉 path
    Json(body): Json<RestoreBody>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    let JobTarget { cluster, ns, name } = j;

    let path_in = body.path;
    gate(
        &st,
        &headers,
        "flinkops_restore",
        &ns,
        &name,
        json!({ "savepointPath": path_in }),
        true,
    )
    .await?;

    let c = st.cluster(&cluster).await?;
    let obj = c.get_raw(crd::KIND_DEPLOYMENT, &ns, &name).await?;
    let mode = crd::s(&obj, &["spec", "job", "upgradeMode"]).unwrap_or_default();
    let last_sp = crd::s(
        &obj,
        &[
            "status",
            "jobStatus",
            "savepointInfo",
            "lastSavepoint",
            "location",
        ],
    );

    let path = match path_in.as_deref() {
        Some(p) => p.trim().to_string(),
        None => last_sp.ok_or_else(|| {
            ApiError(Error::Conflict(format!(
                "{name} 没有记录到可用的 savepoint，请显式传 path"
            )))
        })?,
    };
    // Flink/operator 记录的 savepoint 目录天然不带尾斜杠（`…/savepoint-abc-123`），
    // 所以这里**归一化**而不是拒绝：补一个 `/` 再交给 operator。
    let path = normalize_savepoint_path(&path)?;

    if mode == "stateless" {
        return Err(ApiError(Error::BadRequest(format!(
            "{name} 的 upgradeMode=stateless，从 savepoint 恢复不会加载状态。\
             请先用 POST /api/jobs/{cluster}/{ns}/{name}/image 把 upgradeMode 改成 savepoint 或 last-state"
        ))));
    }

    // 对已调谐的作业，operator 只在"重新部署"时才读 `initialSavepointPath`；
    // 直接 patch 一个 running 的作业 = 什么都不发生（旧实现就是这种"假成功"）。
    // 正确顺序：先挂起 → 写路径 → 再启动，并等到 jobId 变化才算恢复成功。
    let job_id_before = crd::s(&obj, &["status", "jobStatus", "jobId"]);
    let already_suspended = crd::s(&obj, &["spec", "job", "state"])
        .map(|s| s.eq_ignore_ascii_case("suspended"))
        .unwrap_or(false);

    // 恢复会让作业先停机再重建：审批绑定的是"这个路径 + 这个作业"，
    // 挂起之后人再批一次没意义，所以闸门放在最前面。
    crate::approval::require(
        &st,
        &headers,
        &user,
        "job.restore",
        &format!("{ns}/{name}"),
        &json!({ "savepointPath": path_in, "resolved": path }),
        true,
    )
    .await
    .map_err(ApiError)?;

    let spec_before = obj.get("spec").cloned().unwrap_or(Value::Null);
    let mut phases: Vec<String> = Vec::new();

    // 恢复前的拓扑兼容性提示：并行度变了 + 不允许跳过状态 = operator 会直接失败在
    // "Cannot map savepoint state to the new job graph"。提前说清楚，别让人等 3 分钟。
    let parallelism_now = crd::i(&obj, &["spec", "job", "parallelism"]);
    let mut warnings: Vec<String> = Vec::new();
    if let Some(p) = parallelism_now {
        if p <= 0 {
            warnings.push("并行度 <= 0：恢复会失败，请先修正 spec.job.parallelism".into());
        }
    }
    if body.allow_non_restored_state {
        warnings.push(
            "allowNonRestoredState=true：savepoint 里存在但当前作业图没有的算子状态会被**丢弃**（累计值/去重集合会丢）"
                .into(),
        );
    }

    if !already_suspended {
        patch_cas(
            &c,
            crd::KIND_DEPLOYMENT,
            &ns,
            &name,
            json!({ "spec": { "job": { "state": "suspended" } } }),
        )
        .await?;
        phases.push("suspend".into());
        let ok = wait_lifecycle(&c, &ns, &name, "SUSPENDED", 90).await;
        if !ok {
            refresh_index(&st, &cluster, &ns, &name).await;
            return Err(ApiError(Error::Conflict(format!(
                "{name} 在 90s 内没有进入 SUSPENDED，恢复未执行（可能卡在调谐/升级中）。已完成阶段：{}",
                phases.join(" → ")
            ))));
        }
    }

    patch_cas(
        &c,
        crd::KIND_DEPLOYMENT,
        &ns,
        &name,
        json!({ "spec": { "job": {
            "initialSavepointPath": path,
            "allowNonRestoredState": body.allow_non_restored_state,
            "state": "running"
        } } }),
    )
    .await?;
    phases.push("start".into());

    // 等作业真的起来：jobId 变化才算"从指定 savepoint 重建"。
    let confirmed = wait_job_restarted(&c, &ns, &name, job_id_before.as_deref(), 180).await;
    refresh_index(&st, &cluster, &ns, &name).await;
    record_revision(
        &st,
        &cluster,
        &ns,
        &name,
        "restore",
        &user,
        if confirmed { "ok" } else { "error" },
        &spec_before,
        Some(&spec_after(
            &spec_before,
            &json!({ "spec": { "job": {
                "initialSavepointPath": path,
                "allowNonRestoredState": body.allow_non_restored_state,
                "state": "running"
            } } }),
        )),
    )
    .await;
    st.audit(
        &user,
        "job.restore",
        &name,
        &cluster,
        &ns,
        if confirmed { "ok" } else { "error" },
        Some(format!(
            "from={path} upgradeMode={mode} allowNonRestoredState={} phases={} confirmed={confirmed}",
            body.allow_non_restored_state,
            phases.join(" → ")
        )),
        None,
    );
    Ok(Json(json!({
        "ok": true,
        "from": path,
        "upgradeMode": mode,
        "allowNonRestoredState": body.allow_non_restored_state,
        "confirmed": confirmed,
        "phases": phases,
        "warnings": warnings,
        "note": if confirmed {
            "已从指定 savepoint 重建，并确认作业已运行"
        } else {
            "已提交恢复（挂起 → 写路径 → 启动），但 180s 内没观察到新 jobId，请到详情页确认状态"
        },
    })))
}

#[cfg(test)]
mod state_loss_tests {
    use super::*;
    use serde_json::json;

    fn job(mode: &str, sp_ts: Option<i64>) -> Value {
        let mut obj = json!({
            "spec": {
                "image": "repo/app:1",
                "job": { "jarURI": "s3://b/j.jar", "parallelism": 2, "upgradeMode": mode, "state": "running" }
            },
            "status": { "jobStatus": { "state": "RUNNING" } }
        });
        if let Some(ts) = sp_ts {
            obj["status"]["jobStatus"]["savepointInfo"] = json!({ "lastSavepoint": { "id": 3, "location": "s3://b/sp/3", "timeStamp": ts.to_string() } });
        }
        obj
    }

    fn hours_ago(h: f64) -> i64 {
        chrono::Utc::now().timestamp_millis() - (h * 3_600_000.0) as i64
    }

    #[test]
    fn stateless_job_has_nothing_to_lose() {
        assert!(state_loss_risk(&job("stateless", None), 24).is_none());
    }

    #[test]
    fn session_cluster_has_no_job_state() {
        let obj = json!({ "spec": { "image": "x:1", "mode": "native" } });
        assert!(state_loss_risk(&obj, 24).is_none());
    }

    #[test]
    fn no_savepoint_at_all_is_risky() {
        let reason = state_loss_risk(&job("savepoint", None), 24).expect("必须拦");
        assert!(reason.contains("savepoint"), "{reason}");
    }

    #[test]
    fn fresh_savepoint_lets_delete_through() {
        assert!(state_loss_risk(&job("savepoint", Some(hours_ago(0.5))), 24).is_none());
    }

    #[test]
    fn stale_savepoint_is_risky_with_age_in_message() {
        let reason =
            state_loss_risk(&job("last-state", Some(hours_ago(30.0))), 24).expect("必须拦");
        assert!(reason.contains("30.") || reason.contains("29."), "{reason}");
        assert!(reason.contains("小时前"), "{reason}");
    }

    /// 老 operator 可能写 `timestamp`（全小写）；不能因为没有 `timeStamp` 就判成"没快照"。
    #[test]
    fn lowercase_timestamp_field_is_understood() {
        let obj = json!({
            "spec": { "job": { "upgradeMode": "savepoint" } },
            "status": { "jobStatus": { "savepointInfo": {
                "lastSavepoint": { "id": 1, "timestamp": hours_ago(1.0).to_string() }
            } } }
        });
        assert!(state_loss_risk(&obj, 24).is_none());
    }

    /// 时间戳在未来（时钟漂移）→ 不能因为负数就判"很久以前"。
    #[test]
    fn future_savepoint_timestamp_is_fresh() {
        let future = hours_ago(-2.0);
        assert!(state_loss_risk(&job("savepoint", Some(future)), 24).is_none());
    }
}
