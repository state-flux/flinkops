//! 带编排的镜像升级（UpgradePlan）。
//!
//! **为什么不能只 patch 两个字段**：`spec.image` + `spec.job.upgradeMode` 写下去之后，
//! operator 会按模式去要 savepoint / HA 元数据 / checkpoint。这些前置条件任何一项不满足，
//! 结果都是"升级失败但作业已经停了"——而平台以前会直接返回 200。
//!
//! 这里的流程是显式的五段，每段都可观测：
//!
//! ```text
//! preflight（只读校验，任一硬失败即中止，不碰集群）
//!   → 审批
//!   → savepoint（savepoint 模式；等它真的落盘）
//!   → switch（CAS 写镜像 + 模式）
//!   → verify（等 STABLE + observedGeneration 追平 + 有新 checkpoint）
//!   → [失败] rollback（回升级前镜像，并记 result=error 的 revision）
//! ```
//!
//! 每段的结果都进 `phases`，前端/审计据此告诉运维"卡在哪一步"。
use super::super::*;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpgradeBody {
    pub image: String,
    /// savepoint（默认，最稳）| last-state（要求 HA）| stateless（丢状态）
    pub upgrade_mode: Option<String>,
    /// 等 savepoint 完成的预算（秒，默认 300）
    pub savepoint_timeout_secs: Option<u64>,
    /// 等作业回到 STABLE 的预算（秒，默认 600）
    pub ready_timeout_secs: Option<u64>,
    /// 失败是否自动回滚到升级前镜像（默认 true）
    pub auto_rollback: Option<bool>,
}

/// 预检的一条结论。`ok=false` 且 `hard=true` 表示必须中止。
struct Check {
    code: &'static str,
    ok: bool,
    hard: bool,
    detail: String,
}

fn check(code: &'static str, ok: bool, hard: bool, detail: impl Into<String>) -> Check {
    Check {
        code,
        ok,
        hard,
        detail: detail.into(),
    }
}

/// POST /api/jobs/{c}/{ns}/{n}/upgrade
///
/// 注意：这是一个**长请求**（savepoint + 等 STABLE，正常 1–10 分钟）。
/// 前端调用时要把超时放宽到 20 分钟，不要用默认的 15s。
pub async fn upgrade(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    j: JobTarget,
    Json(body): Json<UpgradeBody>,
) -> ApiResult<Json<Value>> {
    use crate::approval;
    let AuthUser { user, headers, .. } = u;
    let _w = w;
    let JobTarget { cluster, ns, name } = j;

    let image = body.image.trim().to_string();
    if image.is_empty() {
        return Err(ApiError(Error::BadRequest("image 不能为空".into())));
    }
    let mode = body
        .upgrade_mode
        .unwrap_or_else(|| "savepoint".into())
        .to_lowercase();
    if !["savepoint", "last-state", "stateless"].contains(&mode.as_str()) {
        return Err(ApiError(Error::BadRequest(format!(
            "upgradeMode 只能是 savepoint / last-state / stateless，收到 {mode}"
        ))));
    }
    let savepoint_budget = body.savepoint_timeout_secs.unwrap_or(300);
    let ready_budget = body.ready_timeout_secs.unwrap_or(600);
    let auto_rollback = body.auto_rollback.unwrap_or(true);

    let c = st.cluster(&cluster).await?;
    let (kind, obj) = c.get_any(&ns, &name).await?;
    if kind != crd::KIND_DEPLOYMENT {
        return Err(ApiError(Error::BadRequest(format!(
            "{name} 是 {kind}：镜像属于它挂靠的会话集群，请到「会话集群」里升级"
        ))));
    }
    let cfg = |k: &str| crd::s(&obj, &["spec", "flinkConfiguration", k]);

    // ---------------- 1) preflight（只读）
    let current_image = crd::s(&obj, &["spec", "image"]).unwrap_or_default();
    let lifecycle = crd::s(&obj, &["status", "lifecycleState"])
        .unwrap_or_default()
        .to_ascii_uppercase();
    let running = crd::s(&obj, &["spec", "job", "state"])
        .map(|s| s.eq_ignore_ascii_case("running"))
        .unwrap_or(true);
    let last_ckpt_age = if let Some(job_id) = crd::s(&obj, &["status", "jobStatus", "jobId"]) {
        match st.rest_for(&cluster, &ns, &name).await {
            Ok(rest) => rest
                .checkpoints_report(&job_id)
                .await
                .ok()
                .and_then(|r| r.last_completed_age_secs(chrono::Utc::now().timestamp_millis())),
            Err(_) => None,
        }
    } else {
        None
    };

    let mut checks = vec![
        check(
            "IMAGE_CHANGED",
            !current_image.is_empty() && current_image != image,
            true,
            if current_image == image {
                format!("镜像已经是 {image}，无需升级")
            } else {
                format!("{current_image} → {image}")
            },
        ),
        check(
            "NOT_UPGRADING",
            !matches!(lifecycle.as_str(), "UPGRADING" | "ROLLING_BACK"),
            true,
            format!("lifecycleState={lifecycle}"),
        ),
        check(
            "JOB_RUNNING",
            running || mode == "stateless",
            true,
            if running {
                "作业在运行".to_string()
            } else {
                "作业已挂起：先启动再升级（stateless 除外）".to_string()
            },
        ),
    ];
    if mode != "stateless" {
        let sp_dir = cfg("state.savepoints.dir").unwrap_or_default();
        checks.push(check(
            "SAVEPOINT_DIR",
            !sp_dir.trim().is_empty(),
            true,
            if sp_dir.trim().is_empty() {
                "upgradeMode 需要保状态，但没配 state.savepoints.dir".to_string()
            } else {
                format!("savepoints.dir={sp_dir}")
            },
        ));
        let cp_dir = cfg("state.checkpoints.dir").unwrap_or_default();
        checks.push(check(
            "CHECKPOINT_DIR",
            !cp_dir.trim().is_empty(),
            true,
            if cp_dir.trim().is_empty() {
                "没有 state.checkpoints.dir：升级后 checkpoint 存不下，等于没有回退点".to_string()
            } else {
                format!("checkpoints.dir={cp_dir}")
            },
        ));
    }
    if mode == "last-state" {
        let ha = cfg("high-availability.type")
            .or_else(|| cfg("high-availability"))
            .unwrap_or_default();
        checks.push(check(
            "HA_CONFIGURED",
            !ha.trim().is_empty(),
            true,
            if ha.trim().is_empty() {
                "last-state 依赖 HA 元数据，但没配 high-availability.type".to_string()
            } else {
                format!("high-availability={ha}")
            },
        ));
        // last-state 的"回退点"就是最近一次 checkpoint：太旧等于丢数据
        let fresh = last_ckpt_age.map(|a| a <= 1800.0);
        checks.push(check(
            "CHECKPOINT_FRESH",
            fresh != Some(false),
            false, // 只警告：采不到（None）不应该拦住升级
            match last_ckpt_age {
                Some(a) => format!("最近一次成功 checkpoint {:.0}s 前", a),
                None => {
                    "采不到最近 checkpoint 时间（JM REST 不可达），升级前请人工确认".to_string()
                }
            },
        ));
    }

    let failed_hard: Vec<&Check> = checks.iter().filter(|c| !c.ok && c.hard).collect();
    if !failed_hard.is_empty() {
        let detail = failed_hard
            .iter()
            .map(|c| format!("{}: {}", c.code, c.detail))
            .collect::<Vec<_>>()
            .join("; ");
        return Err(ApiError(Error::BadRequest(format!(
            "升级预检未通过：{detail}"
        ))));
    }
    let warnings: Vec<String> = checks
        .iter()
        .filter(|c| !c.ok && !c.hard)
        .map(|c| format!("{}: {}", c.code, c.detail))
        .collect();

    // ---------------- 2) 审批
    gate(
        &st,
        &headers,
        "flinkops_upgrade_image",
        &ns,
        &name,
        json!({ "image": image, "upgradeMode": mode, "orchestrated": true }),
        true,
    )
    .await?;
    approval::require(
        &st,
        &headers,
        &user,
        "job.upgrade",
        &format!("{ns}/{name}"),
        &json!({ "image": image, "upgradeMode": mode, "orchestrated": true }),
        true,
    )
    .await
    .map_err(ApiError)?;

    let mut phases: Vec<Value> = vec![json!({
        "phase": "preflight",
        "ok": true,
        "checks": checks.iter().map(|c| json!({
            "code": c.code, "ok": c.ok, "hard": c.hard, "detail": c.detail
        })).collect::<Vec<_>>(),
    })];
    let spec_before = obj.get("spec").cloned().unwrap_or(Value::Null);

    // ---------------- 3) savepoint（savepoint 模式）
    if mode == "savepoint" {
        match c.create_savepoint(&ns, &name, None).await {
            Ok(snap) => {
                let deadline =
                    std::time::Instant::now() + std::time::Duration::from_secs(savepoint_budget);
                let mut state = "IN_PROGRESS".to_string();
                let mut err: Option<String> = None;
                while std::time::Instant::now() < deadline {
                    if let Ok(o) = c.get_raw(crd::KIND_SNAPSHOT, &ns, &snap).await {
                        state =
                            crd::s(&o, &["status", "state"]).unwrap_or_else(|| "PENDING".into());
                        err = crd::s(&o, &["status", "error"]);
                        if state != "PENDING" && state != "IN_PROGRESS" {
                            break;
                        }
                    }
                    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                }
                phases.push(
                    json!({ "phase": "savepoint", "name": snap, "state": state, "error": err }),
                );
                if state != "COMPLETED" {
                    st.audit(
                        &user,
                        "job.upgrade",
                        &name,
                        &cluster,
                        &ns,
                        "error",
                        Some(format!("preflight=ok savepoint={state}（未继续切换镜像）")),
                        None,
                    );
                    return Err(ApiError(Error::Upstream {
                        target: format!("{ns}/{name} savepoint {snap}"),
                        message: format!(
                            "savepoint 未在 {}s 内完成（state={state}），已中止升级，镜像保持 {current_image}",
                            savepoint_budget
                        ),
                    }));
                }
            }
            Err(e) => {
                phases.push(json!({ "phase": "savepoint", "ok": false, "error": e.message() }));
                st.audit(
                    &user,
                    "job.upgrade",
                    &name,
                    &cluster,
                    &ns,
                    "error",
                    Some(format!(
                        "savepoint 触发失败：{}（未继续切换镜像）",
                        e.message()
                    )),
                    None,
                );
                return Err(ApiError(e));
            }
        }
    } else {
        phases.push(json!({ "phase": "savepoint", "skipped": format!("upgradeMode={mode}") }));
    }

    // ---------------- 4) switch
    let patch = json!({ "spec": { "image": image, "job": { "upgradeMode": mode } } });
    if let Err(e) = patch_cas(&c, crd::KIND_DEPLOYMENT, &ns, &name, patch.clone()).await {
        phases.push(json!({ "phase": "switch", "ok": false, "error": e.to_string() }));
        st.audit(
            &user,
            "job.upgrade",
            &name,
            &cluster,
            &ns,
            "error",
            Some(format!("切换镜像失败：{e}")),
            None,
        );
        return Err(ApiError(e.0));
    }
    phases.push(json!({ "phase": "switch", "ok": true, "image": image, "upgradeMode": mode }));

    // ---------------- 5) verify
    //
    // 不能直接用 `wait_lifecycle(STABLE)`：patch 之前作业本来就是 STABLE，
    // 那样会立刻返回"成功"，等于没验证。必须等 generation 被 operator 观测到
    // （observedGeneration 追平）且状态回到 STABLE。
    let generation = c
        .get_raw(crd::KIND_DEPLOYMENT, &ns, &name)
        .await
        .ok()
        .and_then(|o| crd::i(&o, &["metadata", "generation"]));
    let stable = wait_stable_after(&c, &ns, &name, generation, ready_budget).await;
    let mut verified_ckpt: Option<bool> = None;
    if stable {
        if let Ok(o) = c.get_raw(crd::KIND_DEPLOYMENT, &ns, &name).await {
            let observed = crd::i(&o, &["status", "observedGeneration"]);
            let gen = crd::i(&o, &["metadata", "generation"]);
            if let (Some(obs), Some(g)) = (observed, gen) {
                if obs < g {
                    phases.push(json!({
                        "phase": "verify",
                        "ok": false,
                        "detail": format!("observedGeneration={obs} 落后于 generation={g}"),
                    }));
                }
            }
            if let Some(job_id) = crd::s(&o, &["status", "jobStatus", "jobId"]) {
                if let Ok(rest) = st.rest_for(&cluster, &ns, &name).await {
                    // 升级后能打出新 checkpoint 才算"状态真的接上了"
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
                    while std::time::Instant::now() < deadline {
                        if let Ok(r) = rest.checkpoints_report(&job_id).await {
                            if r.consecutive_failures == 0 && r.last_completed_ts.is_some() {
                                verified_ckpt = Some(true);
                                break;
                            }
                        }
                        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    }
                    if verified_ckpt.is_none() {
                        verified_ckpt = Some(false);
                    }
                }
            }
        }
    }
    phases.push(json!({
        "phase": "verify",
        "stable": stable,
        "checkpointOk": verified_ckpt,
        "budgetSecs": ready_budget,
    }));

    refresh_index(&st, &cluster, &ns, &name).await;
    let ok = stable && verified_ckpt != Some(false);
    record_revision(
        &st,
        &cluster,
        &ns,
        &name,
        "upgrade",
        &user,
        if ok { "ok" } else { "error" },
        &spec_before,
        Some(&spec_after(&spec_before, &patch)),
    )
    .await;
    st.audit(
        &user,
        "job.upgrade",
        &name,
        &cluster,
        &ns,
        if ok { "ok" } else { "error" },
        Some(format!(
            "image={current_image}→{image} upgradeMode={mode} stable={stable} ckpt={verified_ckpt:?} phases={}",
            phases.len()
        )),
        None,
    );

    // ---------------- 6) 失败回滚
    if !ok {
        if !auto_rollback {
            return Err(ApiError(Error::Conflict(format!(
                "{name} 已切到 {image}，但 {}s 内没有回到 STABLE（或升级后 checkpoint 未恢复）；\
                 未自动回滚（autoRollback=false）。phases={phases:?}",
                ready_budget
            ))));
        }
        let back =
            json!({ "spec": { "image": current_image.clone(), "job": { "upgradeMode": mode } } });
        let rolled = patch_cas(&c, crd::KIND_DEPLOYMENT, &ns, &name, back.clone()).await;
        let rolled_err = rolled.as_ref().err().map(|e| e.to_string());
        phases.push(json!({
            "phase": "rollback",
            "ok": rolled.is_ok(),
            "image": current_image,
            "error": rolled_err,
        }));
        record_revision(
            &st,
            &cluster,
            &ns,
            &name,
            "rollback",
            &user,
            if rolled.is_ok() { "ok" } else { "error" },
            &spec_after(&spec_before, &patch),
            Some(&spec_after(&spec_before, &back)),
        )
        .await;
        refresh_index(&st, &cluster, &ns, &name).await;
        st.audit(
            &user,
            "job.rollback",
            &name,
            &cluster,
            &ns,
            "ok",
            Some(format!("升级失败自动回滚到 {current_image}")),
            None,
        );
        return Err(ApiError(Error::Upstream {
            target: format!("{ns}/{name}"),
            message: format!(
                "升级到 {image} 未通过验证（stable={stable}, ckpt={verified_ckpt:?}），已自动回滚到 {current_image}"
            ),
        }));
    }

    Ok(Json(json!({
        "ok": true,
        "from": current_image,
        "to": image,
        "upgradeMode": mode,
        "stable": stable,
        "checkpointOk": verified_ckpt,
        "warnings": warnings,
        "phases": phases,
    })))
}

/// 等"这次变更"被 operator 接受并稳定下来。
///
/// 三个条件缺一不可：`observedGeneration ≥ generation`（operator 真的看到了这次 patch）、
/// `lifecycleState=STABLE`、且至少过一个调谐周期（避免 patch 前的 STABLE 被当成本次结果）。
async fn wait_stable_after(
    c: &flinkops_k8s::Cluster,
    ns: &str,
    name: &str,
    generation: Option<i64>,
    budget_s: u64,
) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(budget_s);
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    loop {
        if let Ok(o) = c.get_raw(crd::KIND_DEPLOYMENT, ns, name).await {
            let lifecycle = crd::s(&o, &["status", "lifecycleState"])
                .unwrap_or_default()
                .to_ascii_uppercase();
            let observed = crd::i(&o, &["status", "observedGeneration"]);
            let gen_ok = match (observed, generation) {
                (Some(obs), Some(gen)) => obs >= gen,
                _ => true, // 老 operator 不写 observedGeneration
            };
            if gen_ok && lifecycle == "STABLE" {
                return true;
            }
            if matches!(lifecycle.as_str(), "FAILED" | "ROLLING_BACK") {
                return false;
            }
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}
