//! 缩放决策：**能不能原地改并行度**（不重启作业）。
//!
//! 这层的价值在于"先说清楚为什么不能"，否则用户点了扩容、作业静默重启一次，
//! 事后只会看到 jobId 变了、checkpoint 掉了一次——没人知道是因为调度器不是 adaptive。
//!
//! ## 上游条件（逐条对着 operator 源码核过）
//!
//! `NativeFlinkService.supportsInPlaceScaling`：
//! 1. `spec.job` 存在（会话作业没有）；
//! 2. `kubernetes.operator.job.upgrade.inplace-scaling.enabled`（**默认 true**）；
//! 3. Flink 版本 **≥ 1.18**（`FlinkVersion.v1_18`）；
//! 4. `jobmanager.scheduler = adaptive`（只有自适应调度器支持 Rescale API）；
//! 5. 作业不在终态、也不在 `RECONCILING`。
//!
//! 另外我们额外加一条约束：**只有"只改并行度"才能原地做**。
//! 改 `taskManager.replicas` 会动 Pod 数量，那本来就是一次重新部署，冒充原地会误导人。
/// 原地扩缩的判定结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InplaceDecision {
    pub in_place: bool,
    /// 不能原地时的原因（面向用户，逐条可读）
    pub reasons: Vec<String>,
}

impl InplaceDecision {
    fn no(reason: impl Into<String>) -> Self {
        Self {
            in_place: false,
            reasons: vec![reason.into()],
        }
    }
}

/// 把 `v1_18` / `1.18` / `v1_19-SNAPSHOT` 解析成 `(major, minor)`。
fn flink_parts(v: &str) -> Option<(u32, u32)> {
    let cleaned = v.trim().trim_start_matches('v').replace('_', ".");
    let mut it = cleaned.split('.');
    let major = it.next()?.parse::<u32>().ok()?;
    let minor = it
        .next()
        .map(|m| {
            m.chars()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
        })
        .and_then(|m| m.parse::<u32>().ok())
        .unwrap_or(0);
    Some((major, minor))
}

/// 判定是否可原地扩缩。
///
/// 参数都来自 CRD，调用方不需要理解规则：
/// - `flink_version`：`spec.flinkVersion`（`v1_18`）
/// - `scheduler`：`flinkConfiguration["jobmanager.scheduler"]`
/// - `inplace_flag`：`flinkConfiguration["kubernetes.operator.job.upgrade.inplace-scaling.enabled"]`
/// - `state`：`status.jobStatus.state`
/// - `touches_tm_replicas`：本次变更是否包含 `taskManager.replicas`
pub fn can_scale_in_place(
    flink_version: Option<&str>,
    scheduler: Option<&str>,
    inplace_flag: Option<&str>,
    state: &str,
    touches_tm_replicas: bool,
) -> InplaceDecision {
    if touches_tm_replicas {
        return InplaceDecision::no(
            "本次变更包含 taskManager.replicas：会改变 Pod 数量，属于重新部署，不是原地扩缩",
        );
    }
    if inplace_flag.map(|v| v.eq_ignore_ascii_case("false")) == Some(true) {
        return InplaceDecision::no(
            "flinkConfiguration 里显式关闭了 kubernetes.operator.job.upgrade.inplace-scaling.enabled",
        );
    }
    let Some(ver) = flink_version.and_then(flink_parts) else {
        return InplaceDecision::no(
            "读不到 spec.flinkVersion，无法判断版本是否支持原地扩缩（需 ≥1.18）",
        );
    };
    if ver < (1, 18) {
        return InplaceDecision::no(format!(
            "Flink {}.{} 不支持原地扩缩（需 ≥1.18），会走重新部署",
            ver.0, ver.1
        ));
    }
    match scheduler {
        Some(s) if s.eq_ignore_ascii_case("adaptive") => {}
        Some(s) => {
            return InplaceDecision::no(format!(
                "jobmanager.scheduler={s}：只有 adaptive 调度器支持原地扩缩（Rescale API）"
            ))
        }
        None => {
            return InplaceDecision::no(
                "flinkConfiguration 未设 jobmanager.scheduler=adaptive：默认调度器不支持原地扩缩",
            )
        }
    }
    let up = state.to_ascii_uppercase();
    if ["FAILED", "CANCELLED", "CANCELED", "FINISHED", "SUSPENDED"].contains(&up.as_str()) {
        return InplaceDecision::no(format!(
            "作业当前 {state}（终态/已挂起）：原地扩缩只对运行中的作业有效"
        ));
    }
    if up == "RECONCILING" {
        return InplaceDecision::no("作业正在 RECONCILING：等这一次调谐结束后再缩放");
    }
    InplaceDecision {
        in_place: true,
        reasons: vec![format!(
            "Flink {}.{} + adaptive 调度器 + 只改并行度 → 原地扩缩，不重启作业",
            ver.0, ver.1
        )],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_and_new_enough_is_in_place() {
        let d = can_scale_in_place(Some("v1_19"), Some("adaptive"), None, "RUNNING", false);
        assert!(d.in_place, "{:?}", d.reasons);
    }

    #[test]
    fn default_scheduler_cannot() {
        let d = can_scale_in_place(Some("v1_19"), None, None, "RUNNING", false);
        assert!(!d.in_place);
        assert!(d.reasons[0].contains("adaptive"));
    }

    #[test]
    fn old_flink_cannot() {
        let d = can_scale_in_place(Some("v1_17"), Some("adaptive"), None, "RUNNING", false);
        assert!(!d.in_place);
        assert!(d.reasons[0].contains("1.17"));
    }

    /// 1.18 是门槛版本，必须放行（边界值）。
    #[test]
    fn version_boundary_1_18_is_allowed() {
        assert!(
            can_scale_in_place(Some("v1_18"), Some("adaptive"), None, "RUNNING", false).in_place
        );
        assert!(
            !can_scale_in_place(Some("v1_17"), Some("adaptive"), None, "RUNNING", false).in_place
        );
    }

    #[test]
    fn explicit_flag_off_wins() {
        let d = can_scale_in_place(
            Some("v1_19"),
            Some("adaptive"),
            Some("false"),
            "RUNNING",
            false,
        );
        assert!(!d.in_place);
        assert!(d.reasons[0].contains("inplace-scaling"));
    }

    #[test]
    fn tm_replica_change_is_never_in_place() {
        let d = can_scale_in_place(Some("v1_19"), Some("adaptive"), None, "RUNNING", true);
        assert!(!d.in_place);
        assert!(d.reasons[0].contains("taskManager.replicas"));
    }

    #[test]
    fn terminal_and_reconciling_states_are_rejected() {
        for s in ["FAILED", "SUSPENDED", "RECONCILING", "CANCELLED"] {
            let d = can_scale_in_place(Some("v1_19"), Some("adaptive"), None, s, false);
            assert!(!d.in_place, "{s} 不该允许原地扩缩");
        }
    }

    #[test]
    fn version_parsing_handles_operator_and_snapshot_forms() {
        assert_eq!(flink_parts("v1_18"), Some((1, 18)));
        assert_eq!(flink_parts("1.19"), Some((1, 19)));
        assert_eq!(flink_parts("v2_0-SNAPSHOT"), Some((2, 0)));
        assert_eq!(flink_parts("garbage"), None);
    }
}
