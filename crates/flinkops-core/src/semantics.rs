//! 语义体检：把一份 spec 翻译成**运维能听懂的话**——
//! "这个作业是 exactly-once 吗？机器挂了会丢多少数据？重启要多久？"
//!
//! 这类问题现在只能靠人读 `flinkConfiguration` 反推，而配置项散落在
//! checkpoint / HA / restart-strategy / state backend 四组键里，任何一组漏了
//! 语义就悄悄退化（例如：以为 exactly-once，实际没开 checkpoint）。
//!
//! 这里不做判断"对不对"，只做**如实描述 + 指出缺口**：
//! 平台无权替业务决定要不要 exactly-once，但必须让人看见自己选的是什么。
use flinkops_types::SemanticsSummary;
use serde_json::Value;

use crate::parse_duration_secs;

fn cfg(spec: &Value, key: &str) -> Option<String> {
    spec.pointer(&format!("/flinkConfiguration/{key}"))
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// 体检一份 spec。纯函数，不碰集群。
pub fn summarize(spec: &Value) -> SemanticsSummary {
    let is_session = spec.get("job").is_none();
    let interval =
        cfg(spec, "execution.checkpointing.interval").and_then(|v| parse_duration_secs(&v));
    let timeout =
        cfg(spec, "execution.checkpointing.timeout").and_then(|v| parse_duration_secs(&v));
    let mode_raw =
        cfg(spec, "execution.checkpointing.mode").unwrap_or_else(|| "EXACTLY_ONCE".into());
    let mode = mode_raw.to_ascii_uppercase();
    let ckpt_dir = cfg(spec, "state.checkpoints.dir");
    let sp_dir = cfg(spec, "state.savepoints.dir");
    let backend = cfg(spec, "state.backend").or_else(|| cfg(spec, "state.backend.type"));
    let ha = cfg(spec, "high-availability.type").or_else(|| cfg(spec, "high-availability"));
    let restart = cfg(spec, "restart-strategy").or_else(|| cfg(spec, "restart-strategy.type"));
    let upgrade_mode = spec
        .pointer("/job/upgradeMode")
        .and_then(|v| v.as_str())
        .unwrap_or("stateless")
        .to_string();

    // 一次 checkpoint 完成前崩溃 → 丢 interval 窗口内（对齐期间可能到 2×）
    let max_rpo_secs = interval.map(|i| i * 2.0);

    let mut gaps: Vec<String> = Vec::new();
    if is_session {
        // 会话集群本身没有作业语义，语义属于挂上来的 FlinkSessionJob
        return SemanticsSummary {
            checkpointing: "n/a（会话集群）".into(),
            checkpoint_interval_secs: interval,
            max_rpo_secs: None,
            upgrade_mode,
            restore_point: "会话作业各自决定".into(),
            notes: vec!["会话集群不跑具体作业：语义取决于挂上来的 FlinkSessionJob".into()],
            gaps,
        };
    }

    let (checkpointing, restore_point) = match (&interval, &ckpt_dir) {
        (Some(_), Some(_)) => (
            if mode == "AT_LEAST_ONCE" {
                "AT_LEAST_ONCE（至少一次）".to_string()
            } else {
                "EXACTLY_ONCE（端到端仍取决于 sink）".to_string()
            },
            "最近一次成功 checkpoint / savepoint".to_string(),
        ),
        (Some(_), None) => (
            "已开启但无 checkpoint 目录（运行期会失败）".to_string(),
            "实际上没有可用恢复点".to_string(),
        ),
        (None, _) => (
            "未开启（无 checkpoint）".to_string(),
            "只有 savepoint（若有）".to_string(),
        ),
    };

    if interval.is_none() {
        gaps.push(
            "没有 execution.checkpointing.interval：故障恢复只能空状态重放，RPO = 全量数据".into(),
        );
    }
    if interval.is_some() && ckpt_dir.is_none() {
        gaps.push("开了 checkpoint 却没配 state.checkpoints.dir：checkpoint 会一直失败".into());
    }
    if mode == "AT_LEAST_ONCE" {
        gaps.push(
            "checkpointing.mode=AT_LEAST_ONCE：下游 sink 必须幂等，否则故障后会重复写入".into(),
        );
    }
    if let (Some(to), Some(iv)) = (timeout, interval) {
        if to >= iv {
            gaps.push(format!(
                "timeout（{to:.0}s）≥ interval（{iv:.0}s）：checkpoint 会不断堆积，实际成功率很低"
            ));
        }
    }
    if sp_dir.is_none() && upgrade_mode != "stateless" {
        gaps.push(format!(
            "upgradeMode={upgrade_mode} 但没有 state.savepoints.dir：升级/迁移前存不下状态点"
        ));
    }
    if backend.is_none() {
        gaps.push(
            "没配 state.backend（默认 HashMapStateBackend）：状态随并行度线性占堆，大状态建议 rocksdb".into(),
        );
    }
    if upgrade_mode == "last-state" && ha.is_none() {
        gaps.push(
            "upgradeMode=last-state 但没有 high-availability.type：语义会退回最近 checkpoint"
                .into(),
        );
    }
    if restart
        .as_deref()
        .map(|r| r.eq_ignore_ascii_case("none"))
        .unwrap_or(false)
    {
        gaps.push("restart-strategy=none：一次 TM 故障就彻底停住（MTTR = 人工介入时间）".into());
    }
    if let Some(iv) = interval {
        if iv > 300.0 {
            gaps.push(format!(
                "checkpoint 间隔 {iv:.0}s 偏大：RPO 最坏约 {:.0} 分钟",
                iv * 2.0 / 60.0
            ));
        }
    }

    let mut notes = vec![format!(
        "恢复点：{}；升级语义：{upgrade_mode}",
        restore_point
    )];
    if max_rpo_secs.is_some() {
        notes.push(format!(
            "最坏丢数据约 {:.0}s（一个 checkpoint 窗口的量，对齐慢时可能是两倍）",
            max_rpo_secs.unwrap_or_default()
        ));
    }

    SemanticsSummary {
        checkpointing,
        checkpoint_interval_secs: interval,
        max_rpo_secs,
        upgrade_mode,
        restore_point,
        notes,
        gaps,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec(cfgs: Value) -> Value {
        json!({ "flinkConfiguration": cfgs, "job": { "jarURI": "s3://j", "parallelism": 2 } })
    }

    #[test]
    fn healthy_exactly_once_job_has_no_gaps() {
        let s = summarize(&spec(json!({
            "execution.checkpointing.interval": "60s",
            "execution.checkpointing.timeout": "30s",
            "execution.checkpointing.mode": "EXACTLY_ONCE",
            "state.checkpoints.dir": "s3://b/cp",
            "state.savepoints.dir": "s3://b/sp",
            "state.backend": "rocksdb",
            "restart-strategy": "fixed-delay"
        })));
        assert!(s.gaps.is_empty(), "{:?}", s.gaps);
        assert!(s.checkpointing.contains("EXACTLY_ONCE"));
        assert_eq!(s.checkpoint_interval_secs, Some(60.0));
        assert_eq!(s.max_rpo_secs, Some(120.0));
    }

    /// 最常见的自欺：以为开了 checkpoint，其实没配目录。
    #[test]
    fn checkpoint_without_dir_is_reported() {
        let s = summarize(&spec(json!({
            "execution.checkpointing.interval": "30s",
            "state.savepoints.dir": "s3://b/sp",
            "state.backend": "rocksdb"
        })));
        assert!(
            s.gaps
                .iter()
                .any(|g| g.contains("check.checkpoints.dir") || g.contains("checkpoints.dir")),
            "{:?}",
            s.gaps
        );
        assert!(
            s.checkpointing.contains("无 checkpoint 目录"),
            "{}",
            s.checkpointing
        );
    }

    #[test]
    fn no_checkpoint_means_full_replay() {
        let s = summarize(&spec(json!({ "state.backend": "rocksdb" })));
        assert!(s.gaps.iter().any(|g| g.contains("RPO")), "{:?}", s.gaps);
        assert_eq!(s.max_rpo_secs, None);
    }

    #[test]
    fn at_least_once_warns_about_idempotency() {
        let s = summarize(&spec(json!({
            "execution.checkpointing.interval": "60s",
            "execution.checkpointing.mode": "AT_LEAST_ONCE",
            "state.checkpoints.dir": "s3://b/cp",
            "state.backend": "rocksdb",
            "restart-strategy": "fixed-delay"
        })));
        assert!(s.gaps.iter().any(|g| g.contains("幂等")), "{:?}", s.gaps);
    }

    #[test]
    fn timeout_ge_interval_and_none_restart_are_flagged() {
        let s = summarize(&spec(json!({
            "execution.checkpointing.interval": "60s",
            "execution.checkpointing.timeout": "5min",
            "state.checkpoints.dir": "s3://b/cp",
            "state.backend": "rocksdb",
            "restart-strategy": "none"
        })));
        assert!(s.gaps.iter().any(|g| g.contains("堆积")), "{:?}", s.gaps);
        assert!(
            s.gaps.iter().any(|g| g.contains("restart-strategy=none")),
            "{:?}",
            s.gaps
        );
    }

    #[test]
    fn session_cluster_is_not_graded() {
        let s = summarize(&json!({ "mode": "native", "flinkConfiguration": {} }));
        assert!(s.checkpointing.contains("会话集群"));
        assert!(s.gaps.is_empty());
    }

    #[test]
    fn last_state_without_ha_is_flagged() {
        let s = summarize(&json!({
            "flinkConfiguration": {
                "execution.checkpointing.interval": "60s",
                "state.checkpoints.dir": "s3://b/cp",
                "state.savepoints.dir": "s3://b/sp",
                "state.backend": "rocksdb"
            },
            "job": { "jarURI": "s3://j", "upgradeMode": "last-state" }
        }));
        assert!(
            s.gaps.iter().any(|g| g.contains("high-availability")),
            "{:?}",
            s.gaps
        );
    }

    #[test]
    fn big_interval_is_reported_as_rpo_risk() {
        let s = summarize(&spec(json!({
            "execution.checkpointing.interval": "10min",
            "state.checkpoints.dir": "s3://b/cp",
            "state.backend": "rocksdb"
        })));
        assert!(s.gaps.iter().any(|g| g.contains("RPO")), "{:?}", s.gaps);
    }
}
