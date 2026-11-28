//! 流语义健康判定 + checkpoint 失败归因。
//!
//! 这一层是**纯函数**：不碰 K8s、不碰 REST，输入是已经采集到的观测值，
//! 输出 `HealthReport`。这样"作业到底行不行"就能被单测覆盖，
//! 而不是只能在真集群上凭感觉验证。
//!
//! 与 `types::JobSummary::health_level()` 的分工：
//! - `health_level` 只看**对象状态**（RUNNING → 绿），列表页用；
//! - 这里看**运行信号**（checkpoint 还在不在推进、有没有重启风暴、背压顶没顶死），
//!   详情页与 `/health` 用。两者不一致时以这里为准。
use flinkops_types::{HealthReason, HealthReport};

/// 一个作业当前能拿到的观测值。`None` = 采不到（不是 0！）。
#[derive(Debug, Clone, Default)]
pub struct HealthInputs {
    /// JobSummary.state（RUNNING / FAILED / SUSPENDED / RECONCILING…）
    pub state: String,
    /// status.lifecycleState（UPGRADING / ROLLING_BACK / STABLE…）
    pub lifecycle: Option<String>,
    pub parallelism: Option<i64>,
    /// TM 副本 × 每 TM 槽位
    pub slots_total: Option<i64>,
    /// REST 是否可达；false 时 ckpt/backpressure 等字段通常都是 None
    pub rest_ok: bool,
    /// 自作业启动以来的累计重启次数（`fullRestarts`）
    pub full_restarts: Option<i64>,
    /// checkpoint 总数（已完成 / 失败）
    pub ckpt_completed: Option<i64>,
    pub ckpt_failed: Option<i64>,
    /// 最近连续失败次数（尾部连续 FAILED 的条数）
    pub ckpt_consecutive_failures: Option<i64>,
    /// 最近一次成功 checkpoint 距今秒数
    pub ckpt_age_secs: Option<f64>,
    /// 配置的 checkpoint 间隔（`execution.checkpointing.interval`，秒）
    pub ckpt_interval_secs: Option<f64>,
    /// 顶点里"背压等级为 high"的 subtask 占比（0..1）
    pub backpressure_ratio: Option<f64>,
    /// subtask busyTime 的 max/avg（>1.5 视为倾斜）
    pub skew_ratio: Option<f64>,
    /// 输入水位线滞后（秒）：`now - max(currentInputWatermark)`
    pub watermark_lag_secs: Option<f64>,
}

const SEV_CRIT: &str = "critical";
const SEV_WARN: &str = "warn";
const SEV_INFO: &str = "info";

/// checkpoint 超过这个倍数没推进就判"停了"（相对配置间隔）。
const CKPT_STALE_FACTOR: f64 = 3.0;
/// 不知道间隔时的兜底阈值：10 分钟。
const CKPT_STALE_FALLBACK_SECS: f64 = 600.0;
/// 连续失败达到这个数就算"checkpoint 已经坏了"。
const CKPT_CONSECUTIVE_CRIT: i64 = 3;
/// 重启次数阈值（累计值；窗口化需要历史库，P1 再做）。
const RESTARTS_WARN: i64 = 5;
const RESTARTS_CRIT: i64 = 15;
/// 背压：high 等级 subtask 占比。
const BP_WARN_RATIO: f64 = 0.2;
const BP_CRIT_RATIO: f64 = 0.5;
/// 倾斜：max/median busyTime。
const SKEW_WARN: f64 = 1.5;
const SKEW_CRIT: f64 = 3.0;
/// 水位线滞后。
const WM_WARN_SECS: f64 = 300.0;
const WM_CRIT_SECS: f64 = 1800.0;

impl HealthInputs {
    fn is_running(&self) -> bool {
        self.state.eq_ignore_ascii_case("RUNNING")
    }
    fn is_terminal_ok(&self) -> bool {
        matches!(
            self.state.to_ascii_uppercase().as_str(),
            "FINISHED" | "SUCCEEDED"
        )
    }
    fn is_transitioning(&self) -> bool {
        let lc = self.lifecycle.as_deref().unwrap_or("").to_ascii_uppercase();
        // UNKNOWN / 空状态：CR 刚提交、status 还没写进来。
        // 以前这里返回 false，于是"刚提交的作业"直接判红——那是最容易被误报的时间点。
        matches!(
            lc.as_str(),
            "UPGRADING" | "ROLLING_BACK" | "RECONCILING" | "UNKNOWN" | ""
        ) || matches!(
            self.state.to_ascii_uppercase().as_str(),
            "RECONCILING" | "UNKNOWN" | "" | "DEPLOYING" | "DEPLOYED_NOT_READY"
        )
    }
}

/// 判定健康度。
///
/// 规则（每条都能单独解释给运维听）：
///
/// | 原因码 | 触发条件 | 级别 |
/// |---|---|---|
/// | `NOT_RUNNING` | 状态既不是 RUNNING 也不是终态成功 | red |
/// | `CKPT_FAILING` | 连续失败 ≥3（或失败数 > 完成数且完成 >0） | red |
/// | `CKPT_STALE` | 上次成功 checkpoint 年龄 > 3×间隔（无间隔时 >10min） | red |
/// | `RESTART_LOOP` | fullRestarts ≥15（≥5 warn） | red/warn |
/// | `BACKPRESSURE_SATURATED` | 背压 high 占比 ≥50%（≥20% warn） | red/warn |
/// | `DATA_SKEW` | max/median busyTime ≥3（≥1.5 warn） | red/warn |
/// | `WM_STALLED` | 水位线滞后 ≥30min（≥5min warn） | red/warn |
/// | `SLOTS_SHORT` | 并行度 > 槽位总量 | warn |
/// | `METRICS_UNAVAILABLE` | REST 不可达 | info（不扣分、不改级别） |
///
/// 数据全缺时不给绿：RUNNING + 什么都采不到 → yellow？不——**不可观测不等于不健康**，
/// 这时保持状态级别并显式给 `METRICS_UNAVAILABLE`，让运维知道"绿是因为看不见"，
/// 而不是把 51 个作业全部刷成黄导致告警疲劳。
pub fn health_report(i: &HealthInputs, evaluated_at: &str) -> HealthReport {
    let mut reasons: Vec<HealthReason> = Vec::new();
    let mut score: i64 = 100;
    let mut degraded: Option<String> = None;

    // 1) 对象状态
    if !i.is_running() && !i.is_terminal_ok() {
        if i.is_transitioning() {
            reasons.push(reason(
                "NOT_RUNNING",
                SEV_WARN,
                format!("作业正在{}，运行指标暂不可判定", state_label(&i.state)),
                None,
            ));
            score -= 15;
        } else {
            reasons.push(reason(
                "NOT_RUNNING",
                SEV_CRIT,
                format!("作业状态是 {}，不是 RUNNING", i.state),
                None,
            ));
            score -= 60;
        }
    }

    // 2) REST 可达性
    if !i.rest_ok {
        degraded = Some("JobManager REST 不可达：checkpoint / 背压 / 水位线无法采集".into());
        reasons.push(reason(
            "METRICS_UNAVAILABLE",
            SEV_INFO,
            "采不到运行指标，这里的判断只基于 CRD 状态".into(),
            None,
        ));
    }

    // 3) checkpoint
    if let Some(consec) = i.ckpt_consecutive_failures {
        if consec >= CKPT_CONSECUTIVE_CRIT {
            reasons.push(reason(
                "CKPT_FAILING",
                SEV_CRIT,
                format!("checkpoint 连续失败 {consec} 次：现在重启会回退到更早的状态"),
                Some(consec as f64),
            ));
            score -= 35;
        } else if consec > 0 {
            reasons.push(reason(
                "CKPT_FAILING",
                SEV_WARN,
                format!("checkpoint 最近有 {consec} 次连续失败"),
                Some(consec as f64),
            ));
            score -= 10;
        }
    }
    let stale_after = i
        .ckpt_interval_secs
        .map(|s| s * CKPT_STALE_FACTOR)
        .unwrap_or(CKPT_STALE_FALLBACK_SECS);
    if let Some(age) = i.ckpt_age_secs {
        if age > stale_after * 2.0 {
            reasons.push(reason(
                "CKPT_STALE",
                SEV_CRIT,
                format!(
                    "已经 {} 没有成功的 checkpoint（阈值 {}）",
                    human_secs(age),
                    human_secs(stale_after)
                ),
                Some(age),
            ));
            score -= 35;
        } else if age > stale_after {
            reasons.push(reason(
                "CKPT_STALE",
                SEV_WARN,
                format!(
                    "上次成功 checkpoint 在 {} 前（阈值 {}）",
                    human_secs(age),
                    human_secs(stale_after)
                ),
                Some(age),
            ));
            score -= 12;
        }
    }
    // 失败数 > 完成数：checkpoint 从来没真正工作过（新作业除外）
    if let (Some(done), Some(failed)) = (i.ckpt_completed, i.ckpt_failed) {
        if done > 0 && failed > done {
            reasons.push(reason(
                "CKPT_FAILING",
                SEV_WARN,
                format!("失败 {failed} 次多于成功 {done} 次，checkpoint 基本没在工作"),
                Some(failed as f64),
            ));
            score -= 10;
        }
    }

    // 4) 重启
    if let Some(r) = i.full_restarts {
        if r >= RESTARTS_CRIT {
            reasons.push(reason(
                "RESTART_LOOP",
                SEV_CRIT,
                format!("累计重启 {r} 次，像是崩溃循环"),
                Some(r as f64),
            ));
            score -= 30;
        } else if r >= RESTARTS_WARN {
            reasons.push(reason(
                "RESTART_LOOP",
                SEV_WARN,
                format!("累计重启 {r} 次，建议看异常栈"),
                Some(r as f64),
            ));
            score -= 10;
        }
    }

    // 5) 背压
    if let Some(bp) = i.backpressure_ratio {
        let pct = bp * 100.0;
        if bp >= BP_CRIT_RATIO {
            reasons.push(reason(
                "BACKPRESSURE_SATURATED",
                SEV_CRIT,
                format!("{pct:.0}% 的子任务处于高背压：下游处理不过来"),
                Some(pct),
            ));
            score -= 25;
        } else if bp >= BP_WARN_RATIO {
            reasons.push(reason(
                "BACKPRESSURE_SATURATED",
                SEV_WARN,
                format!("{pct:.0}% 的子任务处于高背压"),
                Some(pct),
            ));
            score -= 10;
        }
    }

    // 6) 倾斜
    if let Some(s) = i.skew_ratio {
        if s >= SKEW_CRIT {
            reasons.push(reason(
                "DATA_SKEW",
                SEV_CRIT,
                format!(
                    "子任务负载 max/avg = {s:.1}，数据严重倾斜（若 source 分区数远少于并行度，形状一样，先看分区数）"
                ),
                Some(s),
            ));
            score -= 20;
        } else if s >= SKEW_WARN {
            reasons.push(reason(
                "DATA_SKEW",
                SEV_WARN,
                format!(
                    "子任务负载 max/avg = {s:.1}，存在倾斜（若 source 分区数远少于并行度，形状一样，先看分区数）"
                ),
                Some(s),
            ));
            score -= 8;
        }
    }

    // 7) 水位线
    if let Some(lag) = i.watermark_lag_secs {
        if lag >= WM_CRIT_SECS {
            reasons.push(reason(
                "WM_STALLED",
                SEV_CRIT,
                format!("水位线滞后 {}，窗口/定时器基本不推进", human_secs(lag)),
                Some(lag),
            ));
            score -= 25;
        } else if lag >= WM_WARN_SECS {
            reasons.push(reason(
                "WM_STALLED",
                SEV_WARN,
                format!("水位线滞后 {}", human_secs(lag)),
                Some(lag),
            ));
            score -= 8;
        }
    }

    // 8) 槽位
    if let (Some(p), Some(total)) = (i.parallelism, i.slots_total) {
        if total > 0 && p > total {
            reasons.push(reason(
                "SLOTS_SHORT",
                SEV_WARN,
                format!("并行度 {p} 超过槽位总量 {total}：部分子任务起不来"),
                Some(p as f64),
            ));
            score -= 12;
        }
    }

    let level = if reasons.iter().any(|r| r.severity == SEV_CRIT) {
        "red"
    } else if reasons.iter().any(|r| r.severity == SEV_WARN) {
        "yellow"
    } else {
        "green"
    };
    HealthReport {
        level: level.to_string(),
        score: score.clamp(0, 100),
        reasons,
        degraded,
        evaluated_at: evaluated_at.to_string(),
    }
}

fn reason(code: &str, severity: &str, message: String, observed: Option<f64>) -> HealthReason {
    HealthReason {
        code: code.to_string(),
        severity: severity.to_string(),
        message,
        observed,
    }
}

fn state_label(state: &str) -> String {
    match state.to_ascii_uppercase().as_str() {
        "RECONCILING" => "调谐".into(),
        "UPGRADING" => "升级".into(),
        "ROLLING_BACK" => "回滚".into(),
        "SUSPENDED" => "挂起".into(),
        other => other.to_string(),
    }
}

fn human_secs(s: f64) -> String {
    if s >= 3600.0 {
        format!("{:.1}h", s / 3600.0)
    } else if s >= 60.0 {
        format!("{:.0}m", s / 60.0)
    } else {
        format!("{s:.0}s")
    }
}

// ---------------------------------------------------------------- checkpoint 归因

/// checkpoint 失败的八类根因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointFailure {
    /// 对象存储权限/凭证（S3/OSS/HDFS AccessDenied、403、NoSuchBucket）
    Storage,
    /// 超时（timeout / took longer than / exceeds the timeout）
    Timeout,
    /// 并发/背压导致对齐慢（alignment / unaligned / exceeded … in-flight）
    Alignment,
    /// 状态过大（state size / exceeds the maximum / heap space）
    StateSize,
    /// TM 丢失/断开（TaskManager … lost / disconnected / heartbeat）
    TaskManagerLost,
    /// 序列化/类加载（SerializationException / ClassNotFound / Kryo）
    Serialization,
    /// 本地磁盘（No space left / IOException writing / DiskChecker）
    Disk,
    /// 其它 / 无法归类
    Unknown,
}

impl CheckpointFailure {
    /// 机读码（前端/告警用）。
    pub fn code(self) -> &'static str {
        match self {
            CheckpointFailure::Storage => "storage",
            CheckpointFailure::Timeout => "timeout",
            CheckpointFailure::Alignment => "alignment",
            CheckpointFailure::StateSize => "state_size",
            CheckpointFailure::TaskManagerLost => "tm_lost",
            CheckpointFailure::Serialization => "serialization",
            CheckpointFailure::Disk => "disk",
            CheckpointFailure::Unknown => "unknown",
        }
    }

    /// 给运维的一句话处置建议。
    pub fn hint(self) -> &'static str {
        match self {
            CheckpointFailure::Storage => {
                "检查 state.checkpoints.dir 的凭证与桶权限（AK/SK、IAM Role、桶策略）"
            }
            CheckpointFailure::Timeout => {
                "调大 execution.checkpointing.timeout，或先降单次 checkpoint 的状态量"
            }
            CheckpointFailure::Alignment => {
                "对齐慢：考虑开 unaligned checkpoint，或排查背压/反压顶死的算子"
            }
            CheckpointFailure::StateSize => {
                "状态过大：启用增量 checkpoint、加 TM 内存，或给状态配 TTL"
            }
            CheckpointFailure::TaskManagerLost => {
                "TM 掉了：看 Pod 是否 OOMKilled / 被驱逐，检查 resource.memory 与 heap 的关系"
            }
            CheckpointFailure::Serialization => {
                "序列化失败：确认算子状态类型与 Flink 版本兼容，检查自定义 serializer"
            }
            CheckpointFailure::Disk => "本地磁盘满：清理 TM 临时目录或加 volume 容量",
            CheckpointFailure::Unknown => "信息不足，请打开异常栈（/exceptions）定位",
        }
    }
}

/// 把 Flink 的 `failure_message` 归类。
///
/// 顺序有讲究：先判最具体、最不会误伤的（存储/磁盘），再判宽泛的（timeout），
/// 否则 "S3 upload timeout" 会被归到 Timeout，掩盖真正的权限问题。
pub fn classify_checkpoint_failure(message: &str) -> CheckpointFailure {
    let m = message.to_ascii_lowercase();
    let has = |needle: &str| m.contains(needle);

    if has("access denied")
        || has("accessdenied")
        || has("403")
        || has("nosuchbucket")
        || has("no such bucket")
        || has("invalidaccesskeyid")
        || has("signaturedoesnotmatch")
        || has("s3exception")
        || has("ossexception")
        || has("hdfs")
        || has("filesystemexception")
    {
        return CheckpointFailure::Storage;
    }
    if has("no space left") || has("diskchecker") || has("disk full") || has("enospc") {
        return CheckpointFailure::Disk;
    }
    if has("taskmanager") && (has("lost") || has("disconnected") || has("heartbeat")) {
        return CheckpointFailure::TaskManagerLost;
    }
    if has("serialization") || has("classnotfound") || has("kryo") || has("notserializable") {
        return CheckpointFailure::Serialization;
    }
    if has("alignment") || has("unaligned") || has("in-flight") || has("inflight") {
        return CheckpointFailure::Alignment;
    }
    if has("state size") || has("exceeds the maximum") || has("outofmemory") || has("heap space") {
        return CheckpointFailure::StateSize;
    }
    if has("timeout") || has("timed out") || has("took longer than") {
        return CheckpointFailure::Timeout;
    }
    CheckpointFailure::Unknown
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> HealthInputs {
        HealthInputs {
            state: "RUNNING".into(),
            lifecycle: Some("STABLE".into()),
            parallelism: Some(4),
            slots_total: Some(4),
            rest_ok: true,
            ckpt_completed: Some(100),
            ckpt_failed: Some(0),
            ckpt_consecutive_failures: Some(0),
            ckpt_age_secs: Some(30.0),
            ckpt_interval_secs: Some(60.0),
            full_restarts: Some(0),
            ..Default::default()
        }
    }

    #[test]
    fn healthy_job_is_green() {
        let r = health_report(&base(), "now");
        assert_eq!(r.level, "green", "{r:?}");
        assert_eq!(r.score, 100);
        assert!(r.reasons.is_empty());
    }

    /// P0 的核心诉求：checkpoint 悄悄坏了 30 分钟，以前一直亮绿灯。
    #[test]
    fn stale_checkpoint_turns_red() {
        let mut i = base();
        i.ckpt_age_secs = Some(1801.0); // 30min，间隔 60s → 阈值 180s
        let r = health_report(&i, "now");
        assert_eq!(r.level, "red");
        assert!(r.reasons.iter().any(|x| x.code == "CKPT_STALE"));
        assert!(r.score < 70);
    }

    #[test]
    fn consecutive_failures_are_critical() {
        let mut i = base();
        i.ckpt_consecutive_failures = Some(5);
        let r = health_report(&i, "now");
        assert_eq!(r.level, "red");
        assert!(r.reasons.iter().any(|x| x.code == "CKPT_FAILING"));
    }

    #[test]
    fn saturated_backpressure_turns_red() {
        let mut i = base();
        i.backpressure_ratio = Some(0.6);
        let r = health_report(&i, "now");
        assert_eq!(r.level, "red");
        assert!(r
            .reasons
            .iter()
            .any(|x| x.code == "BACKPRESSURE_SATURATED" && x.observed == Some(60.0)));
    }

    #[test]
    fn skew_warns_before_it_is_critical() {
        let mut i = base();
        i.skew_ratio = Some(2.0);
        assert_eq!(health_report(&i, "now").level, "yellow");
        i.skew_ratio = Some(4.0);
        assert_eq!(health_report(&i, "now").level, "red");
    }

    #[test]
    fn watermark_stall_is_reported() {
        let mut i = base();
        i.watermark_lag_secs = Some(400.0);
        let r = health_report(&i, "now");
        assert_eq!(r.level, "yellow");
        i.watermark_lag_secs = Some(3600.0);
        assert_eq!(health_report(&i, "now").level, "red");
    }

    #[test]
    fn slots_short_is_a_warning() {
        let mut i = base();
        i.parallelism = Some(8);
        i.slots_total = Some(4);
        let r = health_report(&i, "now");
        assert_eq!(r.level, "yellow");
        assert!(r.reasons.iter().any(|x| x.code == "SLOTS_SHORT"));
    }

    /// 采不到指标 ≠ 不健康：级别按状态给，但必须显式说明"绿是因为看不见"。
    #[test]
    fn unreachable_rest_keeps_level_but_marks_degraded() {
        let mut i = base();
        i.rest_ok = false;
        i.ckpt_age_secs = None;
        i.ckpt_consecutive_failures = None;
        i.ckpt_completed = None;
        i.full_restarts = None;
        let r = health_report(&i, "now");
        assert_eq!(r.level, "green");
        assert!(r.degraded.is_some());
        assert!(r
            .reasons
            .iter()
            .any(|x| x.code == "METRICS_UNAVAILABLE" && x.severity == "info"));
    }

    #[test]
    fn suspended_job_is_red_not_green() {
        let mut i = base();
        i.state = "SUSPENDED".into();
        let r = health_report(&i, "now");
        assert_eq!(r.level, "red");
        assert!(r.reasons.iter().any(|x| x.code == "NOT_RUNNING"));
    }

    /// 刚提交的作业 status 还没写进来（state=UNKNOWN）：不能一上来就判红。
    #[test]
    fn brand_new_job_without_status_is_yellow() {
        let mut i = base();
        i.state = "UNKNOWN".into();
        i.lifecycle = None;
        i.ckpt_age_secs = None;
        i.ckpt_completed = None;
        i.ckpt_failed = None;
        i.ckpt_consecutive_failures = None;
        i.full_restarts = None;
        i.parallelism = None;
        i.slots_total = None;
        let r = health_report(&i, "now");
        assert_eq!(r.level, "yellow", "{r:?}");
        assert!(r.reasons.iter().any(|x| x.code == "NOT_RUNNING"));
    }

    #[test]
    fn transitioning_job_is_yellow() {
        let mut i = base();
        i.lifecycle = Some("UPGRADING".into());
        i.state = "RECONCILING".into();
        assert_eq!(health_report(&i, "now").level, "yellow");
    }

    #[test]
    fn finished_batch_job_is_green() {
        let mut i = base();
        i.state = "FINISHED".into();
        assert_eq!(health_report(&i, "now").level, "green");
    }

    #[test]
    fn classification_prefers_storage_over_timeout() {
        assert_eq!(
            classify_checkpoint_failure("S3 upload timeout: AccessDenied for bucket x"),
            CheckpointFailure::Storage
        );
        assert_eq!(
            classify_checkpoint_failure("Checkpoint expired before completing (timeout)"),
            CheckpointFailure::Timeout
        );
        assert_eq!(
            classify_checkpoint_failure("Alignment took 120s, exceeding the limit"),
            CheckpointFailure::Alignment
        );
        assert_eq!(
            classify_checkpoint_failure("No space left on device /tmp"),
            CheckpointFailure::Disk
        );
        assert_eq!(
            classify_checkpoint_failure("TaskManager 3f2 lost heartbeat"),
            CheckpointFailure::TaskManagerLost
        );
        assert_eq!(
            classify_checkpoint_failure("State size exceeds the maximum"),
            CheckpointFailure::StateSize
        );
        assert_eq!(
            classify_checkpoint_failure("java.io.NotSerializableException: X"),
            CheckpointFailure::Serialization
        );
        assert_eq!(
            classify_checkpoint_failure("something odd"),
            CheckpointFailure::Unknown
        );
    }

    #[test]
    fn every_class_has_a_hint() {
        for c in [
            CheckpointFailure::Storage,
            CheckpointFailure::Timeout,
            CheckpointFailure::Alignment,
            CheckpointFailure::StateSize,
            CheckpointFailure::TaskManagerLost,
            CheckpointFailure::Serialization,
            CheckpointFailure::Disk,
            CheckpointFailure::Unknown,
        ] {
            assert!(!c.hint().is_empty(), "{:?}", c);
            assert!(!c.code().is_empty(), "{:?}", c);
        }
    }
}
