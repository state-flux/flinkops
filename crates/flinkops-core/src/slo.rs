//! SLO：把"作业稳不稳"变成一句能写进承诺的话。
//!
//! 平台能**真实观测**的只有两类信号（都来自 Flink REST，不依赖额外埋点）：
//! 1. **checkpoint 成功率**（`completed / (completed + failed)`，窗口内）；
//! 2. **连续失败 / 重启次数**（`consecutiveFailed`、`fullRestarts`）。
//!
//! 注意口径的诚实之处：
//! - 我们**不知道**"数据延迟"与"业务可用性"，那需要业务侧指标，平台不猜；
//! - `uptime` 只能用"作业状态是 RUNNING 的采样"近似，而平台不存历史采样，
//!   所以这里只输出**可计算**的 SLI 与预算燃烧率，不输出一个假的可用性百分比。
use serde_json::{json, Value};

/// 一个窗口内的 checkpoint 事实。
#[derive(Debug, Clone, Copy, Default)]
pub struct CheckpointWindow {
    pub completed: i64,
    pub failed: i64,
    pub total: i64,
    pub consecutive_failed: i64,
    /// 最近一次成功距今秒数
    pub last_success_age_secs: Option<i64>,
    /// 窗口总时长（秒）；用于算"理论应有次数"
    pub window_secs: i64,
    pub interval_secs: Option<i64>,
}

/// SLO 目标（默认值可按作业覆写）。
#[derive(Debug, Clone, Copy)]
pub struct SloTarget {
    /// checkpoint 成功率目标（0–1）
    pub checkpoint_success: f64,
    /// 允许的最长"无成功 checkpoint"时长（秒）
    pub max_staleness_secs: i64,
}

impl Default for SloTarget {
    fn default() -> Self {
        Self {
            // 99% 是流式作业的常见起步目标：一天 2880 次 checkpoint 允许失败 28 次
            checkpoint_success: 0.99,
            // 3 个周期没有一次成功，基本可以判"checkpoint 链路坏了"
            max_staleness_secs: 1800,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SloResult {
    pub sli: f64,
    pub target: f64,
    pub attained: bool,
    pub burn_rate: f64,
    pub error_budget_remaining: f64,
    pub findings: Vec<(&'static str, String)>,
}

/// 计算 checkpoint 维度的 SLO。
pub fn evaluate(win: &CheckpointWindow, target: &SloTarget, restarts: i64) -> SloResult {
    let mut findings = Vec::new();
    let attempts = win.completed + win.failed;
    // 一次都没跑过：不能说"达标"，也不能说"违约"——标为未知（sli = 1 但 attained=false）
    let (sli, known) = if attempts > 0 {
        (win.completed as f64 / attempts as f64, true)
    } else {
        (1.0, false)
    };

    // 误差预算：允许的失败次数 = 总尝试 × (1 - 目标)
    let allowed = attempts as f64 * (1.0 - target.checkpoint_success);
    let used = win.failed as f64;
    let remaining = if allowed > 0.0 {
        ((allowed - used) / allowed).clamp(-1.0, 1.0)
    } else if used > 0.0 {
        -1.0
    } else {
        1.0
    };
    // 燃烧率：1.0 = 正好用完预算
    let burn_rate = if allowed > 0.0 {
        used / allowed
    } else if used > 0.0 {
        99.0
    } else {
        0.0
    };

    if !known {
        findings.push((
            "NO_ATTEMPTS",
            "窗口内没有 checkpoint 尝试：先确认 execution.checkpointing.interval 是否配置".into(),
        ));
    }
    if win.consecutive_failed > 0 {
        findings.push((
            "CONSECUTIVE_FAILURES",
            format!("连续失败 {} 次", win.consecutive_failed),
        ));
    }
    if let (Some(age), Some(iv)) = (win.last_success_age_secs, win.interval_secs) {
        if age > iv.saturating_mul(3).max(600) {
            findings.push((
                "STALE_CHECKPOINT",
                format!("最近一次成功 checkpoint 在 {age}s 前（间隔 {iv}s）"),
            ));
        }
    }
    if let Some(age) = win.last_success_age_secs {
        if age > target.max_staleness_secs {
            findings.push((
                "STALENESS_SLO_BREACH",
                format!(
                    "无成功 checkpoint 已 {age}s，超过目标 {target_max}s",
                    target_max = target.max_staleness_secs
                ),
            ));
        }
    }
    if restarts > 0 {
        findings.push((
            "RESTARTS",
            format!("累计重启 {restarts} 次（每次重启都会丢一段进度）"),
        ));
    }
    // 理论应有次数 vs 实际：间隔没生效 / 作业被反复重启时能看出来
    if let (Some(iv), true) = (win.interval_secs, win.window_secs > 0) {
        if iv > 0 {
            let expected = win.window_secs / iv;
            if expected >= 5 && (attempts as f64) < expected as f64 * 0.5 {
                findings.push((
                    "LOW_ATTEMPT_RATE",
                    format!("窗口内应有约 {expected} 次 checkpoint，实际只尝试 {attempts} 次"),
                ));
            }
        }
    }

    let attained = known
        && sli >= target.checkpoint_success
        && win
            .last_success_age_secs
            .map(|a| a <= target.max_staleness_secs)
            .unwrap_or(true);

    SloResult {
        sli: (sli * 10_000.0).round() / 10_000.0,
        target: target.checkpoint_success,
        attained,
        burn_rate: (burn_rate * 100.0).round() / 100.0,
        error_budget_remaining: (remaining * 10_000.0).round() / 10_000.0,
        findings,
    }
}

/// 渲染成 API 响应。
pub fn render(win: &CheckpointWindow, r: &SloResult) -> Value {
    json!({
        "sli": {
            "checkpointSuccess": r.sli,
            "completed": win.completed,
            "failed": win.failed,
            "consecutiveFailed": win.consecutive_failed,
            "lastSuccessAgeSecs": win.last_success_age_secs,
            "windowSecs": win.window_secs,
            "intervalSecs": win.interval_secs,
        },
        "slo": {
            "checkpointSuccessTarget": r.target,
            "attained": r.attained,
            "errorBudgetRemaining": r.error_budget_remaining,
            "burnRate": r.burn_rate,
        },
        // 常见做法：1h 烧 14.4 倍预算 = 一个月预算 2 天烧光，必须立刻看
        "burnAlert": if r.burn_rate >= 14.4 { "critical" } else if r.burn_rate >= 6.0 { "warn" } else { "ok" },
        "findings": r.findings.iter().map(|(code, msg)| json!({ "code": code, "message": msg })).collect::<Vec<_>>(),
        "note": "只覆盖 checkpoint 维度（平台能观测的那部分）。业务可用性/数据延迟需要业务侧 SLI，平台不猜",
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn win(completed: i64, failed: i64) -> CheckpointWindow {
        CheckpointWindow {
            completed,
            failed,
            total: completed + failed,
            consecutive_failed: 0,
            last_success_age_secs: Some(60),
            window_secs: 86_400,
            interval_secs: Some(60),
        }
    }

    #[test]
    fn healthy_job_meets_slo() {
        let r = evaluate(&win(1440, 5), &SloTarget::default(), 0);
        assert!(r.attained, "{r:?}");
        assert!(r.sli > 0.99);
        assert!(r.burn_rate < 1.0);
    }

    #[test]
    fn many_failures_breach_and_burn_budget() {
        // 1440 成功 / 100 失败 → 成功率 93.5%，远低于 99%
        let r = evaluate(&win(1440, 100), &SloTarget::default(), 0);
        assert!(!r.attained);
        assert!(r.error_budget_remaining < 0.0, "预算应为负");
        assert!(r.burn_rate > 1.0);
    }

    #[test]
    fn no_attempts_is_unknown_not_attained() {
        let r = evaluate(&CheckpointWindow::default(), &SloTarget::default(), 0);
        assert!(!r.attained, "没跑过 checkpoint 不能说达标");
        assert!(r.findings.iter().any(|(c, _)| *c == "NO_ATTEMPTS"));
    }

    #[test]
    fn stale_checkpoint_breaches_staleness_slo() {
        let mut w = win(100, 0);
        w.last_success_age_secs = Some(7200);
        let r = evaluate(&w, &SloTarget::default(), 0);
        assert!(!r.attained);
        assert!(r.findings.iter().any(|(c, _)| *c == "STALENESS_SLO_BREACH"));
    }

    #[test]
    fn low_attempt_rate_is_reported() {
        let mut w = win(10, 0);
        w.interval_secs = Some(60);
        w.window_secs = 86_400; // 应有 1440 次
        let r = evaluate(&w, &SloTarget::default(), 0);
        assert!(r.findings.iter().any(|(c, _)| *c == "LOW_ATTEMPT_RATE"));
    }

    #[test]
    fn burn_alert_thresholds() {
        let ok = evaluate(&win(1440, 1), &SloTarget::default(), 0);
        assert_eq!(render(&win(1440, 1), &ok)["burnAlert"], "ok");
        let bad = evaluate(&win(1440, 500), &SloTarget::default(), 0);
        assert_eq!(render(&win(1440, 500), &bad)["burnAlert"], "critical");
    }
}
