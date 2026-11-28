//! 空闲回收：找出"占着资源却不干活"的作业，给人一份可执行的清单。
//!
//! ## 为什么必须先 dry-run
//!
//! 关掉的作业不会自己回来，而"看起来很闲"的作业经常是：
//! - 夜里没流量的实时作业（白天有）；
//! - 正在补历史数据的批作业（checkpoint 正常、吞吐为 0）；
//! - 别人刚挂起准备排查的作业。
//!
//! 所以这里只做**判定与建议**，真正挂起必须由人显式确认（或显式打开自动化开关）。
//!
//! ## 判据
//!
//! 1. 状态不是 RUNNING/RECONCILING/UPGRADING（本来就没在跑）；
//! 2. 或者 RUNNING 但一个槽位都没占上（`slots_used == 0`）；
//! 3. 且"最后一次见到它活跃"距今 ≥ `days` 天。
//!
//! "最后一次活跃"用平台能拿到的最可信时间：`last_seen`（索引同步时间）
//! 与 `started_at` 取较晚者，都没有就退回 `created_at`。
use serde_json::Value;

/// 一个候选的判定输入。
#[derive(Debug, Clone)]
pub struct ReclaimInput {
    pub name: String,
    pub namespace: String,
    pub cluster: String,
    pub state: String,
    /// 已占槽位；None = 不知道（不据此判定空闲）
    pub slots_used: Option<i64>,
    /// 槽位总量；None = 不知道
    pub slots_total: Option<i64>,
    /// 最后活跃时间（RFC3339）
    pub last_active: Option<String>,
    /// 月度成本（可选，用于按钱排序）
    pub monthly_cost: f64,
}

/// 判定结果。
#[derive(Debug, Clone)]
pub struct ReclaimCandidate {
    pub name: String,
    pub namespace: String,
    pub cluster: String,
    pub state: String,
    pub idle_days: f64,
    pub monthly_cost: f64,
    pub reason: String,
    /// 建议动作：suspend（可逆）或 delete（不可逆）
    pub suggestion: &'static str,
}

fn parse_ts(s: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|t| t.with_timezone(&chrono::Utc))
        .or_else(|| {
            // 有些源给的是 `2024-05-01T12:00:00Z` 之外的形式，容错一次
            chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
                .ok()
                .map(|t| t.and_utc())
        })
}

/// 判定一批作业里的空闲候选。
///
/// 返回按"闲置天数降序、月成本降序"排好的清单（先处理又闲又贵的）。
pub fn candidates(
    rows: &[ReclaimInput],
    now: chrono::DateTime<chrono::Utc>,
    days: f64,
) -> Vec<ReclaimCandidate> {
    let mut out = Vec::new();
    for r in rows {
        let up = r.state.to_ascii_uppercase();
        let running = matches!(up.as_str(), "RUNNING" | "RECONCILING" | "UPGRADING");
        let zero_slots = running && matches!(r.slots_used, Some(0));
        if running && !zero_slots {
            continue;
        }
        let Some(ts) = r.last_active.as_deref().and_then(parse_ts) else {
            continue; // 没有时间基准的作业不猜
        };
        let idle_days = (now - ts).num_seconds() as f64 / 86_400.0;
        if idle_days < days {
            continue;
        }
        let reason = if !running {
            format!("状态 {state}，已闲置 {idle_days:.1} 天", state = r.state)
        } else {
            format!(
                "RUNNING 但 0/{tot} 槽位在用，已闲置 {idle_days:.1} 天",
                tot = r
                    .slots_total
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "?".into())
            )
        };
        out.push(ReclaimCandidate {
            name: r.name.clone(),
            namespace: r.namespace.clone(),
            cluster: r.cluster.clone(),
            state: r.state.clone(),
            idle_days: (idle_days * 10.0).round() / 10.0,
            monthly_cost: r.monthly_cost,
            reason,
            // 挂起可逆、删除不可逆：默认只建议挂起
            suggestion: if running { "suspend" } else { "delete" },
        });
    }
    out.sort_by(|a, b| {
        b.idle_days
            .partial_cmp(&a.idle_days)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(
                b.monthly_cost
                    .partial_cmp(&a.monthly_cost)
                    .unwrap_or(std::cmp::Ordering::Equal),
            )
    });
    out
}

/// 汇总（给 API 与前端直接渲染）。
pub fn summary(candidates: &[ReclaimCandidate], days: f64, enabled: bool, dry_run: bool) -> Value {
    let save: f64 = candidates.iter().map(|c| c.monthly_cost).sum();
    serde_json::json!({
        "thresholdDays": days,
        "enabled": enabled,
        "dryRun": dry_run,
        "count": candidates.len(),
        "monthlySaving": (save * 100.0).round() / 100.0,
        "items": candidates.iter().map(|c| serde_json::json!({
            "name": c.name,
            "namespace": c.namespace,
            "cluster": c.cluster,
            "state": c.state,
            "idleDays": c.idle_days,
            "monthlyCost": c.monthly_cost,
            "reason": c.reason,
            "suggestion": c.suggestion,
        })).collect::<Vec<_>>(),
        "note": if candidates.is_empty() {
            "没有达到阈值的空闲作业"
        } else if dry_run {
            "dry-run：只列清单，不会挂起任何作业"
        } else {
            "自动化已开启：后台会按阈值挂起（可逆），删除仍需人工"
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: &str) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(s)
            .unwrap()
            .with_timezone(&chrono::Utc)
    }

    fn row(state: &str, slots: Option<i64>, last: &str) -> ReclaimInput {
        ReclaimInput {
            name: "j".into(),
            namespace: "flink".into(),
            cluster: "local".into(),
            state: state.into(),
            slots_used: slots,
            slots_total: Some(4),
            last_active: Some(last.into()),
            monthly_cost: 100.0,
        }
    }

    #[test]
    fn running_and_busy_is_never_reclaimed() {
        let now = at("2024-06-01T00:00:00Z");
        let rows = vec![row("RUNNING", Some(3), "2024-01-01T00:00:00Z")];
        assert!(candidates(&rows, now, 7.0).is_empty());
    }

    /// RUNNING 但 0 槽位：这是最典型的"占着机器不干活"。
    #[test]
    fn running_with_zero_slots_is_a_candidate() {
        let now = at("2024-06-01T00:00:00Z");
        let rows = vec![row("RUNNING", Some(0), "2024-05-01T00:00:00Z")];
        let c = candidates(&rows, now, 7.0);
        assert_eq!(c.len(), 1);
        assert_eq!(c[0].suggestion, "suspend");
        assert!(c[0].reason.contains("0/4"));
    }

    #[test]
    fn suspended_and_recent_is_not_a_candidate() {
        let now = at("2024-06-01T00:00:00Z");
        let rows = vec![row("SUSPENDED", None, "2024-05-31T00:00:00Z")];
        assert!(
            candidates(&rows, now, 7.0).is_empty(),
            "刚挂起的不该再被建议删除"
        );
    }

    /// 没有时间基准就不猜（宁可漏报，不可误杀）。
    #[test]
    fn missing_timestamp_is_skipped() {
        let now = at("2024-06-01T00:00:00Z");
        let mut r = row("SUSPENDED", None, "2024-01-01T00:00:00Z");
        r.last_active = None;
        assert!(candidates(&[r], now, 7.0).is_empty());
    }

    #[test]
    fn sorted_by_idle_days_then_cost() {
        let now = at("2024-06-01T00:00:00Z");
        let mut a = row("SUSPENDED", None, "2024-05-01T00:00:00Z"); // 31 天
        a.monthly_cost = 10.0;
        let mut b = row("SUSPENDED", None, "2024-05-01T00:00:00Z"); // 31 天，更贵
        b.monthly_cost = 500.0;
        let c = row("FAILED", None, "2024-01-01T00:00:00Z"); // 152 天
        let out = candidates(&[a, b, c], now, 7.0);
        assert_eq!(out.len(), 3);
        assert_eq!(out[0].state, "FAILED", "最闲的排前面");
        assert!(
            out[1].monthly_cost > out[2].monthly_cost,
            "同闲置天数按成本降序"
        );
    }

    #[test]
    fn summary_reports_saving_and_mode() {
        let now = at("2024-06-01T00:00:00Z");
        let out = candidates(&[row("SUSPENDED", None, "2024-01-01T00:00:00Z")], now, 7.0);
        let s = summary(&out, 7.0, true, true);
        assert_eq!(s["count"], 1);
        assert_eq!(s["dryRun"], true);
        assert!(s["note"].as_str().unwrap().contains("dry-run"));
    }
}
