//! 成本与资源治理：**把资源请求翻译成钱**。
//!
//! 这一层只做纯计算（不碰集群、不碰数据库），所以能被单测覆盖：
//! 输入是作业的资源配置与（可选的）实际利用率，输出是月度成本、超配金额与闲置清单。
//!
//! ## 口径（必须写清楚，否则报表没人敢用）
//!
//! - **按 request 计费**，不是按实际用量：K8s 调度是按 request 占位的，空闲的 request
//!   同样占着节点，所以"超配"指 `request - 实际` 的部分，这部分才是能省下来的钱。
//! - 内存按 GiB（1024³ 字节）换算；CPU 按核（1 core = 1000m）。
//! - 单价由调用方给（`PriceTable`）：云上按需 / 包年包月 / 自建折算都行，平台不猜。
//! - 只算**运行中的 Pod**：SUSPENDED 不算（没有 Pod），但会进"闲置清单"提醒回收。
use flinkops_types::{CostSummary, JobCostRow, PriceTable};

/// 一个月的小时数（730h，云厂商通用口径）。
const HOURS_PER_MONTH: f64 = 730.0;

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

/// 单个作业的月度成本 = CPU 核数 × 核单价 + 内存 GiB × GiB 单价。
///
/// JM 恒为 1 副本；TM 按 `replicas`。
pub fn job_monthly(price: &PriceTable, cpu_cores: f64, mem_gib: f64) -> f64 {
    cpu_cores * price.cpu_core_month + mem_gib * price.mem_gib_month
}

/// 汇总：总成本、按集群/命名空间分摊、超配金额、闲置与孤儿清单。
///
/// `rows` 由 API 层从作业索引组装（那里才知道 CRD 字段），这里只负责算。
pub fn summarize(rows: &[JobCostRow], price: &PriceTable) -> CostSummary {
    let mut by_cluster = std::collections::BTreeMap::new();
    let mut by_namespace = std::collections::BTreeMap::new();
    let mut idle = Vec::new();
    let mut total_monthly = 0.0;
    let mut total_over = 0.0;
    let mut total_cpu = 0.0;
    let mut total_mem = 0.0;
    let mut billed_jobs = 0i64;
    let mut over_jobs = 0i64;

    for r in rows {
        let running = r.state.eq_ignore_ascii_case("RUNNING")
            || r.state.eq_ignore_ascii_case("RECONCILING")
            || r.state.eq_ignore_ascii_case("UPGRADING");
        // 闲置：没在跑，或者跑了但一个槽位都没占上（并行度 0 / 无 jobId）
        let is_idle = !running || r.slots_used.map(|s| s == 0).unwrap_or(false);
        if is_idle {
            idle.push(r.clone());
            // 闲置的作业不产生成本（没有 Pod），直接跳过计费
            if !running {
                continue;
            }
        }
        let cost = job_monthly(price, r.cpu_cores(), r.mem_gib());
        total_monthly += cost;
        total_cpu += r.cpu_cores();
        total_mem += r.mem_gib();
        billed_jobs += 1;
        *by_cluster.entry(r.cluster.clone()).or_insert(0.0) += cost;
        *by_namespace
            .entry(format!("{}/{}", r.cluster, r.namespace))
            .or_insert(0.0) += cost;

        // 超配：用"槽位占用率"近似资源利用率——平台不存指标点，这已经是最便宜的口径。
        // 没有槽位数据的作业不计入分母（否则覆盖率低时超配金额会被系统性低估）。
        if let (Some(used), Some(total)) = (r.slots_used, r.slots_total) {
            if total > 0 {
                over_jobs += 1;
                if used < total {
                    let ratio = used as f64 / total as f64;
                    total_over += cost * (1.0 - ratio).max(0.0);
                }
            }
        }
    }

    // 按成本倒序，前端直接展示"最贵的 10 个"
    let mut top: Vec<&JobCostRow> = rows
        .iter()
        .filter(|r| {
            r.state.eq_ignore_ascii_case("RUNNING") || r.state.eq_ignore_ascii_case("RECONCILING")
        })
        .collect();
    top.sort_by(|a, b| {
        let ca = job_monthly(price, a.cpu_cores(), a.mem_gib());
        let cb = job_monthly(price, b.cpu_cores(), b.mem_gib());
        cb.partial_cmp(&ca).unwrap_or(std::cmp::Ordering::Equal)
    });
    let top_jobs: Vec<JobCostRow> = top.into_iter().take(10).cloned().collect();

    CostSummary {
        total_monthly: round2(total_monthly),
        total_cpu_cores: round2(total_cpu),
        total_mem_gib: round2(total_mem),
        overprovision_monthly: round2(total_over),
        billed_jobs,
        overprovision_jobs: over_jobs,
        by_cluster: by_cluster
            .into_iter()
            .map(|(k, v)| (k, round2(v)))
            .collect(),
        by_namespace: by_namespace
            .into_iter()
            .map(|(k, v)| (k, round2(v)))
            .collect(),
        top_jobs: top_jobs
            .iter()
            .map(|r| {
                (
                    r.clone(),
                    round2(job_monthly(price, r.cpu_cores(), r.mem_gib())),
                )
            })
            .collect(),
        idle_jobs: idle,
        price: price.clone(),
        hours_per_month: HOURS_PER_MONTH,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn price() -> PriceTable {
        PriceTable {
            cpu_core_month: 100.0,
            mem_gib_month: 20.0,
            ..Default::default()
        }
    }

    fn row(
        name: &str,
        state: &str,
        jm_cpu: f64,
        jm_mem: f64,
        tm_cpu: f64,
        tm_reps: i64,
        tm_mem: f64,
    ) -> JobCostRow {
        JobCostRow {
            cluster: "prod".into(),
            namespace: "flink".into(),
            name: name.into(),
            state: state.into(),
            jm_cpu,
            jm_mem_gib: jm_mem,
            tm_cpu,
            tm_replicas: tm_reps,
            tm_mem_gib: tm_mem,
            slots_total: Some(tm_reps * 2),
            slots_used: Some(tm_reps * 2),
        }
    }

    #[test]
    fn single_job_cost_is_request_based() {
        let r = row("a", "RUNNING", 1.0, 2.0, 2.0, 3, 4.0);
        // cpu = 1 + 2*3 = 7 核；mem = 2 + 4*3 = 14 GiB
        assert_eq!(r.cpu_cores(), 7.0);
        assert_eq!(r.mem_gib(), 14.0);
        // 7*100 + 14*20 = 700 + 280 = 980
        assert_eq!(
            super::job_monthly(&price(), r.cpu_cores(), r.mem_gib()),
            980.0
        );
    }

    #[test]
    fn suspended_jobs_cost_nothing_but_show_up_as_idle() {
        let rows = vec![
            row("live", "RUNNING", 1.0, 2.0, 1.0, 1, 2.0),
            row("paused", "SUSPENDED", 4.0, 8.0, 4.0, 4, 8.0),
        ];
        let s = summarize(&rows, &price());
        // 只有 live 计费：cpu 2, mem 4 → 200 + 80 = 280
        assert_eq!(s.total_monthly, 280.0);
        assert_eq!(s.idle_jobs.len(), 1);
        assert_eq!(s.idle_jobs[0].name, "paused");
        // 闲置作业不该被算进"最贵"
        assert!(s.top_jobs.iter().all(|(r, _)| r.name != "paused"));
    }

    #[test]
    fn overprovision_is_the_unused_slot_share() {
        let mut r = row("half-idle", "RUNNING", 2.0, 4.0, 2.0, 2, 4.0);
        r.slots_total = Some(8);
        r.slots_used = Some(4); // 用了一半
        let s = summarize(&[r], &price());
        // 成本 = (2+4)*100 + (4+8)*20 = 600 + 240 = 840；空闲一半 → 超配 420
        assert_eq!(s.total_monthly, 840.0);
        assert_eq!(s.overprovision_monthly, 420.0);
    }

    #[test]
    fn zero_slot_usage_counts_as_idle_but_still_billed() {
        let mut r = row("no-slots", "RUNNING", 1.0, 1.0, 1.0, 1, 1.0);
        r.slots_used = Some(0);
        let s = summarize(&[r], &price());
        assert_eq!(s.idle_jobs.len(), 1, "一个槽位都没占上要进闲置清单");
        // 但 Pod 还在，成本照算
        assert!(s.total_monthly > 0.0);
    }

    #[test]
    fn breakdown_sums_back_to_total() {
        let rows = vec![
            row("a", "RUNNING", 1.0, 2.0, 1.0, 1, 2.0),
            row("b", "RUNNING", 2.0, 4.0, 2.0, 2, 4.0),
        ];
        let s = summarize(&rows, &price());
        let sum: f64 = s.by_cluster.values().sum();
        assert!(
            (sum - s.total_monthly).abs() < 0.01,
            "{sum} vs {}",
            s.total_monthly
        );
        let ns: f64 = s.by_namespace.values().sum();
        assert!((ns - s.total_monthly).abs() < 0.01);
    }

    #[test]
    fn missing_resources_cost_nothing_instead_of_panicking() {
        let r = JobCostRow {
            cluster: "c".into(),
            namespace: "n".into(),
            name: "j".into(),
            state: "RUNNING".into(),
            ..Default::default()
        };
        let s = summarize(&[r], &price());
        assert_eq!(s.total_monthly, 0.0);
    }
}
