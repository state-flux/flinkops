//! 模板档位（S/M/L/XL）：把"资源配置"从一堆数字变成四个可解释的档。
//!
//! 为什么要有档位：真正难的不是填 0.5 核还是 1 核，而是**jm/tm 的比例、槽位数与并行度
//! 的关系、以及内存要留多少给堆外**。这些东西每个作业都要重新想一遍，于是大家复制粘贴，
//! 把一个作业的"凑合配置"传染给全部作业。
//!
//! 档位只给**起点**，不禁止微调：`apply` 只返回建议字段，调用方仍可覆盖。
use serde_json::{json, Value};

/// 一个档位的定义。
#[derive(Debug, Clone, Copy)]
pub struct Tier {
    pub id: &'static str,
    pub label: &'static str,
    /// 适用场景（给人看的）
    pub when: &'static str,
    pub jm_cpu: &'static str,
    pub jm_mem: &'static str,
    pub tm_cpu: &'static str,
    pub tm_mem: &'static str,
    pub tm_replicas: i64,
    pub slots_per_tm: i64,
    /// 建议的作业并行度（= 总槽位；超过它就该往上一个档位走）
    pub parallelism: i64,
}

/// 四档。数值口径：
///
/// - JM 只要撑住协调与 checkpoint 元数据，0.5c/1GiB 对中小作业足够；
/// - TM 每槽 1c/2GiB 是 Flink 社区的常见起步值（1 slot = 1 core 对齐 CPU 配额）；
/// - **并行度 = TM 副本 × 每 TM 槽位**，避免"并行度 4 但只有 2 个槽位"这类必然卡住作业的配置。
pub const TIERS: &[Tier] = &[
    Tier {
        id: "s",
        label: "S",
        when: "开发/联调、低流量维表同步（< 2 万条/分）",
        jm_cpu: "0.5",
        jm_mem: "1Gi",
        tm_cpu: "1",
        tm_mem: "2Gi",
        tm_replicas: 1,
        slots_per_tm: 2,
        parallelism: 2,
    },
    Tier {
        id: "m",
        label: "M",
        when: "常规业务作业（默认推荐）",
        jm_cpu: "1",
        jm_mem: "2Gi",
        tm_cpu: "1",
        tm_mem: "2Gi",
        tm_replicas: 2,
        slots_per_tm: 2,
        parallelism: 4,
    },
    Tier {
        id: "l",
        label: "L",
        when: "高吞吐 / 有状态（RocksDB、大窗口）",
        jm_cpu: "2",
        jm_mem: "4Gi",
        tm_cpu: "2",
        tm_mem: "4Gi",
        tm_replicas: 3,
        slots_per_tm: 2,
        parallelism: 6,
    },
    Tier {
        id: "xl",
        label: "XL",
        when: "重状态 / 大并发（配合非对齐 checkpoint 与调优）",
        jm_cpu: "2",
        jm_mem: "4Gi",
        tm_cpu: "4",
        tm_mem: "8Gi",
        tm_replicas: 4,
        slots_per_tm: 2,
        parallelism: 8,
    },
];

pub fn find(id: &str) -> Option<Tier> {
    let id = id.trim().to_ascii_lowercase();
    TIERS.iter().copied().find(|t| t.id == id)
}

/// 生成可直接合并进 spec 的片段。
pub fn spec_of(t: Tier) -> Value {
    json!({
        "jobManager": { "resource": { "cpu": t.jm_cpu, "memory": t.jm_mem } },
        "taskManager": {
            "resource": { "cpu": t.tm_cpu, "memory": t.tm_mem },
            "replicas": t.tm_replicas,
        },
        "flinkConfiguration": {
            "taskmanager.numberOfTaskSlots": t.slots_per_tm.to_string(),
        },
        "job": { "parallelism": t.parallelism },
    })
}

/// 列表（给前端画选择卡片）。
pub fn list() -> Value {
    json!(TIERS
        .iter()
        .map(|t| json!({
            "id": t.id,
            "label": t.label,
            "when": t.when,
            "jm": { "cpu": t.jm_cpu, "memory": t.jm_mem },
            "tm": { "cpu": t.tm_cpu, "memory": t.tm_mem, "replicas": t.tm_replicas },
            "slotsPerTm": t.slots_per_tm,
            "parallelism": t.parallelism,
            "spec": spec_of(*t),
        }))
        .collect::<Vec<_>>())
}

/// 反查：给现有配置猜它是哪个档（用于"从档位开始改"）。
///
/// 判据只用槽位总量与并行度，命中不了返回 None（不强猜）。
pub fn detect(parallelism: Option<i64>, slots_total: Option<i64>) -> Option<Tier> {
    let p = parallelism?;
    let s = slots_total?;
    TIERS
        .iter()
        .copied()
        .find(|t| t.parallelism == p && t.tm_replicas * t.slots_per_tm == s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn four_tiers_exist() {
        assert_eq!(TIERS.len(), 4);
        assert!(find("S").is_some(), "大小写不敏感");
        assert!(find("xl").is_some());
        assert!(find("xxl").is_none());
    }

    /// 并行度必须等于总槽位：否则"提交就卡在 not enough slots"。
    #[test]
    fn parallelism_always_fits_slots() {
        for t in TIERS {
            assert_eq!(
                t.tm_replicas * t.slots_per_tm,
                t.parallelism,
                "档位 {} 的并行度与槽位总量不一致",
                t.id
            );
        }
    }

    /// 档位要单调递增：不能出现 L 比 M 还小这种"升级反而降配"。
    #[test]
    fn tiers_are_monotonic() {
        let cpu = |t: &Tier| t.tm_cpu.parse::<f64>().unwrap() * t.tm_replicas as f64;
        for w in TIERS.windows(2) {
            assert!(
                cpu(&w[1]) >= cpu(&w[0]),
                "{} 的 TM 总核数不应少于 {}",
                w[1].id,
                w[0].id
            );
            assert!(w[1].parallelism >= w[0].parallelism);
        }
    }

    #[test]
    fn spec_fragment_matches_tier() {
        let t = find("l").unwrap();
        let s = spec_of(t);
        assert_eq!(s["taskManager"]["replicas"], 3);
        assert_eq!(
            s["flinkConfiguration"]["taskmanager.numberOfTaskSlots"],
            "2"
        );
        assert_eq!(s["job"]["parallelism"], 6);
        assert_eq!(s["jobManager"]["resource"]["memory"], "4Gi");
    }

    #[test]
    fn detect_round_trips() {
        for t in TIERS {
            let got = detect(Some(t.parallelism), Some(t.tm_replicas * t.slots_per_tm));
            assert_eq!(got.map(|x| x.id), Some(t.id));
        }
        assert!(detect(Some(3), Some(9)).is_none(), "对不上就不猜");
        assert!(detect(None, Some(4)).is_none());
    }
}
