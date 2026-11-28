//! 版本兼容矩阵：**一个作业/会话集群在当前 Flink 版本与当前集群的 CRD 下能用到哪些特性**。
//!
//! 为什么要有这一层：平台宣称"operator 支持哪些 Flink 版本就跑哪些"，但特性是分版本的
//! ——SQL 工作台要 1.16 的 SQL Gateway，火焰图要 1.18 的 async-profiler 端点，
//! 快照 CR 要集群里真的装了 `FlinkStateSnapshot`。把判断散落在各 handler / 前端里，
//! 结果必然是"点进去 404 或 400"，用户不知道是版本问题还是真故障。
//!
//! 这里只做**声明**（表 + 求值），不做 UI。前端拿 `available` 决定灰化，
//! 后端拿它决定给不给入口，两边同一个事实源。
//!
//! 事实边界（刻意不猜）：
//! - 版本门槛只写**有明确出处**的几条（Flink 官方 release notes / 我们自己的实测）；
//! - CRD 类特性看**集群里有没有这个 CRD**，而不是猜 operator 版本号；
//! - 猜不到的（例如各 operator 版本对 autoscaler 键的支持）不写进表里，
//!   留给 `autoscaler::audit_config` 用"键是否存在"来判。
use flinkops_types::FeatureState;

/// 一条特性的声明。
#[derive(Debug, Clone, Copy)]
pub struct FeatureSpec {
    /// 机读 id（前端按它灰化入口）
    pub id: &'static str,
    pub label: &'static str,
    /// 需要的最低 Flink 次版本（1.16 → 16）；`None` = 与 Flink 版本无关
    pub min_flink_minor: Option<u32>,
    /// 需要集群里存在某个 CRD（`None` = 不需要）
    pub requires_kind: Option<&'static str>,
    /// 给用户看的说明（为什么不可用 / 用了会怎样）
    pub note: &'static str,
}

/// 特性表。**改动这里等于改契约**：前端按 `id` 匹配，别随手改名。
pub const FEATURES: &[FeatureSpec] = &[
    FeatureSpec {
        id: "sql_gateway",
        label: "SQL 工作台（SQL Gateway）",
        min_flink_minor: Some(16),
        requires_kind: None,
        note: "SQL 工作台基于 Flink 1.16 的 SQL Gateway REST（/v1/sessions）；更低版本只能用 JAR 提交",
    },
    FeatureSpec {
        id: "watermark_alignment",
        label: "水位线对齐",
        min_flink_minor: Some(16),
        requires_kind: None,
        note: "pipeline.watermark-alignment 从 1.16 起可用；更低版本多源进度不齐时窗口会一直不触发",
    },
    FeatureSpec {
        id: "async_profiler",
        label: "火焰图 / async-profiler",
        min_flink_minor: Some(18),
        requires_kind: None,
        note: "顶点火焰图与 async-profiler 端点从 Flink 1.18 起提供",
    },
    FeatureSpec {
        id: "unaligned_checkpoints",
        label: "非对齐 checkpoint",
        min_flink_minor: Some(11),
        requires_kind: None,
        note: "execution.checkpointing.unaligned 从 1.11 起可用；反压重时能显著缩短 checkpoint",
    },
    FeatureSpec {
        id: "snapshot_crd",
        label: "快照 CR（FlinkStateSnapshot）",
        min_flink_minor: None,
        requires_kind: Some("flinkstatesnapshots"),
        note: "集群里没有 FlinkStateSnapshot CRD 时，平台会退回直接打 JobManager REST，快照不会进快照列表",
    },
    FeatureSpec {
        id: "blue_green_crd",
        label: "蓝绿部署（FlinkBlueGreenDeployment）",
        min_flink_minor: None,
        requires_kind: Some("flinkbluegreendeployments"),
        note: "缺少该 CRD 时蓝绿入口不可用（operator 版本较旧）",
    },
    FeatureSpec {
        id: "session_job_crd",
        label: "会话作业（FlinkSessionJob）",
        min_flink_minor: None,
        requires_kind: Some("flinksessionjobs"),
        note: "缺少该 CRD 时无法把作业提交到会话集群",
    },
];

/// 从 `v1_19` / `1.19.1` / `v2_0` 里取 (major, minor)。
///
/// 与 `crate::flink_minor` 的区别：这里更宽容（接受 `1.19.1` 这种镜像 tag 形态），
/// 而且**必须保留 major**：Flink 2.x 的次版本号（如 `2.0`）比 1.19 小，
/// 只比 minor 会把 2.0 误判成"太旧"，从而把 2.x 集群上的入口全部置灰。
pub fn flink_parts(v: &str) -> Option<(u32, u32)> {
    let t = v.trim().trim_start_matches('v').trim_start_matches('V');
    if t.is_empty() {
        return None;
    }
    let mut parts = t.split(['_', '.']);
    let major = parts.next()?.parse::<u32>().ok()?;
    match parts.next() {
        // v1_19 → ("1","19")
        Some(minor) => minor.parse::<u32>().ok().map(|m| (major, m)),
        // 只有一段（"1" / "19"）：当成本地次版本号用（老调用方按 minor 传）
        None => None,
    }
}

/// 兼容旧调用方：只取次版本号。
///
/// ⚠️ 不要用它做版本门槛判断（会丢掉 major）——用 `flink_parts`。
pub fn flink_minor(v: &str) -> Option<u32> {
    flink_parts(v).map(|(_, m)| m).or_else(|| {
        let t = v.trim().trim_start_matches('v').trim_start_matches('V');
        t.parse::<u32>().ok()
    })
}

/// 版本是否满足"至少 1.`need`"。
///
/// 规则：major ≥ 2 一律满足（2.x 是 1.x 的后继）；major == 1 比 minor；
/// major == 0 或解析失败 = 未知，按不满足处理。
fn satisfies(at_least_1_minor: u32, have: Option<(u32, u32)>) -> bool {
    match have {
        Some((major, minor)) => major > 1 || (major == 1 && minor >= at_least_1_minor),
        None => false,
    }
}

/// 观测到的 kind 是否匹配声明的复数资源名。
///
/// 认三种写法：`flinkstatesnapshots`（复数）、`FlinkStateSnapshot`（Kind）、
/// `flink.apache.org/flinkstatesnapshots`（带 group）。大小写不敏感。
fn kind_matches(observed: &str, want_plural: &str) -> bool {
    let lower = observed.to_ascii_lowercase();
    let tail = lower.rsplit('/').next().unwrap_or(&lower);
    tail == want_plural || format!("{tail}s") == want_plural
}

/// 求值：给定 Flink 版本与集群里实际存在的 CRD，返回每个特性是否可用。
///
/// `kinds` 用 CRD 的**复数资源名**（`flinkstatesnapshots`），大小写不敏感；
/// 空数组表示"不知道集群有什么 CRD"——这时 CRD 类特性一律判不可用并说明，
/// 不能默认可用（否则用户在缺 CRD 的集群上点按钮只会拿到 404）。
pub fn evaluate(flink_version: Option<&str>, kinds: &[String]) -> Vec<FeatureState> {
    let have = flink_version.and_then(flink_parts);
    FEATURES
        .iter()
        .map(|f| {
            let mut blocked: Vec<String> = Vec::new();
            if let Some(need) = f.min_flink_minor {
                match have {
                    None => blocked.push("读不到 Flink 版本".to_string()),
                    Some((major, minor)) if !satisfies(need, have) => {
                        blocked.push(format!("需要 Flink 1.{need}+（当前 {major}.{minor}）"))
                    }
                    Some(_) => {}
                }
            }
            if let Some(kind) = f.requires_kind {
                // 集群里能拿到的形态不止一种，真机实测就踩过一次：
                // - `supported_kinds()` 返回 **Kind 名**（`FlinkStateSnapshot`）；
                // - 有些实现返回**复数资源名**（`flinkstatesnapshots`）；
                // - 带 group 的形态（`flink.apache.org/…`）。
                // 早期只比复数资源名，于是"集群明明有 CRD，界面却说没有"。
                let present = kinds.iter().any(|k| kind_matches(k, kind));
                if !present {
                    blocked.push(format!("集群里没有 {kind} CRD"));
                }
            }
            FeatureState {
                id: f.id.to_string(),
                label: f.label.to_string(),
                available: blocked.is_empty(),
                reason: if blocked.is_empty() {
                    None
                } else {
                    Some(format!("{}；{}", blocked.join("，"), f.note))
                },
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_parsing_handles_operator_and_image_forms() {
        assert_eq!(flink_parts("v1_19"), Some((1, 19)));
        assert_eq!(flink_parts("1.19.1"), Some((1, 19)));
        assert_eq!(flink_parts("1.16"), Some((1, 16)));
        assert_eq!(flink_parts("v2_0"), Some((2, 0)));
        assert_eq!(flink_parts(""), None);
        assert_eq!(flink_parts("latest"), None);
        // 兼容入口仍然只给次版本号
        assert_eq!(flink_minor("v1_19"), Some(19));
        assert_eq!(flink_minor("v2_0"), Some(0));
    }

    /// Flink 2.x 是 1.x 的后继：次版本号 0 < 16，只比 minor 会把 2.0 全判成"太旧"。
    #[test]
    fn flink_2x_satisfies_1_x_features() {
        let kinds: Vec<String> = vec!["flinkdeployments".into()];
        let f = evaluate(Some("v2_0"), &kinds);
        for id in ["sql_gateway", "async_profiler", "watermark_alignment"] {
            let s = f.iter().find(|x| x.id == id).unwrap();
            assert!(s.available, "{id} 在 2.0 上应可用：{:?}", s.reason);
        }
    }

    /// 之前有个越界判断：只要 kinds 里出现裸 group 名，所有 CRD 特性就放行。
    /// 真机形态：`supported_kinds()` 返回 Kind 名（FlinkStateSnapshot），
    /// 早期只认复数资源名 → 集群明明有 CRD，界面却说没有（三个入口全被误置灰）。
    #[test]
    fn crd_features_accept_kind_names_from_real_cluster() {
        let kinds: Vec<String> = vec![
            "FlinkDeployment".into(),
            "FlinkSessionJob".into(),
            "FlinkStateSnapshot".into(),
            "FlinkBlueGreenDeployment".into(),
        ];
        let f = evaluate(Some("v1_15"), &kinds);
        for id in ["snapshot_crd", "blue_green_crd", "session_job_crd"] {
            let s = f.iter().find(|x| x.id == id).unwrap();
            assert!(s.available, "{id} 应该可用：{:?}", s.reason);
        }
    }

    #[test]
    fn kind_matching_is_case_and_form_insensitive() {
        assert!(kind_matches("FlinkStateSnapshot", "flinkstatesnapshots"));
        assert!(kind_matches("flinkstatesnapshots", "flinkstatesnapshots"));
        assert!(kind_matches(
            "flink.apache.org/flinkstatesnapshots",
            "flinkstatesnapshots"
        ));
        assert!(!kind_matches("FlinkDeployment", "flinkstatesnapshots"));
    }

    #[test]
    fn group_name_alone_does_not_unlock_crd_features() {
        let kinds: Vec<String> = vec!["flink.apache.org".into()];
        let f = evaluate(Some("v1_19"), &kinds);
        for id in ["snapshot_crd", "blue_green_crd", "session_job_crd"] {
            assert!(!f.iter().find(|x| x.id == id).unwrap().available, "{id}");
        }
    }

    #[test]
    fn sql_gateway_requires_1_16() {
        let kinds: Vec<String> = vec!["flinkdeployments".into()];
        let f = evaluate(Some("v1_15"), &kinds);
        let gw = f.iter().find(|x| x.id == "sql_gateway").unwrap();
        assert!(!gw.available);
        assert!(gw.reason.as_deref().unwrap_or("").contains("1.16"));

        let f = evaluate(Some("v1_16"), &kinds);
        assert!(f.iter().find(|x| x.id == "sql_gateway").unwrap().available);
    }

    /// 用户明确说过：SQL 工作台只服务 1.16+，不打算兼容更早版本。
    /// 这条断言把这个产品决策钉在代码里。
    #[test]
    fn async_profiler_requires_1_18() {
        let kinds: Vec<String> = vec![];
        assert!(
            !evaluate(Some("v1_17"), &kinds)
                .iter()
                .find(|x| x.id == "async_profiler")
                .unwrap()
                .available
        );
        assert!(
            evaluate(Some("v1_18"), &kinds)
                .iter()
                .find(|x| x.id == "async_profiler")
                .unwrap()
                .available
        );
    }

    #[test]
    fn crd_features_depend_on_observed_kinds() {
        let with: Vec<String> = vec!["flinkdeployments".into(), "flinkstatesnapshots".into()];
        let without: Vec<String> = vec!["flinkdeployments".into()];
        assert!(
            evaluate(Some("v1_19"), &with)
                .iter()
                .find(|x| x.id == "snapshot_crd")
                .unwrap()
                .available
        );
        let missing = evaluate(Some("v1_19"), &without);
        let s = missing
            .iter()
            .find(|x| x.id == "snapshot_crd")
            .expect("snapshot_crd 必须在特性表里");
        assert!(!s.available);
        assert!(s.reason.as_deref().unwrap_or("").contains("CRD"));
    }

    /// 不知道集群 CRD 时不能默认"可用"：否则用户点了按钮只会拿到 404。
    #[test]
    fn unknown_kinds_means_crd_features_unavailable() {
        let f = evaluate(None, &[]);
        for id in ["snapshot_crd", "blue_green_crd", "session_job_crd"] {
            assert!(!f.iter().find(|x| x.id == id).unwrap().available, "{id}");
        }
    }

    #[test]
    fn group_kind_form_is_also_accepted() {
        let kinds: Vec<String> = vec!["flink.apache.org/flinkbluegreendeployments".into()];
        assert!(
            evaluate(Some("v1_19"), &kinds)
                .iter()
                .find(|x| x.id == "blue_green_crd")
                .unwrap()
                .available
        );
    }

    #[test]
    fn every_spec_id_is_unique_and_documented() {
        let mut ids: Vec<&str> = FEATURES.iter().map(|f| f.id).collect();
        ids.sort_unstable();
        let before = ids.len();
        ids.dedup();
        assert_eq!(before, ids.len(), "特性 id 必须唯一（前端按 id 匹配）");
        for f in FEATURES {
            assert!(!f.label.is_empty(), "{} 缺 label", f.id);
            assert!(!f.note.is_empty(), "{} 缺 note", f.id);
        }
    }
}
