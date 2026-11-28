//! autoscaler 的 `flinkConfiguration` 键映射表。
//!
//! operator 的 autoscaler 参数是 `flinkConfiguration` 里的字符串键（`job.autoscaler.*`）。
//! 键名写错不会报错，而是被 **operator 静默忽略** —— 现象是"开了 autoscaler 却不生效"。
//! 因此键名集中成常量表并由单测钉死，改动时先红后绿。

use serde::Deserialize;
use serde_json::{Map, Value};

pub const K_ENABLED: &str = "job.autoscaler.scaling.enabled";
/// 目标利用率。**键名以 operator 源码为准**：`utilization.target`（AutoScalerOptions:99），
/// `target.utilization` 只是 deprecated 别名——老版本 operator 根本不认它。
/// 本项目早期写的是别名，在旧 operator 上会被静默忽略（"设了不生效"）。
pub const K_UTILIZATION: &str = "job.autoscaler.utilization.target";
/// 历史别名（只用于读取/体检时提示迁移，写入一律用上面的正名）。
pub const K_UTILIZATION_LEGACY: &str = "job.autoscaler.target.utilization";
pub const K_UTILIZATION_MIN: &str = "job.autoscaler.utilization.min";
pub const K_UTILIZATION_MAX: &str = "job.autoscaler.utilization.max";
pub const K_METRICS_WINDOW: &str = "job.autoscaler.metrics.window";
pub const K_STABILIZATION: &str = "job.autoscaler.stabilization.interval";
pub const K_SCALE_UP_FACTOR: &str = "job.autoscaler.scale-up.max-factor";
pub const K_SCALE_DOWN_FACTOR: &str = "job.autoscaler.scale-down.max-factor";
pub const K_SCALE_DOWN_INTERVAL: &str = "job.autoscaler.scale-down.interval";
pub const K_VERTEX_MIN: &str = "job.autoscaler.vertex.min-parallelism";
pub const K_VERTEX_MAX: &str = "job.autoscaler.vertex.max-parallelism";
pub const K_VERTEX_EXCLUDE: &str = "job.autoscaler.vertex.exclude.ids";
/// 集群级上限：不加这个，autoscaler 会把整个集群吃满（扩容没有天花板）。
pub const K_QUOTA_CPU: &str = "job.autoscaler.quota.cpu";
pub const K_QUOTA_MEMORY: &str = "job.autoscaler.quota.memory";
/// 追数据期间的等待时间：追赶阶段不应该继续扩容（越扩越追不上）。
pub const K_CATCH_UP: &str = "job.autoscaler.catch-up.duration";
pub const K_RESTART_LIMIT: &str = "job.autoscaler.restart.time-tracking.limit";

/// 平台认识的 `job.autoscaler.*` 键。
///
/// 用来发现**拼错键名**：operator 对不认识的键是静默忽略的，用户会以为"开了没生效"。
pub const KNOWN_KEYS: &[&str] = &[
    K_ENABLED,
    K_UTILIZATION,
    K_UTILIZATION_MIN,
    K_UTILIZATION_MAX,
    K_METRICS_WINDOW,
    K_STABILIZATION,
    K_SCALE_UP_FACTOR,
    K_SCALE_DOWN_FACTOR,
    K_SCALE_DOWN_INTERVAL,
    K_VERTEX_MIN,
    K_VERTEX_MAX,
    K_VERTEX_EXCLUDE,
    K_QUOTA_CPU,
    K_QUOTA_MEMORY,
    K_CATCH_UP,
    K_RESTART_LIMIT,
];

/// 前端可能传、但 operator **不认识**的键。收到就忽略并在响应里说明，
/// 静默丢弃会让用户以为设置生效了。
pub const UNSUPPORTED_INPUTS: &[(&str, &str)] = &[(
    "excludedPeriods",
    "operator 没有 job.autoscaler.excluded.periods 这个键（早期版本写进去会被忽略）",
)];

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutoscalerBody {
    pub enabled: bool,
    /// 目标利用率（0.1–1.0，默认 0.7）
    pub utilization_target: Option<f64>,
    /// 利用率下限（低于它会缩容）
    pub utilization_min: Option<f64>,
    /// 利用率上限（高于它会扩容）
    pub utilization_max: Option<f64>,
    /// 指标窗口，如 "15m"
    pub metrics_window: Option<String>,
    /// 稳定期，如 "1h"
    pub stabilization_interval: Option<String>,
    /// 单次扩容上限倍数（默认 2.0）
    pub scale_up_max_factor: Option<f64>,
    /// 单次缩容下限倍数（默认 0.6）
    pub scale_down_max_factor: Option<f64>,
    /// 两次缩容的最小间隔，如 "15m"
    pub scale_down_interval: Option<String>,
    pub vertex_min_parallelism: Option<i64>,
    pub vertex_max_parallelism: Option<i64>,
    /// 不参与缩放的顶点 id（逗号分隔）
    pub vertex_exclude_ids: Option<String>,
    /// 集群配额：CPU 核数上限
    pub quota_cpu: Option<f64>,
    /// 集群配额：内存上限，如 "16gb"
    pub quota_memory: Option<String>,
    /// 追数据窗口，如 "15m"
    pub catch_up_duration: Option<String>,
    /// 重启时间追踪上限，如 "1h"
    pub restart_tracking_limit: Option<String>,
    /// operator 不支持，保留字段只为"收到时给一句说明"
    pub excluded_periods: Option<String>,
}

/// 把请求体映射成要写进 `spec.flinkConfiguration` 的键值。
///
/// 返回 `Err(String)` 表示值非法（handler 转 400）；返回 `ignored` 表示
/// 收到了 operator 不认识的输入。
pub fn build_config(body: &AutoscalerBody) -> Result<(Map<String, Value>, Vec<String>), String> {
    let mut cfg = Map::new();
    let mut ignored = Vec::new();

    cfg.insert(
        K_ENABLED.to_string(),
        Value::String(if body.enabled { "true" } else { "false" }.to_string()),
    );

    if let Some(t) = body.utilization_target {
        if !(0.1..=1.0).contains(&t) {
            return Err("utilizationTarget 需在 0.1–1.0".into());
        }
        cfg.insert(K_UTILIZATION.to_string(), Value::String(t.to_string()));
    }
    for (key, val) in [
        (K_UTILIZATION_MIN, body.utilization_min),
        (K_UTILIZATION_MAX, body.utilization_max),
    ] {
        if let Some(v) = val {
            if !(0.0..=1.0).contains(&v) {
                return Err(format!("{key} 需在 0–1.0"));
            }
            cfg.insert(key.to_string(), Value::String(v.to_string()));
        }
    }
    if let (Some(min), Some(max)) = (body.utilization_min, body.utilization_max) {
        if min > max {
            return Err("utilizationMin 不能大于 utilizationMax".into());
        }
    }
    for (key, val) in [
        (K_METRICS_WINDOW, &body.metrics_window),
        (K_STABILIZATION, &body.stabilization_interval),
        (K_SCALE_DOWN_INTERVAL, &body.scale_down_interval),
        (K_CATCH_UP, &body.catch_up_duration),
        (K_RESTART_LIMIT, &body.restart_tracking_limit),
    ] {
        if let Some(v) = val {
            let v = v.trim();
            if v.is_empty() {
                return Err(format!("{key} 不能为空"));
            }
            if !v.chars().any(|c| c.is_ascii_alphabetic()) {
                // operator 用 Flink 的 Duration 解析：`900` 会被当成 900ms，几乎总是笔误
                return Err(format!("{key}={v} 缺少时间单位（如 15m / 1h）"));
            }
            cfg.insert(key.to_string(), Value::String(v.to_string()));
        }
    }
    if let Some(f) = body.scale_up_max_factor {
        if f < 1.0 {
            return Err("scaleUpMaxFactor 不能小于 1.0".into());
        }
        cfg.insert(K_SCALE_UP_FACTOR.to_string(), Value::String(f.to_string()));
    }
    if let Some(f) = body.scale_down_max_factor {
        if !(0.0..=1.0).contains(&f) {
            return Err("scaleDownMaxFactor 需在 0–1.0".into());
        }
        cfg.insert(
            K_SCALE_DOWN_FACTOR.to_string(),
            Value::String(f.to_string()),
        );
    }

    match (body.vertex_min_parallelism, body.vertex_max_parallelism) {
        (Some(min), Some(max)) if min > max => {
            return Err("vertexMinParallelism 不能大于 vertexMaxParallelism".into());
        }
        _ => {}
    }
    if let Some(p) = body.vertex_min_parallelism {
        if p <= 0 {
            return Err("vertexMinParallelism 必须大于 0".into());
        }
        cfg.insert(K_VERTEX_MIN.to_string(), Value::String(p.to_string()));
    }
    if let Some(p) = body.vertex_max_parallelism {
        if p <= 0 {
            return Err("vertexMaxParallelism 必须大于 0".into());
        }
        cfg.insert(K_VERTEX_MAX.to_string(), Value::String(p.to_string()));
    }
    if let Some(ids) = &body.vertex_exclude_ids {
        let cleaned: Vec<&str> = ids
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if !cleaned.is_empty() {
            cfg.insert(
                K_VERTEX_EXCLUDE.to_string(),
                Value::String(cleaned.join(",")),
            );
        }
    }
    if let Some(cpu) = body.quota_cpu {
        if cpu < 0.0 {
            return Err("quotaCpu 不能为负".into());
        }
        cfg.insert(K_QUOTA_CPU.to_string(), Value::String(cpu.to_string()));
    }
    if let Some(mem) = &body.quota_memory {
        let mem = mem.trim();
        if mem.is_empty() {
            return Err("quotaMemory 不能为空".into());
        }
        cfg.insert(K_QUOTA_MEMORY.to_string(), Value::String(mem.to_string()));
    }

    if body.excluded_periods.is_some() {
        for (field, why) in UNSUPPORTED_INPUTS {
            ignored.push(format!("{field}：{why}"));
        }
    }

    Ok((cfg, ignored))
}

/// operator 认识、但平台**没有做成表单字段**的键（前缀匹配）。
///
/// 为什么需要这张表：体检的依据是"键在不在已知列表里"，而 operator 有 40+ 个
/// `job.autoscaler.*` 键。只认 16 个会把合法的 `job.autoscaler.memory.tuning.enabled`、
/// `job.autoscaler.history.max.age` 全判成"拼错"——体检变成噪音，最后没人看。
/// 这张表来自 `AutoScalerOptions`（operator 源码），按前缀放过。
const OPERATOR_KNOWN_PREFIXES: &[&str] = &[
    "job.autoscaler.metrics.",
    "job.autoscaler.scaling.",
    "job.autoscaler.restart.time",
    "job.autoscaler.restart.time-tracking.",
    "job.autoscaler.backlog-processing.",
    "job.autoscaler.observed-true-processing-rate.",
    "job.autoscaler.observed-scalability.",
    "job.autoscaler.history.",
    "job.autoscaler.memory.",
    "job.autoscaler.excluded.periods",
    "job.autoscaler.utilization.",
    "job.autoscaler.target.utilization",
    "job.autoscaler.vertex.",
    "job.autoscaler.quota.",
    "job.autoscaler.catch-up.",
    "job.autoscaler.flink.rest-client.timeout",
    "job.autoscaler.stabilization.",
    "job.autoscaler.scale-up.",
    "job.autoscaler.scale-down.",
];

/// 平台确认**不存在**的键（写进去会被 operator 静默忽略）。
const KNOWN_BAD_KEYS: &[(&str, &str)] = &[(
    "job.autoscaler.excluded.periods",
    "operator 没有这个键（多次版本都对不上），写了也不会生效",
)];

/// 这个键是否属于 operator 认识的命名空间。
fn known_to_operator(key: &str) -> bool {
    KNOWN_KEYS.contains(&key)
        || OPERATOR_KNOWN_PREFIXES
            .iter()
            .any(|p| key == *p || key.starts_with(p))
}

///
/// 这是"缩放没生效"这类问题唯一能在**不看重放**的情况下查出来的手段：
/// operator 不报错，只在日志里当"未知配置项"跳过。
pub fn audit_config(cfg: &std::collections::BTreeMap<String, String>) -> Vec<String> {
    let mut out = Vec::new();
    for k in cfg.keys() {
        if !k.starts_with("job.autoscaler") {
            continue;
        }
        // 先判"确定不存在"的键（给出明确原因），再判"operator 认识但平台没建模"
        if let Some((_, why)) = KNOWN_BAD_KEYS.iter().find(|(bad, _)| bad == k) {
            out.push(format!("{k}：{why}"));
            continue;
        }
        if k == K_UTILIZATION_LEGACY {
            out.push(format!(
                "{k} 是 operator 的 deprecated 别名，老的 operator 不认；请迁移到 {K_UTILIZATION}"
            ));
            continue;
        }
        if !known_to_operator(k) {
            out.push(format!(
                "{k} 不在 operator 的已知键里（会被静默忽略；多半是拼错，或用了更新版本的 operator）"
            ));
        }
    }
    let enabled = cfg.get(K_ENABLED).map(|v| v == "true").unwrap_or(false);
    if enabled && !cfg.contains_key(K_QUOTA_CPU) && !cfg.contains_key(K_QUOTA_MEMORY) {
        out.push(
            "开了 autoscaler 但没设 job.autoscaler.quota.cpu / quota.memory：扩容没天花板，可能把集群吃满"
                .to_string(),
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body() -> AutoscalerBody {
        AutoscalerBody {
            enabled: true,
            utilization_target: None,
            utilization_min: None,
            utilization_max: None,
            metrics_window: None,
            stabilization_interval: None,
            scale_up_max_factor: None,
            scale_down_max_factor: None,
            scale_down_interval: None,
            vertex_min_parallelism: None,
            vertex_max_parallelism: None,
            vertex_exclude_ids: None,
            quota_cpu: None,
            quota_memory: None,
            catch_up_duration: None,
            restart_tracking_limit: None,
            excluded_periods: None,
        }
    }

    #[test]
    fn key_table_matches_operator_names() {
        // 官方键名（写错会被 operator 静默忽略，所以逐条钉死）
        // 依据：flink-autoscaler/.../AutoScalerOptions.java
        assert_eq!(K_ENABLED, "job.autoscaler.scaling.enabled");
        assert_eq!(K_UTILIZATION, "job.autoscaler.utilization.target");
        assert_eq!(K_UTILIZATION_LEGACY, "job.autoscaler.target.utilization");
        assert_eq!(K_METRICS_WINDOW, "job.autoscaler.metrics.window");
        assert_eq!(K_STABILIZATION, "job.autoscaler.stabilization.interval");
        assert_eq!(K_SCALE_UP_FACTOR, "job.autoscaler.scale-up.max-factor");
        assert_eq!(K_SCALE_DOWN_FACTOR, "job.autoscaler.scale-down.max-factor");
        assert_eq!(K_VERTEX_MIN, "job.autoscaler.vertex.min-parallelism");
        assert_eq!(K_VERTEX_MAX, "job.autoscaler.vertex.max-parallelism");
        assert_eq!(K_QUOTA_CPU, "job.autoscaler.quota.cpu");
        assert_eq!(K_CATCH_UP, "job.autoscaler.catch-up.duration");
    }

    #[test]
    fn enabled_flag_is_written_as_string() {
        let mut b = body();
        b.enabled = false;
        let (cfg, _) = build_config(&b).unwrap();
        assert_eq!(cfg.get(K_ENABLED).unwrap(), &Value::String("false".into()));
        assert!(!cfg.contains_key("job.autoscaler.enabled"), "旧键不能再写");
    }

    /// 曾经这里是反的：以为 `target.utilization` 才是正名，于是断言"不要写 utilization.target"。
    /// 查 operator 源码（AutoScalerOptions:99-107）后确认正名是 `utilization.target`，
    /// `target.utilization` 只是 deprecated 别名——老 operator 不认，写了等于没设。
    #[test]
    fn utilization_is_written_with_the_canonical_key() {
        let mut b = body();
        b.utilization_target = Some(0.75);
        let (cfg, _) = build_config(&b).unwrap();
        assert_eq!(
            cfg.get(K_UTILIZATION).unwrap(),
            &Value::String("0.75".into())
        );
        assert!(
            !cfg.contains_key(K_UTILIZATION_LEGACY),
            "不能再用 deprecated 别名写入"
        );
    }

    #[test]
    fn excluded_periods_is_ignored_but_reported() {
        let mut b = body();
        b.excluded_periods = Some("12:00-13:00".into());
        let (cfg, ignored) = build_config(&b).unwrap();
        assert!(!cfg.contains_key("job.autoscaler.excluded.periods"));
        assert_eq!(ignored.len(), 1);
        assert!(ignored[0].contains("excludedPeriods"));
    }

    #[test]
    fn invalid_values_are_rejected() {
        let mut b = body();
        b.utilization_target = Some(1.5);
        assert!(build_config(&b).is_err());

        let mut b = body();
        b.scale_down_max_factor = Some(1.5);
        assert!(build_config(&b).is_err());

        let mut b = body();
        b.vertex_min_parallelism = Some(4);
        b.vertex_max_parallelism = Some(2);
        assert!(build_config(&b).is_err());

        let mut b = body();
        b.vertex_min_parallelism = Some(0);
        assert!(build_config(&b).is_err());
    }

    #[test]
    fn full_body_produces_all_keys() {
        let b = AutoscalerBody {
            enabled: true,
            utilization_target: Some(0.7),
            utilization_min: Some(0.3),
            utilization_max: Some(0.9),
            metrics_window: Some("15m".into()),
            stabilization_interval: Some("1h".into()),
            scale_up_max_factor: Some(2.0),
            scale_down_max_factor: Some(0.6),
            scale_down_interval: Some("15m".into()),
            vertex_min_parallelism: Some(1),
            vertex_max_parallelism: Some(8),
            vertex_exclude_ids: Some("v1, v3".into()),
            quota_cpu: Some(8.0),
            quota_memory: Some("32gb".into()),
            catch_up_duration: Some("15m".into()),
            restart_tracking_limit: Some("1h".into()),
            excluded_periods: None,
        };
        let (cfg, ignored) = build_config(&b).unwrap();
        assert_eq!(cfg.len(), 16, "16 个官方键都要写：{cfg:?}");
        assert!(ignored.is_empty());
        // 配额与排除项：生产上不加这两组，autoscaler 会吃满集群 / 缩放不该动的算子
        assert_eq!(cfg.get(K_QUOTA_CPU).unwrap(), &Value::String("8".into()));
        assert_eq!(
            cfg.get(K_QUOTA_MEMORY).unwrap(),
            &Value::String("32gb".into())
        );
        assert_eq!(
            cfg.get(K_VERTEX_EXCLUDE).unwrap(),
            &Value::String("v1,v3".into()),
            "逗号后空格要去掉"
        );
    }

    #[test]
    fn duration_without_unit_is_rejected() {
        let mut b = body();
        b.metrics_window = Some("900".into());
        let err = build_config(&b).unwrap_err();
        assert!(err.contains("单位"), "{err}");
    }

    #[test]
    fn quota_must_not_be_negative_and_memory_not_empty() {
        let mut b = body();
        b.quota_cpu = Some(-1.0);
        assert!(build_config(&b).is_err());

        let mut b = body();
        b.quota_memory = Some("   ".into());
        assert!(build_config(&b).is_err());
    }

    #[test]
    fn utilization_min_must_not_exceed_max() {
        let mut b = body();
        b.utilization_min = Some(0.9);
        b.utilization_max = Some(0.5);
        assert!(build_config(&b).is_err());
    }

    /// operator 对拼错的键是**静默忽略**的：这条体检是唯一能提前发现的办法。
    #[test]
    fn audit_flags_unknown_keys_and_missing_quota() {
        let mut cfg = std::collections::BTreeMap::new();
        cfg.insert(K_ENABLED.to_string(), "true".to_string());
        cfg.insert(K_UTILIZATION_LEGACY.to_string(), "0.7".to_string()); // deprecated 别名
        let warns = audit_config(&cfg);
        assert!(
            warns
                .iter()
                .any(|w| w.contains("target.utilization") && w.contains("迁移")),
            "旧别名要给迁移提示：{warns:?}"
        );
        assert!(
            warns.iter().any(|w| w.contains("quota")),
            "没有配额要告警：{warns:?}"
        );
    }

    #[test]
    fn audit_is_quiet_when_config_is_sane() {
        let mut cfg = std::collections::BTreeMap::new();
        cfg.insert(K_ENABLED.to_string(), "true".to_string());
        cfg.insert(K_QUOTA_CPU.to_string(), "8".to_string());
        cfg.insert(K_UTILIZATION.to_string(), "0.7".to_string());
        assert!(audit_config(&cfg).is_empty(), "{:?}", audit_config(&cfg));
    }

    /// operator 有 40+ 个键，平台只建模 16 个：其余合法键不能被当成拼错。
    /// 否则体检天天报噪音，最后没人看。
    #[test]
    fn audit_does_not_flag_valid_keys_the_platform_did_not_model() {
        let mut cfg = std::collections::BTreeMap::new();
        cfg.insert(K_ENABLED.to_string(), "true".to_string());
        cfg.insert(K_QUOTA_CPU.to_string(), "8".to_string());
        for k in [
            "job.autoscaler.memory.tuning.enabled",
            "job.autoscaler.history.max.age",
            "job.autoscaler.metrics.busy-time.aggregator",
            "job.autoscaler.observed-scalability.enabled",
            "job.autoscaler.vertex.exclude.ids",
            "job.autoscaler.flink.rest-client.timeout",
        ] {
            cfg.insert(k.to_string(), "x".to_string());
        }
        let w = audit_config(&cfg);
        assert!(w.is_empty(), "合法键不该被报：{w:?}");
    }

    #[test]
    fn audit_still_catches_typos() {
        let mut cfg = std::collections::BTreeMap::new();
        cfg.insert(
            "job.autoscaler.target.utilisation".to_string(),
            "0.7".to_string(),
        );
        let w = audit_config(&cfg);
        assert!(w.iter().any(|x| x.contains("utilisation")), "{w:?}");
    }
}
