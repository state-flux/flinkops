// 生成 crates/flinkops-core/src/upstream.rs（上游对照表）。
// 输入：data/_upstream-keys.json（由 _extract-upstream-keys.cjs 从 operator 源码抽取）
// 输出：Rust 常量表，逐条带 origin，便于人工复核。
const fs = require("fs");
const path = require("path");

const ROOT = path.join(__dirname, "..", "..");
const src = JSON.parse(fs.readFileSync(path.join(ROOT, "scripts/upstream/_raw-keys.json"), "utf8"));

// Flink 常量 → 键名（只映射本平台已确认的；不确定的留 null，宁缺勿猜）
const FLINK_KEY_MAP = {
  "CheckpointingOptions.CHECKPOINTS_DIRECTORY": "state.checkpoints.dir",
  "CheckpointingOptions.SAVEPOINT_DIRECTORY": "state.savepoints.dir",
  "CheckpointingOptions.MAX_RETAINED_CHECKPOINTS": "state.checkpoints.num-retained",
  "CheckpointingOptions.INCREMENTAL_CHECKPOINTS": "state.backend.incremental",
  "CheckpointingOptions.CHECKPOINT_STORAGE": null,
  "CheckpointingOptions.CHECKPOINTING_INTERVAL": null,
  "ExecutionCheckpointingOptions.CHECKPOINTING_INTERVAL": "execution.checkpointing.interval",
  "ExecutionCheckpointingOptions.CHECKPOINTING_TIMEOUT": "execution.checkpointing.timeout",
  "ExecutionCheckpointingOptions.CHECKPOINTING_MODE": "execution.checkpointing.mode",
  "ExecutionCheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS": "execution.checkpointing.min-pause",
  "ExecutionCheckpointingOptions.MAX_CONCURRENT_CHECKPOINTS": "execution.checkpointing.max-concurrent-checkpoints",
  "ExecutionCheckpointingOptions.TOLERABLE_FAILURE_NUMBER": "execution.checkpointing.tolerable-failed-checkpoints",
  "ExecutionCheckpointingOptions.EXTERNALIZED_CHECKPOINT": "execution.checkpointing.externalized-checkpoint-retention",
  "ExecutionCheckpointingOptions.UNALIGNED_CHECKPOINTS": "execution.checkpointing.unaligned",
  "ExecutionCheckpointingOptions.ALIGNMENT_TIMEOUT": "execution.checkpointing.alignment-timeout",
  "ExecutionCheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH":
    "execution.checkpointing.checkpoints-after-tasks-finish",
  "HighAvailabilityOptions.HA_MODE": "high-availability",
  "HighAvailabilityOptions.HA_STORAGE_DIRECTORY": "high-availability.storageDir",
  "HighAvailabilityOptions.HA_CLUSTER_ID": null,
  "StateBackendOptions.STATE_BACKEND": "state.backend",
  "JobManagerOptions.SCHEDULER": "jobmanager.scheduler",
  "RestartStrategyOptions.RESTART_STRATEGY": "restart-strategy",
  "RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS": "restart-strategy.fixed-delay.attempts",
};

const esc = (s) => String(s).replace(/\\/g, "\\\\").replace(/"/g, '\\"');

function opRows() {
  return src.operator
    .map((k) => {
      // 源码里别名可能写成裸后缀（K8S_OP_CONF_PREFIX + "x"），统一补前缀
      const aliases = (k.deprecatedAliases || [])
        .map((a) => (a.startsWith("kubernetes.operator.") ? a : `kubernetes.operator.${a}`))
        .filter((a) => a.length > "kubernetes.operator.".length);
      const aliasLit = aliases.length ? `&[${aliases.map((a) => `"${esc(a)}"`).join(", ")}]` : "&[]";
      const def = k.default == null ? "" : esc(k.default.replace(/\s+/g, " "));
      return `    OperatorKey {
        name: "${esc(k.name)}",
        constant: "${esc(k.constant || "")}",
        default: "${def}",
        deprecated_aliases: ${aliasLit},
        origin: "${esc(k.origin)}",
    },`;
    })
    .join("\n");
}

function flinkRows() {
  return src.flinkRefs
    .map((r) => {
      const key = FLINK_KEY_MAP[r.constant] ?? null;
      const keyLit = key ? `Some("${esc(key)}")` : "None";
      return `    FlinkOptionRef {
        option: "${esc(r.constant)}",
        key: ${keyLit},
        group: "${esc(r.group)}",
        origin: "${esc(r.origin)}",
    },`;
    })
    .join("\n");
}

const out = `//! **上游对照表**：把"我们写的配置键"钉在 operator 源码上。
//!
//! 这个文件是生成的（生成器：\`data/_extract-upstream-keys.cjs\` + \`data/_gen-upstream-rs.cjs\`），
//! 数据来源是 \`flink-kubernetes-operator\` 源码树（1.17-SNAPSHOT）：
//!
//! - \`OPERATOR_KEYS\`：\`kubernetes.operator.*\` 全量（${src.operator.length} 条），每条带
//!   常量名、默认值、弃用别名与**出处行号**；
//! - \`FLINK_OPTION_REFS\`：operator 源码里**引用到的 Flink 选项常量**（${src.flinkRefs.length} 条），
//!   说明"operator 自己依赖哪些 state./execution.checkpointing./high-availability. 键"；
//! - \`CHECKPOINT_KEYS\` / \`STATE_KEYS\`：本平台实际校验/消费的键（值域以 Flink 为准）。
//!
//! 为什么值得单独一张表：operator 对**不认识的键是静默忽略**的。键名写错、或者用了
//! 老版本才有的键，现象都是"配了没生效"，没有任何报错。有了表才能在提交前拦住这类错误。
//!
//! 复核方式：\`cargo test -p flinkops-core upstream\` 会校验表内每个键的前缀、别名、
//! 以及"分组覆盖了表内全部条目"（不允许有条目落在任何分组之外）。

/// 一条 operator 配置键。
#[derive(Debug, Clone, Copy)]
pub struct OperatorKey {
    /// 完整键名（含 \`kubernetes.operator.\` 前缀）
    pub name: &'static str,
    /// 源码里的常量名（便于对照 Java 代码）
    pub constant: &'static str,
    /// 源码里的默认值（Java 表达式原文，未求值）
    pub default: &'static str,
    /// 同一个选项的历史别名（operator 仍然接受，但写法已过时）
    pub deprecated_aliases: &'static [&'static str],
    /// 出处：\`文件:行号\`
    pub origin: &'static str,
}

/// operator 源码对 Flink 选项常量的引用。
#[derive(Debug, Clone, Copy)]
pub struct FlinkOptionRef {
    /// \`类名.常量名\`
    pub option: &'static str,
    /// 该常量对应的键名；\`None\` = 本平台尚未核对值域（宁缺勿猜）
    pub key: Option<&'static str>,
    /// 所属分组：checkpoint / execution.checkpointing / high-availability / state.backend …
    pub group: &'static str,
    pub origin: &'static str,
}

/// 本平台校验/消费的一个 checkpoint 相关键。
#[derive(Debug, Clone, Copy)]
pub struct SelfKey {
    pub key: &'static str,
    /// Flink 默认值（字符串形式，仅供展示）
    pub default: &'static str,
    pub note: &'static str,
}

pub const K8S_OP_PREFIX: &str = "kubernetes.operator.";

/// \`kubernetes.operator.*\` 全量键表（按字母序）。
pub const OPERATOR_KEYS: &[OperatorKey] = &[
${opRows()}
];

/// operator 引用的 Flink 选项常量。
pub const FLINK_OPTION_REFS: &[FlinkOptionRef] = &[
${flinkRows()}
];

/// checkpoint 键（值域以 Flink 为准；operator 只校验目录相关的几个）。
pub const CHECKPOINT_KEYS: &[SelfKey] = &[
    SelfKey { key: "execution.checkpointing.interval", default: "10 min", note: "间隔；不配 = 不做 checkpoint" },
    SelfKey { key: "execution.checkpointing.timeout", default: "10 min", note: "单次超时；≥ interval 会导致堆积" },
    SelfKey { key: "execution.checkpointing.min-pause", default: "0", note: "两次之间的最小间隔" },
    SelfKey { key: "execution.checkpointing.mode", default: "EXACTLY_ONCE", note: "EXACTLY_ONCE / AT_LEAST_ONCE" },
    SelfKey { key: "execution.checkpointing.max-concurrent-checkpoints", default: "1", note: "并发数；>1 会互相拖慢" },
    SelfKey { key: "execution.checkpointing.tolerable-failed-checkpoints", default: "0", note: "连续失败容忍数" },
    SelfKey { key: "execution.checkpointing.unaligned", default: "false", note: "非对齐 checkpoint；反压重时有用" },
    SelfKey { key: "execution.checkpointing.alignment-timeout", default: "0", note: "对齐超时（配合非对齐）" },
    SelfKey { key: "execution.checkpointing.externalized-checkpoint-retention", default: "NO_EXTERNALIZED_CHECKPOINTS", note: "取消作业时是否保留" },
    SelfKey { key: "execution.checkpointing.checkpoints-after-tasks-finish", default: "false", note: "批作业收尾时是否还做 checkpoint" },
    SelfKey { key: "state.checkpoints.dir", default: "（无）", note: "checkpoint 存储目录；operator 会硬性校验" },
    SelfKey { key: "state.checkpoints.num-retained", default: "1", note: "保留个数；建议 ≥3" },
];

/// 状态后端与恢复相关键。
pub const STATE_KEYS: &[SelfKey] = &[
    SelfKey { key: "state.backend", default: "hashmap", note: "≤1.19 的键名" },
    SelfKey { key: "state.backend.type", default: "hashmap", note: "≥1.20 的键名（旧键会被忽略）" },
    SelfKey { key: "state.backend.incremental", default: "false", note: "增量 checkpoint（rocksdb）" },
    SelfKey { key: "state.savepoints.dir", default: "（无）", note: "savepoint 目录；operator 会硬性校验" },
    SelfKey { key: "state.backend.rocksdb.localdir", default: "（无）", note: "本地盘路径；大状态建议挂 PVC" },
    SelfKey { key: "state.backend.rocksdb.memory.managed", default: "true", note: "托管内存" },
    SelfKey { key: "high-availability", default: "NONE", note: "HA 模式（≤1.19 键名）" },
    SelfKey { key: "high-availability.type", default: "NONE", note: "HA 模式（≥1.20 键名）" },
    SelfKey { key: "high-availability.storageDir", default: "（无）", note: "HA 元数据目录；last-state 升级必需" },
    SelfKey { key: "restart-strategy", default: "（无）", note: "重启策略（≤1.19 键名）" },
    SelfKey { key: "restart-strategy.type", default: "（无）", note: "重启策略（≥1.20 键名）" },
    SelfKey { key: "restart-strategy.fixed-delay.attempts", default: "1", note: "fixed-delay 的重试次数" },
];

/// 键的归属分组。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyGroup {
    /// \`kubernetes.operator.*\`（operator 自己的配置）
    Operator,
    /// checkpoint 相关
    Checkpoint,
    /// 状态后端 / HA / 重启策略
    State,
    /// 其它（连接器、运行时、日志……平台不枚举）
    Other,
}

impl KeyGroup {
    pub fn as_str(self) -> &'static str {
        match self {
            KeyGroup::Operator => "operator",
            KeyGroup::Checkpoint => "checkpoint",
            KeyGroup::State => "state",
            KeyGroup::Other => "other",
        }
    }
}

/// 按名字查 operator 键（**含**弃用别名）。
pub fn operator_key(name: &str) -> Option<&'static OperatorKey> {
    OPERATOR_KEYS
        .iter()
        .find(|k| k.name == name || k.deprecated_aliases.contains(&name))
}

/// 键名是否是合法（或被 operator 接受的过时）operator 键。
pub fn is_known_operator_key(name: &str) -> bool {
    operator_key(name).is_some()
}

/// 前缀分组：把 85 条按能力域切开，便于"我要调 savepoint 行为"时快速定位。
///
/// 返回 \`None\` 表示该键不属于任何已知分组（通常是拼错——见 \`looks_like_typo\`）。
pub fn operator_group(name: &str) -> Option<&'static str> {
    const GROUPS: &[(&str, &str)] = &[
        ("kubernetes.operator.reconcile", "coordination"),
        ("kubernetes.operator.reconciler", "coordination"),
        ("kubernetes.operator.rate-limiter", "coordination"),
        ("kubernetes.operator.observer", "coordination"),
        ("kubernetes.operator.retry", "coordination"),
        ("kubernetes.operator.termination", "coordination"),
        ("kubernetes.operator.leader-election", "coordination"),
        ("kubernetes.operator.rollback", "coordination"),
        ("kubernetes.operator.savepoint", "savepoint"),
        ("kubernetes.operator.checkpoint", "checkpoint"),
        ("kubernetes.operator.periodic", "periodic"),
        ("kubernetes.operator.job", "job"),
        ("kubernetes.operator.session", "session"),
        ("kubernetes.operator.bluegreen", "bluegreen"),
        ("kubernetes.operator.deployment", "upgrade"),
        ("kubernetes.operator.health", "observability"),
        ("kubernetes.operator.cluster", "observability"),
        ("kubernetes.operator.metrics", "observability"),
        ("kubernetes.operator.jvm", "observability"),
        ("kubernetes.operator.events", "observability"),
        ("kubernetes.operator.exception", "observability"),
        ("kubernetes.operator.dynamic", "discovery"),
        ("kubernetes.operator.watched", "discovery"),
        ("kubernetes.operator.label", "discovery"),
        ("kubernetes.operator.default-configuration", "discovery"),
        ("kubernetes.operator.user", "artifacts"),
        ("kubernetes.operator.artifact", "artifacts"),
        ("kubernetes.operator.pod-template", "pod"),
        ("kubernetes.operator.ingress", "pod"),
        ("kubernetes.operator.secrets", "secret"),
        ("kubernetes.operator.operator", "coordination"),
        ("kubernetes.operator.config", "discovery"),
        ("kubernetes.operator.flink.client", "coordination"),
        ("kubernetes.operator.jm-deployment", "upgrade"),
        ("kubernetes.operator.plugins", "extensibility"),
        ("kubernetes.operator.resource", "coordination"),
        ("kubernetes.operator.snapshot", "savepoint"),
        ("kubernetes.operator.startup", "coordination"),
    ];
    GROUPS
        .iter()
        .find(|(prefix, _)| name.starts_with(prefix))
        .map(|(_, g)| *g)
}

/// 分类。
pub fn classify(name: &str) -> KeyGroup {
    if name.starts_with(K8S_OP_PREFIX) {
        KeyGroup::Operator
    } else if CHECKPOINT_KEYS.iter().any(|k| k.key == name)
        || name.starts_with("execution.checkpointing.")
        || name.starts_with("state.checkpoints.")
    {
        KeyGroup::Checkpoint
    } else if STATE_KEYS.iter().any(|k| k.key == name)
        || name.starts_with("state.backend")
        || name.starts_with("high-availability")
        || name.starts_with("restart-strategy")
    {
        KeyGroup::State
    } else {
        KeyGroup::Other
    }
}

/// 更像"拼错"的判定：同分组里已有一半以上的键共享同一个前缀时，
/// 一个新前缀通常意味着手滑。返回最接近的已知键（用于提示）。
pub fn looks_like_typo(name: &str) -> Option<&'static str> {
    if is_known_operator_key(name) {
        return None;
    }
    // 只在 operator 前缀下做近似匹配：这块键最多、最容易写错
    let tail = name.strip_prefix(K8S_OP_PREFIX)?;
    let mut best: Option<(&'static str, usize)> = None;
    for k in OPERATOR_KEYS {
        let Some(t) = k.name.strip_prefix(K8S_OP_PREFIX) else {
            continue;
        };
        let score = common_prefix_len(tail, t);
        if score >= 6 {
            match best {
                Some((_, b)) if b >= score => {}
                _ => best = Some((k.name, score)),
            }
        }
    }
    best.map(|(k, _)| k)
}

fn common_prefix_len(a: &str, b: &str) -> usize {
    a.chars()
        .zip(b.chars())
        .take_while(|(x, y)| x == y)
        .count()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operator_table_is_not_empty_and_well_formed() {
        assert!(
            OPERATOR_KEYS.len() >= 70,
            "operator 键应有 70+ 条，实际 {}",
            OPERATOR_KEYS.len()
        );
        for k in OPERATOR_KEYS {
            assert!(k.name.starts_with(K8S_OP_PREFIX), "{} 缺前缀", k.name);
            assert!(!k.origin.is_empty(), "{} 缺出处", k.name);
            assert!(
                k.origin.contains(".java:"),
                "{} 的出处应指向 java 文件:行号，实际 {}",
                k.name,
                k.origin
            );
        }
    }

    /// 抽查几条"平台真的会用到"的键，名字必须与源码一致（写错就是静默失效）。
    #[test]
    fn spot_check_known_keys() {
        for name in [
            "kubernetes.operator.reconcile.interval",
            "kubernetes.operator.reconcile.parallelism",
            "kubernetes.operator.observer.progress-check.interval",
            "kubernetes.operator.leader-election.enabled",
            "kubernetes.operator.periodic.savepoint.interval",
            "kubernetes.operator.savepoint.cleanup.enabled",
            "kubernetes.operator.job.upgrade.last-state-fallback.enabled",
            "kubernetes.operator.exception.stacktrace.enabled",
            "kubernetes.operator.user.artifacts.allowed-schemes",
        ] {
            assert!(is_known_operator_key(name), "表里缺 {name}");
        }
    }

    #[test]
    fn deprecated_aliases_are_still_recognised() {
        // 别名由源码 withDeprecatedKeys(...) 抽取；至少要有几条
        let aliases: Vec<&str> = OPERATOR_KEYS
            .iter()
            .flat_map(|k| k.deprecated_aliases.iter().copied())
            .collect();
        assert!(!aliases.is_empty(), "应抽到弃用别名");
        for a in &aliases {
            assert!(is_known_operator_key(a), "别名 {a} 应被识别");
        }
    }

    /// 每个键都要落到某个分组里：分组表是用来"按能力域找键"的，漏了就等于找不到。
    #[test]
    fn every_key_falls_into_a_group() {
        let mut ungrouped = Vec::new();
        for k in OPERATOR_KEYS {
            if operator_group(k.name).is_none() {
                ungrouped.push(k.name);
            }
        }
        assert!(ungrouped.is_empty(), "未分组：{ungrouped:?}");
    }

    #[test]
    fn typos_are_suggested_but_valid_keys_are_not() {
        assert!(looks_like_typo("kubernetes.operator.reconcile.interval").is_none());
        let hint = looks_like_typo("kubernetes.operator.reconcile.intervall");
        assert!(hint.is_some(), "拼错应给出最近键");
        assert!(hint.unwrap().starts_with("kubernetes.operator.reconcile"));
    }

    #[test]
    fn classify_covers_three_groups() {
        assert_eq!(classify("kubernetes.operator.reconcile.interval"), KeyGroup::Operator);
        assert_eq!(classify("execution.checkpointing.interval"), KeyGroup::Checkpoint);
        assert_eq!(classify("state.checkpoints.dir"), KeyGroup::Checkpoint);
        assert_eq!(classify("state.backend.type"), KeyGroup::State);
        assert_eq!(classify("high-availability.storageDir"), KeyGroup::State);
        assert_eq!(classify("pipeline.name"), KeyGroup::Other);
    }

    /// operator 依赖的 Flink 选项：常量必须能映射到键（或显式标记未核对）。
    #[test]
    fn flink_refs_are_traceable() {
        assert!(!FLINK_OPTION_REFS.is_empty());
        for r in FLINK_OPTION_REFS {
            assert!(r.origin.contains(".java:"), "{} 缺出处", r.option);
            if let Some(k) = r.key {
                // 映射到键的，必须能归到 checkpoint/state 两组之一
                // （jobmanager.scheduler 属于作业管理器配置，单独放行：operator 用它判断
                //  adaptive scheduler，与我们这套 checkpoint/state 表无关）
                let ok = matches!(classify(k), KeyGroup::Checkpoint | KeyGroup::State)
                    || k.starts_with("jobmanager.");
                assert!(ok, "{} → {} 分组不对", r.option, k);
            }
        }
        // 关键三条：operator 的 DefaultValidator 硬性依赖它们
        assert!(FLINK_OPTION_REFS
            .iter()
            .any(|r| r.option == "CheckpointingOptions.CHECKPOINTS_DIRECTORY"
                && r.key == Some("state.checkpoints.dir")));
        assert!(FLINK_OPTION_REFS
            .iter()
            .any(|r| r.option == "CheckpointingOptions.SAVEPOINT_DIRECTORY"
                && r.key == Some("state.savepoints.dir")));
    }

    #[test]
    fn self_tables_cover_the_keys_we_validate() {
        // core::validate 里用到的键，必须都在这两张表里（否则表与实现会各走一套）
        for k in [
            "state.checkpoints.dir",
            "state.savepoints.dir",
            "execution.checkpointing.interval",
            "execution.checkpointing.timeout",
            "execution.checkpointing.min-pause",
            "execution.checkpointing.mode",
            "state.checkpoints.num-retained",
            "high-availability.type",
            "restart-strategy",
        ] {
            assert!(
                CHECKPOINT_KEYS.iter().chain(STATE_KEYS.iter()).any(|s| s.key == k),
                "表里缺 {k}"
            );
        }
    }
}
`;

const outPath = path.join(ROOT, "crates/flinkops-core/src/upstream.rs");
fs.writeFileSync(outPath, out, "utf8");
console.log(`写入 ${outPath}：operator ${src.operator.length} 条 / flinkRefs ${src.flinkRefs.length} 条`);
