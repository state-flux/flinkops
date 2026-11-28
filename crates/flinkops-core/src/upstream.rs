//! **上游对照表**：把"我们写的配置键"钉在 operator 源码上。
//!
//! 这个文件是生成的（生成器：`data/_extract-upstream-keys.cjs` + `data/_gen-upstream-rs.cjs`），
//! 数据来源是 `flink-kubernetes-operator` 源码树（1.17-SNAPSHOT）：
//!
//! - `OPERATOR_KEYS`：`kubernetes.operator.*` 全量（85 条），每条带
//!   常量名、默认值、弃用别名与**出处行号**；
//! - `FLINK_OPTION_REFS`：operator 源码里**引用到的 Flink 选项常量**（17 条），
//!   说明"operator 自己依赖哪些 state./execution.checkpointing./high-availability. 键"；
//! - `CHECKPOINT_KEYS` / `STATE_KEYS`：本平台实际校验/消费的键（值域以 Flink 为准）。
//!
//! 为什么值得单独一张表：operator 对**不认识的键是静默忽略**的。键名写错、或者用了
//! 老版本才有的键，现象都是"配了没生效"，没有任何报错。有了表才能在提交前拦住这类错误。
//!
//! 复核方式：`cargo test -p flinkops-core upstream` 会校验表内每个键的前缀、别名、
//! 以及"分组覆盖了表内全部条目"（不允许有条目落在任何分组之外）。

/// 一条 operator 配置键。
#[derive(Debug, Clone, Copy)]
pub struct OperatorKey {
    /// 完整键名（含 `kubernetes.operator.` 前缀）
    pub name: &'static str,
    /// 源码里的常量名（便于对照 Java 代码）
    pub constant: &'static str,
    /// 源码里的默认值（Java 表达式原文，未求值）
    pub default: &'static str,
    /// 同一个选项的历史别名（operator 仍然接受，但写法已过时）
    pub deprecated_aliases: &'static [&'static str],
    /// 出处：`文件:行号`
    pub origin: &'static str,
}

/// operator 源码对 Flink 选项常量的引用。
#[derive(Debug, Clone, Copy)]
pub struct FlinkOptionRef {
    /// `类名.常量名`
    pub option: &'static str,
    /// 该常量对应的键名；`None` = 本平台尚未核对值域（宁缺勿猜）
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

/// `kubernetes.operator.*` 全量键表（按字母序）。
pub const OPERATOR_KEYS: &[OperatorKey] = &[
    OperatorKey {
        name: "kubernetes.operator.bluegreen.abort.grace-period",
        constant: "BLUEGREEN_ABORT_GRACE_PERIOD",
        default: "Duration.ofMinutes(10)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:820",
    },
    OperatorKey {
        name: "kubernetes.operator.bluegreen.deployment-deletion.delay",
        constant: "BLUEGREEN_DEPLOYMENT_DELETION_DELAY",
        default: "Duration.ofMillis(0)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:836",
    },
    OperatorKey {
        name: "kubernetes.operator.bluegreen.reconciliation.reschedule-interval",
        constant: "BLUEGREEN_RECONCILIATION_RESCHEDULING_INTERVAL",
        default: "Duration.ofSeconds(15)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:828",
    },
    OperatorKey {
        name: "kubernetes.operator.checkpoint.trigger.grace-period",
        constant: "OPERATOR_CHECKPOINT_TRIGGER_GRACE_PERIOD",
        default: "Duration.ofMinutes(1)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:146",
    },
    OperatorKey {
        name: "kubernetes.operator.checkpoint.type",
        constant: "OPERATOR_CHECKPOINT_TYPE",
        default: "CheckpointType.FULL",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:295",
    },
    OperatorKey {
        name: "kubernetes.operator.cluster.health-check.checkpoint-progress.enabled",
        constant: "OPERATOR_CLUSTER_HEALTH_CHECK_CHECKPOINT_PROGRESS_ENABLED",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:654",
    },
    OperatorKey {
        name: "kubernetes.operator.cluster.health-check.checkpoint-progress.window",
        constant: "OPERATOR_CLUSTER_HEALTH_CHECK_CHECKPOINT_PROGRESS_WINDOW",
        default: "",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:663",
    },
    OperatorKey {
        name: "kubernetes.operator.cluster.health-check.enabled",
        constant: "OPERATOR_CLUSTER_HEALTH_CHECK_ENABLED",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:630",
    },
    OperatorKey {
        name: "kubernetes.operator.cluster.health-check.restarts.threshold",
        constant: "OPERATOR_CLUSTER_HEALTH_CHECK_RESTARTS_THRESHOLD",
        default: "64",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:645",
    },
    OperatorKey {
        name: "kubernetes.operator.cluster.health-check.restarts.window",
        constant: "OPERATOR_CLUSTER_HEALTH_CHECK_RESTARTS_WINDOW",
        default: "Duration.ofMinutes(2)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:637",
    },
    OperatorKey {
        name: "kubernetes.operator.cluster.resource-view.refresh-interval",
        constant: "REFRESH_CLUSTER_RESOURCE_VIEW",
        default: "Duration.ofMinutes(-1)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:788",
    },
    OperatorKey {
        name: "kubernetes.operator.config.cache.size",
        constant: "OPERATOR_CONFIG_CACHE_SIZE",
        default: "1000",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:262",
    },
    OperatorKey {
        name: "kubernetes.operator.config.cache.timeout",
        constant: "OPERATOR_CONFIG_CACHE_TIMEOUT",
        default: "Duration.ofMinutes(10)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:255",
    },
    OperatorKey {
        name: "kubernetes.operator.deployment.readiness.timeout",
        constant: "DEPLOYMENT_READINESS_TIMEOUT",
        default: "Duration.ofMinutes(5)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:209",
    },
    OperatorKey {
        name: "kubernetes.operator.deployment.rollback.enabled",
        constant: "DEPLOYMENT_ROLLBACK_ENABLED",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:202",
    },
    OperatorKey {
        name: "kubernetes.operator.dynamic.config.check.interval",
        constant: "OPERATOR_DYNAMIC_CONFIG_CHECK_INTERVAL",
        default: "Duration.ofMinutes(5)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:248",
    },
    OperatorKey {
        name: "kubernetes.operator.dynamic.config.enabled",
        constant: "OPERATOR_DYNAMIC_CONFIG_ENABLED",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:240",
    },
    OperatorKey {
        name: "kubernetes.operator.dynamic.namespaces.enabled",
        constant: "OPERATOR_DYNAMIC_NAMESPACES_ENABLED",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:522",
    },
    OperatorKey {
        name: "kubernetes.operator.events.exceptions.limit-per-reconciliation",
        constant: "OPERATOR_EVENT_EXCEPTION_LIMIT",
        default: "10",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:804",
    },
    OperatorKey {
        name: "kubernetes.operator.events.exceptions.stacktrace-lines",
        constant: "OPERATOR_EVENT_EXCEPTION_STACKTRACE_LINES",
        default: "5",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:796",
    },
    OperatorKey {
        name: "kubernetes.operator.exception.field.max.length",
        constant: "OPERATOR_EXCEPTION_FIELD_MAX_LENGTH",
        default: "2048",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:360",
    },
    OperatorKey {
        name: "kubernetes.operator.exception.label.mapper",
        constant: "OPERATOR_EXCEPTION_LABEL_MAPPER",
        default: "new HashMap<>()",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:376",
    },
    OperatorKey {
        name: "kubernetes.operator.exception.stacktrace.enabled",
        constant: "OPERATOR_EXCEPTION_STACK_TRACE_ENABLED",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:344",
    },
    OperatorKey {
        name: "kubernetes.operator.exception.stacktrace.max.length",
        constant: "OPERATOR_EXCEPTION_STACK_TRACE_MAX_LENGTH",
        default: "2048",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:352",
    },
    OperatorKey {
        name: "kubernetes.operator.exception.throwable.list.max.count",
        constant: "OPERATOR_EXCEPTION_THROWABLE_LIST_MAX_COUNT",
        default: "2",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:368",
    },
    OperatorKey {
        name: "kubernetes.operator.flink.client.cancel.timeout",
        constant: "OPERATOR_FLINK_CLIENT_CANCEL_TIMEOUT",
        default: "Duration.ofMinutes(1)",
        deprecated_aliases: &["kubernetes.operator.reconciler.flink.cancel.job.timeout"],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:163",
    },
    OperatorKey {
        name: "kubernetes.operator.flink.client.timeout",
        constant: "OPERATOR_FLINK_CLIENT_TIMEOUT",
        default: "Duration.ofSeconds(10)",
        deprecated_aliases: &["kubernetes.operator.observer.flink.client.timeout"],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:154",
    },
    OperatorKey {
        name: "kubernetes.operator.health.canary.resource.timeout",
        constant: "CANARY_RESOURCE_TIMEOUT",
        default: "Duration.ofMinutes(1)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:724",
    },
    OperatorKey {
        name: "kubernetes.operator.health.probe.enabled",
        constant: "OPERATOR_HEALTH_PROBE_ENABLED",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:598",
    },
    OperatorKey {
        name: "kubernetes.operator.health.probe.port",
        constant: "OPERATOR_HEALTH_PROBE_PORT",
        default: "8085",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:605",
    },
    OperatorKey {
        name: "kubernetes.operator.ingress.manage",
        constant: "OPERATOR_MANAGE_INGRESS",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:812",
    },
    OperatorKey {
        name: "kubernetes.operator.jm-deployment-recovery.enabled",
        constant: "OPERATOR_JM_DEPLOYMENT_RECOVERY_ENABLED",
        default: "true",
        deprecated_aliases: &["kubernetes.operator.reconciler.jm-deployment-recovery.enabled"],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:269",
    },
    OperatorKey {
        name: "kubernetes.operator.jm-deployment.shutdown-ttl",
        constant: "OPERATOR_JM_SHUTDOWN_TTL",
        default: "Duration.ofDays(1)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:716",
    },
    OperatorKey {
        name: "kubernetes.operator.jm-deployment.startup.probe.enabled",
        constant: "OPERATOR_JM_STARTUP_PROBE_ENABLED",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:732",
    },
    OperatorKey {
        name: "kubernetes.operator.job.drain-on-savepoint-deletion",
        constant: "DRAIN_ON_SAVEPOINT_DELETION",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:763",
    },
    OperatorKey {
        name: "kubernetes.operator.job.restart.failed",
        constant: "OPERATOR_JOB_RESTART_FAILED",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:672",
    },
    OperatorKey {
        name: "kubernetes.operator.job.savepoint-on-deletion",
        constant: "SAVEPOINT_ON_DELETION",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:755",
    },
    OperatorKey {
        name: "kubernetes.operator.job.submission.timeout",
        constant: "OPERATOR_JOB_SUBMISSION_TIMEOUT",
        default: "Duration.ofMinutes(10)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:195",
    },
    OperatorKey {
        name: "kubernetes.operator.job.upgrade.ignore-pending-savepoint",
        constant: "JOB_UPGRADE_IGNORE_PENDING_SAVEPOINT",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:225",
    },
    OperatorKey {
        name: "kubernetes.operator.job.upgrade.inplace-scaling.enabled",
        constant: "JOB_UPGRADE_INPLACE_SCALING_ENABLED",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:232",
    },
    OperatorKey {
        name: "kubernetes.operator.job.upgrade.last-state-fallback.enabled",
        constant: "OPERATOR_JOB_UPGRADE_LAST_STATE_FALLBACK_ENABLED",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:574",
    },
    OperatorKey {
        name: "kubernetes.operator.job.upgrade.last-state.job-cancel.enabled",
        constant: "OPERATOR_JOB_UPGRADE_LAST_STATE_CANCEL_JOB",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:590",
    },
    OperatorKey {
        name: "kubernetes.operator.job.upgrade.last-state.max.allowed.checkpoint.age",
        constant: "OPERATOR_JOB_UPGRADE_LAST_STATE_CHECKPOINT_MAX_AGE",
        default: "",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:582",
    },
    OperatorKey {
        name: "kubernetes.operator.label.selector",
        constant: "OPERATOR_LABEL_SELECTOR",
        default: "",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:513",
    },
    OperatorKey {
        name: "kubernetes.operator.leader-election.enabled",
        constant: "OPERATOR_LEADER_ELECTION_ENABLED",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:679",
    },
    OperatorKey {
        name: "kubernetes.operator.leader-election.lease-duration",
        constant: "OPERATOR_LEADER_ELECTION_LEASE_DURATION",
        default: "LeaderElectionConfiguration.LEASE_DURATION_DEFAULT_VALUE",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:695",
    },
    OperatorKey {
        name: "kubernetes.operator.leader-election.lease-name",
        constant: "OPERATOR_LEADER_ELECTION_LEASE_NAME",
        default: "",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:687",
    },
    OperatorKey {
        name: "kubernetes.operator.leader-election.renew-deadline",
        constant: "OPERATOR_LEADER_ELECTION_RENEW_DEADLINE",
        default: "LeaderElectionConfiguration.RENEW_DEADLINE_DEFAULT_VALUE",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:702",
    },
    OperatorKey {
        name: "kubernetes.operator.leader-election.retry-period",
        constant: "OPERATOR_LEADER_ELECTION_RETRY_PERIOD",
        default: "LeaderElectionConfiguration.RETRY_PERIOD_DEFAULT_VALUE",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:709",
    },
    OperatorKey {
        name: "kubernetes.operator.observer.progress-check.interval",
        constant: "OPERATOR_OBSERVER_PROGRESS_CHECK_INTERVAL",
        default: "Duration.ofSeconds(10)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:128",
    },
    OperatorKey {
        name: "kubernetes.operator.observer.rest-ready.delay",
        constant: "OPERATOR_OBSERVER_REST_READY_DELAY",
        default: "Duration.ofSeconds(10)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:111",
    },
    OperatorKey {
        name: "kubernetes.operator.periodic.checkpoint.interval",
        constant: "PERIODIC_CHECKPOINT_INTERVAL",
        default: "\"\"",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:475",
    },
    OperatorKey {
        name: "kubernetes.operator.periodic.savepoint.interval",
        constant: "PERIODIC_SAVEPOINT_INTERVAL",
        default: "\"\"",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:460",
    },
    OperatorKey {
        name: "kubernetes.operator.plugins.listeners.<listener-name>.class",
        constant: "PLUGINS_LISTENERS_CLASS",
        default: "",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:497",
    },
    OperatorKey {
        name: "kubernetes.operator.pod-template.merge-arrays-by-name",
        constant: "POD_TEMPLATE_MERGE_BY_NAME",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:740",
    },
    OperatorKey {
        name: "kubernetes.operator.rate-limiter.limit",
        constant: "OPERATOR_RATE_LIMITER_LIMIT",
        default: "5",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:566",
    },
    OperatorKey {
        name: "kubernetes.operator.rate-limiter.refresh-period",
        constant: "OPERATOR_RATE_LIMITER_PERIOD",
        default: "Duration.ofSeconds(15)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:559",
    },
    OperatorKey {
        name: "kubernetes.operator.reconcile.interval",
        constant: "OPERATOR_RECONCILE_INTERVAL",
        default: "Duration.ofSeconds(60)",
        deprecated_aliases: &["kubernetes.operator.reconciler.reschedule.interval"],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:102",
    },
    OperatorKey {
        name: "kubernetes.operator.reconcile.parallelism",
        constant: "OPERATOR_RECONCILE_PARALLELISM",
        default: "ConfigurationService.DEFAULT_RECONCILIATION_THREADS_NUMBER",
        deprecated_aliases: &["kubernetes.operator.reconciler.max.parallelism"],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:119",
    },
    OperatorKey {
        name: "kubernetes.operator.resource.cleanup.force-delete-stuck-pods.enabled",
        constant: "OPERATOR_RESOURCE_CLEANUP_FORCE_DELETE_STUCK_PODS",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:182",
    },
    OperatorKey {
        name: "kubernetes.operator.resource.cleanup.timeout",
        constant: "OPERATOR_RESOURCE_CLEANUP_TIMEOUT",
        default: "Duration.ofMinutes(5)",
        deprecated_aliases: &["kubernetes.operator.reconciler.flink.cluster.shutdown.timeout"],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:172",
    },
    OperatorKey {
        name: "kubernetes.operator.resource.deletion.propagation",
        constant: "RESOURCE_DELETION_PROPAGATION",
        default: "DeletionPropagation.FOREGROUND",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:748",
    },
    OperatorKey {
        name: "kubernetes.operator.retry.initial.interval",
        constant: "OPERATOR_RETRY_INITIAL_INTERVAL",
        default: "Duration.ofSeconds(5)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:530",
    },
    OperatorKey {
        name: "kubernetes.operator.retry.interval.multiplier",
        constant: "OPERATOR_RETRY_INTERVAL_MULTIPLIER",
        default: "1.5",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:544",
    },
    OperatorKey {
        name: "kubernetes.operator.retry.max.attempts",
        constant: "OPERATOR_RETRY_MAX_ATTEMPTS",
        default: "15",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:552",
    },
    OperatorKey {
        name: "kubernetes.operator.retry.max.interval",
        constant: "OPERATOR_RETRY_MAX_INTERVAL",
        default: "",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:537",
    },
    OperatorKey {
        name: "kubernetes.operator.savepoint.cleanup.enabled",
        constant: "OPERATOR_SAVEPOINT_CLEANUP_ENABLED",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:302",
    },
    OperatorKey {
        name: "kubernetes.operator.savepoint.dispose-on-delete",
        constant: "OPERATOR_JOB_SAVEPOINT_DISPOSE_ON_DELETE",
        default: "false",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:279",
    },
    OperatorKey {
        name: "kubernetes.operator.savepoint.format.type",
        constant: "OPERATOR_SAVEPOINT_FORMAT_TYPE",
        default: "SavepointFormatType.DEFAULT",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:287",
    },
    OperatorKey {
        name: "kubernetes.operator.savepoint.history.max.age",
        constant: "OPERATOR_SAVEPOINT_HISTORY_MAX_AGE",
        default: "Duration.ofHours(24)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:328",
    },
    OperatorKey {
        name: "kubernetes.operator.savepoint.history.max.count",
        constant: "OPERATOR_SAVEPOINT_HISTORY_MAX_COUNT",
        default: "10",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:312",
    },
    OperatorKey {
        name: "kubernetes.operator.savepoint.trigger.grace-period",
        constant: "OPERATOR_SAVEPOINT_TRIGGER_GRACE_PERIOD",
        default: "Duration.ofMinutes(1)",
        deprecated_aliases: &["kubernetes.operator.observer.savepoint.trigger.grace-period"],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:136",
    },
    OperatorKey {
        name: "kubernetes.operator.session.deletion.block-on-session-jobs",
        constant: "BLOCK_ON_SESSION_JOBS",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:780",
    },
    OperatorKey {
        name: "kubernetes.operator.session.deletion.block-on-unmanaged-jobs",
        constant: "BLOCK_ON_UNMANAGED_JOBS",
        default: "true",
        deprecated_aliases: &["kubernetes.operator.session.block-on-unmanaged-jobs"],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:771",
    },
    OperatorKey {
        name: "kubernetes.operator.snapshot.resource.enabled",
        constant: "SNAPSHOT_RESOURCE_ENABLED",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:448",
    },
    OperatorKey {
        name: "kubernetes.operator.startup.stop-on-informer-error",
        constant: "OPERATOR_STOP_ON_INFORMER_ERROR",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:612",
    },
    OperatorKey {
        name: "kubernetes.operator.termination.timeout",
        constant: "OPERATOR_TERMINATION_TIMEOUT",
        default: "Duration.ofSeconds(DEFAULT_TERMINATION_TIMEOUT_SECONDS)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:622",
    },
    OperatorKey {
        name: "kubernetes.operator.user.artifacts.allowed-schemes",
        constant: "JAR_URI_ALLOWED_SCHEMES",
        default: "",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:393",
    },
    OperatorKey {
        name: "kubernetes.operator.user.artifacts.base.dir",
        constant: "OPERATOR_USER_ARTIFACTS_BASE_DIR",
        default: "\"/opt/flink/artifacts\"",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:218",
    },
    OperatorKey {
        name: "kubernetes.operator.user.artifacts.disallow-restricted-hosts",
        constant: "JAR_URI_DISALLOW_RESTRICTED_HOSTS",
        default: "true",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:405",
    },
    OperatorKey {
        name: "kubernetes.operator.user.artifacts.http.header",
        constant: "JAR_ARTIFACT_HTTP_HEADER",
        default: "",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:384",
    },
    OperatorKey {
        name: "kubernetes.operator.user.artifacts.http.socket-timeout",
        constant: "JAR_FETCH_SOCKET_TIMEOUT",
        default: "Duration.ofSeconds(30)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:415",
    },
    OperatorKey {
        name: "kubernetes.operator.user.artifacts.http.total-timeout",
        constant: "JAR_FETCH_TOTAL_TIMEOUT",
        default: "Duration.ofMinutes(5)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:426",
    },
    OperatorKey {
        name: "kubernetes.operator.user.artifacts.max-size",
        constant: "JAR_ARTIFACT_MAX_SIZE",
        default: "MemorySize.ofMebiBytes(1024)",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:438",
    },
    OperatorKey {
        name: "kubernetes.operator.watched.namespaces",
        constant: "OPERATOR_WATCHED_NAMESPACES",
        default: "Constants.WATCH_ALL_NAMESPACES",
        deprecated_aliases: &[],
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java:505",
    },
];

/// operator 引用的 Flink 选项常量。
pub const FLINK_OPTION_REFS: &[FlinkOptionRef] = &[
    FlinkOptionRef {
        option: "CheckpointingOptions.CHECKPOINTS_DIRECTORY",
        key: Some("state.checkpoints.dir"),
        group: "flink",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/validation/DefaultValidator.java:254",
    },
    FlinkOptionRef {
        option: "CheckpointingOptions.MAX_RETAINED_CHECKPOINTS",
        key: Some("state.checkpoints.num-retained"),
        group: "flink",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/observer/SnapshotObserver.java:55",
    },
    FlinkOptionRef {
        option: "CheckpointingOptions.SAVEPOINT_DIRECTORY",
        key: Some("state.savepoints.dir"),
        group: "flink",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/FlinkConfigManager.java:67",
    },
    FlinkOptionRef {
        option: "ExecutionCheckpointingOptions.CHECKPOINTING_INTERVAL",
        key: Some("execution.checkpointing.interval"),
        group: "execution.checkpointing",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/FlinkConfigBuilder.java:169",
    },
    FlinkOptionRef {
        option: "ExecutionCheckpointingOptions.CHECKPOINTING_TIMEOUT",
        key: Some("execution.checkpointing.timeout"),
        group: "execution.checkpointing",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/observer/ClusterHealthEvaluator.java:36",
    },
    FlinkOptionRef {
        option: "ExecutionCheckpointingOptions.EXTERNALIZED_CHECKPOINT",
        key: Some("execution.checkpointing.externalized-checkpoint-retention"),
        group: "execution.checkpointing",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/FlinkConfigBuilder.java:174",
    },
    FlinkOptionRef {
        option: "ExecutionCheckpointingOptions.TOLERABLE_FAILURE_NUMBER",
        key: Some("execution.checkpointing.tolerable-failed-checkpoints"),
        group: "execution.checkpointing",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/observer/ClusterHealthEvaluator.java:37",
    },
    FlinkOptionRef {
        option: "HighAvailabilityOptions.HA_CLUSTER_ID",
        key: None,
        group: "high-availability",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/FlinkConfigBuilder.java:608",
    },
    FlinkOptionRef {
        option: "HighAvailabilityOptions.HA_MODE",
        key: Some("high-availability"),
        group: "high-availability",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/utils/FlinkUtils.java:348",
    },
    FlinkOptionRef {
        option: "HighAvailabilityOptions.HA_STORAGE_PATH",
        key: None,
        group: "high-availability",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/reconciler/deployment/ApplicationReconciler.java:279",
    },
    FlinkOptionRef {
        option: "HighAvailabilityOptions.HA_ZOOKEEPER_JOBGRAPHS_PATH",
        key: None,
        group: "high-availability",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/utils/FlinkUtils.java:238",
    },
    FlinkOptionRef {
        option: "HighAvailabilityOptions.HA_ZOOKEEPER_ROOT",
        key: None,
        group: "high-availability",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/utils/FlinkUtils.java:209",
    },
    FlinkOptionRef {
        option: "JobManagerOptions.BIND_HOST",
        key: None,
        group: "jobmanager",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/kubeclient/decorators/FlinkConfMountDecorator.java:167",
    },
    FlinkOptionRef {
        option: "JobManagerOptions.JVM_HEAP_MEMORY",
        key: None,
        group: "jobmanager",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/validation/DefaultValidator.java:354",
    },
    FlinkOptionRef {
        option: "JobManagerOptions.SCHEDULER",
        key: Some("jobmanager.scheduler"),
        group: "jobmanager",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/service/NativeFlinkService.java:265",
    },
    FlinkOptionRef {
        option: "JobManagerOptions.SCHEDULER_MODE",
        key: None,
        group: "jobmanager",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/service/StandaloneFlinkService.java:179",
    },
    FlinkOptionRef {
        option: "JobManagerOptions.TOTAL_PROCESS_MEMORY",
        key: None,
        group: "jobmanager",
        origin: "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/FlinkConfigBuilder.java:418",
    },
];

/// checkpoint 键（值域以 Flink 为准；operator 只校验目录相关的几个）。
pub const CHECKPOINT_KEYS: &[SelfKey] = &[
    SelfKey {
        key: "execution.checkpointing.interval",
        default: "10 min",
        note: "间隔；不配 = 不做 checkpoint",
    },
    SelfKey {
        key: "execution.checkpointing.timeout",
        default: "10 min",
        note: "单次超时；≥ interval 会导致堆积",
    },
    SelfKey {
        key: "execution.checkpointing.min-pause",
        default: "0",
        note: "两次之间的最小间隔",
    },
    SelfKey {
        key: "execution.checkpointing.mode",
        default: "EXACTLY_ONCE",
        note: "EXACTLY_ONCE / AT_LEAST_ONCE",
    },
    SelfKey {
        key: "execution.checkpointing.max-concurrent-checkpoints",
        default: "1",
        note: "并发数；>1 会互相拖慢",
    },
    SelfKey {
        key: "execution.checkpointing.tolerable-failed-checkpoints",
        default: "0",
        note: "连续失败容忍数",
    },
    SelfKey {
        key: "execution.checkpointing.unaligned",
        default: "false",
        note: "非对齐 checkpoint；反压重时有用",
    },
    SelfKey {
        key: "execution.checkpointing.alignment-timeout",
        default: "0",
        note: "对齐超时（配合非对齐）",
    },
    SelfKey {
        key: "execution.checkpointing.externalized-checkpoint-retention",
        default: "NO_EXTERNALIZED_CHECKPOINTS",
        note: "取消作业时是否保留",
    },
    SelfKey {
        key: "execution.checkpointing.checkpoints-after-tasks-finish",
        default: "false",
        note: "批作业收尾时是否还做 checkpoint",
    },
    SelfKey {
        key: "state.checkpoints.dir",
        default: "（无）",
        note: "checkpoint 存储目录；operator 会硬性校验",
    },
    SelfKey {
        key: "state.checkpoints.num-retained",
        default: "1",
        note: "保留个数；建议 ≥3",
    },
];

/// 状态后端与恢复相关键。
pub const STATE_KEYS: &[SelfKey] = &[
    SelfKey {
        key: "state.backend",
        default: "hashmap",
        note: "≤1.19 的键名",
    },
    SelfKey {
        key: "state.backend.type",
        default: "hashmap",
        note: "≥1.20 的键名（旧键会被忽略）",
    },
    SelfKey {
        key: "state.backend.incremental",
        default: "false",
        note: "增量 checkpoint（rocksdb）",
    },
    SelfKey {
        key: "state.savepoints.dir",
        default: "（无）",
        note: "savepoint 目录；operator 会硬性校验",
    },
    SelfKey {
        key: "state.backend.rocksdb.localdir",
        default: "（无）",
        note: "本地盘路径；大状态建议挂 PVC",
    },
    SelfKey {
        key: "state.backend.rocksdb.memory.managed",
        default: "true",
        note: "托管内存",
    },
    SelfKey {
        key: "high-availability",
        default: "NONE",
        note: "HA 模式（≤1.19 键名）",
    },
    SelfKey {
        key: "high-availability.type",
        default: "NONE",
        note: "HA 模式（≥1.20 键名）",
    },
    SelfKey {
        key: "high-availability.storageDir",
        default: "（无）",
        note: "HA 元数据目录；last-state 升级必需",
    },
    SelfKey {
        key: "restart-strategy",
        default: "（无）",
        note: "重启策略（≤1.19 键名）",
    },
    SelfKey {
        key: "restart-strategy.type",
        default: "（无）",
        note: "重启策略（≥1.20 键名）",
    },
    SelfKey {
        key: "restart-strategy.fixed-delay.attempts",
        default: "1",
        note: "fixed-delay 的重试次数",
    },
];

/// 键的归属分组。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyGroup {
    /// `kubernetes.operator.*`（operator 自己的配置）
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
/// 返回 `None` 表示该键不属于任何已知分组（通常是拼错——见 `looks_like_typo`）。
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
    a.chars().zip(b.chars()).take_while(|(x, y)| x == y).count()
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
        assert_eq!(
            classify("kubernetes.operator.reconcile.interval"),
            KeyGroup::Operator
        );
        assert_eq!(
            classify("execution.checkpointing.interval"),
            KeyGroup::Checkpoint
        );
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
                CHECKPOINT_KEYS
                    .iter()
                    .chain(STATE_KEYS.iter())
                    .any(|s| s.key == k),
                "表里缺 {k}"
            );
        }
    }
}
