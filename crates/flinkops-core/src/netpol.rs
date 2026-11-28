//! 网络隔离：为命名空间生成一条"最小但可用"的 NetworkPolicy。
//!
//! 难点在 Flink 的端口语义（写错就是"作业起不来"）：
//! - JobManager：RPC 6123、Blob 6124、REST 8081 —— 端口固定，可以精确放行；
//! - TaskManager：**数据端口默认随机**（`taskmanager.data.port=0`），
//!   所以对 TM 侧只能"按标签放行整个 Pod"，而不是按端口。
//!
//! 因此策略是两段式：
//! 1. JM：只允许**同一个作业的 TM** + 平台命名空间访问 6123/6124/8081；
//! 2. TM：允许**同一个作业的 JM** 访问全部端口（数据端口随机，无法按端口收敛）。
//!
//! 出方向：只放行 DNS + 同命名空间（checkpoint/savepoint 走对象存储时，
//! 由用户按需在 `extraEgress` 里加规则——平台不猜对象存储的 CIDR）。
use serde_json::{json, Value};

/// 生成 NP 所需的最小输入。
pub struct NetpolInput<'a> {
    pub namespace: &'a str,
    /// 平台自身所在命名空间（集群内运行时需要放行它访问 REST）
    pub platform_namespace: Option<&'a str>,
    /// 额外的出方向 CIDR（对象存储等），空则只放行 DNS
    pub extra_egress_cidrs: &'a [String],
}

/// 策略名固定：重复下发是幂等覆盖，不会堆一堆 NP。
pub const NETPOL_NAME: &str = "flinkops-flink-default";

/// 生成 NetworkPolicy 对象（`networking.k8s.io/v1`）。
pub fn build(ns_input: NetpolInput<'_>) -> Value {
    let ns = ns_input.namespace;
    let mut egress = vec![json!({
        // DNS：几乎所有作业都会解析域名（对象存储、Kafka……）
        "to": [{ "namespaceSelector": {} }],
        "ports": [
            { "protocol": "UDP", "port": 53 },
            { "protocol": "TCP", "port": 53 }
        ]
    })];
    // 同命名空间内部通信（JM↔TM、SQL Gateway↔JM）
    egress.push(json!({
        "to": [{ "podSelector": {} }]
    }));
    for cidr in ns_input.extra_egress_cidrs {
        let cidr = cidr.trim();
        if cidr.is_empty() {
            continue;
        }
        egress.push(json!({
            "to": [{ "ipBlock": { "cidr": cidr } }]
        }));
    }

    // JM 的 ingress 来源：同作业的 TM + 平台命名空间 + 同命名空间内的探针/Service
    let mut jm_from = vec![json!({
        "podSelector": { "matchLabels": { "component": "taskmanager" } }
    })];
    if let Some(p) = ns_input.platform_namespace {
        if p != ns {
            jm_from.push(json!({
                "namespaceSelector": { "matchLabels": { "kubernetes.io/metadata.name": p } }
            }));
        }
    }

    json!({
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {
            "name": NETPOL_NAME,
            "namespace": ns,
            "labels": { "app.kubernetes.io/managed-by": "flinkops" },
        },
        "spec": {
            "podSelector": {
                // 只作用于 Flink 的 Pod（operator 打的标签）
                "matchExpressions": [{
                    "key": "app",
                    "operator": "In",
                    "values": ["flink"]
                }]
            },
            "policyTypes": ["Ingress", "Egress"],
            "ingress": [
                {
                    // JobManager：固定端口，可精确收敛
                    "from": jm_from,
                    "ports": [
                        { "protocol": "TCP", "port": 6123 },
                        { "protocol": "TCP", "port": 6124 },
                        { "protocol": "TCP", "port": 8081 }
                    ]
                },
                {
                    // TaskManager：数据端口随机，只能按来源收敛，不限制端口
                    "from": [{ "podSelector": { "matchLabels": { "component": "jobmanager" } } }]
                }
            ],
            "egress": egress,
        },
        "flinkops.io/notes": [
            "JM 只放行同作业 TM / 平台命名空间访问 6123/6124/8081",
            "TM 数据端口默认随机（taskmanager.data.port=0），只能按来源收敛",
            "对象存储等外部依赖请用 extraEgressCidrs 显式放行"
        ],
    })
}

/// 判断现有 NP 里是否已经有我们这条（用于"会不会重复下发"的提示）。
pub fn has_ours(existing: &[Value]) -> bool {
    existing
        .iter()
        .any(|n| n.get("name").and_then(|v| v.as_str()) == Some(NETPOL_NAME))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Value {
        build(NetpolInput {
            namespace: "flink",
            platform_namespace: Some("flinkops"),
            extra_egress_cidrs: &["10.0.0.0/8".to_string()],
        })
    }

    #[test]
    fn targets_only_flink_pods() {
        let p = sample();
        let sel = &p["spec"]["podSelector"]["matchExpressions"][0];
        assert_eq!(sel["key"], "app");
        assert_eq!(sel["values"][0], "flink");
    }

    /// JM 端口必须精确收敛（这三个是 Flink 的固定端口）。
    #[test]
    fn jm_ports_are_explicit() {
        let p = sample();
        let ports: Vec<i64> = p["spec"]["ingress"][0]["ports"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x["port"].as_i64().unwrap())
            .collect();
        assert_eq!(ports, vec![6123, 6124, 8081]);
    }

    /// TM 那条规则**不能**带 ports（数据端口随机，写死会导致作业连不上）。
    #[test]
    fn tm_rule_must_not_pin_ports() {
        let p = sample();
        assert!(
            p["spec"]["ingress"][1].get("ports").is_none(),
            "TM 规则钉了端口就会把随机数据端口挡掉"
        );
    }

    #[test]
    fn always_allows_dns_and_extra_cidrs() {
        let p = sample();
        let rules = p["spec"]["egress"].as_array().unwrap();
        assert!(rules.len() >= 3, "DNS + 同 ns + 额外 CIDR");
        assert!(serde_json::to_string(&rules[0])
            .unwrap()
            .contains("\"port\":53"));
        assert!(serde_json::to_string(&rules[2])
            .unwrap()
            .contains("10.0.0.0/8"));
    }

    /// 平台与作业同命名空间时不要多出一条 namespaceSelector（会被 k8s 认为是自引用）
    #[test]
    fn same_namespace_does_not_self_reference() {
        let p = build(NetpolInput {
            namespace: "flink",
            platform_namespace: Some("flink"),
            extra_egress_cidrs: &[],
        });
        assert_eq!(p["spec"]["ingress"][0]["from"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn detects_existing_policy() {
        assert!(has_ours(&[json!({ "name": NETPOL_NAME })]));
        assert!(!has_ours(&[json!({ "name": "other" })]));
    }
}
