//! 准入配额：提交作业**前**判断"这个命名空间还放不放得下"。
//!
//! 为什么不用等 K8s 报错：超配额的 Pod 会被 apiserver 拒绝（`exceeded quota`），
//! 而 Flink 的表现是 **JobManager 起不来 → 作业一直 RESTARTING → 看起来"提交成功"**。
//! 提前算一遍，能把 20 分钟后的排查变成提交时的一句话。
//!
//! 口径：
//! - 需求侧用**新作业的 request 之和**（JM 1 个 + TM × 副本）；
//! - 供给侧用 ResourceQuota 的 `hard`，已用取 `status.used`（**不是** spec 推算，
//!   因为同命名空间还有别的团队/别的控制器创建的对象）；
//! - 没有 ResourceQuota = 没有准入限制，不报错（只提示"该命名空间未设配额"）。
use serde_json::{json, Value};

/// 一次准入检查的输入。
pub struct AdmissionInput {
    pub namespace: String,
    /// 新作业需要多少核
    pub need_cpu: f64,
    /// 新作业需要多少 GiB
    pub need_mem: f64,
    /// 新作业需要多少个 Pod
    pub need_pods: i64,
    /// ResourceQuota 列表（`core::quota::from_k8s` 归一化过）
    pub quotas: Vec<QuotaView>,
    /// 命名空间里 Pod 的实际 request 占用（可为空 = 不知道）
    pub actual: Option<ActualUsage>,
}

#[derive(Debug, Clone, Default)]
pub struct QuotaView {
    pub name: String,
    pub hard_cpu: Option<f64>,
    pub hard_mem: Option<f64>,
    pub hard_pods: Option<i64>,
    pub used_cpu: f64,
    pub used_mem: f64,
    pub used_pods: i64,
}

#[derive(Debug, Clone, Default)]
pub struct ActualUsage {
    pub cpu: f64,
    pub mem: f64,
    pub pods: i64,
}

#[derive(Debug, Clone)]
pub struct AdmissionFinding {
    pub level: &'static str,
    pub code: &'static str,
    pub message: String,
}

/// 归一化 K8s 的 ResourceQuota 对象（把 `"500m"` 这类量算成数字）。
pub fn parse_quota(obj: &Value) -> QuotaView {
    let grab = |v: &Value, key: &str| -> Option<String> {
        v.get(key).and_then(|x| x.as_str()).map(|s| s.to_string())
    };
    let hard = obj.get("hard").cloned().unwrap_or(Value::Null);
    let used = obj.get("used").cloned().unwrap_or(Value::Null);
    QuotaView {
        name: obj
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or("quota")
            .to_string(),
        hard_cpu: grab(&hard, "requests.cpu").map(|s| crate::quantity_cpu(&s)),
        hard_mem: grab(&hard, "requests.memory").map(|s| crate::quantity_mem_gib(&s)),
        hard_pods: grab(&hard, "pods").and_then(|s| s.parse::<i64>().ok()),
        used_cpu: grab(&used, "requests.cpu")
            .map(|s| crate::quantity_cpu(&s))
            .unwrap_or(0.0),
        used_mem: grab(&used, "requests.memory")
            .map(|s| crate::quantity_mem_gib(&s))
            .unwrap_or(0.0),
        used_pods: grab(&used, "pods")
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0),
    }
}

/// 判定：能不能放得下。
pub fn check(input: &AdmissionInput) -> Vec<AdmissionFinding> {
    let mut out = Vec::new();
    if input.quotas.is_empty() {
        out.push(AdmissionFinding {
            level: "info",
            code: "NO_QUOTA",
            message: format!(
                "命名空间 {} 没有 ResourceQuota：准入不拦，但也没有用量上限（建议用「命名空间与配额」生成一条）",
                input.namespace
            ),
        });
        return out;
    }

    for q in &input.quotas {
        // 已用值以 K8s 的 status.used 为准；如果它明显低于实测占用（status 滞后），用实测
        let (used_cpu, used_mem, used_pods) = match &input.actual {
            Some(a) => (
                q.used_cpu.max(a.cpu),
                q.used_mem.max(a.mem),
                q.used_pods.max(a.pods),
            ),
            None => (q.used_cpu, q.used_mem, q.used_pods),
        };
        if let Some(hard) = q.hard_cpu {
            let after = used_cpu + input.need_cpu;
            if after > hard {
                out.push(AdmissionFinding {
                    level: "error",
                    code: "QUOTA_CPU_EXCEEDED",
                    message: format!(
                        "配额 {} 的 requests.cpu：已用 {used_cpu:.2} + 本次需求 {:.2} = {after:.2} > 上限 {hard:.2}（超配 {:.2} 核）：提交后 JM 会因 exceeded quota 起不来",
                        q.name,
                        input.need_cpu,
                        after - hard
                    ),
                });
            } else if after >= hard * 0.9 {
                out.push(AdmissionFinding {
                    level: "warn",
                    code: "QUOTA_CPU_TIGHT",
                    message: format!(
                        "配额 {} 的 requests.cpu 将用到 {:.0}%（{after:.2}/{hard:.2}）：之后的扩容会被拒",
                        q.name,
                        after / hard * 100.0
                    ),
                });
            }
        }
        if let Some(hard) = q.hard_mem {
            let after = used_mem + input.need_mem;
            if after > hard {
                out.push(AdmissionFinding {
                    level: "error",
                    code: "QUOTA_MEM_EXCEEDED",
                    message: format!(
                        "配额 {} 的 requests.memory：已用 {used_mem:.1} + 本次 {:.1} = {after:.1} GiB > 上限 {hard:.1} GiB（超 {:.1} GiB）",
                        q.name,
                        input.need_mem,
                        after - hard
                    ),
                });
            } else if after >= hard * 0.9 {
                out.push(AdmissionFinding {
                    level: "warn",
                    code: "QUOTA_MEM_TIGHT",
                    message: format!(
                        "配额 {} 的 requests.memory 将用到 {:.0}%（{after:.1}/{hard:.1} GiB）",
                        q.name,
                        after / hard * 100.0
                    ),
                });
            }
        }
        if let Some(hard) = q.hard_pods {
            let after = used_pods + input.need_pods;
            if after > hard {
                out.push(AdmissionFinding {
                    level: "error",
                    code: "QUOTA_PODS_EXCEEDED",
                    message: format!(
                        "配额 {} 的 pods：已用 {used_pods} + 本次需求 {} = {after} > 上限 {hard}",
                        q.name, input.need_pods
                    ),
                });
            }
        }
    }
    out
}

/// 给前端/诊断用的结构化摘要。
pub fn summary(input: &AdmissionInput, findings: &[AdmissionFinding]) -> Value {
    json!({
        "namespace": input.namespace,
        "need": { "cpuCores": input.need_cpu, "memGiB": input.need_mem, "pods": input.need_pods },
        "quotas": input.quotas.iter().map(|q| json!({
            "name": q.name,
            "hard": { "cpuCores": q.hard_cpu, "memGiB": q.hard_mem, "pods": q.hard_pods },
            "used": { "cpuCores": q.used_cpu, "memGiB": q.used_mem, "pods": q.used_pods },
        })).collect::<Vec<_>>(),
        "findings": findings.iter().map(|f| json!({
            "level": f.level, "code": f.code, "message": f.message,
        })).collect::<Vec<_>>(),
        "ok": !findings.iter().any(|f| f.level == "error"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quota(hard_cpu: f64, hard_mem: f64, hard_pods: i64, used_cpu: f64) -> QuotaView {
        QuotaView {
            name: "flinkops-quota".into(),
            hard_cpu: Some(hard_cpu),
            hard_mem: Some(hard_mem),
            hard_pods: Some(hard_pods),
            used_cpu,
            used_mem: 0.0,
            used_pods: 1,
        }
    }

    #[test]
    fn fits_within_quota() {
        let input = AdmissionInput {
            namespace: "flink".into(),
            need_cpu: 2.0,
            need_mem: 4.0,
            need_pods: 3,
            quotas: vec![quota(10.0, 40.0, 50, 2.0)],
            actual: None,
        };
        let f = check(&input);
        assert!(f.is_empty(), "{f:?}");
    }

    #[test]
    fn exceeds_cpu_is_error_with_numbers() {
        let input = AdmissionInput {
            namespace: "flink".into(),
            need_cpu: 9.0,
            need_mem: 1.0,
            need_pods: 1,
            quotas: vec![quota(10.0, 40.0, 50, 4.0)],
            actual: None,
        };
        let f = check(&input);
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].code, "QUOTA_CPU_EXCEEDED");
        assert!(f[0].message.contains("超配 3.00 核"), "{}", f[0].message);
    }

    #[test]
    fn near_limit_is_warning_not_error() {
        let input = AdmissionInput {
            namespace: "flink".into(),
            need_cpu: 7.0,
            need_mem: 1.0,
            need_pods: 1,
            quotas: vec![quota(10.0, 40.0, 50, 2.0)],
            actual: None,
        };
        let f = check(&input);
        assert_eq!(f[0].code, "QUOTA_CPU_TIGHT");
        assert_eq!(f[0].level, "warn");
    }

    /// 实际占用高于 status.used（status 滞后）时必须用实测值，否则会误判"还放得下"。
    #[test]
    fn actual_usage_wins_when_higher_than_status() {
        let input = AdmissionInput {
            namespace: "flink".into(),
            need_cpu: 1.0,
            need_mem: 1.0,
            need_pods: 1,
            quotas: vec![quota(10.0, 40.0, 50, 2.0)],
            actual: Some(ActualUsage {
                cpu: 9.5,
                mem: 0.0,
                pods: 1,
            }),
        };
        let f = check(&input);
        assert_eq!(f[0].code, "QUOTA_CPU_EXCEEDED", "{f:?}");
    }

    #[test]
    fn no_quota_is_info_not_error() {
        let input = AdmissionInput {
            namespace: "free".into(),
            need_cpu: 100.0,
            need_mem: 100.0,
            need_pods: 100,
            quotas: vec![],
            actual: None,
        };
        let f = check(&input);
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].level, "info");
        assert_eq!(f[0].code, "NO_QUOTA");
    }

    #[test]
    fn pod_limit_checked() {
        let input = AdmissionInput {
            namespace: "flink".into(),
            need_cpu: 1.0,
            need_mem: 1.0,
            need_pods: 60,
            quotas: vec![quota(100.0, 400.0, 50, 0.0)],
            actual: None,
        };
        let f = check(&input);
        assert!(f.iter().any(|x| x.code == "QUOTA_PODS_EXCEEDED"));
    }
}
