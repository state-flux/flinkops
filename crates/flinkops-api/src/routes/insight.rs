//! 观测洞察：日志聚合（4.4）与合规报表（5.5）。
//!
//! 日志聚合解决的是"一次排查要开四个页面"：JM main、JM stdout、每个 TM 各一份。
//! 这里按时间戳合并、支持关键字过滤，并对"取不到的那个来源"如实标注（不是静默缺行）。
//!
//! 合规报表把散落在各处的规则汇总成**一张可导出的表**：每条规则给出
//! 依据（为什么算不合规）、级别与修复建议，最后给一个 0–100 的分数。
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::Json;
use flinkops_types::Finding;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::{ApiError, ApiResult};
use crate::extract::{AuthUser, JobTarget};
use crate::state::AppState;

// ---------------------------------------------------------------- 4.4 日志聚合

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogQuery {
    /// 每个来源取多少行（默认 300，上限 5000）
    pub lines: Option<usize>,
    /// 关键字过滤（大小写不敏感）
    pub q: Option<String>,
    /// 只要某几类来源：jm / jm-stdout / tm（逗号分隔）
    pub sources: Option<String>,
}

/// GET /api/jobs/{c}/{ns}/{n}/logs/aggregate —— 多来源日志按时间合并
pub async fn aggregate_logs(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    j: JobTarget,
    Query(q): Query<LogQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    let JobTarget { cluster, ns, name } = j;
    crate::mcp_guard::check_job_scope(&st, &headers, &ns, &name)
        .await
        .map_err(ApiError)?;
    let lines = q.lines.unwrap_or(300).clamp(1, 5000);
    let want: Vec<String> = q
        .sources
        .as_deref()
        .map(|s| {
            s.split(',')
                .map(|x| x.trim().to_ascii_lowercase())
                .collect()
        })
        .unwrap_or_else(|| vec!["jm".into(), "jm-stdout".into(), "tm".into()]);
    let rest = st.rest_for(&cluster, &ns, &name).await?;

    let mut entries: Vec<(Option<String>, String, String)> = Vec::new(); // (ts, source, line)
    let mut sources = Vec::new();
    let mut errors = Vec::new();

    if want.iter().any(|s| s == "jm") {
        match rest
            .log(flinkops_flink_rest::LogTarget::JobManagerMain)
            .await
        {
            Ok(text) => {
                push_lines(&mut entries, "jm", &text, lines);
                sources.push(json!({ "name": "jm", "ok": true }));
            }
            Err(e) => {
                errors.push(format!("jm: {}", e.message()));
                sources.push(json!({ "name": "jm", "ok": false, "error": e.message() }));
            }
        }
    }
    if want.iter().any(|s| s == "jm-stdout") {
        match rest
            .log(flinkops_flink_rest::LogTarget::JobManagerStdout)
            .await
        {
            Ok(text) => {
                push_lines(&mut entries, "jm-stdout", &text, lines);
                sources.push(json!({ "name": "jm-stdout", "ok": true }));
            }
            Err(e) => {
                errors.push(format!("jm-stdout: {}", e.message()));
                sources.push(json!({ "name": "jm-stdout", "ok": false, "error": e.message() }));
            }
        }
    }
    if want.iter().any(|s| s == "tm") {
        // `/taskmanagers` 返回 `{taskmanagers:[{id, ...}]}`（不是裸数组）
        match rest.taskmanagers().await {
            Ok(v) => {
                let tms: Vec<String> = v
                    .get("taskmanagers")
                    .and_then(|x| x.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|t| t.get("id").and_then(|i| i.as_str()).map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                if tms.is_empty() {
                    sources.push(json!({ "name": "tm", "ok": false, "error": "没有 TaskManager" }));
                }
                for id in tms {
                    let label = format!("tm:{}", id.chars().take(8).collect::<String>());
                    match rest
                        .log(flinkops_flink_rest::LogTarget::TaskManager(id.clone()))
                        .await
                    {
                        Ok(text) => {
                            push_lines(&mut entries, &label, &text, lines);
                            sources.push(json!({ "name": label, "ok": true }));
                        }
                        Err(e) => {
                            errors.push(format!("{label}: {}", e.message()));
                            sources
                                .push(json!({ "name": label, "ok": false, "error": e.message() }));
                        }
                    }
                }
            }
            Err(e) => {
                errors.push(format!("taskmanagers: {}", e.message()));
                sources.push(json!({ "name": "tm", "ok": false, "error": e.message() }));
            }
        }
    }

    // 关键字过滤
    let kw = q.q.as_deref().map(|s| s.to_ascii_lowercase());
    if let Some(kw) = &kw {
        entries.retain(|(_, _, line)| line.to_ascii_lowercase().contains(kw));
    }

    // 按时间戳排序（HTTP 日志格式 `2024-05-01 12:00:00,123`）。
    // 解析不出时间戳的行保留原相对顺序（用 None 排最后）。
    entries.sort_by(|a, b| match (&a.0, &b.0) {
        (Some(x), Some(y)) => x.cmp(y),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    });

    let items: Vec<Value> = entries
        .into_iter()
        .map(|(ts, source, line)| json!({ "ts": ts, "source": source, "line": line }))
        .collect();

    Ok(Json(json!({
        "job": format!("{cluster}/{ns}/{name}"),
        "count": items.len(),
        "entries": items,
        "sources": sources,
        "errors": errors,
        "filtered": kw.is_some(),
        "note": if errors.is_empty() {
            ""
        } else {
            "部分来源取不到（见 errors）：通常是 JM 已挂或该 TM 已退出，此时其余来源的内容仍然有效"
        },
    })))
}

fn push_lines(
    out: &mut Vec<(Option<String>, String, String)>,
    source: &str,
    text: &str,
    limit: usize,
) {
    let all: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    // 只取尾部 limit 行（日志动辄几 MB，全量回传没意义）
    let start = all.len().saturating_sub(limit);
    for line in &all[start..] {
        out.push((extract_ts(line), source.to_string(), (*line).to_string()));
    }
}

/// Flink 的 HTTP 日志格式：`2024-05-01 12:00:00,123 INFO ...`
/// （前面可能还有日志级别/线程名，所以只取开头的日期时间）
fn extract_ts(line: &str) -> Option<String> {
    let b = line.as_bytes();
    if b.len() < 19 {
        return None;
    }
    // 必须用 get(..19)：日志里只要第 19 个字节落在多字节字符中间，
    // 旧写法 `&line[..19]` 会 panic，而 release 是 panic=abort → 一行日志打挂整个进程。
    let head = line.get(..19)?;
    let ok = head.as_bytes()[4] == b'-'
        && head.as_bytes()[7] == b'-'
        && head.as_bytes()[10] == b' '
        && head.as_bytes()[13] == b':'
        && head.as_bytes()[16] == b':';
    if !ok {
        return None;
    }
    Some(head.to_string())
}

// ---------------------------------------------------------------- 5.5 合规报表

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComplianceQuery {
    pub cluster: Option<String>,
    pub namespace: Option<String>,
    /// 覆盖镜像仓库白名单（逗号分隔）；缺省读设置项 allowed_registries
    pub registries: Option<String>,
}

/// 一条合规规则的结果。
struct Rule {
    code: &'static str,
    level: &'static str, // error / warn / info
    weight: f64,
    ok: bool,
    detail: String,
}

fn score(rules: &[Rule]) -> f64 {
    let total: f64 = rules.iter().map(|r| r.weight).sum();
    if total <= 0.0 {
        return 100.0;
    }
    let got: f64 = rules.iter().filter(|r| r.ok).map(|r| r.weight).sum();
    (got / total * 100.0).round()
}

/// GET /api/compliance —— 合规评分与逐条依据
pub async fn compliance_report(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Query(q): Query<ComplianceQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    if let Some(ns) = q.namespace.as_deref() {
        crate::mcp_guard::check_job_scope(&st, &headers, ns, "")
            .await
            .map_err(ApiError)?;
    }
    let saved = st.store.get_settings().await.unwrap_or_default();
    let registries: Vec<String> = q
        .registries
        .clone()
        .or_else(|| saved.get("allowed_registries").cloned())
        .map(|s| {
            s.split(',')
                .map(|x| x.trim().to_string())
                .filter(|x| !x.is_empty())
                .collect()
        })
        .unwrap_or_default();

    let rows = st.store.list_jobs(None).await?;
    let mut jobs = Vec::new();
    let mut sum_score = 0.0;
    let mut counted = 0;
    let mut by_code: std::collections::BTreeMap<&str, i64> = Default::default();

    for j in rows
        .iter()
        .filter(|j| q.cluster.as_deref().map(|c| c == j.cluster).unwrap_or(true))
        .filter(|j| {
            q.namespace
                .as_deref()
                .map(|n| n == j.namespace)
                .unwrap_or(true)
        })
    {
        let Ok(c) = st.cluster(&j.cluster).await else {
            continue;
        };
        let Ok((_kind, obj)) = c.get_any(&j.namespace, &j.name).await else {
            continue;
        };
        let s = |p: &[&str]| flinkops_types::crd::s(&obj, p);
        let image = s(&["spec", "image"]).unwrap_or_default();
        let cfg = |k: &str| s(&["spec", "flinkConfiguration", k]);

        let mut rules = Vec::new();
        // 1) 镜像来自白名单仓库
        let registry_ok = registries.is_empty() || registries.iter().any(|r| image.contains(r));
        rules.push(Rule {
            code: "IMAGE_REGISTRY",
            level: "warn",
            weight: 2.0,
            ok: registry_ok,
            detail: if registries.is_empty() {
                format!("{image}（未配置 allowed_registries，跳过白名单校验）")
            } else {
                format!("{image}（白名单：{}）", registries.join(", "))
            },
        });
        // 2) REST 不用 NodePort 暴露
        let exposed = cfg("kubernetes.rest-service.exposed.type").unwrap_or_default();
        rules.push(Rule {
            code: "REST_NOT_NODEPORT",
            level: "warn",
            weight: 1.0,
            ok: !exposed.eq_ignore_ascii_case("NodePort"),
            detail: if exposed.is_empty() {
                "未设置（默认 ClusterIP）".into()
            } else {
                format!("kubernetes.rest-service.exposed.type={exposed}")
            },
        });
        // 3) checkpoint 目录 + 间隔
        let ckpt_dir = cfg("state.checkpoints.dir").or_else(|| cfg("state.checkpoints.storage"));
        let ckpt_interval = cfg("execution.checkpointing.interval");
        rules.push(Rule {
            code: "CHECKPOINT_CONFIGURED",
            level: "error",
            weight: 3.0,
            ok: ckpt_dir.is_some() && ckpt_interval.is_some(),
            detail: format!(
                "dir={} interval={}",
                ckpt_dir.clone().unwrap_or_else(|| "（空）".into()),
                ckpt_interval.clone().unwrap_or_else(|| "（空）".into())
            ),
        });
        // 4) HA 存储目录（last-state 升级依赖它）
        let ha_dir = cfg("high-availability.storageDir");
        let ha_type = cfg("high-availability.type").or_else(|| cfg("high-availability"));
        let ha_on = ha_type
            .as_deref()
            .map(|t| !t.eq_ignore_ascii_case("NONE"))
            .unwrap_or(false);
        rules.push(Rule {
            code: "HA_STORAGE",
            level: "warn",
            weight: 2.0,
            ok: ha_on && ha_dir.is_some(),
            detail: if ha_on {
                format!("type={:?} storageDir={:?}", ha_type, ha_dir)
            } else {
                "未启用 HA：last-state 升级不可用".into()
            },
        });
        // 5) 资源配置齐全（JM/TM 的 cpu+memory）
        let jm_ok = s(&["spec", "jobManager", "resource", "cpu"]).is_some()
            && s(&["spec", "jobManager", "resource", "memory"]).is_some();
        let tm_ok = s(&["spec", "taskManager", "resource", "cpu"]).is_some()
            && s(&["spec", "taskManager", "resource", "memory"]).is_some();
        rules.push(Rule {
            code: "RESOURCES_SET",
            level: "warn",
            weight: 2.0,
            ok: jm_ok && tm_ok,
            detail: format!("jm={jm_ok} tm={tm_ok}"),
        });
        // 6) 优先级（抢占式节点回收时 JM 别先被杀）
        let has_prio = s(&[
            "spec",
            "jobManager",
            "podTemplate",
            "spec",
            "priorityClassName",
        ])
        .is_some();
        rules.push(Rule {
            code: "PRIORITY_CLASS",
            level: "info",
            weight: 1.0,
            ok: has_prio,
            detail: if has_prio {
                "已设置".into()
            } else {
                "JM 未设 priorityClassName".into()
            },
        });
        // 7) 重启策略显式声明
        let restart = cfg("restart-strategy").or_else(|| cfg("restart-strategy.type"));
        rules.push(Rule {
            code: "RESTART_STRATEGY",
            level: "info",
            weight: 1.0,
            ok: restart.is_some()
                && !restart
                    .as_deref()
                    .unwrap_or("")
                    .eq_ignore_ascii_case("none"),
            detail: restart.unwrap_or_else(|| "未声明（Flink 默认 fixed-delay）".into()),
        });

        let job_score = score(&rules);
        sum_score += job_score;
        counted += 1;
        for r in rules.iter().filter(|r| !r.ok) {
            *by_code.entry(r.code).or_insert(0) += 1;
        }
        jobs.push(json!({
            "job": format!("{}/{}/{}", j.cluster, j.namespace, j.name),
            "cluster": j.cluster,
            "namespace": j.namespace,
            "name": j.name,
            "state": j.state,
            "score": job_score,
            "rules": rules.iter().map(|r| json!({
                "code": r.code, "level": r.level, "ok": r.ok, "weight": r.weight, "detail": r.detail,
            })).collect::<Vec<_>>(),
        }));
    }

    // 命名空间级检查（有作业的命名空间）
    let mut ns_checks = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for j in rows
        .iter()
        .filter(|j| q.cluster.as_deref().map(|c| c == j.cluster).unwrap_or(true))
        .filter(|j| {
            q.namespace
                .as_deref()
                .map(|n| n == j.namespace)
                .unwrap_or(true)
        })
    {
        if !seen.insert((j.cluster.clone(), j.namespace.clone())) {
            continue;
        }
        if let Ok(c) = st.cluster(&j.cluster).await {
            let (quotas, _limits) = c.list_quotas(&j.namespace).await.unwrap_or_default();
            let nps = c
                .get_network_policies(&j.namespace)
                .await
                .unwrap_or_default();
            ns_checks.push(json!({
                "cluster": j.cluster,
                "namespace": j.namespace,
                "hasQuota": !quotas.is_empty(),
                "hasNetworkPolicy": !nps.is_empty(),
                "networkPolicyFromPlatform": flinkops_core::netpol::has_ours(&nps),
            }));
        }
    }

    jobs.sort_by(|a, b| {
        a.get("score")
            .and_then(|v| v.as_f64())
            .unwrap_or(100.0)
            .partial_cmp(&b.get("score").and_then(|v| v.as_f64()).unwrap_or(100.0))
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    Ok(Json(json!({
        "generatedAt": flinkops_types::now_rfc3339(),
        "overallScore": if counted == 0 { 100.0 } else { (sum_score / counted as f64).round() },
        "jobsChecked": counted,
        "registries": registries,
        "jobs": jobs,
        "namespaces": ns_checks,
        "failingByRule": by_code,
        "note": "评分 = 各规则权重达成率；registry 白名单未配置时该条恒为通过（在设置项 allowed_registries 配置）",
    })))
}

/// 把合规结论转成 Finding（`/api/validate` 里复用，避免两套口径）。
pub fn compliance_findings(report: &Value) -> Vec<Finding> {
    let mut out = Vec::new();
    if let Some(ns) = report.get("namespaces").and_then(|v| v.as_array()) {
        for n in ns {
            let no_np = n.get("hasNetworkPolicy").and_then(|v| v.as_bool()) == Some(false);
            let no_quota = n.get("hasQuota").and_then(|v| v.as_bool()) == Some(false);
            if no_np {
                out.push(Finding::info(
                    "NS_NO_NETWORK_POLICY",
                    "namespace",
                    format!(
                        "{}/{} 没有 NetworkPolicy：Pod 之间默认全通",
                        n.get("cluster").and_then(|v| v.as_str()).unwrap_or(""),
                        n.get("namespace").and_then(|v| v.as_str()).unwrap_or("")
                    ),
                ));
            }
            if no_quota {
                out.push(Finding::info(
                    "NS_NO_QUOTA",
                    "namespace",
                    format!(
                        "{}/{} 没有 ResourceQuota：用量无上限",
                        n.get("cluster").and_then(|v| v.as_str()).unwrap_or(""),
                        n.get("namespace").and_then(|v| v.as_str()).unwrap_or("")
                    ),
                ));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_is_parsed_from_http_log_lines() {
        assert_eq!(
            extract_ts("2024-05-01 12:00:00,123 INFO  org.apache.flink.Foo - hi"),
            Some("2024-05-01 12:00:00".to_string())
        );
        assert_eq!(
            extract_ts("at java.base/java.lang.Thread.run(Thread.java:829)"),
            None
        );
        assert_eq!(extract_ts(""), None);
    }

    #[test]
    fn score_is_weighted_not_counted() {
        let rules = vec![
            Rule {
                code: "A",
                level: "error",
                weight: 3.0,
                ok: true,
                detail: String::new(),
            },
            Rule {
                code: "B",
                level: "info",
                weight: 1.0,
                ok: false,
                detail: String::new(),
            },
        ];
        assert_eq!(score(&rules), 75.0);
    }

    #[test]
    fn empty_rules_score_100() {
        assert_eq!(score(&[]), 100.0);
    }
}
