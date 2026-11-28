//! 调度面（podTemplate）的受控读写。
//!
//! ## 为什么必须"受控"
//!
//! 生产上 Flink 的第一大事故源不在代码里，而在调度：TM 全挤一台节点、大状态 TM 落到
//! 没有本地盘的节点、JM 被抢占式节点回收。这些**只能**通过 `spec.podTemplate.*` 解决，
//! 而平台以前把 `podTemplate` 整段屏蔽（模板导出时丢弃，理由是里面常有 AK/SK）。
//!
//! 屏蔽的代价是用户只能回 kubectl，平台退化成只读面板。所以这里做**白名单编辑**：
//!
//! - 只放行"调度与资源"相关的字段，其余一律拒绝并列出字段名（不静默丢弃）；
//! - `env` **只接受 `secretKeyRef`/`configMapKeyRef`/`fieldRef`**，明文 `value` 直接拒
//!   —— 这条同时解决"整段丢弃"的根因（明文凭据）；
//! - 写入是 merge patch，不清空用户手写的其它字段。
//!
//! ## 合并语义
//!
//! operator 的合并顺序是 `spec.podTemplate`（base）← `spec.jobManager.podTemplate`
//! ← `spec.taskManager.podTemplate`（覆盖）。所以"只给 JM 加优先级"就写
//! `spec.jobManager.podTemplate`，不动 base。
use flinkops_types::SchedulingView;
use serde_json::{json, Map, Value};

/// 允许写入的 podTemplate.spec 顶层字段。
pub const ALLOWED_SPEC_FIELDS: &[&str] = &[
    "affinity",
    "tolerations",
    "nodeSelector",
    "priorityClassName",
    "topologySpreadConstraints",
    "imagePullSecrets",
    "volumes",
    "containers",
    "initContainers",
    "securityContext",
    "schedulerName",
    "hostNetwork",
    "terminationGracePeriodSeconds",
];

/// 允许写入的 containers[] 字段。
const ALLOWED_CONTAINER_FIELDS: &[&str] = &["name", "resources", "env", "volumeMounts"];

/// 允许出现在 env 里的取值方式（明文 value 一律拒绝）。
const ALLOWED_ENV_SOURCES: &[&str] = &["valueFrom"];

/// 从 CRD 对象里取某个 target 的 podTemplate（base / jm / tm）。
pub fn pod_template<'a>(obj: &'a Value, target: &str) -> Option<&'a Value> {
    let path = match target {
        "jobManager" => "/spec/jobManager/podTemplate",
        "taskManager" => "/spec/taskManager/podTemplate",
        "base" => "/spec/podTemplate",
        _ => return None,
    };
    obj.pointer(path)
}

/// 把三层 podTemplate 的关键字段摊平成一个视图（给 UI 展示与 diff 用）。
///
/// 返回两个东西：
/// - `view`：**展示**用。env 只露 `{name, from}`，明文条目标 `plain` 且不带值；
/// - `editable`：**可直接 PUT 回去**的 patch（`{spec:{…}}`）。里面带真实的
///   `valueFrom.secretKeyRef`（那是引用，不是凭据），但**剔除明文 env 条目**
///   ——否则"载入当前 → 直接应用"会把 `from` 这种展示字段写进 CRD，
///   被白名单校验判成非法字段（这是真实踩到的回环 bug）。
pub fn view_with_editable(obj: &Value) -> (SchedulingView, Value) {
    let mut editable = Map::new();
    for (target, path) in [
        ("jobManager", "/spec/jobManager/podTemplate"),
        ("taskManager", "/spec/taskManager/podTemplate"),
        ("base", "/spec/podTemplate"),
    ] {
        if let Some(tpl) = obj.pointer(path) {
            if let Some(spec) = tpl.get("spec") {
                editable.insert(target.to_string(), strip_for_edit(spec));
            }
        }
    }
    let view = view(obj);
    (view, Value::Object(editable))
}

/// 只保留可写字段、剔除明文 env，得到"可以原样写回去"的结构。
pub fn strip_for_edit(spec: &Value) -> Value {
    let mut out = Map::new();
    let Some(map) = spec.as_object() else {
        return Value::Object(out);
    };
    for k in ALLOWED_SPEC_FIELDS {
        if let Some(v) = map.get(*k) {
            // containers/initContainers 单独处理（要剔 env 里的明文 value）
            if !matches!(*k, "containers" | "initContainers") {
                out.insert((*k).to_string(), v.clone());
            }
        }
    }
    for arr in ["containers", "initContainers"] {
        let Some(items) = map.get(arr).and_then(|v| v.as_array()) else {
            continue;
        };
        let cleaned: Vec<Value> = items
            .iter()
            .map(|c| {
                let mut nc = Map::new();
                for f in ALLOWED_CONTAINER_FIELDS {
                    if let Some(v) = c.get(*f) {
                        if *f == "env" {
                            let envs: Vec<Value> = v
                                .as_array()
                                .map(|a| {
                                    a.iter()
                                        // 明文 value 不写回：用户在原处改，别把凭据搬进编辑框
                                        .filter(|e| {
                                            e.get("value").is_none()
                                                && ALLOWED_ENV_SOURCES
                                                    .iter()
                                                    .any(|k| e.get(*k).is_some())
                                        })
                                        .cloned()
                                        .collect()
                                })
                                .unwrap_or_default();
                            if !envs.is_empty() {
                                nc.insert("env".to_string(), Value::Array(envs));
                            }
                        } else {
                            nc.insert((*f).to_string(), v.clone());
                        }
                    }
                }
                Value::Object(nc)
            })
            .collect();
        if !cleaned.is_empty() {
            out.insert(arr.to_string(), Value::Array(cleaned));
        }
    }
    Value::Object(out)
}

/// 只读展示视图（不含 editable）。
pub fn view(obj: &Value) -> SchedulingView {
    let pick = |t: &str| -> Value {
        let Some(tpl) = pod_template(obj, t) else {
            return Value::Null;
        };
        let spec = tpl.get("spec").cloned().unwrap_or(Value::Null);
        let mut out = Map::new();
        for field in [
            "affinity",
            "tolerations",
            "nodeSelector",
            "priorityClassName",
            "topologySpreadConstraints",
            "imagePullSecrets",
            "volumes",
        ] {
            if let Some(v) = spec.get(field) {
                out.insert(field.to_string(), v.clone());
            }
        }
        if let Some(cs) = spec.get("containers").and_then(|c| c.as_array()) {
            let containers: Vec<Value> = cs
                .iter()
                .map(|c| {
                    json!({
                        "name": c.get("name").cloned().unwrap_or(Value::Null),
                        "resources": c.get("resources").cloned().unwrap_or(Value::Null),
                        // env 只露名字与来源类型，绝不回显值
                        "env": c.get("env").and_then(|e| e.as_array()).map(|envs| {
                            envs.iter().map(|e| json!({
                                "name": e.get("name").cloned().unwrap_or(Value::Null),
                                "from": if e.get("value").is_some() { "plain" }
                                        else if e.pointer("/valueFrom/secretKeyRef").is_some() { "secret" }
                                        else if e.pointer("/valueFrom/configMapKeyRef").is_some() { "configMap" }
                                        else { "other" },
                            })).collect::<Vec<_>>()
                        }).unwrap_or_default(),
                    })
                })
                .collect();
            out.insert("containers".to_string(), Value::Array(containers));
        }
        Value::Object(out)
    };
    SchedulingView {
        base: pick("base"),
        job_manager: pick("jobManager"),
        task_manager: pick("taskManager"),
        allowed_fields: ALLOWED_SPEC_FIELDS.iter().map(|s| s.to_string()).collect(),
    }
}

/// 校验一份待写入的 podTemplate（只校验调用方给的部分，不校验整份 CRD）。
///
/// 返回 `Err(rejected)`：里面是**具体字段路径**，让人知道该删哪一行，
/// 而不是一句"非法字段"。
pub fn validate_patch(patch: &Value) -> Result<(), Vec<String>> {
    let mut bad = Vec::new();
    let Some(spec) = patch.get("spec") else {
        return Err(vec!["podTemplate.spec 缺失".into()]);
    };
    let Some(map) = spec.as_object() else {
        return Err(vec!["podTemplate.spec 必须是对象".into()]);
    };
    for k in map.keys() {
        if !ALLOWED_SPEC_FIELDS.contains(&k.as_str()) {
            bad.push(format!("spec.{k}"));
        }
    }
    for (arr_name, key) in [("containers", "name"), ("initContainers", "name")] {
        let Some(items) = map.get(arr_name).and_then(|v| v.as_array()) else {
            continue;
        };
        for c in items.iter() {
            let cname = c
                .get(key)
                .and_then(|v| v.as_str())
                .unwrap_or("<unnamed>")
                .to_string();
            if let Some(obj) = c.as_object() {
                for k in obj.keys() {
                    if !ALLOWED_CONTAINER_FIELDS.contains(&k.as_str()) {
                        bad.push(format!("spec.{arr_name}[{cname}].{k}"));
                    }
                }
            }
            if let Some(envs) = c.get("env").and_then(|e| e.as_array()) {
                for e in envs {
                    let name = e
                        .get("name")
                        .and_then(|v| v.as_str())
                        .unwrap_or("<unnamed>");
                    if e.get("value").is_some() {
                        bad.push(format!(
                            "spec.{arr_name}[{cname}].env[{name}].value（明文凭据；请改用 valueFrom.secretKeyRef）"
                        ));
                    } else if !ALLOWED_ENV_SOURCES.iter().any(|k| e.get(*k).is_some()) {
                        bad.push(format!(
                            "spec.{arr_name}[{cname}].env[{name}]（缺少 valueFrom）"
                        ));
                    }
                }
            }
        }
    }
    if bad.is_empty() {
        Ok(())
    } else {
        Err(bad)
    }
}

/// 组装要写进 CRD 的 merge patch。
///
/// `target` = `jobManager` / `taskManager` / `base`；`patch` 是 `{spec:{...}}`。
/// 调用方负责先用 `validate_patch` 过一遍——这里只做结构包装，不做校验，
/// 避免"校验通过但写进去的是另一种结构"。
pub fn build_patch(target: &str, patch: &Value) -> Value {
    let spec = patch.get("spec").cloned().unwrap_or(json!({}));
    match target {
        "jobManager" => json!({ "spec": { "jobManager": { "podTemplate": { "spec": spec } } } }),
        "taskManager" => json!({ "spec": { "taskManager": { "podTemplate": { "spec": spec } } } }),
        _ => json!({ "spec": { "podTemplate": { "spec": spec } } }),
    }
}

/// 推荐的调度模板：解决三个最常见的事故。
///
/// 1. TM 之间反亲和（同一作业的 TM 不要挤在一台节点）；
/// 2. JM 给高优先级类（抢占式节点回收时 JM 先死 = 整个作业重启）；
/// 3. TM 副本 > 1 时用 `topologySpreadConstraints` 摊到不同可用区（可选，默认只给注释）。
pub fn recommend(target: &str, job: &str) -> Value {
    match target {
        "taskManager" => json!({
            "spec": {
                "affinity": {
                    "podAntiAffinity": {
                        "preferredDuringSchedulingIgnoredDuringExecution": [{
                            "weight": 100,
                            "podAffinityTerm": {
                                "topologyKey": "kubernetes.io/hostname",
                                // operator 给 Pod 打的标签是 `app=<作业名>` + `component=taskmanager`。
                                // 只按 `app` 匹配会把 JM 也算进来（TM 与 JM 互斥反亲和），
                                // 大集群里会人为减少可选节点。
                                "labelSelector": {
                                    "matchExpressions": [
                                        { "key": "app", "operator": "In", "values": [job] },
                                        { "key": "component", "operator": "In", "values": ["taskmanager"] }
                                    ]
                                }
                            }
                        }]
                    }
                }
            }
        }),
        "jobManager" => json!({
            "spec": {
                // 具体类名取决于集群里有没有建 PriorityClass；这里给占位名，
                // 用之前请确认 `kubectl get priorityclass flink-critical`
                "priorityClassName": "flink-critical"
            }
        }),
        _ => json!({ "spec": {} }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn crd() -> Value {
        json!({
            "spec": {
                "image": "flink:1.19.1",
                "podTemplate": {
                    "spec": {
                        "nodeSelector": { "pool": "flink" },
                        "containers": [{
                            "name": "flink-main-container",
                            "resources": { "limits": { "memory": "4g" } },
                            "env": [
                                { "name": "AWS_ACCESS_KEY_ID", "valueFrom": { "secretKeyRef": { "name": "s3", "key": "ak" } } }
                            ]
                        }]
                    }
                },
                "taskManager": { "podTemplate": { "spec": { "tolerations": [{ "key": "flink", "operator": "Exists" }] } } }
            }
        })
    }

    #[test]
    fn editable_round_trips_through_the_whitelist() {
        // 真实缺陷：以前"载入当前 → 直接应用"必然 400，
        // 因为展示视图里的 env 是 `{name, from}`，`from` 不在白名单里。
        let obj = crd();
        let (_view, editable) = view_with_editable(&obj);
        let tm = editable.get("taskManager").cloned().unwrap_or(json!({}));
        let patch = json!({ "spec": tm });
        assert!(
            validate_patch(&patch).is_ok(),
            "载入后原样写回必须合法：{:?} / {patch}",
            validate_patch(&patch)
        );
        // base 层里的 secretKeyRef 引用要保留（那是引用，不是凭据）
        let base = editable.get("base").cloned().unwrap_or(json!({}));
        assert_eq!(
            base["containers"][0]["env"][0]["name"],
            json!("AWS_ACCESS_KEY_ID")
        );
        assert!(base["containers"][0]["env"][0].get("valueFrom").is_some());
        assert!(
            base["containers"][0]["env"][0].get("from").is_none(),
            "不能把展示字段写回去"
        );
    }

    #[test]
    fn plaintext_env_is_not_carried_into_the_editor() {
        let obj = json!({ "spec": { "podTemplate": { "spec": { "containers": [{
            "name": "c",
            "env": [
                { "name": "SECRET_A", "value": "leaked" },
                { "name": "SECRET_B", "valueFrom": { "secretKeyRef": { "name": "s", "key": "k" } } }
            ]
        }]}}}});
        let (_view, editable) = view_with_editable(&obj);
        let text = editable.to_string();
        assert!(!text.contains("leaked"), "不能把明文值搬进编辑框：{text}");
        assert!(text.contains("SECRET_B"), "引用要保留：{text}");
    }

    #[test]
    fn view_flattens_three_layers_and_hides_values() {
        let v = view(&crd());
        assert_eq!(v.base["nodeSelector"]["pool"], json!("flink"));
        assert_eq!(v.task_manager["tolerations"][0]["key"], json!("flink"));
        assert!(v.job_manager.is_null());
        // env 只露名字与来源，不回显值
        let env = &v.base["containers"][0]["env"][0];
        assert_eq!(env["name"], json!("AWS_ACCESS_KEY_ID"));
        assert_eq!(env["from"], json!("secret"));
        assert!(
            !v.base.to_string().contains("secretKeyRef"),
            "不能回显引用细节"
        );
    }

    #[test]
    fn allowed_patch_passes() {
        let patch = json!({ "spec": {
            "affinity": { "podAntiAffinity": {} },
            "priorityClassName": "flink-critical",
            "containers": [{ "name": "flink-main-container", "resources": { "limits": { "memory": "4g" } } }]
        }});
        assert!(
            validate_patch(&patch).is_ok(),
            "{:?}",
            validate_patch(&patch)
        );
    }

    /// 明文凭据是原来"整段屏蔽 podTemplate"的根因：不能靠屏蔽解决，要靠拒绝。
    #[test]
    fn plaintext_env_value_is_rejected_with_path() {
        let patch = json!({ "spec": { "containers": [{
            "name": "flink-main-container",
            "env": [{ "name": "AWS_SECRET_ACCESS_KEY", "value": "xxx" }]
        }]}});
        let err = validate_patch(&patch).unwrap_err();
        assert!(
            err.iter().any(|e| e.contains("env[AWS_SECRET_ACCESS_KEY]")),
            "{err:?}"
        );
        assert!(err.iter().any(|e| e.contains("secretKeyRef")), "{err:?}");
    }

    #[test]
    fn unknown_fields_are_listed_not_silently_dropped() {
        let patch = json!({ "spec": {
            "hostname": "x",
            "containers": [{ "name": "c", "image": "evil:1" }]
        }});
        let err = validate_patch(&patch).unwrap_err();
        assert!(err.contains(&"spec.hostname".to_string()), "{err:?}");
        assert!(
            err.iter().any(|e| e.contains("containers[c].image")),
            "{err:?}"
        );
    }

    #[test]
    fn patch_is_wrapped_into_the_right_layer() {
        let patch = json!({ "spec": { "priorityClassName": "p" } });
        let jm = build_patch("jobManager", &patch);
        assert_eq!(
            jm["spec"]["jobManager"]["podTemplate"]["spec"]["priorityClassName"],
            json!("p")
        );
        assert!(jm["spec"].get("podTemplate").is_none(), "不能写到 base 层");

        let base = build_patch("base", &patch);
        assert_eq!(
            base["spec"]["podTemplate"]["spec"]["priorityClassName"],
            json!("p")
        );
        assert!(base["spec"].get("jobManager").is_none());
    }

    #[test]
    fn recommendation_targets_the_real_risks() {
        let tm = recommend("taskManager", "orders");
        assert!(
            tm["spec"]["affinity"]["podAntiAffinity"]
                .get("preferredDuringSchedulingIgnoredDuringExecution")
                .is_some(),
            "TM 反亲和：{tm}"
        );
        assert_eq!(
            tm["spec"]["affinity"]["podAntiAffinity"]
                ["preferredDuringSchedulingIgnoredDuringExecution"][0]["podAffinityTerm"]
                ["labelSelector"]["matchExpressions"][0]["values"][0],
            json!("orders")
        );
        // 必须同时限定 component=taskmanager，否则 JM 也被算进反亲和
        assert_eq!(
            tm["spec"]["affinity"]["podAntiAffinity"]
                ["preferredDuringSchedulingIgnoredDuringExecution"][0]["podAffinityTerm"]
                ["labelSelector"]["matchExpressions"][1]["values"][0],
            json!("taskmanager")
        );
        let jm = recommend("jobManager", "orders");
        assert!(jm["spec"]["priorityClassName"].as_str().is_some());
        // 推荐值本身必须能通过白名单校验（否则"一键应用"就不可用）
        assert!(validate_patch(&tm).is_ok(), "{:?}", validate_patch(&tm));
        assert!(validate_patch(&jm).is_ok(), "{:?}", validate_patch(&jm));
    }

    #[test]
    fn empty_spec_is_rejected() {
        assert!(validate_patch(&json!({})).is_err());
        assert!(validate_patch(&json!({ "spec": [] })).is_err());
    }
}
