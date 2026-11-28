//! 平台自己需要的 k8s 原生对象操作（不属于 Flink CRD 那套动态客户端）。
//!
//! 这里只放**平台治理**真正用到的几样：PVC（存储生命周期）、ResourceQuota/LimitRange
//! （准入配额）、Pod（配额与实际占用）、NetworkPolicy（网络隔离）、Node（容量）。
//!
//! 全部用 `k8s_openapi` 的强类型 API：这些类型稳定，不像 CRD 需要动态发现；
//! 也避免把 group/version 拼错变成运行期 404。
use flinkops_types::{Error, Result};
use k8s_openapi::api::core::v1::{LimitRange, Node, PersistentVolumeClaim, Pod, ResourceQuota};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use kube::api::{Api, ListParams, Patch, PatchParams};
use serde_json::{json, Value};

use crate::Cluster;

fn map(e: kube::Error, what: &str) -> Error {
    Error::Upstream {
        target: what.to_string(),
        message: e.to_string(),
    }
}

/// 解析 `"2Gi"` / `"1024Mi"` / `"1.5Gi"` → GiB（f64）。
pub fn size_to_gib(s: &str) -> f64 {
    let t = s.trim();
    let end = t
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(t.len());
    let n: f64 = t[..end].parse().unwrap_or(0.0);
    let unit = t[end..].trim().to_ascii_lowercase();
    let mult = match unit.as_str() {
        "ki" => 1.0 / 1024.0 / 1024.0,
        "mi" => 1.0 / 1024.0,
        "gi" | "g" | "" => 1.0,
        "ti" | "t" => 1024.0,
        "k" | "m" => 1.0 / 1024.0,
        _ => 1.0,
    };
    n * mult
}

/// 解析 `"500m"` / `"2"` → 核数。
pub fn cpu_to_cores(s: &str) -> f64 {
    let t = s.trim();
    if let Some(m) = t.strip_suffix('m') {
        return m.trim().parse::<f64>().unwrap_or(0.0) / 1000.0;
    }
    t.parse().unwrap_or(0.0)
}

impl Cluster {
    /// 命名空间里的 PVC（storageClass / 容量 / 状态 / 归属标签）。
    pub async fn list_pvcs(&self, ns: &str) -> Result<Vec<Value>> {
        let _t = self.throttle.acquire().await;
        let api: Api<PersistentVolumeClaim> = Api::namespaced(self.client.clone(), ns);
        let list = api
            .list(&ListParams::default())
            .await
            .map_err(|e| map(e, "persistentvolumeclaim"))?;
        Ok(list
            .items
            .into_iter()
            .map(|p| {
                let name = p.metadata.name.clone().unwrap_or_default();
                let labels = p.metadata.labels.clone().unwrap_or_default();
                let spec = p.spec.clone().unwrap_or_default();
                let status = p.status.clone().unwrap_or_default();
                let size = status
                    .capacity
                    .as_ref()
                    .and_then(|c| c.get("storage").map(|q| q.0.clone()))
                    .unwrap_or_default();
                json!({
                    "name": name,
                    "namespace": p.metadata.namespace.clone().unwrap_or_else(|| ns.to_string()),
                    "storageClass": spec.storage_class_name.clone(),
                    "requests": spec.resources.as_ref().and_then(|r| r.requests.as_ref())
                        .and_then(|m| m.get("storage").map(|q| q.0.clone())),
                    "capacity": size,
                    "capacityGiB": size_to_gib(&size),
                    "phase": status.phase.clone(),
                    "createdAt": p.metadata.creation_timestamp.as_ref().map(|t| t.0.to_rfc3339()),
                    // 平台创建的 PVC 都带 flinkops.io/managed-by；Flink 自建的是
                    // app.kubernetes.io/* 那套标签
                    "ownerJob": labels.get("flinkops.io/job").cloned()
                        .or_else(|| labels.get("app.kubernetes.io/name").cloned()),
                    "labels": labels,
                })
            })
            .collect())
    }

    /// 全集群 PVC（孤儿回收用）：只看带 Flink/FlinkOps 归属标签的。
    pub async fn list_all_pvcs(&self) -> Result<Vec<Value>> {
        let _t = self.throttle.acquire().await;
        let api: Api<PersistentVolumeClaim> = Api::all(self.client.clone());
        let list = api
            .list(&ListParams::default().limit(500))
            .await
            .map_err(|e| map(e, "persistentvolumeclaim"))?;
        Ok(list
            .items
            .into_iter()
            .map(|p| {
                let labels = p.metadata.labels.clone().unwrap_or_default();
                json!({
                    "name": p.metadata.name.clone().unwrap_or_default(),
                    "namespace": p.metadata.namespace.clone().unwrap_or_default(),
                    "labels": labels,
                    "phase": p.status.as_ref().and_then(|s| s.phase.clone()),
                    "createdAt": p.metadata.creation_timestamp.as_ref().map(|t| t.0.to_rfc3339()),
                })
            })
            .collect())
    }

    pub async fn delete_pvc(&self, ns: &str, name: &str) -> Result<()> {
        self.ensure_writable()?;
        let _t = self.throttle.acquire().await;
        let api: Api<PersistentVolumeClaim> = Api::namespaced(self.client.clone(), ns);
        api.delete(name, &Default::default())
            .await
            .map_err(|e| map(e, "persistentvolumeclaim"))?;
        Ok(())
    }

    /// 命名空间的配额与限制（hard/used 原样带回，前端自己算百分比）。
    pub async fn list_quotas(&self, ns: &str) -> Result<(Vec<Value>, Vec<Value>)> {
        let _t = self.throttle.acquire().await;
        let qapi: Api<ResourceQuota> = Api::namespaced(self.client.clone(), ns);
        let quotas = qapi
            .list(&ListParams::default())
            .await
            .map_err(|e| map(e, "resourcequota"))?;
        let lapi: Api<LimitRange> = Api::namespaced(self.client.clone(), ns);
        let limits = lapi
            .list(&ListParams::default())
            .await
            .map_err(|e| map(e, "limitrange"))?;
        Ok((
            quotas
                .items
                .into_iter()
                .map(|q| {
                    json!({
                        "name": q.metadata.name.clone().unwrap_or_default(),
                        "hard": q.spec.as_ref().and_then(|s| s.hard.clone()),
                        "used": q.status.as_ref().and_then(|s| s.used.clone()),
                    })
                })
                .collect(),
            limits
                .items
                .into_iter()
                .map(|l| {
                    json!({
                        "name": l.metadata.name.clone().unwrap_or_default(),
                        "limits": l.spec.as_ref().map(|s| s.limits.clone()),
                    })
                })
                .collect(),
        ))
    }

    /// 命名空间里 Pod 的实际 request 汇总（准入配额要用真实占用，不是 spec 推算）。
    pub async fn pod_usage(&self, ns: &str) -> Result<Value> {
        let _t = self.throttle.acquire().await;
        let api: Api<Pod> = Api::namespaced(self.client.clone(), ns);
        let pods = api
            .list(&ListParams::default().limit(1000))
            .await
            .map_err(|e| map(e, "pod"))?;
        let mut cpu = 0.0;
        let mut mem = 0.0;
        let mut running = 0;
        for p in &pods.items {
            let phase = p
                .status
                .as_ref()
                .and_then(|s| s.phase.clone())
                .unwrap_or_default();
            if phase == "Succeeded" || phase == "Failed" {
                continue;
            }
            // Terminating 的 Pod 仍占配额
            running += 1;
            for c in p
                .spec
                .as_ref()
                .map(|s| s.containers.clone())
                .unwrap_or_default()
            {
                if let Some(req) = c.resources.as_ref().and_then(|r| r.requests.as_ref()) {
                    if let Some(v) = req.get("cpu") {
                        cpu += cpu_to_cores(&v.0);
                    }
                    if let Some(v) = req.get("memory") {
                        mem += size_to_gib(&v.0);
                    }
                }
            }
        }
        Ok(json!({
            "pods": pods.items.len(),
            "activePods": running,
            "cpuCores": (cpu * 100.0).round() / 100.0,
            "memGiB": (mem * 100.0).round() / 100.0,
        }))
    }

    /// 现有 NetworkPolicy（平台生成的与人工建的一起返回，便于判断是否会冲突）。
    pub async fn get_network_policies(&self, ns: &str) -> Result<Vec<Value>> {
        let _t = self.throttle.acquire().await;
        let api: Api<NetworkPolicy> = Api::namespaced(self.client.clone(), ns);
        let list = api
            .list(&ListParams::default())
            .await
            .map_err(|e| map(e, "networkpolicy"))?;
        Ok(list
            .items
            .into_iter()
            .map(|n| {
                json!({
                    "name": n.metadata.name.clone().unwrap_or_default(),
                    "podSelector": n.spec.as_ref().map(|s| s.pod_selector.clone()),
                    "ingressRules": n.spec.as_ref().and_then(|s| s.ingress.clone()).map(|v| v.len()),
                    "egressRules": n.spec.as_ref().and_then(|s| s.egress.clone()).map(|v| v.len()),
                    "policyTypes": n.spec.as_ref().and_then(|s| s.policy_types.clone()),
                })
            })
            .collect())
    }

    /// server-side apply 一个 NetworkPolicy（platform 生成的那份）。
    pub async fn apply_network_policy(&self, ns: &str, obj: Value) -> Result<Value> {
        self.ensure_writable()?;
        let _t = self.throttle.acquire().await;
        let api: Api<NetworkPolicy> = Api::namespaced(self.client.clone(), ns);
        let name = obj
            .pointer("/metadata/name")
            .and_then(|v| v.as_str())
            .unwrap_or("flinkops-network-policy")
            .to_string();
        let dyn_obj: kube::core::DynamicObject = serde_json::from_value(
            json!({ "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
                    "metadata": obj.get("metadata").cloned().unwrap_or(json!({})),
                    "spec": obj.get("spec").cloned().unwrap_or(json!({})) }),
        )
        .map_err(|e| Error::BadRequest(format!("invalid networkpolicy: {e}")))?;
        let ar = kube::core::ApiResource::from_gvk(&kube::core::GroupVersionKind::gvk(
            "networking.k8s.io",
            "v1",
            "NetworkPolicy",
        ));
        let api_dyn: Api<kube::core::DynamicObject> =
            Api::namespaced_with(self.client.clone(), ns, &ar);
        let _ = api_dyn; // 强类型 api 已足够
        let out = api
            .patch(
                &name,
                &PatchParams::apply("flinkops").force(),
                &Patch::Apply(&dyn_obj),
            )
            .await
            .map_err(|e| map(e, "networkpolicy"))?;
        serde_json::to_value(&out).map_err(|e| Error::Internal(format!("serialize np: {e}")))
    }

    /// 节点容量：allocatable / 已分配 request / 可分配余量（3.7）。
    pub async fn node_capacity(&self) -> Result<Value> {
        let _t = self.throttle.acquire().await;
        let nodes: Api<Node> = Api::all(self.client.clone());
        let list = nodes
            .list(&ListParams::default().limit(500))
            .await
            .map_err(|e| map(e, "node"))?;
        let pods: Api<Pod> = Api::all(self.client.clone());
        let pod_list = pods
            .list(&ListParams::default().limit(2000))
            .await
            .map_err(|e| map(e, "pod"))?;

        let mut out = Vec::new();
        for n in &list.items {
            let name = n.metadata.name.clone().unwrap_or_default();
            let alloc = n
                .status
                .as_ref()
                .and_then(|s| s.allocatable.as_ref())
                .cloned()
                .unwrap_or_default();
            let cap_cpu = alloc.get("cpu").map(|v| cpu_to_cores(&v.0)).unwrap_or(0.0);
            let cap_mem = alloc
                .get("memory")
                .map(|v| size_to_gib(&v.0))
                .unwrap_or(0.0);
            let cap_pods = alloc
                .get("pods")
                .and_then(|v| v.0.parse::<i64>().ok())
                .unwrap_or(0);
            let (mut used_cpu, mut used_mem, mut used_pods) = (0.0, 0.0, 0i64);
            for p in &pod_list.items {
                if p.spec.as_ref().and_then(|s| s.node_name.clone()).as_deref() != Some(&name) {
                    continue;
                }
                if p.status.as_ref().and_then(|s| s.phase.clone()).as_deref() == Some("Succeeded")
                    || p.status.as_ref().and_then(|s| s.phase.clone()).as_deref() == Some("Failed")
                {
                    continue;
                }
                used_pods += 1;
                for c in p
                    .spec
                    .as_ref()
                    .map(|s| s.containers.clone())
                    .unwrap_or_default()
                {
                    if let Some(req) = c.resources.as_ref().and_then(|r| r.requests.as_ref()) {
                        if let Some(v) = req.get("cpu") {
                            used_cpu += cpu_to_cores(&v.0);
                        }
                        if let Some(v) = req.get("memory") {
                            used_mem += size_to_gib(&v.0);
                        }
                    }
                }
            }
            let ready = n
                .status
                .as_ref()
                .and_then(|s| s.conditions.clone())
                .map(|cs| cs.iter().any(|c| c.type_ == "Ready" && c.status == "True"))
                .unwrap_or(false);
            out.push(json!({
                "name": name,
                "ready": ready,
                "allocatable": { "cpuCores": cap_cpu, "memGiB": cap_mem, "pods": cap_pods },
                "requested": { "cpuCores": (used_cpu * 100.0).round() / 100.0,
                               "memGiB": (used_mem * 100.0).round() / 100.0,
                               "pods": used_pods },
                "free": {
                    "cpuCores": ((cap_cpu - used_cpu).max(0.0) * 100.0).round() / 100.0,
                    "memGiB": ((cap_mem - used_mem).max(0.0) * 100.0).round() / 100.0,
                    "pods": (cap_pods - used_pods).max(0),
                },
                // 分配率超 85% 视为"排不下新作业"，这是调度视角而不是性能视角
                "cpuPressure": cap_cpu > 0.0 && used_cpu / cap_cpu > 0.85,
                "memPressure": cap_mem > 0.0 && used_mem / cap_mem > 0.85,
            }));
        }
        Ok(json!({ "nodes": out, "count": out.len() }))
    }
}

#[cfg(test)]
mod tests {
    use super::{cpu_to_cores, size_to_gib};

    #[test]
    fn sizes_parse_kubernetes_quantity() {
        assert_eq!(size_to_gib("2Gi"), 2.0);
        assert_eq!(size_to_gib("1024Mi"), 1.0);
        assert_eq!(size_to_gib("1Ti"), 1024.0);
        assert_eq!(size_to_gib(""), 0.0);
    }

    #[test]
    fn cpu_parses_millicores() {
        assert_eq!(cpu_to_cores("500m"), 0.5);
        assert_eq!(cpu_to_cores("2"), 2.0);
        assert_eq!(cpu_to_cores(""), 0.0);
    }
}
