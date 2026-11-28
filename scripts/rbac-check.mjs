#!/usr/bin/env node
/**
 * RBAC 与代码对齐检查（P0 验收脚本）。
 *
 * 做法：从代码里抽出"平台实际会访问的 K8s 资源"，再从 Helm 模板里抽出已授权的资源，
 * 逐项比对。**只检查"代码用到但 RBAC 没给"的方向**（少给 = 运行期 403；
 * 多给 = 权限过宽，另行人工看）。
 *
 * 用法：node scripts/rbac-check.mjs
 */
import fs from "node:fs";
import path from "node:path";

const ROOT = path.resolve(import.meta.dirname, "..");
const CHART = "deploy/helm/flinkops/templates/flinkops.yaml";

/** 代码里出现的 (apiGroup, resource) → 出处 */
function collectFromCode() {
  const found = new Map(); // "group/resource" → [files]
  const add = (group, resource, file) => {
    const key = `${group}/${resource}`;
    if (!found.has(key)) found.set(key, new Set());
    found.get(key).add(file);
  };

  const walk = (dir) => {
    for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
      const p = path.join(dir, e.name);
      if (e.isDirectory()) {
        if (["target", "target-fix", "node_modules", "dist"].includes(e.name)) continue;
        walk(p);
      } else if (e.name.endsWith(".rs")) {
        const text = fs.readFileSync(p, "utf8");
        const rel = path.relative(ROOT, p).replace(/\\/g, "/");
        // apply_custom(group, version, Kind, ...)  → 从 Kind 推资源名
        for (const m of text.matchAll(/apply_custom\(\s*"([^"]*)"\s*,\s*"[^"]*"\s*,\s*"([^"]+)"/g)) {
          add(m[1] || "", kindToResource(m[2]), rel);
        }
        // 强类型 API：Api<Pod> / Api<PersistentVolumeClaim> / Api<ResourceQuota> ...
        for (const m of text.matchAll(/Api<(Node|Pod|ResourceQuota|LimitRange|NetworkPolicy|Namespace)>/g)) {
          const kind = m[1];
          const group = ["Node", "Pod", "ResourceQuota", "LimitRange", "Namespace"].includes(kind)
            ? ""
            : "networking.k8s.io";
          add(group, kindToResource(kind), rel);
        }
        // 平台自封装的 helper
        const helpers = {
          "list_pvcs(": ["", "persistentvolumeclaims"],
          "list_all_pvcs(": ["", "persistentvolumeclaims"],
          "delete_pvc(": ["", "persistentvolumeclaims"],
          "list_quotas(": ["", "resourcequotas"],
          "pod_usage(": ["", "pods"],
          "node_capacity(": ["", "nodes"],
          "get_network_policies(": ["networking.k8s.io", "networkpolicies"],
          "apply_network_policy(": ["networking.k8s.io", "networkpolicies"],
          "list_events(": ["", "events"],
          "service_accounts(": ["", "serviceaccounts"],
        };
        for (const [needle, [g, r]] of Object.entries(helpers)) {
          if (text.includes(needle)) add(g, r, rel);
        }
      }
    }
  };
  walk(path.join(ROOT, "crates"));
  return found;
}

function kindToResource(kind) {
  const irregular = {
    NetworkPolicy: "networkpolicies",
    PodMonitor: "podmonitors",
    ServiceMonitor: "servicemonitors",
    PersistentVolumeClaim: "persistentvolumeclaims",
    ResourceQuota: "resourcequotas",
    LimitRange: "limitranges",
    Pod: "pods",
    Node: "nodes",
    Namespace: "namespaces",
  };
  if (irregular[kind]) return irregular[kind];
  const lower = kind.toLowerCase();
  if (lower.endsWith("s")) return `${lower}es`;
  if (lower.endsWith("y")) return `${lower.slice(0, -1)}ies`;
  return `${lower}s`;
}

/** 从 Helm 模板里抽出所有已声明的 apiGroups × resources */
function collectFromChart() {
  const text = fs.readFileSync(path.join(ROOT, CHART), "utf8");
  const granted = new Map(); // "group/resource" → verbs 文本
  for (const block of text.matchAll(/-\s*apiGroups:\s*\[([^\]]*)\]\s*\n\s*resources:\s*(\[[^\]]*\]|\n(?:\s*-\s*[^\n]+\n)+)/g)) {
    const groups = [...block[1].matchAll(/"([^"]*)"/g)].map((m) => m[1]);
    const resBlock = block[2];
    const resources = [...resBlock.matchAll(/"([^"]+)"|-\s*([a-z0-9.]+)/g)].map((m) => m[1] ?? m[2]);
    for (const g of groups) {
      for (const r of resources) {
        granted.set(`${g}/${r}`, true);
      }
    }
  }
  return granted;
}

const need = collectFromCode();
const have = collectFromChart();
let missing = 0;
for (const [key, files] of [...need.entries()].sort()) {
  if (have.has(key)) continue;
  missing += 1;
  console.log(`✗ 缺少授权 ${key}\n    代码位置：${[...files].join(", ")}`);
}
console.log(
  missing === 0
    ? `✓ 代码用到的 ${need.size} 个资源全部在 Helm ClusterRole 里`
    : `\n共 ${missing} 项缺失（运行期会 403）`,
);
process.exit(missing === 0 ? 0 : 1);
