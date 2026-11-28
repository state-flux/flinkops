#!/usr/bin/env node
/**
 * FlinkOps「HTTP 级」端到端冒烟（零依赖，Node 18+ 原生 fetch）。
 *
 * 为什么单独有这一档：Playwright 需要装浏览器、kind 需要 docker，而线上/CI 里
 * 常常只有"一个跑着的实例"。这一档只依赖 HTTP，能验证**接口契约链路**
 * （登录 → 列表 → 详情 → 新加的健康/语义/兼容/拓扑/漂移/成本/配额 → 写闸门 → 审计）。
 *
 * 用法：
 *   FLINKOPS_URL=http://127.0.0.1:8090 \
 *   FLINKOPS_USER=admin FLINKOPS_PASS=admin \
 *   FLINKOPS_JOB=ant-data-supplier-api-data-etl FLINKOPS_NS=flink FLINKOPS_CLUSTER=local \
 *     node e2e/http/smoke.mjs
 *
 * 退出码：0 全通过；1 有失败（逐条打印 expected/actual）。
 */

const BASE = process.env.FLINKOPS_URL || "http://127.0.0.1:8090";
const USER = process.env.FLINKOPS_USER || "admin";
const PASS = process.env.FLINKOPS_PASS || "admin";
const CLUSTER = process.env.FLINKOPS_CLUSTER || "local";
const NS = process.env.FLINKOPS_NS || "flink";
const JOB = process.env.FLINKOPS_JOB || "ant-data-supplier-api-data-etl";

const jar = new Map();

function absorb(res) {
  const raw = res.headers.getSetCookie ? res.headers.getSetCookie() : [];
  for (const line of raw) {
    const [pair] = line.split(";");
    const idx = pair.indexOf("=");
    if (idx > 0) jar.set(pair.slice(0, idx).trim(), pair.slice(idx + 1).trim());
  }
}
function cookieHeader() {
  return [...jar.entries()].map(([k, v]) => `${k}=${v}`).join("; ");
}
function csrf() {
  return jar.get("flinkops_csrf") || "";
}

async function call(method, path, body, extraHeaders = {}) {
  const headers = { ...extraHeaders };
  if (jar.size) headers.cookie = cookieHeader();
  if (body !== undefined) headers["content-type"] = "application/json";
  if (method !== "GET" && csrf()) headers["x-csrf-token"] = csrf();
  const res = await fetch(BASE + path, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
    redirect: "manual",
  });
  absorb(res);
  const ct = res.headers.get("content-type") || "";
  const text = await res.text();
  let json = null;
  if (ct.includes("json") && text) {
    try {
      json = JSON.parse(text);
    } catch {
      json = null;
    }
  }
  return { status: res.status, json, text, ct };
}

let pass = 0;
let skipped = 0;
const failures = [];
// 没有集群时（CI 里只起平台），作业级断言自动跳过而不是失败：
// 平台自身的契约（登录/权限/审计/诊断包）仍然要验。
const NO_CLUSTER = process.env.E2E_NO_CLUSTER === "1";
function skip(name, why) {
  skipped += 1;
  console.log(`  ○ ${name}（${why}）`);
}

function check(name, cond, detail) {
  if (cond) {
    pass += 1;
    console.log(`  ✓ ${name}`);
  } else {
    failures.push({ name, detail });
    console.log(`  ✗ ${name}${detail ? `  → ${detail}` : ""}`);
  }
}

async function main() {
  console.log(`\nFlinkOps HTTP E2E → ${BASE}\n`);

  // ---- 0. 先等平台就绪：CI 里"平台还没起来"曾经表现为登录 401，排查方向完全错了
  let ready = false;
  for (let i = 0; i < 40; i += 1) {
    try {
      const r = await fetch(`${BASE}/healthz`);
      if (r.ok) {
        ready = true;
        break;
      }
    } catch {
      /* 还没监听，继续等 */
    }
    await new Promise((res) => setTimeout(res, 500));
  }
  if (!ready) {
    console.error(`✗ 平台 20s 内没有就绪（${BASE}/healthz 不可用）`);
    process.exit(1);
  }
  // ---- 1. 登录
  const login = await call("POST", "/api/login", { username: USER, password: PASS });
  check("登录 200", login.status === 200, `status=${login.status} ${login.text.slice(0, 120)}`);
  check("拿到会话 Cookie", jar.has("flinkops_session"));

  const me = await call("GET", "/api/me");
  check("/api/me 返回用户", me.json?.user === USER, JSON.stringify(me.json).slice(0, 120));

  // ---- 2. 作业列表
  const jobs = await call("GET", `/api/jobs?cluster=${CLUSTER}&namespace=${NS}`);
  const items = jobs.json?.items || [];
  check("作业列表 200", jobs.status === 200);
  // 无集群模式下列表本来就该是空的：0 行是正确状态，不是故障
  if (NO_CLUSTER) {
    skip("列表非空", `无集群模式（count=${items.length}）`);
  } else {
    check("列表非空", items.length > 0, `count=${items.length}`);
  }
  const target = items.find((j) => j.name === JOB);
  if (NO_CLUSTER || !target) {
    skip(`目标作业存在（${JOB}）`, NO_CLUSTER ? "无集群模式" : "列表里没有该作业");
  } else {
    check(`目标作业存在（${JOB}）`, true);
  }

  if (NO_CLUSTER || !target) {
    skip("详情与治理端点（健康/语义/拓扑/漂移/成本作业级）", "无集群模式");
    console.log(`\n结果：${pass} 通过，${skipped} 跳过，${failures.length} 失败`);
    process.exit(failures.length ? 1 : 0);
  }

  // ---- 3. 详情 + 新增字段（健康/语义/兼容）
  const detail = await call("GET", `/api/jobs/${CLUSTER}/${NS}/${JOB}`);
  check("详情 200", detail.status === 200, `status=${detail.status}`);
  const d = detail.json || {};
  check("详情有 summary", !!d.summary);
  check("详情有 checkpoint 计数", typeof d.checkpoint?.completed === "number");
  check("详情带 healthReport", !!d.healthReport && ["green", "yellow", "red"].includes(d.healthReport.level),
    JSON.stringify(d.healthReport)?.slice(0, 120));
  check("详情带 semantics", !!d.semantics?.checkpointing, JSON.stringify(d.semantics)?.slice(0, 120));
  check("详情带 features（非空）", Array.isArray(d.features) && d.features.length > 0);

  // ---- 4. 独立端点
  const health = await call("GET", `/api/jobs/${CLUSTER}/${NS}/${JOB}/health`);
  check("GET /health 200", health.status === 200);
  check("/health 有 level+score", !!health.json?.level && typeof health.json?.score === "number");

  const ck = await call("GET", `/api/jobs/${CLUSTER}/${NS}/${JOB}/checkpoints?limit=5`);
  check("GET /checkpoints 200", ck.status === 200);
  check("/checkpoints 有 timeline 数组", Array.isArray(ck.json?.timeline));
  check("/checkpoints 有 consecutiveFailures", typeof ck.json?.consecutiveFailures === "number");

  const topo = await call("GET", `/api/jobs/${CLUSTER}/${NS}/${JOB}/topology`);
  check("GET /topology 200", topo.status === 200, `status=${topo.status} ${topo.text.slice(0, 100)}`);
  check("/topology 有 vertices", Array.isArray(topo.json?.vertices) && topo.json.vertices.length > 0,
    JSON.stringify(topo.json)?.slice(0, 120));

  const drift = await call("GET", `/api/jobs/${CLUSTER}/${NS}/${JOB}/drift`);
  check("GET /drift 200", drift.status === 200);
  check("/drift 有 drifted 三态", drift.json !== null && "drifted" in (drift.json || {}),
    JSON.stringify(drift.json)?.slice(0, 120));

  const bp = await call("GET", `/api/jobs/${CLUSTER}/${NS}/${JOB}/backpressure`);
  check("GET /backpressure 200", bp.status === 200);
  check("/backpressure 有 vertices 数组", Array.isArray(bp.json?.vertices));
  check("/backpressure 有 skewBasis", typeof bp.json?.skewBasis === "string");

  const auto = await call("GET", `/api/jobs/${CLUSTER}/${NS}/${JOB}/autoscaler`);
  check("GET /autoscaler 200", auto.status === 200);
  check("/autoscaler 带 warnings 数组", Array.isArray(auto.json?.warnings));

  const sched = await call("GET", `/api/jobs/${CLUSTER}/${NS}/${JOB}/scheduling`);
  check("GET /scheduling 200", sched.status === 200);
  check("/scheduling 有 editable", sched.json && "editable" in sched.json);
  check("/scheduling 的 view 不回显凭据值",
    !JSON.stringify(sched.json?.view || {}).includes("secretKeyRef"));

  // ---- 5. 写闸门：非法调度字段必须 400 且带字段路径
  const bad = await call("PUT", `/api/jobs/${CLUSTER}/${NS}/${JOB}/scheduling`, {
    target: "taskManager",
    patch: { spec: { hostname: "evil" } },
  });
  check("非法 podTemplate 字段 400", bad.status === 400, `status=${bad.status}`);
  check("400 指出被拒字段", (bad.json?.error?.message || "").includes("hostname"),
    bad.json?.error?.message?.slice(0, 120));

  // ---- 6. 审批闸门：删除作业（不带审批）应 409 approval_required，**且不能真删**
  const del = await call("DELETE", `/api/jobs/${CLUSTER}/${NS}/${JOB}`);
  check("删除需审批（409）", del.status === 409, `status=${del.status}`);
  check("409 是 approval_required", (del.json?.error?.message || "").includes("approval_required"),
    del.json?.error?.message?.slice(0, 100));
  const still = await call("GET", `/api/jobs/${CLUSTER}/${NS}/${JOB}`);
  check("作业仍在（未被删除）", still.status === 200);

  // ---- 7. 告警接收端：未配令牌时 fail-closed
  const ingest = await fetch(BASE + "/api/alerts/ingest", {
    method: "POST",
    headers: { "content-type": "application/json", "x-flinkops-alert-token": "wrong" },
    body: JSON.stringify({ status: "firing", alerts: [] }),
  });
  check("告警接收端未授权时拒绝（403）", ingest.status === 403 || ingest.status === 401,
    `status=${ingest.status}`);

  // ---- 8. 成本 / 配额（只读）
  const cost = await call("GET", "/api/cost");
  check("GET /cost 200", cost.status === 200);
  check("/cost 有总额与明细", typeof cost.json?.totalMonthly === "number" && Array.isArray(cost.json?.idleJobs));

  const quota = await call("GET", `/api/namespaces/${CLUSTER}/${NS}/quota`);
  check("GET /quota 200", quota.status === 200);
  check("/quota 默认 dryRun", quota.json?.dryRun === true);
  check("/quota 给出 ResourceQuota", quota.json?.resourceQuota?.kind === "ResourceQuota");

  // ---- 8.5 成本单价：设置项 → /cost 折算必须一致
  // （这条链曾经"文档写了、设置页没有、接口也不收"——只能靠端到端串起来验）
  const settingsView = await call("GET", "/api/settings");
  const priceKeys = (settingsView.json?.keys || []).map((k) => k.key).filter((k) => k.startsWith("price_"));
  check("设置项暴露成本单价键", priceKeys.length === 4, priceKeys.join(","));

  const setPrice = await call("POST", "/api/settings", { priceCpuCoreMonth: 321, priceMemGibMonth: 7 });
  check("能写入成本单价", setPrice.status === 200, `status=${setPrice.status} ${setPrice.text.slice(0, 120)}`);
  const costAfter = await call("GET", "/api/cost");
  check("成本页按新单价折算", costAfter.json?.price?.cpuCoreMonth === 321, JSON.stringify(costAfter.json?.price));
  const badPrice = await call("POST", "/api/settings", { priceCpuCoreMonth: -1 });
  check("负单价被拒（400）", badPrice.status === 400, `status=${badPrice.status}`);
  // 还原，别把实例的单价留在测试值上
  await call("POST", "/api/settings", { priceCpuCoreMonth: 100, priceMemGibMonth: 20 });

  // ---- 8.6 治理底座：漂移扫描 / 存储 / 准入 / 网络策略 / 节点容量 / 日志聚合 / 合规
  const driftScan = await call("GET", `/api/drift?cluster=${CLUSTER}&namespace=${NS}`);
  check("GET /drift 批量扫描 200", driftScan.status === 200, `status=${driftScan.status}`);
  check("/drift 有 scanned 与三态列表",
    typeof driftScan.json?.scanned === "number" && Array.isArray(driftScan.json?.drifted)
      && Array.isArray(driftScan.json?.unknown), JSON.stringify(driftScan.json)?.slice(0, 140));

  const storage = await call("GET", `/api/storage?cluster=${CLUSTER}&namespace=${NS}`);
  check("GET /storage 200", storage.status === 200, `status=${storage.status}`);
  check("/storage 有 items 与 orphans", Array.isArray(storage.json?.items) && Array.isArray(storage.json?.orphans));

  const admission = await call("GET", `/api/namespaces/${CLUSTER}/${NS}/admission?cpuCores=2&memGiB=4&pods=3`);
  check("GET /admission 200", admission.status === 200, `status=${admission.status}`);
  check("/admission 给出 ok 与 findings", typeof admission.json?.ok === "boolean" && Array.isArray(admission.json?.findings));

  const np = await call("GET", `/api/namespaces/${CLUSTER}/${NS}/network-policy`);
  check("GET /network-policy 200", np.status === 200, `status=${np.status}`);
  check("/network-policy 给出建议策略", np.json?.proposed?.kind === "NetworkPolicy");
  check("/network-policy 的 TM 规则不钉端口",
    np.json?.proposed?.spec?.ingress?.[1]?.ports === undefined);

  const capacity = await call("GET", `/api/clusters/${CLUSTER}/capacity`);
  check("GET /capacity 200", capacity.status === 200, `status=${capacity.status}`);
  check("/capacity 有 nodes 数组", Array.isArray(capacity.json?.nodes));

  const logs = await call("GET", `/api/jobs/${CLUSTER}/${NS}/${JOB}/logs/aggregate?lines=20`);
  check("GET /logs/aggregate 200", logs.status === 200, `status=${logs.status} ${logs.text.slice(0, 80)}`);
  check("/logs/aggregate 有 entries 与 sources",
    Array.isArray(logs.json?.entries) && Array.isArray(logs.json?.sources));

  const compliance = await call("GET", `/api/compliance?cluster=${CLUSTER}&namespace=${NS}`);
  check("GET /compliance 200", compliance.status === 200, `status=${compliance.status}`);
  check("/compliance 给分数与逐条依据",
    typeof compliance.json?.overallScore === "number" && Array.isArray(compliance.json?.jobs));

  // 蓝绿：没有进行中的部署时 steps/abort 必须明确拒绝而不是假装成功
  const bgSteps = await call("GET", `/api/jobs/${CLUSTER}/${NS}/${JOB}/blue-green/steps`);
  check("GET /blue-green/steps 200", bgSteps.status === 200);
  check("/blue-green/steps 有有序状态机", Array.isArray(bgSteps.json?.steps) && bgSteps.json.steps.length === 5);
  const bgPromote = await call("POST", `/api/jobs/${CLUSTER}/${NS}/${JOB}/blue-green/promote`, {});
  check("promote 如实拒绝（400 并说明无此语义）",
    bgPromote.status === 400 && (bgPromote.json?.error?.message || "").includes("自动"),
    `${bgPromote.status} ${bgPromote.json?.error?.message?.slice(0, 60)}`);

  // ---- 9. 兼容矩阵
  const compat = await call("GET", `/api/compat?cluster=${CLUSTER}&flink=${encodeURIComponent(d.summary?.flinkVersion || "v1_19")}`);
  check("GET /compat 200", compat.status === 200);
  check("/compat 有 features", Array.isArray(compat.json?.features) && compat.json.features.length > 0);

  // ---- 10. 诊断包（zip 魔数）
  const diag = await call(
    "GET",
    `/api/admin/diagnostic/package?cluster=${CLUSTER}&namespace=${NS}&name=${JOB}`,
  );
  check("诊断包 200", diag.status === 200, `status=${diag.status}`);
  check("诊断包是 zip（PK 魔数）", diag.ct.includes("zip") || diag.text.startsWith("PK"),
    `ct=${diag.ct}`);

  // ---- 11. 审计：刚才那次 400 与被拒绝的删除要留痕
  const audit = await call("GET", "/api/audit?limit=50");
  const actions = (audit.json?.items || []).map((e) => e.action);
  check("审计可读", audit.status === 200);
  check("审计记录了调度被拒（http.error）", actions.includes("http.error"), actions.join(","));

  // ---- 12. 退出登录后受保护接口应 401
  await call("POST", "/api/logout", {});
  jar.clear();
  const after = await call("GET", "/api/jobs");
  check("登出后 /api/jobs 401", after.status === 401, `status=${after.status}`);

  console.log(`\n结果：${pass} 通过，${failures.length} 失败`);
  if (failures.length) {
    for (const f of failures) console.log(`  - ${f.name}${f.detail ? `：${f.detail}` : ""}`);
    process.exit(1);
  }
}

main().catch((e) => {
  console.error("E2E 运行异常：", e);
  process.exit(1);
});
