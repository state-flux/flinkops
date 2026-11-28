# P0 验收报告（评审报告 → 交付证据）

口径：每一条都给出**代码位置**与**验证方式**（单测 / 真机 API / 脚本）。真机验证跑在
最新构建的实例上（8080，连真实集群，51 个作业）。

| # | P0 项 | 实现位置 | 验证 |
|---|---|---|---|
| 1 | **Helm RBAC 与代码权限面对齐** | `deploy/helm/flinkops/templates/flinkops.yaml`；校验脚本 `scripts/rbac-check.mjs`（已进 CI） | `node scripts/rbac-check.mjs` → **10/10 资源全覆盖**。本轮补上的缺口：`nodes`(读)、`persistentvolumeclaims`(读+删孤儿)、`resourcequotas`/`limitranges`(读 + 写)、`networkpolicies`(读 + 写)、`podmonitors`/`servicemonitors`(读 + 写)。刻意**不给**配额/策略的 `delete`（平台不提供删除配额的动作，就不该有这个权限） |
| 2 | **单实例/多副本一致性守卫** | `crates/flinkops-store/src/lease.rs`、`main.rs`（租约 → `exit(3)`）、心跳任务、优雅释放 | 真机：同库起第二个实例 → **退出码 3**，stderr 打印持有者（host/pid/heartbeat）与三种处置方式；30s TTL 后可接管 |
| 3 | **删除/取消的前置 savepoint 守卫** | `routes/jobs/lifecycle.rs::state_loss_risk` + `ForceOpts` → `409 state_loss_risk:<reason>` | 单测 5 条（无 savepoint / 过期 / 新鲜放行 / 未来时间戳视为新鲜 / 会话集群无作业状态）；消息里带 savepoint 年龄 |
| 4 | **审批闸门从 MCP 扩到高危 Web 动作** | `crates/flinkops-api/src/approval.rs`（`HIGH_RISK`：delete/cancel/rollback/restore/upgrade/scale + 后续补的 storage.delete / namespace.quota / network_policy / podmonitor / job.update） | `tests/approval_flow.rs` **5 条**：低危免审批、Web 删除需审批且**一次性**、审批绑定目标作业、绑定精确参数、MCP 走自己的 gate。另（安全审计）：机器 Token 不能自批自己的动作，审批绑定发起人 |
| 5 | **审计结构化 + revision 表取代字符串反查** | `middleware/audit.rs`（`mcp.call` 带 tool/latency/ip/result）、`flinkops_job_revisions`（`store/revisions.rs`，`previous_image()` 取代从 audit detail 反解镜像） | store 单测 14 条（含 revisions）；真机 `/api/audit` 可读；`/timeline` 已把 revision 作为一等来源 |
| 6 | **JobHealth** | `crates/flinkops-core/src/health.rs`、`GET …/health`、详情页 `healthReport` | 真机：`ant-xhs-etl` → `level=yellow score=90 reasons=RESTART_LOOP`；`METRICS_UNAVAILABLE` 只作 info，不降级 |
| 7 | **checkpoint 治理** | `flinkops-flink-rest`（`checkpoint_report`/`parse_checkpoints`/失败归因）、`GET …/checkpoints` | 真机：`completed=9459 consecutiveFail=0 timeline=5`；失败归因分类有单测 |
| 8 | **升级状态机** | `routes/jobs/ops/upgrade.rs`（preflight → savepoint → switch → verify → rollback；`wait_stable_after` 要求 observedGeneration ≥ generation） | 代码路径 + 上游事实核对（`upgradeMode=last-state` 需 `high-availability.storageDir`）；真机未执行（会动生产作业），由审批 + 前置校验保护 |
| 9 | **反压/倾斜** | `routes/jobs/list.rs::sample_backpressure`（全顶点采样 + `skewBasis`） | 真机：`vertices=1 skewBasis=none`（该集群 `subtasks/metrics` 只返回聚合值，**不伪造成 24×**） |
| 10 | **资源适配校验** | `crates/flinkops-core/src/lib.rs`（`RESOURCE_BELOW_HEAP`、`POD_RESOURCES_HALF_SET`、槽位/并行度、checkpoint 基线） | core 单测（走 JSON-pointer 修正后的路径，曾因 `flinkConfiguration` 扁平 map 导致规则永不触发，已修） |
| 11 | **调度面** | `routes/jobs/ops/scheduling.rs`（`view` / `editable` / `recommended`，`from` 字段剔除 + 只接受可写字段） | 真机 200，`view` 与 `editable` 都在；非法字段 → 400 且带字段路径（E2E 断言覆盖） |
| 12 | **成本/可观测** | `crates/flinkops-core/src/cost.rs`、`GET /api/cost`、`/api/compliance`、前端成本页 + 指标页 | 真机：`/api/cost`、`/api/compliance` 均 200；成本口径（按 request、730h/月、单价可覆盖）写在响应与页面上 |

## 本轮新增的可执行验收

```bash
node scripts/rbac-check.mjs     # 代码访问的 K8s 资源 ⊆ Helm ClusterRole（CI 已接入）
cargo test --workspace          # 253 个用例
cargo clippy --workspace --all-targets -- -D warnings
node e2e/http/smoke.mjs         # 真集群 69 条断言
```

## 已知未覆盖（不属于 P0，记录在案）

- 升级状态机缺"有人在升级中途点重启"的并发用例（现在靠 operator 的 reconciling 状态互斥）。
- `Helm` 的 RBAC 是 ClusterRole（跨命名空间）；多租户部署应改成按命名空间 Role，
  需要 `rbac.namespaceScoped` 选项，属 P1。
- 反压/倾斜在 Flink 1.15 的聚合口径下只能给 `skewBasis=none`，要拿到逐 subtask 数据需 1.16+。
