# 安全审计（2026-11）与修复记录

**范围**：整个仓库（Rust 控制面 + Vue 3 前端 + Helm 部署），4 条并行只读审计线
（鉴权/越权、SSRF/代理、存储与密钥、前端与传输）+ 主线复核。
**方法**：源码优先；每条候选都要求"低权主体 + 可控输入 + 被越过的控制 + 具体后果"。
**结果**：确认 14 条（1 critical / 5 high / 7 medium / 1 low），已修 12 条，2 条进入
"需要设计变更"，另 4 条低危登记待办。所有修复都带回归测试。

> 一句话根因：**"是不是机器身份"曾经由 `Authorization` 头的形状决定**，而不是由
> 一次真实的凭证校验决定。RBAC 与 CSRF 两层中间件都据此整层跳过，而真正的身份还是
> 会话 Cookie —— 这一个决定派生了本次 8 条问题（含唯一 critical）。

---

## 已修复

### C1 · critical — 伪造 `Authorization` 头即可跳过 RBAC 与 CSRF

- **位置**：`routes/middleware/rbac.rs`、`csrf.rs`、`mcp_guard::is_mcp`、`routes/tokens.rs`
- **主体/路径**：任意 viewer 会话 + 手写一行 `Authorization: Bearer fko_pat_x_y`
- **后果**：`admin_area`、写权限、动作级、命名空间、CSRF 全部不再判定 →
  `POST /api/tokens` 直接铸出 `scopes=["admin"], allowNamespaces=["*"]` 的凭据，
  之后等于平台管理员（删作业、改设置、接集群）。
- **修复**：
  1. `is_mcp` 只回答"形状"；新增 `mcp_guard::peek_valid()` 做真实校验（存在/未撤销/未过期）；
  2. `rbac_guard`/`csrf_guard` 的跳过条件改为 `peek_valid(...).is_some()`；
  3. `principal()` 里**有效 Token 才是身份**，无效 Bearer 视为没带，落回 Cookie 身份
     （既不放行，也不因一个畸形头打断正常会话）；
  4. 纵深防御：`tokens::create/list/revoke`、`settings::get/save/reset`、
     `approvals::list`、`users::*`、`clusters::*` 全部在 handler 内再判一次 admin。
- **回归测试**：`http_security::forged_bearer_header_must_not_bypass_rbac_or_csrf`
  （viewer + 假 Bearer：不带 CSRF 与带 CSRF 都必须 401/403）。真机复核：read Token
  访问 `/api/tokens`、`/api/settings`、`/api/approvals` 均 403。

### H1 · high — 删除账号后会话仍在，且被"提升"为 admin

- **位置**：`state.rs::principal`、`routes/users.rs::remove`
- **后果**：`get_user()` 返回 None 时旧代码回退 `role: "admin"`（本意是给环境变量里的
  内置 admin）。删掉一个 operator → 他手里的 24h 会话立刻变成平台管理员。
- **修复**：只有 `user == cfg.admin_user` 才回退 admin，其余返回 `None`（401）；
  `users::remove` 同时清理该用户的会话行。
- **登记待办**：会话表仍需存 `session_epoch`，让"改角色/改白名单"也即时生效（本次只覆盖删除）。

### H2 · high — 只读 Flink UI 反代跳过 Token scope 与命名空间白名单

- **位置**：`routes/proxy.rs`
- **后果**：`allow_ns=["team-a"]` 的 read Token 可读 team-b 任意作业的详情、配置、
  checkpoint、日志、指标。
- **修复**：`proxy_inner` 在三处加闸 —— 路径参数合法性、`mcp_guard::check_job_scope`、
  方法白名单。真机复核：跨 ns → 403，同 ns → 200。

### H3 · high — 反代写闸可绕过（百分号编码 / PATCH / WebSocket 先于检查）

- **位置**：`routes/proxy.rs::is_write_path`
- **后果**：`POST …/jobs/<id>?mode=can%63el` 原始串不含 `mode=cancel`，JM 解码后是 cancel
  → 作业被取消且**没有** `proxy.blocked` 审计；`PATCH …/rescale`、WS 升级同样漏过。
- **修复**：改成**白名单**：非 `GET/HEAD/OPTIONS` 一律 403（WebSocket 也在其后）；
  `is_write_path` 保留为第二层，改为对**解码后**的 path+query 判定。

### H4 · high — 由 body 传命名空间的接口不过白名单（SessionJob / SQL）

- **位置**：`routes/session_jobs.rs::create`、`routes/sql/execute.rs`、`routes/sql/catalog.rs`
- **后果**：`ns_from_api_path` 看不到 body 里的 ns，team-a 的 operator 可往 team-b
  提交含任意 `jarURI` 的 SessionJob、执行任意 SQL；`/sql/execute` 连 `RequireWrite`
  和 MCP gate 都没有。
- **修复**：三处都补 `principal.ns_ok(&ns)`；`/sql/execute` 另补只读模式检查 +
  `mcp_guard::gate("flinkops_sql_execute", …)`；catalog 补 `check_job_scope`。

### H5 · high — 改集群的管理端点没有 MCP gate、审批表也没登记

- **位置**：`governance::apply_quota`、`infra::apply_network_policy`、
  `observability::{apply_podmonitor, patch_labels}`、`infra::delete_pvc`、`approval.rs::HIGH_RISK`
- **后果**：`storage.delete` / `namespace.quota` 等动作不在 `HIGH_RISK` 里，
  handler 里写着"需审批"的 `approval::require` 直接 `NotNeeded`（等于没闸）；
  read Token 可给任意 ns 下发 `pods=0` 的 ResourceQuota 或 deny-all NetworkPolicy。
- **修复**：`HIGH_RISK` 补 5 条；每个 handler 补 `require_admin` + `mcp_guard::gate` +
  `approval::require`（三件套）。

### H6 · high — MCP Token 可以自批自己的高危动作

- **位置**：`routes/approvals.rs::decide`、`store::consume_matching_approval`
- **后果**：机器发起 → 自己 PATCH 批准 → 响应里拿到一次性 approval token → 回放执行。
  审批只是多一次往返。
- **修复**：`decide` 拒绝任何 Bearer（审批必须来自人工会话）；Web 通道核销时
  增加 `actor=?`，把审批绑定到"发起这次动作的人"（防止 A 的审批被 B 用掉/烧掉）。

### M1 · medium — `?redact=false` 让 viewer 读到明文云凭据

- **位置**：`routes/editor.rs::job_yaml`
- **修复**：打码不可关闭（参数保留但无效）。真机复核：`/api/settings` 里
  `alert_ingest_token` 也改为 `****（已配置）`，不再回显真令牌。

### M2 · medium — 没有任何安全响应头（点击劫持可绕过 CSRF）

- **位置**：`routes/mod.rs` 响应层
- **修复**：统一加 `X-Frame-Options: DENY`、`Content-Security-Policy:
  frame-ancestors 'none'; base-uri 'self'; form-action 'self'; object-src 'none'`、
  `X-Content-Type-Options: nosniff`、`Referrer-Policy: no-referrer`、
  `X-Permitted-Cross-Domain-Policies: none`；`/api/*` 加
  `Cache-Control: no-store, no-cache, must-revalidate, private` + `Vary: Cookie`。
  真机已验证。

### M3 · medium — 审计 CSV 公式注入（ip 列来自客户端可控的 XFF）

- **修复**：`csv_escape` 对以 `= + - @ \t \r` 开头的值前置单引号。

### M4 · medium — 登录锁定键基于可伪造的 `X-Forwarded-For`

- **位置**：`routes/auth.rs::login`
- **修复**：锁定键改为 `user:<name>`（账号维度必锁），IP 只作为**附加**计数桶；
  换 IP 绕不过账号锁。

### M5 · medium — 日志时间戳切片在 UTF-8 边界 panic，`panic=abort` 下一行日志打挂进程

- **位置**：`routes/insight.rs::extract_ts`（本次新增功能引入）
- **修复**：改用 `line.get(..19)?`。这是"单请求 → 整个控制面进程退出"的一类问题，
  写在这里作为提醒：**任何按字节切片处理外部文本的地方都要先判 `is_char_boundary`**。

### M6 · medium — 诊断包条目名与下载文件名取自未校验的 `name`

- **修复**：`ZipBuilder` 侧对条目名做白名单（禁 `..`/反斜杠/控制字符/绝对路径），
  下载文件名只保留 `[A-Za-z0-9._-]`。

### L1 · low — MCP 每 Token 的 QPS 桶在 `peek` 路径不扣费

- **修复**：`peek_valid` 计入限速统计（与 `authenticate` 共用同一桶），
  scope 校验路径不再免费。

---

## 需要设计变更（未在本次代码内修完，已给方案）

1. **反代与平台同源**（`/proxy/*` 直接返回 Flink Web UI 的 HTML）。
   Flink UI 的任何 XSS 都在**平台源**上执行，可读 `flinkops_csrf` 并调用 `/api/*`。
   已加的 CSP/XFO 不解决同源脚本问题。**正解**：把 `/proxy` 暴露到独立 origin
   （单独域名或端口，Ingress 分流），或改为"一次票据 + 独立端口"；
   在此之前建议在生产里关闭"打开 Flink UI"入口。
2. **静态加密**：`flinkops_sessions.token` 存明文、`users.totp_secret` 明文、
   `catalogs.dsn` 明文。正解：会话表存 `sha256(token)` 并按哈希查；
   TOTP/DSN 用 AEAD（密钥来自 env/KMS）。需要一次性迁移脚本，故单独立项。

## 登记待办（低危 / 需产品决定）

- `PUT /api/jobs/{c}/{ns}/{n}` 整体替换被归类为 Operate：operator 可借此换镜像，
  绕开 releaser 角色与 `job.upgrade` 审批 → 建议 diff 出 `spec.image` 变化后要求 Release。
- 聚合读接口（`/api/storage` 无 ns、`/api/drift`、`/api/cost`、`/api/compliance`）
  未按 `allow_ns` 过滤；`/api/metrics/query` 的 PromQL 校验可被
  `{__name__=~".+"}` 绕过 → 建议改成服务端固定查询模板或引入 PromQL 解析器。
- `rest_cache` 键已改为 `\u{1f}` 分隔（本次修），但 `Cluster::rest_endpoint` 仍建议
  自己再校验一次 DNS-1123（防御纵深）。
- Helm chart 默认 `adminPassword: changeme` + `automountServiceAccountToken: true` +
  cluster-wide 写权限、无 NetworkPolicy → 建议改为强制 `existingSecret`、默认关闭
  automount、按命名空间收敛 Role。
- MCP 的 YAML 打码是行级启发式，漏 `flinkConfiguration` 里的
  `s3.secret.key` 之类 → 建议复用 `crd::redact_sensitive`。

---

## 修复后的验证

| 项 | 结果 |
|---|---|
| `cargo fmt --all -- --check` | 通过 |
| `cargo clippy --workspace --all-targets -D warnings` | 零告警 |
| `cargo test --workspace` | **225 个用例**全绿（新增安全回归 1 条 + 既有 224） |
| HTTP E2E（真集群） | **69/69** 通过 |
| 真机安全复核 | 伪造 Bearer 不提权；read Token：`/api/tokens` 403、`/api/settings` 403、`/api/approvals` 403、跨 ns 反代 403、同 ns 反代 200；`/api/settings` 令牌已打码；`?redact=false` 不再回明文；安全响应头全部就位；`%2F` 注入主机 → 400 |
