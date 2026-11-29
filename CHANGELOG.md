# Changelog

All notable changes to FlinkOps are documented here.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.1] - 2026-11-29

> 本版是 **0.2.0 的修复版**：把浏览器实测发现的 7 个 UI/后端 bug、准入错误码、JSON 字符集、
> 以及 **SQL Gateway 全链路**（会话绑定集群 / Flink 1.16 取结果 / 网关回收接口）修完。

### Fixed — 浏览器实测（四个真实作业逐页逐按钮）

- **Flink UI 反代 iframe 全白**：安全响应头 `x-frame-options: DENY` 也作用到 `/proxy/*`，
  而控制台正是用 iframe 嵌它。现在 `/proxy/*` 放宽到 `SAMEORIGIN`，其它响应仍 `DENY`。
- **漂移检测假阳性**：operator 的 `lastReconciledSpec` 是 `{resource_metadata, spec}` 外壳，
  直接与 spec 比会把每个字段判成"新增"。现在先拆壳、再滤掉 `null`/缺失成对噪音与
  `apiVersion`/`kind`/`job.initialSavepointPath` 记账字段；响应新增 `basis`/`reconciledKind`/
  `reconciledKeys` 诊断字段。
- **`ui.open` 审计刷屏**：代理把 Flink UI 每次 AJAX 轮询都记一条（实测 200 条里 133 条）。
  现在只记入口 HTML 文档（1 次打开 = 1 条）。
- **`uptime` 显示成 `213444.2K`**：新增 `lib/metrics.ts` 按量纲格式化（时长/字节/计数）。
- **设置→关于 版本写死 `v0.1.0`**：改为读 `/api/version`。
- **登录后侧边栏仍显示"未登录"**：`["me"]` 查询失败结果被缓存，登录成功改为 `invalidateQueries`。
- **顶部吞吐 KPI 在非 metrics 页签永远"— / — 已降级"**：查询不再按页签禁用（非 metrics 页签 15s）。
- **详情未加载时头部按钮显示"启动"**（运行中的作业可被误点）：加载中禁用。
- **审计页两个"导出 CSV"**，其中一个还忽略筛选：只保留带服务端筛选的那个。

### Fixed — API 语义

- **准入 webhook 拒绝返回 400**（原 403 会让人以为"没权限"）；真实 RBAC 403 仍保持 403。
- **JSON 响应补 `charset=utf-8`**：脚本客户端不再把中文解成 `å·²æ‰¹å‡†…`。

### Added — SQL Gateway

- **会话绑定目标集群**：`open_session` 之前只发 `{"properties":{}}`，网关在自己本地上下文跑，
  `fetchResults` 必然 500。现在带 `execution.target=remote` + `rest.address=<session>-rest` + `rest.port=8081`。
- **兼容 Flink 1.16 的取结果**：去掉 `?rowFormat=JSON`（1.17+ 才有，1.16 收到直接 500），
  翻页也不再拼它；翻页遇 5xx 且有列元数据时按"没有更多行"收工。
- **`DELETE /api/sessions/{c}/{ns}/{n}/sql-gateway`**：回收网关的 Deployment + Service
  （原来该路径没有 DELETE，只能手工 kubectl；且只删带 `flinkops.io/managed-by=flinkops` 的对象）。

### Verified

- 四个生产作业真实执行 Savepoint → 重启 → 挂起 → 启动，最终全部 RUNNING；
  `ant-xhs-etl` 在挂起状态下打 savepoint / 重启被 **409 正确拦下**。
- `/submit` 真实创建 → 列表可见 → 删除需审批（`409 approval_required`）→ 批准 → 删除成功。
- SQL：`SELECT 1 AS a; SELECT CURRENT_TIMESTAMP AS ts;` 返回 `rowCount=1`、两条语句各 1 行。
- `cargo test --workspace` 258 通过；`clippy -D warnings` 与 `fmt` 干净。

## [0.2.0] - 2026-11-29

> 本版发布产物：Linux x86_64 / arm64（tar.gz + deb + AppImage）、Windows x86_64（zip + setup.exe）、
> 多架构容器镜像、Helm chart（OCI）。
>
> **macOS 包自本版起不再发布**（arm64 正式下线，Intel 一并停发）：GitHub 的 macOS runner 这个仓库
> 拿不到，而 `publish` 作业 `needs: dist`，一条挂住的矩阵腿会把整个 Release 卡死。需要在 macOS 上
> 验证时用 `python scripts/dist.py --target <triple>` 本地打包（说明与下载表里也不会列它）。

### 升级注意（breaking）

- **Helm 不再有默认口令**：未配 `auth.existingSecret`（或显式 `auth.allowInlinePassword=true`）时
  `helm install` 会**直接失败**。这是有意的——默认凭据等于登录即接管。
- **登录页不再预填账号**，也不再在启动横幅里打印口令；依赖"预填 admin"的自动化要显式填用户名。
- **MCP Token 权限收紧**：`read` scope 不再能访问 `/api/tokens`、`/api/settings`、`/api/approvals`；
  这些端点要求 `admin` scope（安全审计 critical 项的修复结果）。
- 元数据库会执行 v4 迁移（新增 `mcp_approvals.channel`、`job_revisions`、`instance_leases`），
  **回滚到 0.1.0 前请先备份**。

### Changed — 登录页不再预填/暗示初始账号

- 登录页的用户名输入框**不再预填 `admin`**（`ref("admin")` → `ref("")`），
  密码框也去掉了误用的 placeholder（它之前显示的是"默认 admin"）。
- 初始账号的说明从页面移到文档：`README.md` / `README.zh-CN.md` 新增
  **「首次登录 / First sign-in」**小节（环境变量名、默认值、首次必改、生产用 Secret）。
- 启动横幅**不再打印口令**：原来是 `login: admin / admin`（等于把默认凭据写进
  journald/容器日志/截图），现在是 `login: admin  (password from FLINKOPS_ADMIN_PASSWORD)`；
  仅当检测到仍在用内置默认口令时，额外打一条 WARNING 并指向 README。
- 背景：审计里"默认凭据 = 登录即接管"是高危项，页面预填与日志回显都属于同一类问题。

### Added — P1/P2 收尾：空闲回收 / 模板档位 / 事件因果链 / SLO / SSO / 前端拆分

- **6.3 空闲回收**：`GET /api/reclaim`（预览，默认 dry-run）+ `POST /api/reclaim/apply`
  （admin + 审批，只挂起可逆的 `suspend`，`delete` 永远留给人）。判定口径写在
  `flinkops_core::reclaim`：非 RUNNING 或 RUNNING 但 0 槽位占用，且"最后活跃"超阈值；
  没有时间基准的作业**不猜**（宁漏报不误杀）。设置项 `idle_reclaim_enabled/dry_run/days`
  已进白名单（同一类"文档写了但设不了"的问题不再复现）。
- **6.4 模板档位**：`GET /api/tiers`（S/M/L/XL，附可直接合并的 spec 片段）+
  `GET /api/tiers/detect`（按并行度与槽位总量反查）。硬约束：**并行度 = TM 副本 × 每 TM 槽位**，
  并有单测保证四档单调递增（不会出现"升档反而降配"）。
- **3.6 事件因果链**：`GET …/timeline`，把 k8s 事件、平台审计、版本记录、审批按时间合并，
  并给"操作后 5 分钟内出现的事件"配对为**线索**。响应里明确写"时间相邻 ≠ 因果"。
- **4.7 SLO**：`GET …/slo`（默认 24h 窗口）。只算平台**能观测**的那部分：
  checkpoint 成功率、连续失败、stale 时长、理论应有次数；给出误差预算剩余与燃烧率
  （1h ≥14.4 倍 → critical）。不伪造"业务可用性"。
- **5.8 SSO（OIDC）**：`GET /api/auth/oidc/start` + `/api/auth/oidc/callback`
  （授权码 + PKCE(S256) + nonce + state 一次性；身份以 userinfo 为准，id_token 明文声明
  只用于否决）。角色**白名单映射**（`FLINKOPS_OIDC_ROLE_MAP`），未映射落到默认 viewer；
  支持邮箱域名白名单。未配置时返回 400 并说明需要哪些环境变量。
  `flinkops_core::sso` 有 9 条单测（含 RFC 7636 的 PKCE 向量）。
- **7.10 前端拆分**：`JobDetail.vue` 的拓扑卡与漂移卡抽成
  `components/JobTopologyCard.vue` / `JobDriftCard.vue`（各自带 60s 缓存，详情页不再重复取数），
  文件从 2056 行降到 1949 行。

### Security — 5.7 安全小裂缝（补齐审计遗留）

- PromQL 白名单可被 `{__name__=~".+"}` 绕过 → `__name__` 匹配器只允许指向白名单前缀，
  拒绝 `|` 拼接与前瞻；新增 3 条单测（含"必须仍然允许 `flink_.*`"）。
- 聚合读接口（`/api/storage` 不带 ns 时）未按 `allow_ns` 过滤 → 按 principal 过滤，
  且总量在过滤后重算。
- MCP 的 YAML 打码只按行处理，漏掉 `flinkConfiguration` 里的 `s3.secret.key` 等 →
  按 key 名（secret/password/token/access_key/private_key）打码，带单测。
- Helm：不再提供默认密码 `changeme`（未配 `existingSecret` 且未显式
  `allowInlinePassword` 时 `helm install` 直接 fail）；`automountServiceAccountToken`
  默认 `false`；新增 `templates/networkpolicy.yaml`（默认开启，入站只放行入口来源）。

### Security — 全仓安全审计（见 `docs/security-audit-2026-11.md`）

一条根因（"是不是机器身份"由 `Authorization` 头**形状**决定，而非真实校验）派生出 8 条问题，
其中 1 条 critical；共确认 14 条，本次修 12 条，2 条需要设计变更（已给方案）。

- **critical**：伪造 `Authorization: Bearer fko_pat_x_y` 即可让 RBAC 与 CSRF 两层中间件整层跳过
  （身份仍是会话 Cookie）→ viewer 可直接 `POST /api/tokens` 铸 admin 凭据。
  改为 `mcp_guard::peek_valid()` 真实校验后才跳过；无效 Bearer 视为未携带；
  `tokens/settings/approvals/users/clusters` 全部在 handler 内再判一次 admin。
- **high**：删除账号后会话仍有效且被回退成 `role="admin"` → 只对配置里的内置 admin 回退，
  其余 fail closed，并清理该用户会话。
- **high**：`/proxy/*` 跳过 Token scope 与命名空间白名单（可跨租户读日志/配置）。
- **high**：反代写闸可被 `?mode=can%63el`、`PATCH …/rescale`、WebSocket 分支绕过 →
  改成方法白名单（只放行 GET/HEAD/OPTIONS），写闸对解码后字符串二次判定。
- **high**：body 传命名空间的 `/api/session-jobs`、`/api/sql/execute`、`/api/sql/catalog`
  不过 `ns_ok`；`/sql/execute` 还缺只读检查与 MCP gate。
- **high**：`storage.delete`、`namespace.quota`、`namespace.network_policy`、
  `observability.podmonitor`、`job.update` 不在 `HIGH_RISK` 表里 → 写着"需审批"的
  `approval::require` 实际直接放行；相关 handler 补 admin + gate + 审批三件套。
- **high**：MCP Token 可自批自己的高危动作 → 审批拒绝 Bearer（必须人工会话），
  并把审批绑定到发起人（`consume_matching_approval` 增加 `actor`）。
- **medium**：`?redact=false` 让 viewer 读明文云凭据 → 打码不可关闭；
  `/api/settings` 不再回显 `alert_ingest_token`（改 `****（已配置）`）。
- **medium**：无任何安全响应头 → 统一加 `X-Frame-Options: DENY`、
  `Content-Security-Policy: frame-ancestors 'none'; …`、`nosniff`、`Referrer-Policy`；
  `/api/*` 加 `no-store` + `Vary: Cookie`。
- **medium**：审计 CSV 公式注入（ip 来自可伪造 XFF）→ 前置单引号。
- **medium**：登录锁定键用可伪造的 XFF → 改为账号维度必锁，IP 仅附加。
- **medium**：日志时间戳按字节切片在 UTF-8 边界 panic（`panic=abort` 下一行日志打挂进程）→ `get(..19)`。
- **medium**：诊断包条目名取自查询参数（zip-slip）→ `ZipBuilder` 统一清洗条目名。
- **low**：MCP 每 Token QPS 桶在 `peek` 路径不扣费 → 计入同一桶。

### Fixed — 表格排序（"吞吐降序"排成任意顺序）

根因不在 UI 的点击逻辑，而在**比较器不构成全序**：

- 作业列表的 `thr` 行值在指标没采到时是 `NaN`，而 `typeof NaN === "number"`，
  于是比较器返回 `NaN`，V8 的 `sort` 把它当成"无序"，整列顺序变成任意的；
- 同一比较器还把**显示文本**当排序值用：`392.8d` / `30m` / `3 / 8` 这类格式串
  按字符串排会得出 `1.9d < 2.0h`（对但巧合）、`1h < 59m`（**错**）、
  `3 / 8` 排在 `1 / 2` 后面（利用率 37% vs 50%，**错**）。

修法：
- 新增 `lib/sort.ts`：`compareValues` 保证全序（**空值/NaN 永远沉底**，且不受升降序影响）、
  数值按数值比、字符串用 `numeric:true`、同值按下标稳定排序；
  `parseDurationSecs` 与 `parseQuantity` 分开（`30m` 是 30 分钟还是 30 兆，两个语境不能混）。
- `DataTable` 的列新增 `sortValue(row)`：**显示值 ≠ 排序值**时用它取原始数值。
- 作业列表：`thr`/`bp` 用 `null` 代替 `NaN`；`runtime` 用秒；`flinkVersion` 用 `(major,minor)`
  数值（否则 `v1_9 > v1_19`）。顺带修掉 `bp` 为 `null` 时显示成 `LOW` 的问题（应该是 `—`）。
- 会话列表：`tm`（`2 × 4`）用槽位总数、`slotUse`（`3 / 8`）用**占用率**、`ttl`（`30m`）用秒。
- 回归测试：`vitest` 8 条（含"任意两值比较不返回 NaN"的全序性质）+ Playwright
  `e2e/ui/04-sorting.spec.ts`（降序单调 + 空值沉底 + 方向翻转）。

### Added — P1 治理批次（一）：漂移列表 / 原地扩缩 / 蓝绿中止 / 限流 / 网络 / 存储 / 准入 / 日志 / 合规 / 容量

- **2.5 漂移列表视图**：`GET /api/drift`（并发 8、60s 缓存）批量比对 spec 与
  `status.reconciliationStatus.lastReconciledSpec`，返回 `drifted / unknown / skipped` **三态**；
  作业列表页新增漂移入口，展开即列作业+字段路径。
- **2.6 原地扩缩**：`POST …/scale` 新增 `mode=auto|in-place|restart`。判定依据 operator 源码
  `NativeFlinkService.supportsInPlaceScaling`：`spec.job` 存在、`kubernetes.operator.job.upgrade.inplace-scaling.enabled`
  未关闭、Flink **≥1.18**、`jobmanager.scheduler=adaptive`、非终态且非 RECONCILING，
  另外要求"只改并行度"（改 TM 副本数必然是重新部署）。`mode=in-place` 时条件不满足返回 409 并逐条说明原因。
- **2.8 蓝绿中止**：`POST …/blue-green/abort`（写 `status.abortTimestamp` = 过去时刻，
  与 operator 的 `BlueGreenUtils.setAbortTimestamp` 同一机制）、`GET …/blue-green/steps`（状态机进度）。
  `…/blue-green/promote` **如实拒绝**：operator 1.17 全仓库没有 promote（切换是自动的），
  不做一个点了没反应的按钮。同时修正 `blue_green_status` 读错字段（`status.state` → `status.blueGreenState`），
  它之前永远返回 null。
- **3.3 apiserver 限流**：`flinkops-k8s::throttle`（并发 8 + 40qps，per-cluster），
  所有 CRD 读写先过闸；`/api/admin/diagnostic` 暴露 `throttle` 统计（total/delayed/peak）。
- **3.4 NetworkPolicy**：`GET/POST /api/namespaces/{c}/{ns}/network-policy`。生成策略按端口语义收敛：
  JM 限定 6123/6124/8081，TM **不钉端口**（数据端口默认随机），出方向只放 DNS + 同命名空间，
  外部依赖用 `extraEgressCidrs` 显式放行。
- **3.5 存储生命周期**：`GET /api/storage`（PVC 概览 + 孤儿识别 + 总量）、
  `DELETE /api/storage/{c}/{ns}/{name}`（需审批，并提示 Retain 回收策略的后果）。
- **5.6 准入配额**：`GET /api/namespaces/{c}/{ns}/admission`，用 ResourceQuota 的 `hard/status.used`
  与 Pod 实测占用取**较大者**判，超限给 error（并算出超多少），接近 90% 给 warn，无配额给 info。
- **4.4 日志聚合**：`GET …/logs/aggregate`，JM main / JM stdout / 各 TM 合并按时间排序，
  支持关键字过滤与来源选择；取不到的来源单独列在 `errors`，不静默缺行。
- **5.5 合规报表**：`GET /api/compliance`，7 条规则加权评分（镜像白名单 / REST 非 NodePort /
  checkpoint 配置 / HA 存储 / 资源齐全 / 优先级 / 重启策略）+ 命名空间级（配额、NetworkPolicy）。
- **3.7 节点容量**（P2 提前）：`GET /api/clusters/{id}/capacity`，allocatable/requested/free 与
  85% 压力标记。

E2E：新增 22 条断言，真集群 **69/69 通过**；`cargo test --workspace` **224 个用例**全绿。

### Fixed — 成本单价"文档写了、界面没有、接口也不收"

三处一起断，导致成本页的"口径"文字形同虚设（用户实际反馈就是"我说哪儿能改单价？"）：

- **后端设置白名单没有这四个键**：`/api/settings` 的 `KEYS`/`SaveBody` 里没有
  `price_cpu_core_month` / `price_mem_gib_month` / `price_storage_gb_month` / `price_currency`，
  传了就报"没有要保存的项"（500/400），而 `/api/cost` 却在读它们——永远读不到。
- **设置页没有入口**：新增「成本单价」分节（核/内存/存储单价 + 币种），带保存与跳转成本页。
- **成本页单价输入框放错了插槽**：`PageHead` 只渲染具名插槽 `#actions`，
  我把输入框放在默认插槽里 → **完全没渲染**。已移入 `#actions`，并加"单价设置"入口。
- 校验：单价必须 0–1000000 的有限数（负数/NaN 会把整页报表算成 nan）、币种 ≤8 字符。
- E2E 增加这条链的断言（设置暴露键 → 写入 → `/cost` 折算一致 → 负值 400 → 还原）。

### Added — 上游对照表（配置键钉在源码上）

- 新增 `flinkops-core::upstream`（**生成物**，见 `scripts/upstream/`）：
  - `OPERATOR_KEYS`：`kubernetes.operator.*` **85 条**，每条带常量名、默认值、弃用别名与
    `文件:行号` 出处（从 `KubernetesOperatorConfigOptions.java` 抽取）；
  - `FLINK_OPTION_REFS`：operator 源码里**引用到的 Flink 选项常量 17 条**，说明它自己依赖
    哪些 `state.*` / `execution.checkpointing.*` / `high-availability.*` 键；
  - `CHECKPOINT_KEYS` / `STATE_KEYS`：平台校验/消费的 24 条键；
  - `classify` / `operator_group` / `looks_like_typo` / `is_known_operator_key`。
- 新校验规则：
  - `OPERATOR_KEY_UNKNOWN`（warn）：`kubernetes.operator.*` 写错/过时 → **给出最接近的键**。
    这类错误 operator 静默忽略，以前完全无法发现；
  - `CONFIG_KEY_LIKELY_TYPO`（warn）：`execution.checkpointing.*` / `state.*` 与已知键
    高度相似时提示；只报"疑似拼错"不报"未知"（合法但未建模的键有测试保证不误报）。
- 工具：`scripts/upstream/{extract,gen-rust}.cjs` + `README.md`（换 operator 版本时
  `OPERATOR_SRC=... node scripts/upstream/extract.cjs && node .../gen-rust.cjs`，
  再跑 `cargo test -p flinkops-core upstream`）。
- 表自检测试抓到并修掉三类问题：13 个键没有归属分组、弃用别名被前缀过滤丢失、
  `jobmanager.scheduler` 分组断言过严。

### Added — 成本与资源治理

- `GET /api/cost`：按 **K8s request** 计费的月成本（730h/月），带按集群/命名空间分摊、
  **超配金额**（Σ 成本 × 未用槽位占比）、**闲置清单**（没在跑 / 一个槽位都没占）、
  最贵的 10 个作业。单价可覆盖（query > 设置项 > 占位值），**口径写在响应与页面上**。
- 前端新增「成本治理」页（`/cost`）：KPI + 最贵作业 + 命名空间分摊 + 闲置清单，
  单价改完即重算。

### Added — 命名空间配额生成

- `GET|POST /api/namespaces/{c}/{ns}/quota`：按作业 request 汇总 + 20% 余量，产出
  `ResourceQuota` + `LimitRange`；**默认 dryRun 只算不写**，POST 才 server-side apply
  并写 `namespace.quota` 审计。

### Added — 作业拓扑（DAG）

- `GET /api/jobs/{c}/{ns}/{n}/topology`：顶点（并行度 + in/out 速率）+ 边（ship strategy / exchange），
  60s 缓存。真机踩坑：Flink 1.15 的 `/jobs/:id/plan` 是**嵌套**在 `{"plan":{…}}` 里、
  顶层 `edges` 为空——边只能从 `nodes[].inputs[]` 还原，否则图永远为空。
- 详情页「指标与背压」新增拓扑表与漂移卡。

### Added — 漂移治理

- `GET /api/jobs/{c}/{ns}/{n}/drift`：比对当前 spec 与 `status.reconciliationStatus.lastReconciledSpec`，
  给出字段级差异 + 结构摘要；**无法判定时返回 `drifted: null`**（老 operator 不写该字段），
  绝不伪装成"无漂移"。忽略 `restartNonce` 等平台自己会改的字段。

### Added — 恢复闭环

- `POST …/restore` 新增 `allowNonRestoredState`（**默认 false**）：默默允许会让人以为
  "改逻辑后恢复成功"，实际丢了那部分 keyed state。打开时响应给 warning、审计留痕。
- 恢复响应新增 `warnings`（并行度异常、allowNonRestoredState 的后果说明）。

### Added — 动作级 RBAC

- 角色从 3 档扩到 4 档：`viewer < operator < releaser < admin`。
  中间件按「路径 + 方法 → 动作」授权（Destroy / Release / Operate / Admin），
  越权 403 且写明需要哪个动作。以前 operator 也能删作业。
- `POST /api/users` 接受 `releaser`。

### Added — 诊断包

- `GET /api/admin/diagnostic/package`：一次给 zip（CRD / 事件 / 异常 / checkpoint /
  指标 / JM 日志 / 审计 / 设置），零依赖 STORED zip 写入器；**每块独立 try**，
  某块失败只留 `*.error.txt`，不让整包失败（JM 挂了恰恰最需要这些证据）。

### Added — 三层 E2E

- `e2e/http/smoke.mjs`：零依赖 HTTP 级 E2E（登录 → 列表 → 详情 → 健康/语义/兼容/拓扑/漂移/
  成本/配额 → 写闸门 400/403/409 → 审计 → 登出 401），真集群实测 **47/47 通过**；
  支持 `E2E_NO_CLUSTER=1`（CI 里只起平台）。
- `e2e/ui/*.spec.ts` + `playwright.config.ts`：真人流程（登录/列表/详情四张卡/调度 400/成本/告警/审计）。
- `e2e/kind/{up,down}.sh` + `top-speed.yaml`：从零建 kind + operator + 作业。
- CI：`.github/workflows/e2e.yml`（http-smoke + ui 两档）。

### Fixed — 真机联调（浏览器实操 4 个真实作业后发现并修掉）

- **autoscaler `utilization.target` 键名写反**：平台写的是 `job.autoscaler.target.utilization`
  （operator 的 deprecated 别名），正名是 `utilization.target`（`AutoScalerOptions:99`）。
  旧代码与旧测试一起错，填了目标利用率在老 operator 上完全不生效。
- **Alertmanager 抖动告警永久丢失**：`UPDATE … WHERE id=? AND state='OPEN'` 在
  resolved→firing 时命中 0 行 → 掉进 INSERT → 主键冲突。已改为先读原状态再更新。
- **CRD 特性全被误判"不可用"**：`supported_kinds()` 返回的是 Kind 名（`FlinkStateSnapshot`），
  而匹配用的是复数资源名 → 集群明明有 CRD，快照/蓝绿/会话作业入口全被置灰。
- **调度面"载入当前 → 直接应用"必然 400**：展示视图把 env 渲染成 `{name, from}`，
  写回时 `from` 不在白名单。已拆出 `editable`（可写回、剔除明文 env、保留 secretKeyRef）。
- **倾斜检测形同虚设**：真实 Flink 的 `subtasks/metrics` 返回的是**跨子任务聚合**
  （min/max/avg/sum），不是逐 subtask 的 `"0.metric"`。已改为按聚合解析并用 max/avg 计算；
  采不到时明确给 `skewBasis: "none"`，不再伪装成 0 或报不可复现的脏值。
- **`restarts_high` 用错了指标**：`restartNonce` 是"人工重启"的累计值，不是崩溃重启，
  导致 26 个健康作业常年告警。默认规则改为**不启用**，文案明确区分（崩溃重启看 `/health`）。
- **告警中心开箱为空**：规则表为空时 `evaluate()` 直接返回 0，后台每 60s 空转。
  现在首次启动 seed 两条默认启用规则（作业非 RUNNING、并行度超槽位），另两条留作模板。
- **接收端/出站通知没地方配**：`alert_ingest_token` / `notify_webhook_url` /
  `notify_min_severity` 不在设置项白名单里，"在设置页写入"的文档不可达。
- **前端漏词条**：调度卡片用了 `common.collapse` / `common.saving`，字典没有 →
  `t()` 回退成 key 本身，按钮上直接显示 `common.collapse`。
  已补词条，并新增**扫描全部源码的 i18n 回归测试**（用到的 key 必须两份字典都有）。
- **async-profiler 按钮没跟着特性置灰**：Flink 1.15 上火焰图已禁用，profiler 仍可点。

### Added — P0：调度面（podTemplate 受控编辑）

- 新增 `GET|PUT /api/jobs/{c}/{ns}/{n}/scheduling`：**平台终于能碰亲和 / 污点 / 优先级 /
  PVC / 资源**。以前 `podTemplate` 被整段屏蔽（模板导出直接丢弃），生产上"TM 全挤一台节点、
  大状态 TM 落到无本地盘节点、JM 被抢占"只能回 kubectl 解决。
- 白名单写入：只放行调度与资源字段，其余**连同字段路径一起拒绝**；
  `env` 只接受 `valueFrom`（secretKeyRef），**明文 `value` 直接 400**
  —— 屏蔽解决不了凭据泄露，拒绝明文才是正解。
- `GET` 带推荐模板：TM 反亲和（`preferredDuringScheduling…`）+ JM 高优先级占位，
  一键套用后仍需过同一套白名单校验（推荐值本身必须合法）。
- 三条配套校验规则：`TM_NO_ANTI_AFFINITY`（多 TM 无反亲和）、`JM_NO_PRIORITY_CLASS`
  （抢占时 JM 先死）、`POD_RESOURCES_HALF_SET`（requests/limits 只写一半 → QoS Burstable，
  节点压力时先被杀）。
- 写入记 revision（可回滚可查），不进审批：这是可逆的 spec 编辑，审批只会让日常调度调整被卡住。

### Added — P0：告警闭环（接收端 + 出站通知）

- `POST /api/alerts/ingest`：Alertmanager v4 webhook 接收端，共享令牌鉴权
  （`alert_ingest_token` / `FLINKOPS_ALERT_TOKEN`；都为空时**拒绝服务并提示怎么配**，
  不给"无鉴权公网写入告警列表"的口子）。该路径不走会话与 CSRF。
- 事件按 `fingerprint` 去重（缺失时用 labels 稳定哈希推导，重复投递不会刷屏），
  `resolved` 自动关掉对应 OPEN。
- 出站通知（`notify_webhook_url` + `notify_min_severity`）：新开一条 OPEN 时推到
  钉钉/飞书/企微/Slack 这类机器人；**只在"新开"时推**（`upsert_event` 现在返回
  `is_new`），否则每个评估周期都会推一遍同样的告警。推失败只 warn：通知是旁路。

### Added — P2：版本兼容矩阵（单一事实源）

- 新增 `flinkops_core::compat`（特性表 + 求值）与 `GET /api/compat?cluster=&flink=`：
  给出「在这个集群、这个 Flink 版本下，哪些入口真的可用」，每条不可用都带**原因**。
- 判定口径刻意分开：Flink 版本门槛（SQL Gateway 1.16、async-profiler 1.18、水位线对齐 1.16、
  非对齐 checkpoint 1.11）按官方发布说明；CRD 类能力（快照 / 蓝绿 / 会话作业）按集群里
  **实际存在的 CRD** 判（缓存 10 分钟），不猜 operator 版本；operator 版本只展示、不门禁。
- 会话集群列表与作业详情都带上 `features`：SQL 工作台（<1.16）、火焰图（<1.18）、
  快照/蓝绿入口按它置灰，不再"点进去才 400"。前端原先硬编码的 `1.16` 改为读后端，
  老后端无该字段时自动退回本地比较。

### Added — P2：语义体检（这个作业到底给了什么保证）

- 新增 `flinkops_core::semantics` 与详情响应里的 `semantics`：从 `flinkConfiguration`
  推导 checkpointing 语义、最坏 RPO、恢复点、升级语义，并列出**会让人误判**的缺口：
  - 以为开了 checkpoint 却没配 `state.checkpoints.dir`；
  - `AT_LEAST_ONCE` 但下游 sink 不幂等；
  - `timeout ≥ interval`（checkpoint 会不断堆积）；
  - `upgradeMode=last-state` 但没有 HA 元数据（语义实际退回最近 checkpoint）；
  - `restart-strategy=none`（一次故障就停住）；
  - 没配 `state.backend`（默认 HashMapStateBackend，大状态会打爆 TM 堆）。
- 详情页新增「语义体检」卡片，缺口直接摊开——平台无权替业务决定要不要 exactly-once，
  但必须让人看见自己选的是什么。

### Added — P1：动态接入的集群立刻挂 watch

- `POST /api/clusters`、`/reconnect`、`PATCH {id}` 现在都会挂上（或重建）watcher：
  以前动态接入的集群只能等 5 分钟一次的全量对账，用户会以为"接入失败"。
- watcher 句柄按集群登记（`AppState::watchers`），重连/改只读/移除时会先 `abort` 旧的——
  否则旧 client 上的 watch 会继续往同一份索引里写。

### Added — P1：checkpoint 时间线 + 失败归因

- `GET /api/jobs/{c}/{ns}/{n}/checkpoints?limit=`：最近 N 条的 id / 状态 / 触发时间 /
  耗时 / 大小 / 失败信息，以及每条失败的**归因分类**（storage / timeout / alignment /
  state_size / tm_lost / serialization / disk / unknown）与处置建议；
  外加 `consecutiveFailures`、`lastCompletedAgeSecs`。事故复盘要的是"故障那 40 分钟里
  一次都没成功"这种证据，`counts` 给不了。
- `history[]` 的顺序在版本间不一致（文档写倒序、1.15 实测正序），解析时先按 id 排序，
  判定与返回顺序无关。

### Added — P1：autoscaler 从 8 个键扩到 16 个 + 配置体检

- 补齐生产必配：`quota.cpu` / `quota.memory`（扩容天花板）、`vertex.exclude.ids`
  （别让 autoscaler 动不该动的算子）、`catch-up.duration`（追数据期间不该继续扩）、
  `scale-down.interval`、`utilization.min/max`、`restart.time-tracking.limit`。
- 时长类参数缺单位直接 400（`900` 会被 operator 当成 900ms，几乎总是笔误）。
- 新增 `GET …/autoscaler`：读当前生效配置并体检——**拼错的键**（operator 静默忽略）
  和**开了却没配额**都会被指出来。这是"开了 autoscaler 不生效"唯一能提前发现的手段。

### Added — P1：MCP 审计补齐 + 版本协商

- 新增 `mcp.call` 审计（中间件统一落）：每个 MCP 请求一条，含 `status`、`latencyMs`、
  客户端 IP，覆盖只读工具（以前只读工具一条审计都没有，"AI 看过什么"答不出来）。
  取 actor 用 `peek` 而不是 `authenticate`，避免同一请求把 token 的 QPS 扣两次。
- 新增 `flinkops_version` 工具（第 18 个）：返回客户端版本、契约版本、协议版本与平台版本；
  `--check` 顺带比对平台版本并 warn（不阻断——工具面兼容性没法自动判定）。

### Performance — 重采样单飞

- 背压全顶点采样与健康报告加了 per-key 异步锁：多人同时点同一作业时只让一个人真的
  去打 JobManager（背压会发上百次请求），其余等它算完直接读缓存。

### Added — 流语义健康判定（JobHealth v1）

- 新增 `GET /api/jobs/{c}/{ns}/{n}/health` 与详情页的 `healthReport`：不再用
  "state=RUNNING 就绿"糊过去，而是按 checkpoint 进度、连续失败、重启次数、背压占比、
  子任务倾斜、水位线滞后、槽位缺口给绿黄红 + **原因码**（`CKPT_STALE` / `CKPT_FAILING` /
  `RESTART_LOOP` / `BACKPRESSURE_SATURATED` / `DATA_SKEW` / `WM_STALLED` / `SLOTS_SHORT` /
  `NOT_RUNNING`），每条带可读说明与观测值。
- 采不到指标时给 `METRICS_UNAVAILABLE` 且**不降级**：不可观测不等于不健康，
  避免整套作业被刷成黄色导致告警疲劳。
- 详情页新增「作业健康」卡片，把原因码直接摊开。

### Added — Checkpoint 治理

- 解析 `/jobs/:id/checkpoints` 的完整 `history`：尾部**连续失败次数**、最近一次失败的
  `failure_message`、最近一次成功的时间/耗时/大小（以前只取 `counts`，"连续失败 30 分钟"
  在界面上完全看不出来）。
- 失败归因 `classify_checkpoint_failure()`：存储权限 / 超时 / 对齐慢 / 状态过大 /
  TM 丢失 / 序列化 / 磁盘 / 未知 八类，每类附带处置建议。
- 校验规则新增（这些 operator 的 webhook **完全不查**）：
  `CHECKPOINT_DIR_MISSING`（开了 checkpoint 或 upgradeMode≠stateless 却没配目录）、
  `CHECKPOINT_TIMEOUT_TOO_LARGE`（timeout ≥ interval）、`CHECKPOINT_INTERVAL_TOO_SMALL`、
  `CHECKPOINT_RETENTION_LOW`（<3）、`CHECKPOINT_MODE_INVALID`、
  `HA_MISSING_FOR_LAST_STATE`、`RESTART_STRATEGY_NONE`。

### Added — 资源适配校验

- `jm/tm_RESOURCE_BELOW_PROCESS`（error）：`resource.memory` 小于 `*.memory.process.size`
  时，容器还没到 Flink 自己的上限就先被 cgroup 杀掉（表现为 137，几乎无从排查）。
- `jm/tm_LIMIT_BELOW_PROCESS`（error）：podTemplate 的 `limits.memory` 低于 `process.size`
  时同理，且这是"只配了 limits 的人"最常踩的坑。

### Added — 编排式升级（`POST …/upgrade`）

- 升级从"patch 两个字段就返回 200"变成显式五段：**preflight → savepoint → switch →
  verify → 失败自动回滚**。预检硬失败直接 400 且不碰集群；savepoint 超时中止并保留原镜像；
  验证要求 `STABLE` + `observedGeneration` 追平 + 能打出新 checkpoint，否则回滚并记
  `result=error` 的 revision。前端「换镜像」已切到这条路径（20 分钟超时）。

### Changed — 背压从"第一个顶点"到"全部顶点"

- `/backpressure` 默认遍历全部顶点，返回 `{vertices[], worst, saturatedRatio, skewRatio}`；
  `?vertex=` 保留单顶点原始响应。倾斜度 = 最宽顶点上 `busyTimeMsPerSecond` 的 max/median
  （>1.5 视为倾斜）。健康判定用的就是这里的 `saturatedRatio`。

### Fixed — 部署面

- **Helm chart 的 RBAC 与代码权限面不一致**：按官方 chart 安装后，SQL 作业部署
  （ConfigMap 的 server-side apply）、会话集群 / SQL Gateway（Deployment + Service 写入）、
  `/api/admin/crd-schema`（读 CRD）、ServiceAccount 下拉、operator 与 Prometheus
  自动发现（list `apps/v1 deployments`）都会 403 或被静默吞成空列表。已补齐这些规则，
  并把写权限统一收在 `readonly=false` 分支里。
- `ServiceAccount.create` / `store.dsn` 之前是 chart 里"写了但没人读"的字段：前者现在生效，
  后者删除（远程库 DSN 只从 Secret 取，避免明文进 helm release 的 values 快照）。
- Deployment 恒定 `strategy: Recreate`，并新增 PodDisruptionBudget（单副本下避免节点
  drain 时平台被静默拿走）。

### Added — 单实例租约

- 新增 `flinkops_instance_leases` 表与启动闸门：watcher、告警求值、保留期清理、MCP 令牌桶、
  写操作单飞表都是**进程内状态**，多副本会互相覆盖索引、重复发告警、让审批令牌被用两次。
  现在第二个实例启动时会直接退出（退出码 3）并打印当前持有者；持有者心跳超时
  （默认 30s）可被接管，优雅停机时主动释放。`FLINKOPS_ALLOW_MULTI_INSTANCE=1` 可显式放开。

### Added — 高危变更审批

- 审批闸门从"MCP 专用"扩展成对**所有人**生效：删除、取消、回滚、从 savepoint 恢复、
  换镜像、大幅扩缩容（翻倍/腰斩）现在都需要二次确认。MCP Bearer 请求仍由 `mcp_guard`
  判定，不会重复要求两次审批。
- Web 通道的批准记录本身就是许可：发起人**重放同一个请求**即生效（动作 + 参数哈希 +
  目标三者一致，`approved → used` 原子核销，一次有效，TTL 5 分钟），不再需要审批人
  把 token 抄给申请人。`X-FlinkOps-Approval` 显式 token 仍对脚本可用。
- 默认允许"自己批自己"（单账号安装的现实），但审计里标 `selfApproved`；
  `FLINKOPS_APPROVAL_SELF=forbid` 可强制职责分离。`FLINKOPS_APPROVAL=off` 关闭整条闸门。
- 审批表新增 `channel` 列（`mcp` / `web`），审批中心一屏看全两种来源。

### Added — 作业变更版本（revision）

- 新增 `flinkops_job_revisions` 表：每次成功变更记录 spec 指纹、字段级差异、镜像、
  `upgradeMode`、并行度与操作人。`upgrade` / `rollback` / `restore` / `scale` / `cancel` /
  `delete` 都会写入。
- 回滚不再从审计 detail 文本里 `split_whitespace().find("image=")` 反查（按 500 条截断、
  改文案就断链），改为查这张表；失败的变更不会被当成回滚目标。

### Added — 状态丢失守卫

- 删除 / 取消前检查"这个作业还有没有没落盘的状态"：非 `stateless` 且最近一次
  savepoint 超过 `FLINKOPS_SAVEPOINT_FRESH_HOURS`（默认 24h）、或根本没有 savepoint 时，
  返回 `409 state_loss_risk:<原因>`，要求 `?force=true` 才继续，并把拒绝/强制都写进审计。
  前端据此弹"确认丢弃状态"的二次确认，而不是把技术说明直接丢给用户。

## [0.1.0] - 2026-11-27

首个公开版本：面向 Apache Flink on Kubernetes 的运维控制台，单个 Rust 二进制同时托管 Vue 3 前端。

### Added

#### 作业生命周期
- `FlinkDeployment` / `FlinkSessionJob` / `FlinkStateSnapshot` 全生命周期操作：
  启动、挂起（suspend）、重启、触发 savepoint、从 savepoint 恢复、并行度伸缩、
  镜像升级（`upgradeMode`）、Ingress 开关、自动伸缩（autoscaler）。
- 所有动作经由 CRD 写入（`savepointTriggerNonce` / `restartNonce`），并逐条落审计行。
- 作业详情页：checkpoint、diagnostics、运行配置、CRD YAML 一屏可查。

#### 只读 Flink Web UI 反向代理
- 隧道化 Flink Web UI 的 HTML、静态资源与 `/ws`，多集群多作业互不抢端口。
- 在代理层拒绝 cancel / stop / savepoint / rescale 等写操作并记审计（`403`）。

#### 可观测性
- Prometheus 指标穿透，带指标名白名单；吞吐、watermark 延迟、checkpoint 时长曲线。
- 每算子热点表、背压热力图。
- 实时同步资源视图（吞吐 / 背压 / slots / 资源配置）。

#### 告警
- 阈值规则每 60s 评估；「NodePort 暴露」仅在控制台自身运行于集群内时才会触发。

#### MCP
- `flinkops-mcp` 向 AI 客户端暴露 17 个工具，权限链路为
  scope → 资源白名单 → QPS → 一次性人工确认，规格见 `docs/mcp-spec.md`。
- 支持 stdio 与 Streamable HTTP 两种传输。

#### 多集群与存储
- `FLINKOPS_CLUSTERS` 支持 `id=incluster` 与 `id=/path/kubeconfig`，可并存多个集群。
- `FLINKOPS_STORE` 支持 SQLite / PostgreSQL / MySQL（`sqlx::Any`，按方言改写占位符）。

#### 发行与部署
- 单文件发行包：`flinkops`（控制面 + Web UI）、`flinkopsctl`（CLI）、`flinkops-mcp`。
- 多平台产物（每个都带同名 `.sha256`）：
  - Linux amd64 / arm64：`.tar.gz`、`.deb`（systemd unit）、`.AppImage`（单文件免安装）；
  - macOS Intel / Apple Silicon：`.tar.gz`；
  - Windows x86_64：`.zip`（解压双击即用）、`setup.exe`（按用户安装，免管理员）；
  - 源码：`src.tar.gz` / `src.zip`（`git ls-files` 清单）；
  - 汇总 `SHA256SUMS.txt` + 每个包内的 `build-info.json`。
- 多架构容器镜像 `ghcr.io/state-flux/flinkops`（`linux/amd64` + `linux/arm64`，distroless）。
- Helm chart 推送至 `ghcr.io/state-flux/charts`（OCI）。

### Changed
- 便携包与安装包改为「解压/安装即可用」：二进制放在包根目录，附带零配置 `.env`；
  `.env` 在读取任何配置前加载，相对路径以 exe 所在目录解析（`web/`、`data/`）。
- 默认监听地址从 `0.0.0.0:8080` 改为 `127.0.0.1:8080`（Dockerfile 与 Helm chart 显式指定 `0.0.0.0`，不受影响）。
- Windows 安装包改为**按当前用户安装**（`%LOCALAPPDATA%\Programs\FlinkOps`），不再需要管理员权限与 UAC。
- 启动横幅改为 ASCII 并打印访问地址，`FLINKOPS_OPEN_BROWSER=1` 时自动打开浏览器。

### Changed (TLS / 交叉编译)
- TLS 后端换成**纯 Rust**：`rustls` + `rustls-rustcrypto`（AES-GCM / ChaCha20-Poly1305 / SHA-2 /
  HMAC / X25519 / ECDSA / RSA 全部来自 RustCrypto），移除 `aws-lc-rs` 与 `ring` 的 C/汇编依赖；
  `reqwest` 改用 `rustls-no-provider`，`kube` 关闭默认 `ring` 特性并启用 `rustls-tls` + `webpki-roots`。
  结果：依赖树里只剩 `libsqlite3-sys`（bundled SQLite）一处 C 代码。
- 新增 `crates/flinkops-tls`：`flinkops_tls::install()` 安装进程级 provider，三个二进制启动时调用一次。
- 最低 Rust 版本抬到 **1.87**（`rustls-rustcrypto` 要求），CI 固定工具链同步到 1.87。
- 因为不再需要目标平台 C 工具链编译加密库，`cargo zigbuild --target x86_64-unknown-linux-musl`
  这类交叉编译变得可用（bundled SQLite 由 `zig cc` 编译，不再需要 cmake/nasm）。

### Security
- 会话 cookie 与 CSRF 防护、TOTP 双因子、按角色的接口鉴权。
- MCP 工具默认需要一次性人工确认；敏感字段在返回前脱敏。

### Known issues
- Windows `setup.exe` 与全部压缩包、`.deb` 均**未做代码签名**，首次运行会出现
  SmartScreen / Gatekeeper 提示；请用 `SHA256SUMS.txt` 校验后再运行。
- 暂未提供 `.rpm` 与 macOS 公证后的 `.dmg`。
- 默认管理员为 `admin/admin`，首次登录后必须改密（生产环境请通过环境变量预置）。
- 前端静态资源随包分发；从源码运行时需先 `cd apps/web && npm ci && npm run build`。

[Unreleased]: https://github.com/state-flux/flinkops/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/state-flux/flinkops/releases/tag/v0.1.0
