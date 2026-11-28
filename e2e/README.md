# E2E

三档，按"环境有多少"选，不是按"喜欢哪档"选：

| 档 | 需要什么 | 覆盖什么 | 现在能不能跑 |
|---|---|---|---|
| **HTTP 级** `http/smoke.mjs` | 一个跑着的实例（Node 18+，零依赖） | 接口契约链路：登录 → 列表 → 详情 → 健康/语义/兼容/拓扑/漂移/成本/配额 → 写闸门（400/403/409） → 审计 → 登出 401 | ✅ 可以 |
| **UI 级** `ui/*.spec.ts` | `npm i` + `npx playwright install chromium` | 真人第一屏：登录、作业列表、详情四张新卡、调度面板（含 400 拒绝）、成本/告警/审计页 | 需要一次依赖安装 |
| **集群级** `kind/*.sh` | docker + kind + kubectl + helm | 从零建 kind + 装 operator + 起作业，然后跑上面两档 | 需要 docker |

## 1) HTTP 级（推荐先跑这个）

```bash
# 平台已在 8090 跑着、且连了真集群
FLINKOPS_URL=http://127.0.0.1:8090 \
FLINKOPS_USER=admin FLINKOPS_PASS=admin \
FLINKOPS_CLUSTER=local FLINKOPS_NS=flink \
FLINKOPS_JOB=ant-data-supplier-api-data-etl \
  node e2e/http/smoke.mjs
```

输出逐条 `✓/✗`，末尾给汇总；有失败则退出码 1（可直接进 CI）。

## 2) UI 级

```bash
cd e2e
npm i
npx playwright install chromium
E2E_BASE_URL=http://127.0.0.1:8090 E2E_JOB=ant-data-supplier-api-data-etl \
E2E_CLUSTER=local E2E_NS=flink npx playwright test
```

刻意**不启 webServer**：打的是已经在跑的实例，避免 Vite 开发态与生产构建的差异
（路由回落、静态资源路径都不同）。

## 3) 集群级（kind）

```bash
bash e2e/kind/up.sh     # 建集群 + 装 operator + 起 topspeed
bash e2e/kind/down.sh   # 用完删掉
```

`kind/up.sh` 结束时会打印下一步该设的环境变量。

## 约定

- **不改被测集群的作业**：HTTP 档只用"会被拒绝"的写操作（非法 podTemplate、
  无审批的删除）验证闸门，不真改、不真删。
- 每档都断言"**失败要失败得清楚**"：4xx 必须带可读原因（字段路径 / 缺哪个权限），
  否则视为失败——线上排障靠的就是这些原因。
