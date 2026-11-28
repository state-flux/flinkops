// Playwright 配置：**不启动自己的 webServer**，而是打一个已经在跑的实例。
//
// 理由：UI E2E 要验证的是"真前端 + 真后端 + 真集群"这条链，
// 让 Playwright 自己 npm run dev 会引入 Vite 与生产构建的差异（路由回落、静态资源路径）。
//
// 运行：
//   cd e2e && npm i && npx playwright install chromium
//   E2E_BASE_URL=http://127.0.0.1:8090 E2E_JOB=ant-data-supplier-api-data-etl \
//   E2E_CLUSTER=local E2E_NS=flink npx playwright test
import { defineConfig, devices } from "@playwright/test";

const baseURL = process.env.E2E_BASE_URL || "http://127.0.0.1:8090";

export default defineConfig({
  testDir: "./ui",
  timeout: 60_000,
  expect: { timeout: 10_000 },
  fullyParallel: false,
  retries: process.env.CI ? 1 : 0,
  workers: 1,
  reporter: process.env.CI ? [["list"], ["html", { open: "never" }]] : "list",
  use: {
    baseURL,
    trace: "retain-on-failure",
    screenshot: "only-on-failure",
    locale: "zh-CN",
  },
  projects: [{ name: "chromium", use: { ...devices["Desktop Chrome"] } }],
});
