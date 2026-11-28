// 作业详情：新增的四块（健康 / 语义体检 / 调度 / 拓扑与漂移）必须真的渲染出数据，
// 而不是像之前那样"卡片在、内容空"。
import { expect, test } from "@playwright/test";

const USER = process.env.E2E_USER || "admin";
const PASS = process.env.E2E_PASS || "admin";
const CLUSTER = process.env.E2E_CLUSTER || "local";
const NS = process.env.E2E_NS || "flink";
const JOB = process.env.E2E_JOB || "ant-data-supplier-api-data-etl";

test.beforeEach(async ({ page }) => {
  await page.goto("/login");
  // 登录页不预填账号（安全审计要求），用户名必须显式填
  await page.fill('input[autocomplete="username"]', USER);
  await page.fill('input[type="password"]', PASS);
  await page.click('button:has-text("登录")');
  await expect(page).toHaveURL(/^(?!.*\/login).*$/, { timeout: 20_000 });
});

test("详情的健康与语义卡片有真实内容", async ({ page }) => {
  await page.goto(`/jobs/${CLUSTER}/${NS}/${JOB}`);
  await expect(page.locator("text=作业健康")).toBeVisible({ timeout: 20_000 });
  // 健康卡里必须有 green/yellow/red 徽标
  await expect(page.locator("text=/green|yellow|red/").first()).toBeVisible();
  // 语义体检：checkpoint 语义与最坏丢数据
  await expect(page.locator("text=语义体检")).toBeVisible();
  await expect(page.locator("text=/EXACTLY_ONCE|AT_LEAST_ONCE|未开启/").first()).toBeVisible();
  await expect(page.locator("text=最坏丢数据")).toBeVisible();
});

test("调度面板能载入当前 podTemplate（不是空对象）", async ({ page }) => {
  await page.goto(`/jobs/${CLUSTER}/${NS}/${JOB}`);
  await expect(page.locator("text=调度")).toBeVisible({ timeout: 20_000 });
  await page.click('button:has-text("编辑 podTemplate")');
  const textarea = page.locator("textarea").first();
  await expect(textarea).toBeVisible();
  // 真机上的作业通常带 base/jobManager 的 podTemplate；至少要是合法 JSON
  const val = await textarea.inputValue();
  expect(() => JSON.parse(val)).not.toThrow();
  expect(val).toContain('"spec"');
});

test("非法 podTemplate 字段被拒并给出字段路径", async ({ page }) => {
  await page.goto(`/jobs/${CLUSTER}/${NS}/${JOB}`);
  await page.click('button:has-text("编辑 podTemplate")');
  const textarea = page.locator("textarea").first();
  await textarea.fill(JSON.stringify({ spec: { hostname: "evil" } }));
  await page.click('button:has-text("应用")');
  // 确认弹窗
  await page.click('button:has-text("确定")');
  // toast 里要看到字段名（4xx 一定是被后端拒的，不是前端瞎拦）
  await expect(page.locator("text=/hostname/").first()).toBeVisible({ timeout: 15_000 });
});

test("指标页签里有拓扑与漂移", async ({ page }) => {
  await page.goto(`/jobs/${CLUSTER}/${NS}/${JOB}`);
  await page.click('button:has-text("指标与背压")');
  await expect(page.locator("text=作业拓扑")).toBeVisible({ timeout: 20_000 });
  await expect(page.locator("text=漂移检测")).toBeVisible();
  // 拓扑表格至少一行顶点
  await expect(page.locator("text=/in\\/s/").first()).toBeVisible();
});
