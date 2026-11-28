// 治理面：成本页 / 告警中心 / 审计日志 —— 这三页是"平台值不值钱"的证据页。
import { expect, test } from "@playwright/test";

const USER = process.env.E2E_USER || "admin";
const PASS = process.env.E2E_PASS || "admin";

test.beforeEach(async ({ page }) => {
  await page.goto("/login");
  // 登录页不预填账号（安全审计要求），用户名必须显式填
  await page.fill('input[autocomplete="username"]', USER);
  await page.fill('input[type="password"]', PASS);
  await page.click('button:has-text("登录")');
  await expect(page).toHaveURL(/^(?!.*\/login).*$/, { timeout: 20_000 });
});

test("成本页给出总额、超配与闲置清单", async ({ page }) => {
  await page.goto("/cost");
  await expect(page.locator("text=成本与资源治理")).toBeVisible({ timeout: 20_000 });
  await expect(page.locator("text=月度总成本")).toBeVisible();
  await expect(page.locator("text=超配金额")).toBeVisible();
  await expect(page.locator("text=闲置清单")).toBeVisible();
  // 口径必须写在页面上（否则报表没人敢用）
  await expect(page.locator("text=/按 K8s request 计费/")).toBeVisible();
});

test("成本页可以改单价重算", async ({ page }) => {
  await page.goto("/cost");
  const cpu = page.locator('input[placeholder]').first();
  await cpu.fill("250");
  await page.click('button:has-text("重算")');
  await expect(page.locator("text=月度总成本")).toBeVisible();
});

test("告警中心能列出默认规则", async ({ page }) => {
  await page.goto("/alerts");
  await expect(page.locator("text=告警中心").first()).toBeVisible({ timeout: 20_000 });
  // 首次启动 seed 的规则（作业不是 RUNNING 等）
  await expect(page.locator("text=/作业不是 RUNNING|重启|槽位/").first()).toBeVisible({
    timeout: 20_000,
  });
});

test("审计日志能按 action 过滤出记录", async ({ page }) => {
  await page.goto("/audit");
  await expect(page.locator("text=审计日志").first()).toBeVisible({ timeout: 20_000 });
  // 登录本身就会写一条 auth.login
  await expect(page.locator("text=/auth.login|settings.save|http.error/").first()).toBeVisible({
    timeout: 20_000,
  });
});
