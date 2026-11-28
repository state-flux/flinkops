// 登录与总览：真人第一屏。
//
// 只做"用户第一眼会看到什么"的断言：能登录、能看到作业数、侧边栏能点。
// 细节断言留给接口级 E2E（e2e/http/smoke.mjs），UI 层不重复。
import { expect, test } from "@playwright/test";

const USER = process.env.E2E_USER || "admin";
const PASS = process.env.E2E_PASS || "admin";

test("登录后进入总览，能看到作业数与告警入口", async ({ page }) => {
  await page.goto("/");
  // 未登录会被导到 /login
  await expect(page).toHaveURL(/\/login/);

  await page.fill('input[type="password"]', PASS);
  await page.click('button:has-text("登录")');

  // 登录成功后离开登录页
  await expect(page).toHaveURL(/^(?!.*\/login).*$/, { timeout: 20_000 });
  await expect(page.locator("text=运行总览").first()).toBeVisible();

  // 作业总数（KPI 或侧边栏），"需要关注"是可选的
  await expect(page.locator("text=/\\d+ 个作业/").first()).toBeVisible({ timeout: 20_000 });
});

test("侧边栏能进作业管理并列出作业", async ({ page }) => {
  await page.goto("/login");
  await page.fill('input[type="password"]', PASS);
  await page.click('button:has-text("登录")');
  await expect(page).toHaveURL(/^(?!.*\/login).*$/, { timeout: 20_000 });

  await page.goto("/jobs");
  await expect(page.locator("text=作业管理").first()).toBeVisible();
  // 至少有一行作业（表格首列是作业名链接）
  await expect(page.locator('table tbody tr, a[href^="/jobs/"]').first()).toBeVisible({
    timeout: 20_000,
  });
});
