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

  // 登录页不预填账号（安全审计要求），用户名必须显式填
  await page.fill('input[autocomplete="username"]', USER);
  await page.fill('input[type="password"]', PASS);
  await page.click('button:has-text("登录")');

  // 登录成功后离开登录页
  await expect(page).toHaveURL(/^(?!.*\/login).*$/, { timeout: 20_000 });
  await expect(page.locator("text=运行总览").first()).toBeVisible();

  // 作业总数：**只有连了集群才有**。CI 用 E2E_NO_CLUSTER=1 起平台（无集群、0 作业），
  // 以前这条断言会把"没有集群"判成"UI 坏了"，整条流水线红。
  if (process.env.E2E_NO_CLUSTER !== "1") {
    await expect(page.locator("text=/\\d+ 个作业/").first()).toBeVisible({ timeout: 20_000 });
  }
});

test("侧边栏能进作业管理并列出作业", async ({ page }) => {
  await page.goto("/login");
  // 登录页不预填账号（安全审计要求），用户名必须显式填
  await page.fill('input[autocomplete="username"]', USER);
  await page.fill('input[type="password"]', PASS);
  await page.click('button:has-text("登录")');
  await expect(page).toHaveURL(/^(?!.*\/login).*$/, { timeout: 20_000 });

  await page.goto("/jobs");
  await expect(page.locator("text=作业管理").first()).toBeVisible();
  // 至少有一行作业（无集群时跳过：0 行是正确状态，不是故障）
  if (process.env.E2E_NO_CLUSTER !== "1") {
    await expect(page.locator('table tbody tr, a[href^="/jobs/"]').first()).toBeVisible({
      timeout: 20_000,
    });
  }
});
