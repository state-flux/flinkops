// 排序回归：这一页曾经"吞吐降序"排成任意顺序。
//
// 根因不是 UI，而是数据：行里放的是 `NaN`（指标没采到），而 `typeof NaN === "number"`，
// 比较器算出的 `NaN` 被 sort 当成"相等/无序"，于是整列顺序变成随机的。
// 现在：NaN/null 一律沉底，其余按数值比，且稳定。
import { expect, test } from "@playwright/test";

const USER = process.env.E2E_USER || "admin";
const PASS = process.env.E2E_PASS || "admin";

const parseThr = (s: string): number | null => {
  const t = s.trim();
  if (t === "—" || t === "") return null;
  const m = /^([\d.]+)\s*([KMGT]?)$/.exec(t);
  if (!m) return null;
  const mult: Record<string, number> = { "": 1, K: 1e3, M: 1e6, G: 1e9, T: 1e12 };
  return Number(m[1]) * (mult[m[2] ?? ""] ?? 1);
};

const parseDur = (s: string): number | null => {
  const m = /^([\d.]+)([mhd])$/.exec(s.trim());
  if (!m) return null;
  return Number(m[1]) * ({ m: 60, h: 3600, d: 86400 } as Record<string, number>)[m[2] ?? "s"];
};

test.beforeEach(async ({ page }) => {
  await page.goto("/login");
  // 登录页不预填账号（安全审计要求），用户名必须显式填
  await page.fill('input[autocomplete="username"]', USER);
  await page.fill('input[type="password"]', PASS);
  await page.click('button:has-text("登录")');
  await expect(page).toHaveURL(/^(?!.*\/login).*$/, { timeout: 20_000 });
});

async function columnText(page: import("@playwright/test").Page, index: number) {
  const rows = await page.locator("table tbody tr").all();
  const out: string[] = [];
  for (const r of rows) {
    const cells = await r.locator("td").allInnerTexts();
    out.push((cells[index] ?? "").trim());
  }
  return out;
}

test("吞吐降序必须单调不增，且'—'沉底", async ({ page }) => {
  await page.goto("/jobs?sort=thr&dir=desc");
  await expect(page.locator("table tbody tr").first()).toBeVisible({ timeout: 20_000 });
  const col = await columnText(page, 4);
  const nums = col.map(parseThr);
  const firstNull = nums.findIndex((v, i) => v === null && col[i] !== "0");

  // 有值的部分必须单调不增
  const valued = nums.filter((v): v is number => v !== null);
  for (let i = 1; i < valued.length; i += 1) {
    expect(valued[i], `第 ${i} 行 ${col[i]} 不该大于前一行`).toBeLessThanOrEqual(valued[i - 1]!);
  }
  // 一旦出现"没有值"，后面不能再有数字
  if (firstNull >= 0) {
    expect(nums.slice(firstNull).every((v) => v === null)).toBe(true);
  }
});

test("运行时长按真实时长排，而不是按字符串", async ({ page }) => {
  await page.goto("/jobs?sort=runtime&dir=desc");
  await expect(page.locator("table tbody tr").first()).toBeVisible({ timeout: 20_000 });
  const col = await columnText(page, 6);
  const secs = col.map(parseDur).filter((v): v is number => v !== null);
  for (let i = 1; i < secs.length; i += 1) {
    expect(secs[i]).toBeLessThanOrEqual(secs[i - 1]!);
  }
});

test("同一列连点两次会翻转方向", async ({ page }) => {
  await page.goto("/jobs");
  const header = page.locator('th:has-text("吞吐"), th:has-text("Throughput")').first();
  await header.click();
  await expect(page).toHaveURL(/dir=(asc|desc)/);
  const first = new URL(page.url()).searchParams.get("dir");
  await header.click();
  await expect(page).toHaveURL(new RegExp(`dir=${first === "asc" ? "desc" : "asc"}`));
});
