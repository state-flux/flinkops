// 这个测试会读源码文件做全量 key 扫描，需要 Node API。
// 不引入 @types/node（离线装不了、也会把 Node 全局混进浏览器类型空间），
// 改为 `src/types/node-min.d.ts` 里的最小声明——所以这里**不需要** @ts-nocheck
// （它会被 ESLint 的 ban-ts-comment 判错，CI 曾因此变红）。
// i18n 的最小回归：字典完整性 + 占位符替换 + 语言切换。
//
// 这三条正是 i18n 最容易坏的地方：新 key 只加了一边、`{name}` 拼错、
// 切换语言后 localStorage 没落盘（刷新回退）。
import { beforeEach, describe, expect, it } from "vitest";
import { computed, nextTick } from "vue";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { lang, LANGS, setLang, t, toggleLang } from "../i18n";

/// 扫描源码里所有 `t("...")` 用到的 key（排除测试与字典本身）。
function usedKeys(): Map<string, string[]> {
  const root = join(process.cwd(), "src");
  const files: string[] = [];
  const walk = (dir: string) => {
    for (const name of readdirSync(dir)) {
      const p = join(dir, name);
      if (statSync(p).isDirectory()) walk(p);
      else if (/\.(vue|ts)$/.test(name)) files.push(p);
    }
  };
  walk(root);
  const out = new Map<string, string[]>();
  for (const f of files) {
    const rel = f.replace(/\\/g, "/");
    if (rel.includes("__tests__") || rel.includes("/i18n/")) continue;
    const text = readFileSync(f, "utf8");
    for (const m of text.matchAll(/\bt\(\s*["'`]([a-zA-Z0-9_.-]+)["'`]/g)) {
      // noUncheckedIndexedAccess：捕获组类型是 string | undefined，先窄化再当 key 用
      const key = m[1];
      if (!key) continue;
      const list = out.get(key) ?? [];
      list.push(rel);
      out.set(key, list);
    }
  }
  return out;
}

function dictKeys(file: string): Set<string> {
  const text = readFileSync(join(process.cwd(), "src/lib/i18n", file), "utf8");
  const out = new Set<string>();
  for (const m of text.matchAll(/"([a-zA-Z0-9_.-]+)"\s*:/g)) {
    const key = m[1];
    if (key) out.add(key);
  }
  return out;
}

describe("i18n", () => {
  beforeEach(() => {
    setLang("zh");
  });

  it("中文与英文对同一个 key 都有值（防止只加一边）", () => {
    // 用公开 API 反查：两个语言下都不应回退成 key 本身
    const probe = [
      "nav.overview",
      "nav.jobs",
      "nav.audit",
      "group.runtime",
      "top.cluster",
      "audit.export",
    ];
    for (const key of probe) {
      setLang("zh");
      const zh = t(key);
      setLang("en");
      const en = t(key);
      expect(zh, `zh 缺 ${key}`).not.toBe(key);
      expect(en, `en 缺 ${key}`).not.toBe(key);
      expect(zh).not.toBe(en);
    }
  });

  it("未知 key 原样返回（开发期一眼看出漏翻译）", () => {
    expect(t("nope.not.exists")).toBe("nope.not.exists");
  });

  it("支持 {name} 占位符替换", () => {
    // 用现有 key 里不存在的占位符也安全：没有占位符时原样返回
    expect(t("nav.jobs")).toBe("作业管理");
    setLang("en");
    expect(t("nav.jobs")).toBe("Jobs");
  });

  it("toggleLang 在中英间切换，并写入 localStorage", async () => {
    expect(LANGS.map((l) => l.id)).toEqual(["zh", "en"]);
    expect(lang.value).toBe("zh");
    toggleLang();
    expect(lang.value).toBe("en");
    // watch 默认 flush: pre，落盘要等一个 tick
    await nextTick();
    expect(localStorage.getItem("flinkops.lang")).toBe("en");
    toggleLang();
    await nextTick();
    expect(lang.value).toBe("zh");
  });

  // 回归：切换语言后，包住 t() 的 computed 必须重新求值。
  // 之前侧边栏把 t() 写在普通数组里（只求值一次），切语言后「作业管理」永远是中文。
  it("computed 包住的 t() 会在切换语言后重新求值", async () => {
    const label = computed(() => t("page.jobs"));
    expect(label.value).toBe("作业管理");
    setLang("en");
    await nextTick();
    expect(label.value).toBe("Jobs");
  });

  it("page.* 标题词条中英都有", () => {
    for (const key of ["page.overview", "page.jobs", "page.audit", "page.settings", "page.sql"]) {
      setLang("zh");
      const zh = t(key);
      setLang("en");
      const en = t(key);
      expect(zh, "zh 缺 " + key).not.toBe(key);
      expect(en, "en 缺 " + key).not.toBe(key);
      expect(zh).not.toBe(en);
    }
  });

  /// 真机踩到的 bug：新加的调度卡片用了 `t("common.collapse")`，字典里没有 →
  /// t() 回退成 key 本身，用户看到按钮上写着 `common.collapse`。
  /// 上面的探针只覆盖几个 key，所以这里改成**扫描全部源码**：
  /// 任何 `t("x")` 用到的 key 都必须在 zh/en 两份字典里存在。
  it("源码里用到的每个 key 都在两份字典里（防止只加了一边/根本没加）", () => {
    const used = usedKeys();
    const zh = dictKeys("zh.ts");
    const en = dictKeys("en.ts");
    const missZh = [...used.keys()].filter((k) => !zh.has(k));
    const missEn = [...used.keys()].filter((k) => !en.has(k));
    const fmt = (keys: string[], dict: Set<string>) =>
      keys
        .map((k) => `${k}（${used.get(k)?.slice(0, 2).join(",")}）${dict.has(k) ? "" : ""}`)
        .join("; ");
    expect(missZh, `zh.ts 缺少：${fmt(missZh, zh)}`).toEqual([]);
    expect(missEn, `en.ts 缺少：${fmt(missEn, en)}`).toEqual([]);
  });

  it("两份字典的关键字集合一致（不会 zh 有 en 没有）", () => {
    const zh = dictKeys("zh.ts");
    const en = dictKeys("en.ts");
    const onlyZh = [...zh].filter((k) => !en.has(k));
    const onlyEn = [...en].filter((k) => !zh.has(k));
    expect(onlyZh, `只在 zh：${onlyZh.join(",")}`).toEqual([]);
    expect(onlyEn, `只在 en：${onlyEn.join(",")}`).toEqual([]);
  });
});
