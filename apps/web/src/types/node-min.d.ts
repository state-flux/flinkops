/**
 * Node API 的**最小**环境声明。
 *
 * 为什么需要：`i18n.test.ts` 要读源码文件做全量 key 扫描，用到 `node:fs` / `node:path` /
 * `process.cwd()`，但仓库没有（也不该为跑一个测试而）引入 `@types/node`——
 * 离线环境装不了，CI 里还会把 Node 的全局类型混进浏览器代码的类型空间。
 *
 * 之前这里用的是 `// @ts-nocheck`，它能让 tsc 过，但 ESLint 的
 * `@typescript-eslint/ban-ts-comment` 会直接报错（CI 就是这么红的）。
 * 只声明真正用到的那几个函数，类型检查与 lint 都能过，也不影响运行时（vitest 用 esbuild）。
 */

declare module "node:fs" {
  export function readdirSync(path: string): string[];
  export function readFileSync(path: string, encoding: "utf8"): string;
  export function statSync(path: string): { isDirectory(): boolean };
}

declare module "node:path" {
  export function join(...parts: string[]): string;
}

declare const process: { cwd(): string };
