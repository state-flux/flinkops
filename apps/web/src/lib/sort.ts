/**
 * 表格排序的比较器：**必须构成全序**，否则 V8 的排序结果是任意的。
 *
 * 踩过的坑（作业列表"吞吐"列）：
 * - 行里放的是 `NaN`（指标没采到），而 `typeof NaN === "number"`，
 *   于是比较器算出 `NaN` 返回给 sort → 排序结果变成任意顺序（看起来像"排序坏了"）；
 * - 显示值是格式化字符串（`392.8d`、`1.0K`），按字符串排会得到
 *   `1.9d < 2.0h` 这种**错**的结论（1.9 天 > 2 小时）。
 *
 * 规则：
 * 1. 空值（null / undefined / "" / NaN）**永远排最后**，不受升/降序影响
 *    —— 让"—"顶到降序第一位没有任何信息价值；
 * 2. 数字按数值比，布尔按 false<true，字符串按 `numeric:true` 的本地化比较；
 * 3. 原始下标做最后的 tie-break，保证**稳定**（同值行不会在不同渲染间乱跳）。
 */

export type Sortable = string | number | boolean | null | undefined;

/** 是否算"没有值"（注意 NaN 必须算没有值）。 */
export function isEmptyValue(v: Sortable): boolean {
  if (v === null || v === undefined) return true;
  if (typeof v === "number") return Number.isNaN(v) || !Number.isFinite(v);
  if (typeof v === "string") return v.trim() === "";
  return false;
}

/**
 * 把"显示用的**数量**格式串"还原成数字（`1.0K` → 1000、`312` → 312）。
 *
 * 只处理量级后缀（k/m/g）；时间请用 {@link parseDurationSecs}，
 * 因为 `30m` 在时间语境里是"30 分钟"，在数量语境里是"30 兆"——两者不能混。
 */
export function parseQuantity(text: string): number | null {
  const t = text.trim();
  if (!t) return null;
  const m = /^(-?\d+(?:\.\d+)?)\s*([a-zA-Z%]*)$/.exec(t);
  if (!m) return null;
  const num = m[1];
  const unit = (m[2] ?? "").toLowerCase();
  if (num === undefined) return null;
  const n = Number(num);
  if (!Number.isFinite(n)) return null;
  const mult: Record<string, number> = {
    "": 1,
    k: 1_000,
    m: 1_000_000,
    g: 1_000_000_000,
  };
  const k = mult[unit];
  return k === undefined ? null : n * k;
}

/**
 * 把"显示用的**时长**格式串"还原成秒（`30m` → 1800、`1.5h` → 5400、`2d` → 172800）。
 *
 * 表里的 `runtime` / `ttl` 都是这种格式；按字符串排会得出
 * `1.9d < 2.0h`（对）但 `1.0h < 59m`（错）。
 */
export function parseDurationSecs(text: string): number | null {
  const t = text.trim();
  if (!t) return null;
  const m = /^(-?\d+(?:\.\d+)?)\s*([smhd]?)$/i.exec(t);
  if (!m) return null;
  const num = m[1];
  if (num === undefined) return null;
  const n = Number(num);
  if (!Number.isFinite(n)) return null;
  const unit = (m[2] ?? "s").toLowerCase();
  const mult: Record<string, number> = { s: 1, m: 60, h: 3_600, d: 86_400 };
  const k = mult[unit];
  return k === undefined ? null : n * k;
}

/**
 * 比较两个值，返回 <0 / 0 / >0（已考虑方向）。
 *
 * @param x 左值
 * @param y 右值
 * @param dir 1 = 升序，-1 = 降序
 */
export function compareValues(x: Sortable, y: Sortable, dir: 1 | -1): number {
  const xe = isEmptyValue(x);
  const ye = isEmptyValue(y);
  // 空值永远沉底（不受方向影响）
  if (xe && ye) return 0;
  if (xe) return 1;
  if (ye) return -1;

  if (typeof x === "number" && typeof y === "number") return (x - y) * dir;
  if (typeof x === "boolean" && typeof y === "boolean") {
    return (Number(x) - Number(y)) * dir;
  }
  const xs = String(x);
  const ys = String(y);
  return xs.localeCompare(ys, "zh-CN", { numeric: true, sensitivity: "base" }) * dir;
}

/**
 * 给一批行排序（稳定 + 空值沉底）。
 *
 * `get` 取排序用的**原始值**（不是显示文本）；取不到就返回 null。
 */
export function sortRows<T>(
  rows: readonly T[],
  get: (row: T) => Sortable,
  dir: 1 | -1,
): T[] {
  return rows
    .map((row, i) => ({ row, i, v: get(row) }))
    .sort((a, b) => {
      const c = compareValues(a.v, b.v, dir);
      if (c !== 0) return c;
      // 稳定：同值保持原始顺序
      return a.i - b.i;
    })
    .map((e) => e.row);
}
