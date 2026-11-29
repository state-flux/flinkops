/**
 * 指标值的"按语义"格式化。
 *
 * 为什么需要：Flink REST 的指标是**同一个 map 里混着不同量纲**的裸数字：
 *
 * | 指标 | 单位 | 旧显示（一律按个数并加 K） |
 * |---|---|---|
 * | `uptime` | 毫秒 | `213444.2K`（把 2.5 天说成 21 万 K，实测 bug） |
 * | `lastCheckpointDuration` | 毫秒 | `37`（看着像"37 次"） |
 * | `lastCheckpointSize` | 字节 | `3600`（看着像"3600 条记录"） |
 * | `numRecordsInPerSecond` | 条/秒 | `4726` → `4.7K`（这个是对的） |
 *
 * 所以按**键名**判断量纲，而不是把一切都当计数。
 */

/** 毫秒 → 人类可读时长（`2天 11小时` / `59h24m` / `900ms`）。 */
export function fmtDurationMs(v: unknown): string {
  const n = Number(v);
  if (v == null || !Number.isFinite(n) || n < 0) return "—";
  if (n < 1000) return `${Math.round(n)}ms`;
  const totalSec = Math.round(n / 1000);
  const d = Math.floor(totalSec / 86_400);
  const h = Math.floor((totalSec % 86_400) / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  if (d > 0) return `${d}天 ${h}小时`;
  if (h > 0) return `${h}h${String(m).padStart(2, "0")}m`;
  if (m > 0) return `${m}m${String(s).padStart(2, "0")}s`;
  return `${s}s`;
}

/** 字节 → `1.2 KB` / `3.6 MB`（1024 进制，和 Flink 的 checkpoint 大小口径一致）。 */
export function fmtBytes(v: unknown): string {
  const n = Number(v);
  if (v == null || !Number.isFinite(n) || n < 0) return "—";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let x = n;
  let i = 0;
  while (x >= 1024 && i < units.length - 1) {
    x /= 1024;
    i += 1;
  }
  return i === 0 ? `${Math.round(x)} B` : `${x.toFixed(1)} ${units[i]}`;
}

/** 计数/速率 → `4.7K` / `1.2M`（原 JobDetail 的行为，保留）。 */
export function fmtCount(v: unknown): string {
  const n = Number(v);
  if (v == null || !Number.isFinite(n)) return "—";
  const abs = Math.abs(n);
  if (abs >= 1_000_000_000) return `${(n / 1_000_000_000).toFixed(1)}G`;
  if (abs >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
  if (abs >= 1000) return `${(n / 1000).toFixed(1)}K`;
  return String(Math.round(n));
}

/**
 * 按指标名挑格式化方式。
 *
 * `formatTimestamp` 由调用方注入（本模块不碰时区/i18n），
 * 传了就用于 `*Timestamp` 这类 epoch 毫秒值。
 */
export function fmtMetric(
  key: string,
  v: unknown,
  formatTimestamp?: (ms: number) => string,
): string {
  const n = Number(v);
  if (v == null || !Number.isFinite(n)) return "—";
  if (/Timestamp$/i.test(key) && formatTimestamp) return formatTimestamp(n);
  if (/uptime|Duration(rise)?$/i.test(key)) return fmtDurationMs(n);
  if (/Size$/i.test(key)) return fmtBytes(n);
  return fmtCount(n);
}
