import { describe, expect, it } from "vitest";
import { compareValues, isEmptyValue, parseDurationSecs, parseQuantity, sortRows } from "../sort";

describe("sort helpers", () => {
  it("NaN 与空串都算没有值（NaN 毒化排序的根因）", () => {
    expect(isEmptyValue(NaN)).toBe(true);
    expect(isEmptyValue(Infinity)).toBe(true);
    expect(isEmptyValue(undefined)).toBe(true);
    expect(isEmptyValue(null)).toBe(true);
    expect(isEmptyValue("  ")).toBe(true);
    expect(isEmptyValue(0)).toBe(false);
    expect(isEmptyValue(false)).toBe(false);
    expect(isEmptyValue("0")).toBe(false);
  });

  it("数字按数值比，不受 NaN 影响", () => {
    expect(compareValues(2, 10, 1)).toBeLessThan(0);
    expect(compareValues(2, 10, -1)).toBeGreaterThan(0);
    expect(compareValues(NaN, 10, 1)).toBeGreaterThan(0); // 空值沉底
    expect(compareValues(10, NaN, -1)).toBeLessThan(0); // 降序空值同样沉底
  });

  it("空值永远排最后（升序/降序都一样）", () => {
    const rows = [
      { n: "a", v: 5 },
      { n: "b", v: NaN },
      { n: "c", v: 1 },
      { n: "d", v: null },
    ];
    const desc = sortRows(rows, (r) => r.v as number, -1).map((r) => r.n);
    expect(desc.slice(0, 2)).toEqual(["a", "c"]);
    expect(desc.slice(2).sort()).toEqual(["b", "d"]);
    const asc = sortRows(rows, (r) => r.v as number, 1).map((r) => r.n);
    expect(asc.slice(0, 2)).toEqual(["c", "a"]);
  });

  it("相同值保持原始顺序（稳定）", () => {
    const rows = [
      { n: "a", v: 1 },
      { n: "b", v: 1 },
      { n: "c", v: 1 },
    ];
    expect(sortRows(rows, (r) => r.v, -1).map((r) => r.n)).toEqual(["a", "b", "c"]);
  });

  it("数量格式串还原成数字（量级后缀）", () => {
    expect(parseQuantity("1.0K")).toBe(1000);
    expect(parseQuantity("312")).toBe(312);
    expect(parseQuantity("2M")).toBe(2_000_000);
    expect(parseQuantity("—")).toBeNull();
    expect(parseQuantity("v1_19")).toBeNull();
  });

  it("时长格式串还原成秒（m 是分钟，不是兆）", () => {
    expect(parseDurationSecs("30m")).toBe(1800);
    expect(parseDurationSecs("1.5h")).toBe(5400);
    expect(parseDurationSecs("2d")).toBe(172800);
    expect(parseDurationSecs("45s")).toBe(45);
    expect(parseDurationSecs("未设置")).toBeNull();
    // 与 parseQuantity 的语义必须分开
    expect(parseQuantity("30m")).toBe(30_000_000);
  });

  it("运行时长按真实时间比，而不是按字符串", () => {
    const a = parseDurationSecs("1.9d")!;
    const b = parseDurationSecs("2.0h")!;
    expect(compareValues(a, b, 1)).toBeGreaterThan(0);
    expect(compareValues(b, a, -1)).toBeGreaterThan(0);
    // 这条是字符串排序会错的典型：1h < 59m
    expect(compareValues(parseDurationSecs("1h"), parseDurationSecs("59m"), 1)).toBeGreaterThan(0);
  });

  it("字符串按 numeric 本地化比较（v1_9 < v1_19）", () => {
    expect(compareValues("v1_9", "v1_19", 1)).toBeLessThan(0);
    expect(compareValues("RUNNING", "SUSPENDED", 1)).toBeLessThan(0);
  });

  it("全序性质：任意两值比较不会返回 NaN", () => {
    const values = [1, 0, NaN, null, undefined, "", "1.0K", "312", "—", true, false];
    for (const x of values) {
      for (const y of values) {
        const c = compareValues(x as never, y as never, 1);
        expect(Number.isNaN(c)).toBe(false);
        // 反对称
        const d = compareValues(y as never, x as never, 1);
        if (c !== 0) expect(Math.sign(c)).toBe(-Math.sign(d));
      }
    }
  });
});
