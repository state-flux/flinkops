#!/usr/bin/env python3
"""发布前组装校验：产物清单 + 权威校验和 + notes 覆盖度。

为什么要有这个脚本（而不是塞在 workflow 的 shell 里）：
`release` 作业原来的内联 shell 出过错、但日志里只看到"step failed"，原因全靠猜——
一次是硬编码要求 macOS 包（runner 拿不到 → 直接 exit 1），一次是 notes/sha256sum 管道。
脚本化之后：

- 清单只有一个事实来源 `.github/release-artifacts.json`（改矩阵只改那里）；
- 缺什么、多什么、notes 漏了哪个文件，都打印**具体文件名**；
- 本地可以拿"仿 CI 的文件集"跑一遍，不需要等流水线（`--dist <dir>`）。

用法：
    python scripts/release_assemble.py --dist dist
    python scripts/release_assemble.py --dist dist --require-macos
    python scripts/release_assemble.py --dist dist --version 0.2.0 --dry-run
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path


def load_spec(path: Path) -> dict:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def sha256_of(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dist", default="dist", help="产物目录")
    ap.add_argument("--spec", default=".github/release-artifacts.json")
    ap.add_argument("--notes", default=None, help="RELEASE_NOTES.md 路径（默认 <dist>/RELEASE_NOTES.md）")
    ap.add_argument("--version", default=None, help="用于把 spec 里的 {version} 占位符替换掉")
    ap.add_argument("--require-macos", action="store_true", help="macOS 产物也算必需")
    ap.add_argument("--dry-run", action="store_true", help="只检查，不写 SHA256SUMS.txt")
    args = ap.parse_args()

    dist = Path(args.dist)
    if not dist.is_dir():
        print(f"::error:: 产物目录不存在: {dist}")
        return 2

    spec = load_spec(Path(args.spec))
    files = sorted(p.name for p in dist.iterdir() if p.is_file())
    if not files:
        print("::error:: 产物目录是空的（artifact 没下载下来？）")
        return 2

    def pat(p: str) -> str:
        return p.replace("{version}", args.version) if args.version else p

    # 只在"真产物"里匹配：否则 xxx.deb 被删、只剩 .sha256 时会误判通过
    sidecars = tuple(spec.get("sidecarSuffixes", []))
    real_files = [f for f in files if not f.endswith(sidecars)]
    missing = [pat(p) for p in spec.get("required", []) if not any(pat(p) in f for f in real_files)]
    if args.require_macos:
        optional = [pat(p) for p in spec.get("optional", [])]
        missing += [p for p in optional if not any(p in f for f in real_files)]
        optional = []

    if missing:
        print("::error:: 缺少必需产物（dist 里找不到匹配）：")
        for m in missing:
            print(f"  - *{m}")
        print("\n实际产物：")
        for f in files:
            print(f"  {f}")
        return 1

    for p in spec.get("optional", []):
        p = pat(p)
        if any(p in f for f in files):
            print(f"ok: optional 产物 *{p}")
        else:
            print(f"::warning:: 本版没有 *{p}（runner 不可用或未构建）")

    # ---- notes 覆盖度：每个"真产物"都要在 notes 里出现（避免说明和包对不上）
    notes_path = Path(args.notes) if args.notes else dist / "RELEASE_NOTES.md"
    if notes_path.is_file():
        notes = notes_path.read_text(encoding="utf-8")
        # build-info.json 是元数据、notes 里本来就不列它（原 workflow 的覆盖度检查也跳过）
        skip_suffix = (
            tuple(spec.get("sidecarSuffixes", []))
            + tuple(spec.get("checksumExclude", []))
            + tuple(spec.get("coverageSkipSuffixes", []))
        )
        uncovered = [f for f in files if not f.endswith(skip_suffix) and f not in notes]
        if uncovered:
            print("::error:: 发行说明没覆盖这些产物：")
            for f in uncovered:
                print(f"  - {f}")
            return 1
        print(f"ok: notes 覆盖了全部 {len(files)} 个文件")
    else:
        print(f"::warning:: 没有找到 notes（{notes_path}），跳过覆盖度检查")

    # ---- 权威校验和（排除 notes 自身与旧校验和）
    exclude = set(spec.get("checksumExclude", []))
    targets = [f for f in files if f not in exclude and not f.endswith(".sha256")]
    lines = []
    for f in targets:
        digest = sha256_of(dist / f)
        lines.append(f"{digest}  {f}")
        print(f"sha256 {digest[:12]}…  {f}")

    if args.dry_run:
        print(f"\n(dry-run) 将写入 {len(lines)} 行到 {dist / 'SHA256SUMS.txt'}")
        return 0

    (dist / "SHA256SUMS.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"\nok: {dist / 'SHA256SUMS.txt'} 共 {len(lines)} 条")
    return 0


if __name__ == "__main__":
    sys.exit(main())
