"""README 目录树与工作树双向核对。"""

import re
import subprocess
from pathlib import Path

from .layout import expand, seg_match
from .rules import ROOT

# README 目录树 (首个 stk/ 代码块) → 写了的文件 / 目录 / 叶目录 (相对仓库根, 可含 <…>)


def readme_tree() -> tuple[set[str], set[str], set[str]]:
    text = (ROOT / "README").read_text(encoding="utf-8")
    block = text[text.index("\nstk/\n") + 6:]
    block = block[: block.index("```")]
    rows = []
    for line in block.split("\n"):
        m = re.search(r"(├── |└── )", line)
        if m:
            name = line[m.end():].split("#")[0].strip()
            items = [
                e for part in name.split(" / ") for t in part.split() for e in expand(t)
            ]
            rows.append((m.start() // 4, items))
    files, dirs, leaves, stack = set(), set(), set(), [(-1, "")]
    for i, (depth, items) in enumerate(rows):
        while stack[-1][0] >= depth:
            stack.pop()
        parent = stack[-1][1]
        kids = i + 1 < len(rows) and rows[i + 1][0] > depth
        assert not kids or len(items) == 1, f"README: 一行多项不能有子项 {items}"
        for it in items:
            p = parent + it
            segs = p.rstrip("/").split("/")
            dirs.update("/".join(segs[:k]) for k in range(1, len(segs)))
            if it.endswith("/"):
                dirs.add(p.rstrip("/"))
                if not kids:
                    leaves.add(p.rstrip("/"))
            else:
                files.add(p)
        if kids:
            stack.append((depth, parent + items[0]))
    return files, dirs, leaves


def check_readme() -> list[str]:
    files, dirs, leaves = readme_tree()
    out = subprocess.run(
        [
            "git",
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
            "cpp/src",
            "py",
            "micro400",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    have = sorted(p for p in out.split("\0") if p and (ROOT / p).exists())
    have_dirs = sorted(
        {"/".join(p.split("/")[:k])
         for p in have for k in range(1, p.count("/") + 1)}
    )

    def covered(r): return any(
        seg_match(lf, "/".join(r.split("/")[:k]))
        for k in range(1, r.count("/") + 1)
        for lf in leaves
    )
    bad = []
    for d in have_dirs:
        if (
            d not in ("cpp",)
            and not covered(d)
            and not any(seg_match(x, d) for x in dirs)
        ):
            bad.append(f"[README] 目录没写: {d}/")
    for p in have:
        name = Path(p).name
        if (
            Path(p).suffix in (".hpp", ".cuh", ".py")
            and name != "__init__.py"
            and not covered(p)
        ):
            if not any(seg_match(x, p) for x in files):
                bad.append(f"[README] 没写: {p}")
    for e in sorted(files | dirs):
        if not e.startswith(("cpp/src", "py", "micro400")):
            continue
        hit = (
            any(seg_match(e, x) for x in have + have_dirs)
            if "<" in e
            else (ROOT / e).exists()
        )
        if not hit:
            bad.append(f"[README] 写了但不存在: {e}")
    return bad
