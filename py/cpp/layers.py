"""cpp/ 分层检查: 模块之间只许往下 include; 只有界面 (kit / <体系>/gui) 碰 imgui; 只有服务与界面读进程态 (state/SharedData.hpp);
目录内无环: 任一目录下的各子目录 (连同本目录直属文件 ".") 互相 include 成有向无环图, 树才能自上而下排成层

模块 = src/ 下的首段目录, 其下 app / gui 另成模块 (<体系>/app / <体系>/gui); 序 = ORDER, 前者在下
目录内的边 = 两文件的最近公共目录下各自所在的子目录; src/ 这一层归 ORDER 管, 不另查
  件组 x/ (一件多文件: 头 X.hpp 或页 TabX.hpp 在上一级, 件在 x/) 与其头同属一件, 并进 "."; 生成物 (*Generated.hpp) 不在树里, 不计
违例逐条打印, 有违例即非零退出
"""

import re
import sys
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "cpp" / "src"

# 分层序 (下 → 上): 底座 → 引擎 (体系依赖序) → 服务 (进程态在底) → 界面 (外壳在顶)
ORDER = [
    "base",
    "math",
    "rule",
    "factor",
    "disk",
    "data",
    "features",
    "live",
    "market",
    "alpha",
    "state",
    "shell/app",
    "data/app",
    "features/app",
    "beta/app",
    "market/app",
    "live/app",
    "alpha/app",
    "agent/app",
    "kit",
    "settings/gui",
    "data/gui",
    "features/gui",
    "beta/gui",
    "alpha/gui",
    "market/gui",
    "live/gui",
    "agent/gui",
    "tools/gui",
    "shell/gui",
]
RANK = {m: i for i, m in enumerate(ORDER)}
INCLUDE = re.compile(r'^\s*#\s*include\s+"([^"]+)"', re.M)
IMGUI = re.compile(r'^\s*#\s*include\s+[<"](imgui|implot)', re.M)


def module(rel: str) -> str | None:
    parts = rel.split("/")
    key = "/".join(parts[:2]) if len(parts) > 2 and parts[1] in ("app", "gui") else parts[0]
    return key if key in RANK else None


def ui(m: str) -> bool:
    return m == "kit" or m.endswith("/gui")


def camel(snake: str) -> str:
    return "".join(w.capitalize() for w in snake.split("_"))


# 目录 d 下的子目录 c 是件组 (头在 d: X.hpp / TabX.hpp) → 并进 "."
def unit(d: Path, c: str) -> str:
    return "." if (d / f"{camel(c)}.hpp").exists() or (d / f"Tab{camel(c)}.hpp").exists() else c


def cycles(edges: dict[str, dict[tuple[str, str], str]]) -> list[str]:
    bad = []
    for d, es in sorted(edges.items()):
        g: dict[str, set[str]] = {}
        for a, b in es:
            g.setdefault(a, set()).add(b)
        state: dict[str, int] = {}
        stack: list[str] = []

        def visit(v: str) -> None:
            state[v] = 1
            stack.append(v)
            for w in sorted(g.get(v, ())):
                if state.get(w) == 1:
                    loop = stack[stack.index(w):] + [w]
                    bad.append(f"{d}/: 子目录成环 {' → '.join(loop)} (" + "; ".join(es[(x, y)] for x, y in zip(loop, loop[1:])) + ")")
                elif w not in state:
                    visit(w)
            stack.pop()
            state[v] = 2

        for v in sorted(g):
            if v not in state:
                visit(v)
    return bad


def main() -> int:
    bad = []
    edges: dict[str, dict[tuple[str, str], str]] = {}
    for path in sorted(SRC.rglob("*")):
        if path.suffix not in (".hpp", ".cpp", ".cuh", ".cu") or "win32" in path.parts:
            continue
        rel = path.relative_to(SRC).as_posix()
        me = module(rel)
        if me is None:
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        if IMGUI.search(text) and not ui(me):
            bad.append(f"{rel}: imgui 出了界面")
        for inc in INCLUDE.findall(text):
            pa, pb = rel.split("/")[:-1], inc.split("/")[:-1]
            n = 0
            while n < min(len(pa), len(pb)) and pa[n] == pb[n]:
                n += 1
            if n and (SRC / inc).exists():
                d = SRC.joinpath(*pa[:n])
                ca = unit(d, pa[n]) if n < len(pa) else "."
                cb = unit(d, pb[n]) if n < len(pb) else "."
                if ca != cb:
                    edges.setdefault("/".join(pa[:n]), {}).setdefault((ca, cb), f"{rel} → {inc}")
            it = module(inc)
            if it is None or it == me:
                continue
            if inc == "state/SharedData.hpp" and RANK[me] < RANK["state"]:
                bad.append(f"{rel}: 引擎读进程态 {inc}")
            elif RANK[it] > RANK[me]:
                bad.append(f"{rel}: {me} → {it} ({inc})")
    bad += cycles(edges)
    print("\n".join(bad))
    print(f"{len(bad)} 处违例")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
