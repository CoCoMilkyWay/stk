"""cpp/ 分层检查: 模块之间只许往下 include; 只有界面 (kit / <体系>/gui) 碰 imgui; 只有服务与界面读进程态 (state/SharedData.hpp)

模块 = include/ (或 src/) 下的首段目录, 其下 app / gui 另成模块 (<体系>/app / <体系>/gui); 序 = ORDER, 前者在下
违例逐条打印, 有违例即非零退出
"""

import re
import sys
from pathlib import Path

CPP = Path(__file__).resolve().parents[2] / "cpp"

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
    "compute/app",
    "beta/app",
    "features/app",
    "market/app",
    "live/app",
    "alpha/app",
    "agent/app",
    "kit",
    "settings/gui",
    "data/gui",
    "compute/gui",
    "beta/gui",
    "features/gui",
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


def main() -> int:
    bad = []
    for root in ("include", "src"):
        for path in sorted((CPP / root).rglob("*")):
            if (
                path.suffix not in (".hpp", ".cpp", ".cuh", ".cu")
                or "win32" in path.parts
            ):
                continue
            rel = path.relative_to(CPP / root).as_posix()
            me = module(rel)
            if me is None:
                continue
            text = path.read_text(encoding="utf-8", errors="replace")
            if IMGUI.search(text) and not ui(me):
                bad.append(f"{root}/{rel}: imgui 出了界面")
            for inc in INCLUDE.findall(text):
                it = module(inc)
                if it is None or it == me:
                    continue
                if inc == "state/SharedData.hpp" and RANK[me] < RANK["state"]:
                    bad.append(f"{root}/{rel}: 引擎读进程态 {inc}")
                elif RANK[it] > RANK[me]:
                    bad.append(f"{root}/{rel}: {me} → {it} ({inc})")
    print("\n".join(bad))
    print(f"{len(bad)} 处违例")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
