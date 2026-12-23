"""C++ 分层检查与编译统计: python py/cpp/layers.py。仅架构违例导致非零退出。"""

import argparse
import sys

from arch.checks import violations
from arch.graph import Includes
from arch.impact import changes
from arch.layout import code_files, rel
from arch.report import directory_report, report
from arch.rules import GENERATED, TEMPLATES


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tree", nargs="?", const=".",
                        help="按 cpp/src 相对目录展开子树依赖")
    args = parser.parse_args()
    texts = {rel(path): path.read_text(encoding="utf-8")
             for path in code_files()}
    templates = {name: (TEMPLATES / f"{name}.in").read_text()
                 for name in GENERATED}
    graph = Includes(texts, templates)
    bad = violations(texts, graph)
    if args.tree:
        directory_report(graph, args.tree)
        print(*bad, f"{len(bad)} 处违例", sep="\n")
    else:
        report(graph, changes(texts, templates, graph), bad)
    return int(bool(bad))


if __name__ == "__main__":
    sys.exit(main())
