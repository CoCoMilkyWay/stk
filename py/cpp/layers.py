"""C++ 分层检查与编译统计: python py/cpp/layers.py。仅架构违例导致非零退出。"""

import sys

from arch.checks import violations
from arch.graph import Includes
from arch.impact import changes
from arch.layout import code_files, rel
from arch.report import report
from arch.rules import GENERATED, TEMPLATES


def main() -> int:
    texts = {rel(path): path.read_text(encoding="utf-8") for path in code_files()}
    templates = {name: (TEMPLATES / f"{name}.in").read_text() for name in GENERATED}
    graph = Includes(texts, templates)
    bad = violations(texts, graph)
    report(graph, changes(texts, templates, graph), bad)
    return int(bool(bad))


if __name__ == "__main__":
    sys.exit(main())
