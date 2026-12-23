"""编译规模、热点排名与报告行数分配。"""

import re
from collections import defaultdict
from dataclasses import dataclass

from .graph import Includes
from .impact import Impact
from .rules import HEADERS, UNITS


def directory_report(graph: Includes, directory: str) -> None:
    prefix = "" if directory == "." else directory.rstrip("/") + "/"
    groups = defaultdict(set)
    for path in graph.code:
        if path.startswith(prefix):
            child, sep, _ = path[len(prefix):].partition("/")
            groups[child if sep else "."].add(path)
    assert groups, directory
    incoming = defaultdict(set)
    for source, targets in graph.direct.items():
        for target in targets:
            incoming[target].add(source)
    print(f"[{directory}] 对外头 = 子树外直接引用; 重编 = 任一头变化时受影响 TU 的并集")
    for name, files in sorted(groups.items()):
        headers = {r for r in files if r.endswith(HEADERS)}
        public = {r for r in headers if incoming[r] - files}
        affected = set().union(*(graph.users[r] for r in headers))
        print(f"{name}: {len(files - headers)} TU · {len(headers)} 头 · 对外 {len(public)} · 重编 {len(affected)} TU (外部 {len(affected - files)})")
        print("  接口:", " ".join(
            sorted(r[len(prefix):] for r in public)) or "-")
        # 按源文件去重, 传递量包含直接引用; 头文件子树即使没有独立 TU 也参与。
        direct = {r: graph.direct[r] for r in files}
        closure = {r: graph.reach(r) for r in files}
        for other, targets in sorted(groups.items()):
            if other == name:
                continue
            readers = sum(not deps.isdisjoint(targets)
                          for deps in closure.values())
            if readers:
                count = sum(not deps.isdisjoint(targets)
                            for deps in direct.values())
                print(f"  → {other}: 直接 {count} · 含传递 {readers} 文件")


@dataclass
class Ranking:
    title: str
    minimum: int
    total: int
    rows: list[tuple[int, str, str]]


def summary(graph: Includes, impact: Impact) -> list[str]:
    sizes = sorted(len(ds) - 1 for ds in graph.deps.values())
    n = len(sizes)
    assert n
    headers = sum(r.endswith(HEADERS) for r in graph.code)
    scale = (
        f"[编译] 全源码 {n} TU · {headers} 头 · 递归依赖 (含生成表) "
        f"平均 {sum(sizes) / n:.1f} 头 · P90 {sizes[(9 * n - 1) // 10]} 头"
    )
    count = len(set().union(*impact.affected.values()))
    changed = impact.affected.keys() - graph.generated.keys()
    n_units = sum(r.endswith(UNITS) for r in changed)
    maybe = f" · 生成表另可能影响 {impact.extra} TU" if impact.extra else ""
    change = (
        f"[改动] 相对 HEAD {n_units} TU · {len(changed) - n_units} 头"
        f" · 预计重编 {count}/{n} TU ({count / n:.1%}){maybe}"
        f" · TU-头关系 +{impact.added} -{impact.removed} (净 {impact.added - impact.removed:+d})"
    )
    return [scale, change]


# ---- 全仓专项排名: 函数按格式化后的源码近似识别, 不判违例 ----
MAX_LINES = 1000
MIN_BODY = 5
PREPROCESSOR = re.compile(r"^[ \t]*#(?:[^\n]*\\\n)*[^\n]*", re.M)
FUNCTION = re.compile(r"(?P<name>[\w:~]+)\s*\(")
NOT_FUNCTION = re.compile(
    r"[A-Z_][A-Z_0-9]*|if|for|while|switch|catch|alignas|decltype|static_assert")
FIXED = re.compile(
    r"\b(?:template|constexpr|consteval|__device__|__global__|HOST_DEV)\b")


def functions(code: str):
    # 按括号层级跳过函数内部的控制块与 lambda, 模板类的成员继承模板标志。
    code = PREPROCESSOR.sub(lambda m: "\n" * m[0].count("\n"), code)
    stack, start, line = [], 0, 1
    for token in re.finditer(r"[{};]", code):
        part = code[start: token.start()]
        start = token.end()
        line += part.count("\n")
        if token[0] == ";":
            continue
        if token[0] == "}":
            if stack:
                _, _, fn = stack.pop()
                if fn:
                    name, first, movable = fn
                    yield line - first + 1, first, name, movable
            continue
        nested, fixed, _ = stack[-1] if stack else (False, False, None)
        fn = None
        if not nested:
            head = re.sub(r"^\s*(?:public|private|protected):",
                          "", part).strip()
            fixed = fixed or bool(FIXED.search(head))
            m = FUNCTION.search(head)
            if (
                m and ")" in head
                and not NOT_FUNCTION.fullmatch(m["name"])
                and not re.search(r"[=\[]", head[: m.start()])
            ):
                fn = (m["name"], line - head.count("\n"), not fixed)
        stack.append((nested or fn is not None, fixed, fn))


def rankings(graph: Includes, impact: Impact) -> list[Ranking]:
    sections = []

    def ranking(title, minimum, rows):
        rows = sorted(rows, key=lambda row: (-row[0], row[1]))
        hot = [row for row in rows if row[0] >= minimum]
        sections.append(Ranking(title, minimum, len(rows), hot))

    loc = {
        r: sum(bool(s.strip()) for s in t.splitlines())
        for r, t in graph.code.items()
    }
    ranking("改动 · 影响 TU", 0, ((len(us), r, "")
            for r, us in impact.affected.items()))
    ranking(
        "重编范围 · TU",
        (len(graph.units) + 9) // 10,
        (
            (len(us), r, f"{len(us) / len(graph.units):.1%}")
            for r, us in graph.users.items()
            if r not in graph.deps
        ),
    )
    spread, longest = [], []
    for r, code in graph.code.items():
        defs = sorted(functions(code), reverse=True)
        if defs:
            size, line, name, _ = defs[0]
            longest.append((size, f"{r}:{line}", name))
        if not r.endswith(".hpp"):
            continue
        candidates = [
            (size, line, name)
            for size, line, name, movable in defs
            if movable and size >= MIN_BODY
        ]
        lines, count = sum(
            size for size, _, _ in candidates), len(graph.users[r])
        if lines and count:
            size, line, name = candidates[0]
            info = f"{lines} 行 × {count} TU · {len(candidates)} 个候选, 最长 :{line} {name} ({size} 行)"
            spread.append((lines * count, r, info))
    ranking(f"实现扩散 · 候选函数 (≥{MIN_BODY} 行) × TU, 估算", 1000, spread)

    # 删一条边后从每个受影响的 TU 重新求可达集, 其余路径仍能到达的不计收益。
    def savings():
        for a in graph.code:
            for b in graph.direct[a]:
                lost = sum(
                    len(graph.deps[u]) - len(graph.reach(u, (a, b)))
                    for u in graph.users[a]
                )
                if lost:
                    yield lost, f"{a} → {b}", ""

    ranking("依赖放大 · 单独移除该边可减少的 TU-头关系", 100, savings())
    ranking(
        "传递重量 · TU 与递归头的有效行, 生成表只计头数",
        10000,
        (
            (sum(loc.get(r, 0)
             for r in graph.deps[u]), u, f"{len(graph.deps[u]) - 1} 头")
            for u in graph.units
        ),
    )
    ranking("文件规模 · 有效行", 400, ((size, r, "") for r, size in loc.items()))
    ranking("最长函数 · 每文件最长跨度, 估算", 100, longest)
    return sections


def report(graph: Includes, impact: Impact, bad: list[str]) -> None:
    sections = rankings(graph, impact)
    totals = summary(graph, impact)
    # 留出标题、空行和汇总。先排违例, 各榜均分, 短榜余量让给长榜。
    lines = ["[专项] 全仓 · 条件分支与后端取并集, 不计三方头"]
    room = MAX_LINES - len(lines) - 2 * len(sections) - len(totals) - 2
    violations = bad[:room]
    room -= len(violations)
    counts = [len(section.rows) for section in sections]
    order = sorted(range(len(counts)), key=counts.__getitem__)
    for used, i in enumerate(order):
        counts[i] = min(counts[i], room // (len(order) - used))
        room -= counts[i]

    for section, count in zip(sections, counts):
        threshold = f" · ≥{section.minimum}" if section.minimum else ""
        lines.extend(
            ["", f"[{section.title}{threshold}] 展示 {count} · 命中 {len(section.rows)} · 共 {section.total}"])
        for value, path, info in section.rows[:count]:
            lines.append(f"  {value:>8}  {path}  {info}".rstrip())
    lines.extend(["", *totals, *violations])
    omitted = len(bad) - len(violations)
    lines.append(f"{len(bad)} 处违例" +
                 (f" (另有 {omitted} 处未展示)" if omitted else ""))
    assert len(lines) <= MAX_LINES
    print("\n".join(lines))
