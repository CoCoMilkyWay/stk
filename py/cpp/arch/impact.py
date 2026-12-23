"""工作树 ⇄ HEAD: 依赖增减与预计重编范围。"""

import re
import subprocess
from dataclasses import dataclass, field
from io import BytesIO

from .graph import NODE_FILE, Includes
from .rules import CODE, GENERATED, ROOT, SRC, TEMPLATES, TIERS


@dataclass
class Impact:
    affected: dict[str, set[str]] = field(default_factory=dict)
    extra: int = 0
    added: int = 0
    removed: int = 0

# ---- 工作树 ⇄ HEAD: 只取有变化的旧内容, 新增 / 删除 / 改名按两侧路径集算 ----


def head_sources(current: dict[str, str]) -> dict[str, str]:
    roots = [d.relative_to(ROOT).as_posix() for d in (SRC, TEMPLATES)]

    def paths(*args):
        raw = subprocess.check_output(
            ["git", *args, "-z", "HEAD", "--", *roots], cwd=ROOT)
        return {p for p in raw.decode().split("\0") if p}

    names = {
        p
        for p in paths("ls-tree", "-r", "--name-only")
        if p.endswith(CODE) and "win32" not in p.split("/") or p in current
    }
    edited = paths("diff", "--name-only", "--no-renames")
    old = {p: current[p] for p in (names & current.keys()) - edited}
    fetch = sorted(names - old.keys())
    if fetch:
        blobs = BytesIO(
            subprocess.check_output(
                ["git", "cat-file", "--batch"],
                input="".join(f"HEAD:{p}\n" for p in fetch).encode(),
                cwd=ROOT,
            )
        )
        for p in fetch:
            _, kind, size = blobs.readline().split()
            assert kind == b"blob"
            old[p] = blobs.read(int(size)).decode()
            blobs.readline()
    return old


def changes(texts: dict[str, str], templates: dict[str, str], graph: Includes) -> Impact:
    src, tpl = (d.relative_to(ROOT).as_posix() + "/" for d in (SRC, TEMPLATES))
    current = {src + r: t for r, t in texts.items()} | {
        tpl + name + ".in": t for name, t in templates.items()
    }
    old = head_sources(current)
    if old == current:
        return Impact()
    before = {p.removeprefix(src): t for p,
              t in old.items() if p.startswith(src)}
    prev = Includes(
        before, {name: old[tpl + name + ".in"] for name in templates})
    left, right = before | prev.generated, texts | graph.generated
    touched = {r for r in left.keys() | right.keys()
               if left.get(r) != right.get(r)}
    affected = {
        r: (prev.users.get(r, set()) | graph.users.get(
            r, set())) & graph.deps.keys()
        for r in touched
    }
    # 节点体只影响构图端。宏变化还可能改写字段表和元数据表, 另列上界。
    possible = set()
    for r in touched:
        node = NODE_FILE.fullmatch(r)
        if not (node or r.startswith("features/engine/node/") or r == "features/engine/fund/Row.hpp"):
            continue
        if macros(left.get(r, "")) != macros(right.get(r, "")):
            for tier in (node[1],) if node else TIERS:
                for name in GENERATED:
                    possible.update(graph.users[f"features/{tier}/{name}"])

    def delta(a, b):
        return sum(len(ds - b.deps.get(u, set()) - {u}) for u, ds in a.deps.items())

    extra = len(possible - set().union(*affected.values()))
    return Impact(affected, extra, delta(graph, prev), delta(prev, graph))


def macros(text: str) -> list[str]:
    return re.findall(r"^[ \t]*#[ \t]*(?:define|undef)\b.*", text.replace("\\\n", " "), re.M)
