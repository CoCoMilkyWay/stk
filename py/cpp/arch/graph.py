"""源码 include 边用于分层检查, 补齐生成表后的图用于传递检查与统计。"""

import posixpath
import re
from collections import deque

from .rules import GENERATED, GUI_IMPLEMENTATIONS, READ_HEADERS, TIERS, UNITS

DIRECTIVE = re.compile(
    r'^[ \t]*#[ \t]*(?:(if|ifdef|ifndef|endif)\b|include[ \t]*([<"])([^>"\n]+)[>"])',
    re.M,
)
NODE_DEF = re.compile(r"^[ \t]*#define (?:NODE|FIELDS)_\w+\(", re.M)
NODE_FILE = re.compile(
    rf"features/(?:\w+/)*({'|'.join(TIERS)})/node/(?:ts|cs)/.+\.hpp")


# 保留行号与 include 路径, 隐去注释和字面量里的伪指令 / 括号。
LEXEME = re.compile(
    r'(?P<inc>^[ \t]*#[ \t]*include[ \t]*"[^"\n]+")'
    r'|(?P<comment>//[^\n]*|/\*.*?\*/)'
    r'|R"(?P<delim>[^ ()\\\n]{0,16})\(.*?\)(?P=delim)"'
    r'|"(?:\\.|[^"\\\n])*"'
    r"|(?<!\w)'(?:\\.|[^'\\\n])+'",
    re.M | re.S,
)


def clean(text: str) -> str:
    def mask(m):
        if m["inc"]:
            return m[0]
        return (" " if m["comment"] else "0") + "\n" * m[0].count("\n")

    return LEXEME.sub(mask, text)


def generated(texts: dict[str, str], templates: dict[str, str]) -> dict[str, str]:
    # 字段表只复制宏, 不 include 节点; 节点表才引入本档各节点的实现。
    out = {}
    for tier in TIERS:
        prefix = f"features/{tier}/"
        includes = "".join(
            f'#include "{r}"\n'
            for r, t in sorted(texts.items())
            if (node := NODE_FILE.fullmatch(r)) and node[1] == tier and NODE_DEF.search(t)
        )
        for name, template in templates.items():
            out[prefix + name] = template.replace("@DAG_NS@", tier).replace(
                "@DAG_GEN_INCLUDES@", includes
            )
    return out


class Includes:
    def __init__(self, texts: dict[str, str], templates: dict[str, str]):
        self.code = {r: clean(t) for r, t in texts.items()}
        self.generated = generated(self.code, templates)
        self.direct = {r: set()
                       for r in self.code.keys() | self.generated.keys()}
        self.edges = []
        self.bad = []
        for r, t in self.code.items():
            self.scan(r, t)
        for r, t in self.generated.items():
            self.scan(r, clean(t))
        self.units = sorted(r for r in texts if r.endswith(UNITS))
        self.deps = {u: self.reach(u) for u in self.units}
        self.users = {r: set() for r in self.direct}
        for u, deps in self.deps.items():
            for r in deps:
                self.users[r].add(u)

    def scan(self, r: str, code: str) -> None:
        depth, seen = 0, set()
        for cond, quote, path in DIRECTIVE.findall(code):
            if cond:
                depth += -1 if cond == "endif" else 1
                continue
            b = posixpath.normpath(path)
            if quote == '"':
                local = posixpath.normpath(
                    posixpath.join(posixpath.dirname(r), b))
                if local in self.direct:
                    b = local
            if b in self.direct:
                self.direct[r].add(b)
            if r in self.generated:
                continue
            if not depth:
                if b in seen:
                    self.bad.append(f"[重复引用] {r} → {b}")
                seen.add(b)
            if b.endswith(UNITS):
                self.bad.append(f"[实现引用] {r} → {b}")
            if b in self.generated:
                _, tier, name = b.split("/")
                owner = GENERATED[name].format(tier=tier)
                if r != owner:
                    self.bad.append(f"[生成物隔离] {r} → {b}: 只给 {owner}")
            elif b in self.code or quote == '"':
                self.edges.append((r, b))

    def reach(self, start: str, omit=None) -> set[str]:
        seen, todo = set(), [start]
        while todo:
            r = todo.pop()
            if r in seen:
                continue
            seen.add(r)
            children = self.direct[r]
            if omit and r == omit[0]:
                children = children - {omit[1]}
            todo.extend(children - seen)
        return seen

    def path(self, start: str, targets: set[str]) -> str:
        # 至少走一条边, targets = {start} 时找最短环。
        todo, seen = deque([[start]]), {start}
        while todo:
            path = todo.popleft()
            for b in sorted(self.direct[path[-1]]):
                if b in targets:
                    return " → ".join(path + [b])
                if b not in seen:
                    seen.add(b)
                    todo.append(path + [b])
        return ""

    def check(self) -> list[str]:
        bad = self.bad.copy()
        headers = sorted(self.direct.keys() - set(self.units))
        reported = set()
        for r in headers:
            if r not in reported and (cycle := self.path(r, {r})):
                bad.append(f"[头文件环] {cycle}")
                # 同一强连通分量只报一个实际环。
                reported.update(b for b in self.reach(r) if r in self.reach(b))
        write = self.generated.keys() | {
            r for r in headers if r.startswith("features/engine/node/") or NODE_FILE.fullmatch(r)
        }
        for r in sorted(READ_HEADERS):
            if r not in self.direct:
                bad.append(f"[读写隔离] 未找到读端契约: {r}")
                continue
            if path := self.path(r, write):
                bad.append(f"[读写隔离] {path}")
        implementations = {r for r in headers if r.startswith(GUI_IMPLEMENTATIONS)}
        for unit, deps in self.deps.items():
            if "/gui/" in unit and not deps.isdisjoint(implementations):
                bad.append(f"[界面隔离] {self.path(unit, implementations)}")
        return bad
