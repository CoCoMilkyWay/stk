"""相对路径 → 模块、件组、命名空间。"""

import re
from fnmatch import fnmatchcase
from pathlib import Path

from .rules import ALIAS, CODE, FLAT, RANK, SRC


def expand(s: str) -> list[str]:
    m = re.search(r"\{([^{}]*)\}", s)
    if not m:
        return [s]
    return [
        y
        for x in m.group(1).split(",")
        for y in expand(s[: m.start()] + x + s[m.end() :])
    ]


# 逐段匹配: * 与 <…> = 任一段
def seg_match(pat: str, path: str) -> bool:
    ps, xs = pat.split("/"), path.split("/")
    return len(ps) == len(xs) and all(
        p == "*" or p.startswith("<") or fnmatchcase(x, p) for p, x in zip(ps, xs)
    )


FLAT_PATS = [e for t in FLAT.split() for e in expand(t)]
ALIAS_PATS = [(e, ns) for p, ns in ALIAS.items() for e in expand(p)]


def rel(p: Path) -> str:
    return p.relative_to(SRC).as_posix()


def module(r: str) -> str | None:
    parts = r.split("/")
    key = (
        "/".join(parts[:2])
        if parts[0] == "lib" or (len(parts) > 2 and parts[1] in ("app", "gui"))
        else parts[0]
    )
    return key if key in RANK else None


def ui(m: str) -> bool:
    return m == "lib/kit" or m.endswith("/gui")


def camel(snake: str) -> str:
    return "".join(w.capitalize() for w in snake.split("_"))


def snake(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


# 目录 d 下的子目录 c 是件组 (头在 d: X.hpp / TabX.hpp) → 并进 "."
def unit(d: Path, c: str) -> str:
    return (
        "."
        if (d / f"{camel(c)}.hpp").exists() or (d / f"Tab{camel(c)}.hpp").exists()
        else c
    )


# 目录 d 下归子目录序管的子目录 (件组 / 模块 / win32 除外)
def real_subdirs(d: Path) -> list[str]:
    return sorted(
        c.name
        for c in d.iterdir()
        if c.is_dir()
        and c.name != "win32"
        and unit(d, c.name) != "."
        and rel(c) not in RANK
    )


def code_files() -> list[Path]:
    return sorted(
        p for p in SRC.rglob("*") if p.suffix in CODE and "win32" not in p.parts
    )


# 目录 d 的命名空间: 按路径逐段进, 归类目录与件组不进, 改道的换成所改
def home(d: str) -> str:
    s = d.split("/")
    k0 = 2 if s[0] == "lib" else 1
    ns = [s[k0 - 1]]
    for k in range(k0, len(s)):
        cur = "/".join(s[: k + 1])
        alias = next((v for p, v in ALIAS_PATS if seg_match(p, cur)), None)
        if alias:
            ns = alias.split("::")
        elif (
            not any(seg_match(p, cur) for p in FLAT_PATS)
            and unit(SRC / "/".join(s[:k]), s[k]) != "."
        ):
            ns.append(s[k])
    return "::".join(ns)
