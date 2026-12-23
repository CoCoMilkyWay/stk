"""结构与命名检查。"""

import re
from pathlib import Path

from .graph import Includes
from .layout import camel, home, module, real_subdirs, rel, snake, ui, unit
from .readme import check_readme
from .rules import DEPS, DUP_LINES, EXTRA, LEVELS, PRIVATE, RANK, ROOTS, SRC, SUBDIRS, TEMPLATES

IMGUI = re.compile(r'^\s*#\s*include\s+[<"](imgui|implot)', re.M)
NS_OPEN = re.compile(r"^namespace ([\w:]*) ?\{")
NS_CLOSE = re.compile(r"^\} // (?:anonymous namespace|namespace ?([\w:]*))$")
STATE_DEF = re.compile(r"^(?:struct|class) (Tab|Task)(\w+)State\b[^;]*$", re.M)
RENDER_DECL = re.compile(r"^([\w:<>]+) render_tab_(\w+)\(([^;{}]*)\)", re.M)
TASK_DECL = re.compile(r"^kit::TaskHandle create_(\w+)_task\(", re.M)
TAB_IDX = re.compile(r"\benum TabIdx \{([^}]*)\}")


# ---- [目录纯一] ----
def check_pure() -> list[str]:
    bad = []
    for d in sorted(p for p in SRC.rglob("*") if p.is_dir()):
        files = sorted(
            f.name for f in d.iterdir() if f.is_file() and not f.name.startswith(".")
        )
        dirs = sorted(
            c.name for c in d.iterdir() if c.is_dir() and unit(d, c.name) != "."
        )
        if files and dirs:
            bad.append(
                f"[目录纯一] {rel(d)}/: 文件与子目录同处 (文件 {' '.join(files)}; 子目录 {' '.join(dirs)})"
            )
    return bad


# ---- [服务] ----
def check_app(texts: dict[str, str]) -> list[str]:
    bad = []
    for path in texts:
        p = Path(path)
        parts = p.parts
        if len(parts) < 3 or parts[1] != "app":
            continue
        for suffix in ("Service", "Hub"):
            if p.stem.endswith(suffix) and parts[2:-1] != (suffix.lower(),):
                bad.append(f"[服务] {path}: *{suffix} 须放在 app/{suffix.lower()}/")
    return bad


# ---- [依赖] ----
def check_deps(edges: list[tuple[str, str]]) -> list[str]:
    bad, used = [], {}
    for a, b in edges:
        ma, mb = module(a), module(b)
        if mb and not (SRC / b).is_file():
            bad.append(f"[引用] {a} → {b} 不存在")
        if ma and mb and ma != mb:
            used.setdefault((ma, mb), f"{a} → {b}")
    for (ma, mb), eg in sorted(
        used.items(), key=lambda x: (RANK[x[0][0]], RANK[x[0][1]])
    ):
        if mb not in DEPS[ma].split():
            bad.append(f"[依赖] {ma} → {mb} 不在依赖表 ({eg})")
    for m, ds in DEPS.items():
        for d in ds.split():
            if (m, d) not in used:
                bad.append(f"[依赖] {m} → {d} 在依赖表里但没人用")
    return bad


# ---- [子目录序] ----
def check_subdirs(edges: list[tuple[str, str]]) -> list[str]:
    bad, seen = [], set()
    dirs = {rel(p): real_subdirs(p) for p in SRC.rglob("*") if p.is_dir()}
    for d, subs in sorted(dirs.items()):
        if d == "lib" or len(subs) < 2:
            continue
        if d not in LEVELS:
            bad.append(f"[子目录序] {d}/: 有子目录 {','.join(subs)}, 须在 SUBDIRS 声明")
        elif sorted(LEVELS[d]) != subs:
            bad.append(f"[子目录序] {d}/: 声明 {SUBDIRS[d]} ⇄ 实际 {','.join(subs)}")
    for d in sorted(LEVELS):
        if len(dirs.get(d, [])) < 2:
            bad.append(f"[子目录序] {d}/: 声明了但已不足两个子目录")
    for a, b in edges:
        if not (SRC / b).exists():
            continue
        pa, pb = a.split("/")[:-1], b.split("/")[:-1]
        n = 0
        while n < min(len(pa), len(pb)) and pa[n] == pb[n]:
            n += 1
        d = "/".join(pa[:n])
        if n >= len(pa) or n >= len(pb) or d not in LEVELS:
            continue
        ca, cb = unit(SRC / d, pa[n]), unit(SRC / d, pb[n])
        lv = LEVELS[d]
        if ca == cb or ca not in lv or cb not in lv or (d, ca, cb) in seen:
            continue
        if lv[cb] >= lv[ca]:
            seen.add((d, ca, cb))
            bad.append(f"[子目录序] {d}/: {ca} → {cb} 须往下 ({a} → {b})")
    return bad


# ---- [界面] ----
def check_ui(texts: dict[str, str]) -> list[str]:
    bad = []
    for r, t in texts.items():
        m = module(r)
        if m and IMGUI.search(t) and not ui(m):
            bad.append(f"[界面] {r}: imgui 出了界面")
        if not (m and m.endswith("/gui")):
            continue
        path = Path(r)
        stem = path.stem
        tab = re.fullmatch(r"Tab([A-Z]\w*)", stem)
        task = re.fullmatch(r"Task([A-Z]\w*)", stem)
        if tab and path.parts[2:-1] != ("tab",):
            bad.append(f"[界面] {r}: Tab* 须放在 gui/tab/")
        if task and path.parts[2:-1] != ("task",):
            bad.append(f"[界面] {r}: Task* 须放在 gui/task/")
        for kind, name in STATE_DEF.findall(t):
            if stem != kind + name:
                bad.append(
                    f"[界面] {r}: {kind}{name}State 须定义在 {kind}{name}.hpp / .cpp"
                )
        pages = RENDER_DECL.findall(t)
        tasks = TASK_DECL.findall(t)
        for result, name, params in pages:
            if stem != "Tab" + camel(name):
                bad.append(
                    f"[界面] {r}: render_tab_{name} 须在 Tab{camel(name)}.hpp / .cpp"
                )
            if path.suffix == ".hpp":
                impl = path.with_suffix(".cpp").as_posix()
                definitions = RENDER_DECL.findall(texts.get(impl, ""))
                if not any(
                    ret == result and fn == name and args.split() == params.split()
                    for ret, fn, args in definitions
                ):
                    bad.append(
                        f"[界面] {r} ⇄ {impl}: render_tab_{name} 声明与定义须一致")
            for state, var in re.findall(r"\b(Tab\w+State)\s*&\s*(\w+)", params):
                if state != stem + "State" or var != "ui" or not params.rstrip().endswith("&ui"):
                    bad.append(f"[界面] {r}: 末参数须为 {stem}State &ui")
        for name in tasks:
            if stem != "Task" + camel(name):
                bad.append(
                    f"[界面] {r}: create_{name}_task 须在 Task{camel(name)}.hpp / .cpp"
                )
        if tab and snake(tab[1]) not in [name for _, name, _ in pages]:
            bad.append(f"[界面] {r}: 缺入口 render_tab_{snake(tab[1])}")
        if task and snake(task[1]) not in tasks:
            bad.append(f"[界面] {r}: 缺入口 create_{snake(task[1])}_task")
        if (
            r.endswith(".cpp")
            and task
            and len(set(re.findall(r"\brender_tab_(\w+)\(", t))) > 1
        ):
            m = TAB_IDX.search(t)
            names = (
                [re.match(r"\s*(\w*)", x).group(1)
                 for x in m.group(1).split(",")]
                if m
                else []
            )
            names = [x for x in names if x]
            if (
                not names
                or names[-1] != "kTabCount"
                or any(not x.startswith("kTab") for x in names)
            ):
                bad.append(
                    f"[界面] {r}: 多页的任务须有 enum TabIdx {{ kTab<页>…, kTabCount }}"
                )
    return bad


def check_tabs(edges: list[tuple[str, str]]) -> list[str]:
    bad = []
    for source, target in edges:
        if "/gui/tab/" not in source or "/gui/tab/" not in target:
            continue
        header = Path(target)
        if not re.fullmatch(r"Tab[A-Z]\w*", header.stem):
            continue
        # 页头只给本页实现与件组。跨页共用的展示件进 widget/。
        group = header.parent / snake(header.stem[3:])
        if Path(source) != header.with_suffix(".cpp") and group not in Path(source).parents:
            bad.append(f"[界面] {source} → {target}: 页面之间不互引")
    return bad


# ---- [命名空间] ----
# 文件里定义过的命名空间 (全名; detail 不计, 匿名不计); 短块 (一行内容, 无收尾注释) 也算
def namespaces(text: str) -> set[str]:
    lines, stack, out, skip = text.split("\n"), [], set(), set()
    for i, line in enumerate(lines):
        if i in skip:
            continue
        m = NS_OPEN.match(line)
        if m:
            name = m.group(1)
            full = [
                x for x in "::".join([*stack, name]).split("::") if x and x != "detail"
            ]
            if name and full:
                out.add("::".join(full))
            if line.rstrip().endswith("}"):
                continue
            if i + 2 < len(lines) and lines[i + 2] in ("}", f"}} // namespace {name}"):
                skip.add(i + 2)
            else:
                stack.append(name)
            continue
        m = NS_CLOSE.match(line)
        if m:
            assert stack and stack[-1] == (
                m.group(1) or ""
            ), f"第 {i + 1} 行: {line} ⇄ {stack}"
            stack.pop()
    return out


def check_namespaces(texts: dict[str, str]) -> list[str]:
    bad = []
    for r, t in texts.items():
        p = SRC / r
        if p.parent == SRC:
            continue
        d = rel(p.parent)
        got = {n for n in namespaces(t) if n.split("::")[0] in ROOTS}
        if not got:
            continue
        h = home(d)
        subs = {q.stem.lower()
                for q in p.parent.glob("*.hpp")} | {p.stem.lower()}
        if p.suffix in (".cuh", ".cu"):
            subs.add("gpu")
        ok = {h} | {f"{h}::{s}" for s in subs} | set(EXTRA.get(d, "").split())
        if not got & ok:
            bad.append(
                f"[命名空间] {r}: 须在 {h} (或 {h}::<同目录头名>), 实为 {' '.join(sorted(got))}"
            )
    return bad


# ---- [私有头] ----
def check_private(edges: list[tuple[str, str]]) -> list[str]:
    bad = []
    for a, b in edges:
        if b in PRIVATE:
            ok = a.startswith(PRIVATE[b] + "/")
        elif b.endswith("/Common.hpp"):
            d = b.rsplit("/", 1)[0]
            pd, name = d.rsplit("/", 1)
            head = unit(SRC / pd, name) == "." and a.rsplit("/", 1)[0] == pd
            ok = (
                a.startswith(d + "/")
                or head
                and Path(a).stem in (camel(name), "Tab" + camel(name))
            )
        else:
            continue
        if not ok:
            bad.append(f"[私有头] {a} → {b}: 私有头只给所在目录")
    return bad


# ---- [重复] ----
# 一行的比较形: 去 // 注释与首尾空白, 连续空白并一; 不计的行 (空 / 只有括号 / 预处理) → None
def dup_form(line: str) -> str | None:
    s = re.sub(r"\s+", " ", line.split("//", 1)[0]).strip()
    return (
        None if not s or s.startswith("#") or re.fullmatch(
            r"[{}()\[\];, ]*", s) else s
    )


def check_dups(texts: dict[str, str]) -> list[str]:
    first, hits = {}, {}
    for r, t in texts.items():
        rows = [
            (i + 1, s) for i, line in enumerate(t.split("\n")) if (s := dup_form(line))
        ]
        for k in range(len(rows) - DUP_LINES + 1):
            a, la = first.setdefault(
                "\n".join(
                    s for _, s in rows[k: k + DUP_LINES]), (r, rows[k][0])
            )
            if a != r:
                hits.setdefault((a, r), (la, rows[k][0]))
    return [
        f"[重复] {a}:{la} ⇄ {b}:{lb}: 连续 {DUP_LINES} 行相同"
        for (a, b), (la, lb) in sorted(hits.items())
    ]


def check_sources(units: list[str]) -> list[str]:
    cmake = TEMPLATES.parent / "cmake"
    bad = []

    def tables(name, keys):
        text = re.sub(r"#.*", "", (cmake / name).read_text())
        return {
            key: body.split()
            for key, body in re.findall(rf"set\(({keys})\s+([^()]*)\)", text)
        }

    def partition(label, groups):
        owners = {}
        for group, paths in groups.items():
            for path in paths:
                if path in owners:
                    bad.append(
                        f"[{label}] 重复: {path} ({owners[path]} / {group})")
                owners[path] = group
        for path in sorted(set(units) ^ owners.keys()):
            reason = "缺少源码" if path in owners else "未归档"
            bad.append(f"[{label}] {reason}: {path}")

    partition("数学档", tables("Math.cmake", r"MATH_(?:FAST|PRECISE)"))
    # 只读显式清单。shim 由目录确定，app 收余集；配置期仍以 assert_partition 为准。
    targets = tables("Sources.cmake", r"SRC_(?:FACTOR_CORE|OP_CHECK|MAIN)")
    options = (cmake / "Options.cmake").read_text()
    variants = tables("Options.cmake", r"(?:GUI|GPU)_BACKEND_\w+_SRC")
    for axis, values in re.findall(r"^axis\(((?:GUI|GPU)_BACKEND)\s+([^)]+)\)", options, re.M):
        for value in values.split():
            key = f"{axis}_{value}_SRC"
            if len(variants.get(key, [])) != 1:
                bad.append(f"[源表] {key} 须有一个后端实现")
            targets[key] = variants.pop(key, [])
    for key in variants:
        bad.append(f"[源表] 未注册后端: {key}")
    targets["SRC_SHIM"] = [p for p in units if p.startswith(
        "live/engine/client/tdx/shim/")]
    for key in ("SRC_MAIN", "SRC_OP_CHECK", "SRC_FACTOR_CORE", "SRC_SHIM"):
        if not targets.get(key):
            bad.append(f"[源表] 缺少目标源码: {key}")
    targets["SRC_APP"] = sorted(set(units).difference(*targets.values()))
    partition("源表", targets)
    return bad


def violations(texts: dict[str, str], graph: Includes) -> list[str]:
    return (
        [f"[模块] {r} 未归属" for r in texts if r != "Main.cpp" and not module(r)]
        + check_deps(graph.edges)
        + check_subdirs(graph.edges)
        + check_pure()
        + check_app(texts)
        + check_ui(texts)
        + check_tabs(graph.edges)
        + check_namespaces(texts)
        + check_private(graph.edges)
        + check_sources(graph.units)
        + graph.check()
        + check_readme()
        + check_dups(texts)
    )
