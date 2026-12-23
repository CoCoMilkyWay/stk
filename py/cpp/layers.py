"""cpp/ 架构检查: 改完代码即跑 python py/cpp/layers.py; 违例逐条打印 (行首 [项名]), 有违例即非零退出
  [依赖]     模块之间的 include 恰为依赖表 DEPS 所列: 表外的边 = 违例, 表里没人用的边 = 陈旧; 表序即分层序 (下 → 上), 只许依赖排在前面的
  [子目录序] 目录内各子目录按子目录序 SUBDIRS 分层 (下 → 上, 同层互不 include); 有两个以上子目录的目录都须声明, 声明与实际子目录一一对上
  [目录纯一] 一个目录要么只放子目录, 要么只放文件 (件组不算子目录; src/ 根只放入口 Main.cpp)
  [服务]     后台 *Service 放 app/service/, 编排 *Hub 放 app/hub/
  [界面]     只有界面 (lib/kit / <体系>/gui) 碰 imgui; 页 Tab<页>.hpp ⇄ 页态 Tab<页>State &ui ⇄ 入口 render_tab_<页>;
             任务 Task<名>.hpp ⇄ 任务态 Task<名>State ⇄ create_<名>_task; 多页的任务有子行下标 enum TabIdx { kTab<页>…, kTabCount }
  [命名空间] 每个文件在路径定下的命名空间里定义东西: 按路径逐段进, 归类目录 FLAT 与件组不进, ALIAS 改道;
             文件可再分一级 <ns>::<同目录某头的名> (设备侧 .cuh / .cu 另可 <ns>::gpu); EXTRA 另许
  [私有头]   Common.hpp 只给所在目录 (件组的另给其头); PRIVATE 所列只给所列目录
  [README]   README 目录树与 cpp/src · py 一一对上: 写了的都在; 每个目录与头 (.hpp / .cuh) · .py 都写了 (列成叶的目录 = 整个写了; <…> = 任一段)
  [重复]     两个文件不许有连续 DUP_LINES 行相同 (去注释 / 去空白后比; 空行 · 只有括号的行 · 预处理行不计): 共用的抽成一份

模块 = src/ 下的首段目录 (lib/ 下取两段: lib/<共用件>), 其下 app / gui 另成模块 (<体系>/app / <体系>/gui)
目录内的边 = 两文件的最近公共目录下各自所在的子目录; src/ 与 lib/ 两层及体系根下的 app / gui 归 DEPS 管
  件组 x/ (一件多文件: 头 X.hpp 或页 TabX.hpp 在上一级, 件在 x/) 与其头同属一件, 并进 "."; 生成物 (*Generated.*) 不在树里, 不计
"""

import re
import subprocess
import sys
from fnmatch import fnmatchcase
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "cpp" / "src"
CODE = (".hpp", ".cpp", ".cuh", ".cu")

# 依赖表: 模块 → 它直接 include 的模块; 表序 = 分层序 (下 → 上): 底座 → 引擎 → 服务 (进程态在底) → 界面 (外壳在顶)
DEPS = {
    "lib/base": "",
    "lib/math": "lib/base",
    "lib/rule": "lib/base",
    "lib/factor": "lib/base lib/math lib/rule",
    "lib/disk": "lib/base",
    "data": "lib/base lib/rule lib/disk",
    "features": "lib/base lib/math lib/rule lib/factor lib/disk data",
    "beta": "lib/base lib/math lib/rule lib/factor lib/disk data features",
    "live": "lib/base lib/rule lib/disk data",
    "market": "lib/base lib/math lib/rule lib/disk data features live",
    "alpha": "lib/base lib/math lib/rule lib/factor lib/disk data features",
    "agent": "lib/base lib/math lib/rule lib/factor lib/disk data features alpha",
    "lib/state": "lib/base lib/rule lib/disk data features",
    "shell/app": "lib/base",
    "data/app": "lib/base lib/disk data features lib/state",
    "features/app": "lib/base lib/math lib/rule lib/disk data features lib/state",
    "beta/app": "lib/base lib/math lib/rule data features beta lib/state",
    "market/app": "lib/base market lib/state",
    "live/app": "lib/base lib/rule lib/factor lib/disk data features live market alpha lib/state market/app",
    "alpha/app": "lib/base lib/math lib/rule lib/factor lib/disk features market alpha lib/state",
    "agent/app": "lib/base lib/rule lib/factor lib/disk features alpha agent lib/state",
    "lib/kit": "lib/base lib/math lib/rule lib/state",
    "settings/gui": "lib/base lib/disk data market lib/state lib/kit",
    "data/gui": "lib/base lib/disk data market lib/state data/app market/app lib/kit",
    "features/gui": "lib/base lib/disk data features lib/state features/app lib/kit",
    "beta/gui": "lib/base lib/disk data features beta lib/state beta/app lib/kit features/gui",
    "alpha/gui": "lib/base lib/math lib/rule lib/factor lib/disk data features alpha lib/state alpha/app lib/kit features/gui",
    "market/gui": "lib/base lib/math lib/rule lib/disk data features market alpha lib/state beta/app market/app alpha/app lib/kit features/gui beta/gui",
    "live/gui": "lib/base features live lib/state beta/app market/app live/app lib/kit beta/gui market/gui",
    "agent/gui": "lib/base lib/disk agent lib/state agent/app lib/kit features/gui alpha/gui",
    "tools/gui": "lib/base lib/state lib/kit",
    "shell/gui": "lib/base lib/state shell/app features/app beta/app market/app live/app alpha/app lib/kit settings/gui data/gui features/gui beta/gui alpha/gui market/gui live/gui agent/gui tools/gui",
}

# 子目录序 (下 → 上): "a → b,c" = a 在下, b 与 c 同层; src/ · lib/ 两层与体系根下的 app / gui 归 DEPS, win32/ (不入本机构建) 不列
SUBDIRS = {
    "lib/base": "container,hash,text → net,os → file,log,time → thread",
    "lib/math": "distribution,fit,order,spectral → stat,stationary",
    "lib/factor": "contract → stat → ts,cs → expr → eval → search → check",
    "lib/kit": "theme → chart,task,widget → table",
    "data": "api,archive,orders → fund → asset → encode",
    "features": "method → schema → fund → node → store → pool → core → lob,bar → compute → intraday",
    "features/node": "basic,fund,label,meta,stat",
    "features/lob": "book → node → core",
    "features/lob/node/ts": "auction,basic,book,fund,meta,order_flow,volatility",
    "features/bar": "minute → node → core",
    "features/bar/node": "ts,cs",
    "features/bar/node/ts": "basic,fund,label,meta",
    "features/bar/node/cs": "basic,fund",
    "data/app": "service → hub",
    "features/app": "analysis → service → hub",
    "beta/app": "service → hub",
    "live/app": "service → hub",
    "market/app": "service → hub",
    "alpha/app": "service → hub",
    "live": "broker → pull,trade → client",
    "live/client": "tdx → registry",
    "live/client/tdx": "link → probe → req → ui → read,write → driver,shim",
    "market": "quote,cta",
    "market/quote": "base → route → price",
    "alpha": "cost → factors → portfolios",
    "agent": "base → lab,mind → rig → tools",
    "agent/tools": "ask_human,doc,eval_factor,find,finish,help,note,view,view_book,view_stock → registry",
    "shell/gui": "backend → window",
}

# 归类目录 (只把同一命名空间的件按主题分放, 不进命名空间); {a,b} 展开, * = 任一段
FLAT = """
lib/base/{container,file,log,net,os,text,thread,time} lib/math/{order,stat,fit} lib/factor/{contract,check}
lib/kit/{chart,table,widget,task} features/{schema,method} features/app/analysis */app/{service,hub}
features/{lob,bar}/core features/lob/book features/bar/minute features/node/* features/{lob,bar}/node/{ts,cs} features/{lob,bar}/node/{ts,cs}/*
live/{broker,client,pull,trade} live/client/registry live/client/tdx/{link,probe,req,ui,read,write,driver,shim}
market/quote/{base,route,price} agent/{base,lab,mind,rig,tools} agent/tools/* shell/gui/window
"""
# 改道: 目录 → 命名空间 (两档的节点与两档共用节点同在 features::node)
ALIAS = {"features/{lob,bar}/node": "features::node"}
# 另许: 目录 → 其文件还可定义在的命名空间
EXTRA = {
    "lib/factor/check": "factor::check factor::stat::check",  # 对拍各在被对拍者的 ::check
}
# 私有头 → 只许其下文件 include 的目录
PRIVATE = {
    "features/fund/Data.hpp": "features/fund",
    "features/fund/State.hpp": "features/fund",
}

# [重复] 的窗口: 两文件连续这么多行 (计数行) 相同即违例
DUP_LINES = 8

INCLUDE = re.compile(r'^\s*#\s*include\s+"([^"]+)"', re.M)
IMGUI = re.compile(r'^\s*#\s*include\s+[<"](imgui|implot)', re.M)
NS_OPEN = re.compile(r"^namespace ([\w:]*) ?\{")
NS_CLOSE = re.compile(r"^\} // (?:anonymous namespace|namespace ?([\w:]*))$")
STATE_DEF = re.compile(r"^(?:struct|class) (Tab|Task)(\w+)State\b[^;]*$", re.M)
RENDER_DECL = re.compile(r"^[\w:<>]+ render_tab_(\w+)\(([^;{}]*)\)", re.M)
TASK_DECL = re.compile(r"^kit::TaskHandle create_(\w+)_task\(", re.M)
TAB_IDX = re.compile(r"\benum TabIdx \{([^}]*)\}")

RANK = {m: i for i, m in enumerate(DEPS)}
for _m, _ds in DEPS.items():
    for _d in _ds.split():
        assert RANK[_d] < RANK[_m], f"DEPS: {_m} → {_d} 须依赖排在前面的模块"
ROOTS = {m.split("/")[1] if m.startswith("lib/") else m.split("/")[0] for m in DEPS}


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
LEVELS = {
    d: {c: i for i, g in enumerate(s.split(" → ")) for c in g.split(",")}
    for d, s in SUBDIRS.items()
}


def rel(p: Path) -> str:
    return p.relative_to(SRC).as_posix()


def module(r: str) -> str | None:
    parts = r.split("/")
    key = (
        "/".join(parts[:2])
        if len(parts) > 2 and parts[1] in ("app", "gui") or parts[0] == "lib"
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
def check_app(files: list[Path]) -> list[str]:
    bad = []
    for p in files:
        parts = p.relative_to(SRC).parts
        if len(parts) < 3 or parts[1] != "app":
            continue
        for suffix in ("Service", "Hub"):
            if p.stem.endswith(suffix) and parts[2:-1] != (suffix.lower(),):
                bad.append(f"[服务] {rel(p)}: *{suffix} 须放在 app/{suffix.lower()}/")
    return bad


# ---- [依赖] ----
def check_deps(edges: list[tuple[str, str]]) -> list[str]:
    bad, used = [], {}
    for a, b in edges:
        ma, mb = module(a), module(b)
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
        stem = Path(r).stem
        for kind, name in STATE_DEF.findall(t):
            if stem != kind + name:
                bad.append(
                    f"[界面] {r}: {kind}{name}State 须定义在 {kind}{name}.hpp / .cpp"
                )
        pages = RENDER_DECL.findall(t)
        tasks = TASK_DECL.findall(t)
        for name, params in pages:
            if stem != "Tab" + camel(name):
                bad.append(
                    f"[界面] {r}: render_tab_{name} 须在 Tab{camel(name)}.hpp / .cpp"
                )
            for state, var in re.findall(r"\b(Tab\w+State)\s*&\s*(\w+)", params):
                if state != stem + "State" or var != "ui":
                    bad.append(f"[界面] {r}: 页态参数须为 {stem}State &ui")
        for name in tasks:
            if stem != "Task" + camel(name):
                bad.append(
                    f"[界面] {r}: create_{name}_task 须在 Task{camel(name)}.hpp / .cpp"
                )
        tab, task = re.fullmatch(r"Tab([A-Z]\w*)", stem), re.fullmatch(
            r"Task([A-Z]\w*)", stem
        )
        if tab and snake(tab[1]) not in [name for name, _ in pages]:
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
                [re.match(r"\s*(\w*)", x).group(1) for x in m.group(1).split(",")]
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
        subs = {q.stem.lower() for q in p.parent.glob("*.hpp")} | {p.stem.lower()}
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


# ---- [README] ----
# README 目录树 (首个 stk/ 代码块) → 写了的文件 / 目录 / 叶目录 (相对仓库根, 可含 <…>)
def readme_tree() -> tuple[set[str], set[str], set[str]]:
    text = (ROOT / "README").read_text(encoding="utf-8")
    block = text[text.index("\nstk/\n") + 6 :]
    block = block[: block.index("```")]
    rows = []
    for line in block.split("\n"):
        m = re.search(r"(├── |└── )", line)
        if m:
            name = line[m.end() :].split("#")[0].strip()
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
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    have = sorted(p for p in out.split("\0") if p and (ROOT / p).exists())
    have_dirs = sorted(
        {"/".join(p.split("/")[:k]) for p in have for k in range(1, p.count("/") + 1)}
    )
    covered = lambda r: any(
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
        if not e.startswith(("cpp/src", "py")):
            continue
        hit = (
            any(seg_match(e, x) for x in have + have_dirs)
            if "<" in e
            else (ROOT / e).exists()
        )
        if not hit:
            bad.append(f"[README] 写了但不存在: {e}")
    return bad


# ---- [重复] ----
# 一行的比较形: 去 // 注释与首尾空白, 连续空白并一; 不计的行 (空 / 只有括号 / 预处理) → None
def dup_form(line: str) -> str | None:
    s = re.sub(r"\s+", " ", line.split("//", 1)[0]).strip()
    return (
        None if not s or s.startswith("#") or re.fullmatch(r"[{}()\[\];, ]*", s) else s
    )


def check_dups(texts: dict[str, str]) -> list[str]:
    first, hits = {}, {}
    for r, t in texts.items():
        rows = [
            (i + 1, s) for i, line in enumerate(t.split("\n")) if (s := dup_form(line))
        ]
        for k in range(len(rows) - DUP_LINES + 1):
            a, la = first.setdefault(
                "\n".join(s for _, s in rows[k : k + DUP_LINES]), (r, rows[k][0])
            )
            if a != r:
                hits.setdefault((a, r), (la, rows[k][0]))
    return [
        f"[重复] {a}:{la} ⇄ {b}:{lb}: 连续 {DUP_LINES} 行相同"
        for (a, b), (la, lb) in sorted(hits.items())
    ]


def main() -> int:
    files = code_files()
    texts = {rel(p): p.read_text(encoding="utf-8", errors="replace") for p in files}
    edges = [(r, inc) for r, t in texts.items() for inc in INCLUDE.findall(t)]
    bad = (
        check_deps(edges)
        + check_subdirs(edges)
        + check_pure()
        + check_app(files)
        + check_ui(texts)
        + check_namespaces(texts)
        + check_private(edges)
        + check_readme()
        + check_dups(texts)
    )
    print("\n".join(bad))
    print(f"{len(bad)} 处违例")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
