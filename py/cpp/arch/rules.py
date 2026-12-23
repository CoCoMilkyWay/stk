"""模块序、子目录序与各层的可见性契约。"""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SRC = ROOT / "cpp" / "src"
TEMPLATES = ROOT / "cpp" / "projects" / "main" / "templates"
HEADERS = (".hpp", ".cuh")
UNITS = (".cpp", ".cu")
CODE = HEADERS + UNITS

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
    "features/store": "file → read,write",
    "features/lob": "book → node → core",
    "features/lob/node/ts": "auction,basic,book,fund,meta,order_flow,volatility",
    "features/bar": "minute → node → core",
    "features/bar/node": "ts,cs",
    "features/bar/node/ts": "basic,fund,label,meta",
    "features/bar/node/cs": "basic,fund",
    "live": "broker → pull,trade → client",
    "live/client": "tdx → registry",
    "live/client/tdx": "link → probe → req → ui → read,write → driver,shim",
    "market": "quote,cta",
    "market/quote": "base → route → price",
    "alpha": "cost → factors → portfolios",
    "alpha/factors": "model → library → engine",
    "agent": "base → lab,mind → rig → tools",
    "agent/tools": "ask_human,doc,eval_factor,find,finish,help,note,view,view_book,view_stock → registry",
    **{f"{name}/app": "service → hub" for name in ("data", "beta", "live", "market", "alpha")},
    "features/app": "analysis → service → hub",
    **{f"{name}/gui": "tab → task" for name in ("data", "live", "tools")},
    **{f"{name}/gui": "widget → tab → task" for name in ("features", "beta", "market", "alpha", "agent")},
    "shell/gui": "backend → window",
}

# 归类目录 (只把同一命名空间的件按主题分放, 不进命名空间); {a,b} 展开, * = 任一段
FLAT = """
lib/base/{container,file,log,net,os,text,thread,time} lib/math/{order,stat,fit} lib/factor/{contract,check}
lib/kit/{chart,table,widget,task} features/{schema,method} features/app/analysis */app/{service,hub} */gui/{widget,tab,task}
features/{lob,bar}/core features/lob/book features/bar/minute features/node/* features/{lob,bar}/node/{ts,cs} features/{lob,bar}/node/{ts,cs}/*
features/store/{file,read,write} alpha/factors/{model,library,engine}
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
    "lib/factor/expr/Shape.hpp": "lib/factor/expr",
    "alpha/factors/library/StatJson.hpp": "alpha/factors/library",
    "features/store/file/SparseCodec.hpp": "features/store/file",
    "features/app/analysis/Runtime.hpp": "features/app/analysis",
    "features/fund/Data.hpp": "features/fund",
    "features/fund/State.hpp": "features/fund",
}

# [重复] 的窗口: 两文件连续这么多行 (计数行) 相同即违例
DUP_LINES = 8

TIERS = ("bar", "lob")
GENERATED = {
    "FieldsGenerated.inc": "features/schema/Tier.hpp",
    "MetaGenerated.hpp": "features/schema/Meta.cpp",
    "NodesGenerated.inc": "features/{tier}/core/Graph.hpp",
}
READ_HEADERS = {
    f"features/{d}/{name}.hpp"
    for d, names in (
        ("schema", "Levels Feature Meta MetaCol"),
        ("store/file", "Lib Day SparseCodec"),
        ("store/read", "Catalog Plan Request Reader Load Plane Stream"),
    )
    for name in names.split()
}

RANK = {m: i for i, m in enumerate(DEPS)}
for _m, _ds in DEPS.items():
    for _d in _ds.split():
        assert RANK[_d] < RANK[_m], f"DEPS: {_m} → {_d} 须依赖排在前面的模块"
ROOTS = {m.split("/")[1] if m.startswith("lib/") else m.split("/")[0] for m in DEPS}

LEVELS = {
    d: {c: i for i, g in enumerate(s.split(" → ")) for c in g.split(",")}
    for d, s in SUBDIRS.items()
}
