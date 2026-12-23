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
    "data/engine": "lib/base lib/rule lib/disk",
    "features/engine": "lib/base lib/math lib/rule lib/factor lib/disk data/engine",
    "beta/engine": "lib/base lib/math lib/rule lib/factor lib/disk data/engine features/engine",
    "live/engine": "lib/base lib/rule lib/disk data/engine",
    "market/engine": "lib/base lib/math lib/rule lib/disk data/engine features/engine live/engine",
    "alpha/engine": "lib/base lib/math lib/rule lib/factor lib/disk data/engine features/engine",
    "agent/engine": "lib/base lib/math lib/rule lib/factor lib/disk data/engine features/engine alpha/engine",
    "shared/app": "lib/base lib/rule lib/disk data/engine features/engine",
    "shell/app": "lib/base",
    "data/app": "lib/base lib/disk data/engine features/engine shared/app",
    "features/app": "lib/base lib/math lib/rule lib/disk data/engine features/engine shared/app",
    "beta/app": "lib/base lib/math lib/rule data/engine features/engine beta/engine shared/app",
    "market/app": "lib/base market/engine shared/app",
    "live/app": "lib/base lib/rule lib/factor lib/disk data/engine features/engine live/engine market/engine alpha/engine shared/app market/app",
    "alpha/app": "lib/base lib/math lib/rule lib/factor lib/disk features/engine market/engine alpha/engine shared/app",
    "agent/app": "lib/base lib/rule lib/factor lib/disk features/engine alpha/engine agent/engine shared/app",
    "shared/gui": "lib/base lib/math lib/rule shared/app",
    "settings/gui": "lib/base lib/disk data/engine market/engine shared/app shared/gui",
    "data/gui": "lib/base lib/disk data/engine market/engine shared/app data/app market/app shared/gui",
    "features/gui": "lib/base lib/disk data/engine features/engine shared/app features/app shared/gui",
    "beta/gui": "lib/base lib/disk data/engine features/engine beta/engine shared/app beta/app shared/gui features/gui",
    "alpha/gui": "lib/base lib/math lib/rule lib/factor lib/disk data/engine features/engine alpha/engine shared/app alpha/app shared/gui features/gui",
    "market/gui": "lib/base lib/math lib/rule lib/disk data/engine features/engine market/engine alpha/engine shared/app beta/app market/app alpha/app shared/gui features/gui beta/gui",
    "live/gui": "lib/base features/engine live/engine shared/app beta/app market/app live/app shared/gui beta/gui market/gui",
    "agent/gui": "lib/base lib/factor lib/disk agent/engine shared/app agent/app shared/gui features/gui alpha/gui",
    "tools/gui": "lib/base shared/app shared/gui",
    "shell/gui": "lib/base shared/app shell/app features/app beta/app market/app live/app alpha/app shared/gui settings/gui data/gui features/gui beta/gui alpha/gui market/gui live/gui agent/gui tools/gui",
}

# 子目录序 (下 → 上): "a → b,c" = a 在下, b 与 c 同层; src/ · lib/ 两层与体系根下的 app / gui 归 DEPS, win32/ (不入本机构建) 不列
SUBDIRS = {
    "lib/base": "container,hash,text → net,os → file,log,time → thread",
    "lib/math": "distribution,fit,order,spectral → stat,stationary",
    "lib/factor": "contract → stat → ts,cs → expr → eval → search → check",
    "lib/factor/stat": "model → rank → reduce,book → score",
    "shared/gui": "theme → chart,task,widget → table",
    "data/engine": "api,archive,orders → fund → asset → encode",
    "features/engine": "method → schema → fund → node → store → pool → graph → tier → compute",
    "features/engine/tier": "lob,bar",
    "features/engine/compute": "batch → intraday",
    "features/engine/node": "basic,fund,label,meta,stat",
    "features/engine/store": "file → read,write",
    "features/engine/tier/lob": "book → node → core",
    "features/engine/tier/lob/node/ts": "auction,basic,book,fund,meta,order_flow,volatility",
    "features/engine/tier/bar": "minute → node → core",
    "features/engine/tier/bar/node": "ts,cs",
    "features/engine/tier/bar/node/ts": "basic,fund,label,meta",
    "features/engine/tier/bar/node/cs": "basic,fund",
    "live/engine": "broker → pull,trade → client",
    "live/engine/client": "tdx → registry",
    "live/engine/client/tdx": "link → probe → req → ui → read,write → driver,shim",
    "market/engine": "quote,cta",
    "market/engine/quote": "base → route → price",
    "alpha/engine": "cost → factors → portfolios",
    "alpha/engine/factors": "model → library → load → evaluate → jobs",
    "alpha/engine/portfolios": "model → ledger,live",
    "agent/engine": "base → lab,mind → rig → tools",
    "agent/engine/tools": "ask_human,doc,eval_factor,find,finish,help,note,view,view_book,view_stock → registry",
    **{f"{name}/app": "service → hub" for name in ("data", "beta", "live", "market", "alpha")},
    "features/app": "analysis → service → hub",
    **{f"{name}/gui": "tab → task" for name in ("data", "live", "tools")},
    **{f"{name}/gui": "widget → tab → task" for name in ("features", "beta", "market", "alpha", "agent")},
    "shell/gui": "backend → window",
}

# 归类目录 (只把同一命名空间的件按主题分放, 不进命名空间); {a,b} 展开, * = 任一段
FLAT = """
*/engine features/engine/tier features/engine/compute/batch
lib/factor/stat/{model,rank,reduce,book,score}
lib/base/{container,file,log,net,os,text,thread,time} lib/math/{order,stat,fit} lib/factor/{contract,check}
shared/gui/{chart,table,widget,task} features/engine/{schema,method} features/app/analysis */app/{service,hub} */gui/{widget,tab,task}
features/engine/tier/{lob,bar}/core features/engine/tier/lob/book features/engine/tier/bar/minute features/engine/node/* features/engine/tier/{lob,bar}/node/{ts,cs} features/engine/tier/{lob,bar}/node/{ts,cs}/*
features/engine/store/{file,read,write} alpha/engine/factors/{model,library,load,evaluate,jobs} alpha/engine/portfolios/{model,ledger,live}
live/engine/{broker,client,pull,trade} live/engine/client/registry live/engine/client/tdx/{link,probe,req,ui,read,write,driver,shim}
market/engine/quote/{base,route,price} agent/engine/{base,lab,mind,rig,tools} agent/engine/tools/* shell/gui/window
"""
# 改道: 目录 → 命名空间 (两档的节点与两档共用节点同在 features::node)
ALIAS = {
    "shared/app": "state",
    "shared/gui": "kit",
    "features/engine/graph": "features::core",
    "features/engine/compute/intraday": "features::intraday",
    "features/engine/tier/{lob,bar}/node": "features::node",
}
# 另许: 目录 → 其文件还可定义在的命名空间
EXTRA = {
    "lib/factor/check": "factor::check factor::stat::check",  # 对拍各在被对拍者的 ::check
}
# 私有头 → 只许其下文件 include 的目录
PRIVATE = {
    "lib/factor/expr/Shape.hpp": "lib/factor/expr",
    "alpha/engine/factors/library/StatJson.hpp": "alpha/engine/factors/library",
    "features/engine/store/file/SparseCodec.hpp": "features/engine/store/file",
    "features/app/analysis/Runtime.hpp": "features/app/analysis",
    "features/engine/fund/Data.hpp": "features/engine/fund",
    "features/engine/fund/State.hpp": "features/engine/fund",
}

# [重复] 的窗口: 两文件连续这么多行 (计数行) 相同即违例
DUP_LINES = 8

TIERS = ("bar", "lob")
GENERATED = {
    "FieldsGenerated.inc": "features/engine/schema/Tier.hpp",
    "MetaGenerated.hpp": "features/engine/schema/Meta.cpp",
    "NodesGenerated.inc": "features/engine/tier/{tier}/core/Graph.hpp",
}
READ_HEADERS = {
    f"features/engine/{d}/{name}.hpp"
    for d, names in (
        ("method", "CsId TsId"),
        ("schema", "Identity TimeIndex Levels Schema PoolSpec Meta MetaCol"),
        ("store/file", "Pools Lib Day SparseCodec"),
        ("store/read", "Catalog Scope Plan Request Reader Load Plane Stream"),
    )
    for name in names.split()
}

# 展示层只消费统计结果、计算状态和行情快照，不经服务头引入执行核。
GUI_IMPLEMENTATIONS = (
    "lib/factor/contract/Scalar.hpp",
    "lib/factor/stat/reduce/",
    "lib/factor/stat/rank/",
    "lib/factor/stat/book/",
    "alpha/engine/factors/evaluate/",
    "alpha/engine/factors/load/Load.hpp",
    "market/engine/quote/price/",
    "market/engine/quote/route/StockRoute.hpp",
    "market/engine/quote/route/ForeignRoute.hpp",
)

RANK = {m: i for i, m in enumerate(DEPS)}
for _m, _ds in DEPS.items():
    for _d in _ds.split():
        assert RANK[_d] < RANK[_m], f"DEPS: {_m} → {_d} 须依赖排在前面的模块"
ROOTS = {m.split("/")[1] if m.startswith("lib/") else m.split("/")[0]
         for m in DEPS} | set(ALIAS.values())

LEVELS = {
    d: {c: i for i, g in enumerate(s.split(" → ")) for c in g.split(",")}
    for d, s in SUBDIRS.items()
}
