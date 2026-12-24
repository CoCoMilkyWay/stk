# ============================================================================
# 数学档: src/ 每个文件恰属一档 (配置期断言不重不漏; 新文件必须先在此归档); 三方库一律 PRECISE (见 Vendor 段)
#   FAST     -ffast-math: 不写 isnan, 无定义用位图 / 守卫显式表示
#   PRECISE  NaN / inf 有语义: 缺失值 (api / parquet / 基本面) / 退化判据 (factor 契约头 isfinite) / microtex POS_INF
#            -fno-fast-math 会把 clang 在 Linux 上默认的 -fmath-errno 开回来: sqrt/log/pow 变成带 errno 旁路的 libm 调用,
#            含它们的内层循环整段不能自动向量化 (factor CPU 后端吞吐掉一个量级). 没人读 errno, 单独关掉;
#            IEEE / NaN / inf 语义不受影响 (只影响 errno 写不写).
#   .cu 经 nvcc -Xcompiler 转给宿主编译器 (逗号分隔多个宿主参数)
# ============================================================================
set(MATH_FAST_FLAGS -ffast-math)
set(MATH_PRECISE_FLAGS -fno-fast-math -fno-math-errno)

# 两表同一段序 (= 分层序: 底座 lib/{base, math, rule, factor, disk} → 引擎 data → features → beta → live → market → alpha → agent → 服务 (shared/app · <体系>/app) → 界面 (shared/gui · <体系>/gui) → 入口), 段内按路径序; 某档无文件的段留空
set(MATH_FAST
    # base
    lib/base/log/Log.cpp
    lib/base/log/Tick.cpp
    lib/base/net/NetRx.cpp
    lib/base/os/Sys.cpp
    lib/base/os/SysMon.cpp
    lib/base/text/Keys.cpp
    lib/base/text/Pinyin.cpp
    lib/base/thread/Exec.cpp
    lib/base/thread/Service.cpp
    # math
    # rule
    # factor
    # disk
    # data
    data/engine/archive/Archive.cpp
    data/engine/archive/Check.cpp
    data/engine/archive/Repair.cpp
    data/engine/asset/Asset.cpp
    data/engine/encode/Pipeline.cpp
    data/engine/orders/Day.cpp
    data/engine/orders/Encoder.cpp
    data/engine/orders/Frame.cpp
    data/engine/orders/Validator.cpp
    # features: Lob 档管线 + 档无关的截面 / 落盘; 日内特征库的截面一侧 (同 StageCs)
    features/engine/compute/batch/Dashboard.cpp
    features/engine/compute/batch/FeedLob.cpp
    features/engine/compute/batch/StageCs.cpp
    features/engine/compute/batch/StageIo.cpp
    features/engine/compute/intraday/BarCs.cpp
    features/engine/schema/Meta.cpp
    # beta
    # live
    # market
    # alpha
    # agent
    # 服务
    data/app/service/ArchiveService.cpp
    data/app/service/EncodeService.cpp
    features/app/analysis/Analysis.cpp
    features/app/hub/FeaturesHub.cpp
    features/app/service/ComputeService.cpp
    shell/app/service/NetworkService.cpp
    # 界面
    data/gui/tab/TabCalendar.cpp
    data/gui/tab/TabSync.cpp
    data/gui/tab/sync/Cards.cpp
    data/gui/tab/sync/Tables.cpp
    features/gui/tab/TabCompute.cpp
    features/gui/task/TaskFeatures.cpp
    features/gui/widget/BoardView.cpp
    settings/gui/task/TaskSettings.cpp
    shell/gui/backend/OpenGL.cpp
    shell/gui/backend/Vulkan.cpp
    shell/gui/window/IconBar.cpp
    shell/gui/window/Run.cpp
    tools/gui/tab/TabSystem.cpp
    # 入口
)

set(MATH_PRECISE
    # base: 日历 / 成文 / HTTP / 映射 / parquet (缺失值 = NaN)
    lib/base/file/Mapped.cpp
    lib/base/file/Parquet.cpp
    lib/base/net/Http.cpp
    lib/base/text/Format.cpp
    lib/base/text/Str.cpp
    lib/base/time/Date.cpp
    # math
    lib/math/distribution/Kll.cpp
    # rule
    lib/rule/Amount.cpp
    lib/rule/Label.cpp
    # factor: 因子契约头的消费者
    lib/factor/check/Main.cpp
    lib/factor/contract/Scalar.cpp
    lib/factor/eval/GpuRun.cu
    lib/factor/eval/GpuRunStub.cpp
    lib/factor/expr/Dag.cpp
    lib/factor/expr/Expr.cpp
    lib/factor/expr/Format.cpp
    lib/factor/expr/Parse.cpp
    lib/factor/stat/model/Lines.cpp
    lib/factor/stat/model/Mode.cpp
    lib/factor/stat/reduce/Fold.cpp
    lib/factor/stat/score/Summary.cpp
    # disk
    lib/disk/Disk.cpp
    lib/disk/Tidy.cpp
    # data: 数据源回包与基本面 (parquet 缺失值 = NaN) / 资产元数据
    data/engine/api/Bigquant.cpp
    data/engine/api/Cninfo.cpp
    data/engine/api/Kdl.cpp
    data/engine/api/Sina.cpp
    data/engine/api/Tushare.cpp
    data/engine/asset/Concept.cpp
    data/engine/asset/Info.cpp
    data/engine/asset/Notice.cpp
    data/engine/fund/Audit.cpp
    data/engine/fund/Axis.cpp
    data/engine/fund/Remote.cpp
    data/engine/fund/Scan.cpp
    data/engine/fund/Spec.cpp
    data/engine/fund/Store.cpp
    data/engine/fund/Sync.cpp
    # features: Bar 档管线 (TS: Fund 缺失值 / cs_valid 依赖 NaN 比较); 节点用时件 (nlohmann); 日内特征库的时序一侧 (同 FeedBar); 面板 / 存储
    features/engine/compute/batch/FeedBar.cpp
    features/engine/compute/batch/NodeTime.cpp
    features/engine/compute/intraday/Bar.cpp
    features/engine/fund/Hist.cpp
    features/engine/fund/Market.cpp
    features/engine/fund/Panel.cpp
    features/engine/fund/Scan.cpp
    features/engine/method/Cs.cpp
    features/engine/pool/Basket.cpp
    features/engine/pool/Panel.cpp
    features/engine/pool/Select.cpp
    features/engine/schema/Pool.cpp
    features/engine/store/file/Day.cpp
    features/engine/store/file/Lib.cpp
    features/engine/store/file/Pools.cpp
    features/engine/store/read/Catalog.cpp
    features/engine/store/read/Load.cpp
    features/engine/store/read/Plan.cpp
    features/engine/store/read/Plane.cpp
    features/engine/store/read/Reader.cpp
    features/engine/store/read/Request.cpp
    features/engine/tier/bar/minute/Bar1mDay.cpp
    # beta: 公告风控的事件研究 / 暴跌段 / 数据条件 / 训练 (parquet 缺失值 / 标签与价格不可算 = NaN)
    beta/engine/risk/Crash.cpp
    beta/engine/risk/Event.cpp
    beta/engine/risk/Fact.cpp
    beta/engine/risk/Fit.cpp
    beta/engine/risk/Marks.cpp
    beta/engine/risk/Model.cpp
    beta/engine/risk/Study.cpp
    beta/engine/risk/fit/Discover.cpp
    beta/engine/risk/fit/Report.cpp
    # live: 实盘 (nlohmann 落盘 / 回包 JSON; 行情与账户缺失 = 无); 账户净值 (资金流水回放)
    live/engine/broker/Base.cpp
    live/engine/broker/Broker.cpp
    live/engine/broker/Trace.cpp
    live/engine/client/registry/Registry.cpp
    live/engine/client/tdx/driver/Tdx.cpp
    live/engine/client/tdx/link/Proc.cpp
    live/engine/client/tdx/link/Shim.cpp
    live/engine/client/tdx/probe/Heap.cpp
    live/engine/client/tdx/read/Cols.cpp
    live/engine/client/tdx/read/Tables.cpp
    live/engine/client/tdx/req/Req.cpp
    live/engine/client/tdx/req/Schema.cpp
    live/engine/client/tdx/shim/Main.cpp
    live/engine/client/tdx/shim/Probe.cpp
    live/engine/client/tdx/shim/Rec.cpp
    live/engine/client/tdx/shim/Test.cpp
    live/engine/client/tdx/shim/Vt.cpp
    live/engine/client/tdx/ui/Ui.cpp
    live/engine/client/tdx/ui/Win.cpp
    live/engine/client/tdx/write/Order.cpp
    live/engine/client/tdx/write/Repay.cpp
    live/engine/pull/Ledger.cpp
    live/engine/pull/Nav.cpp
    live/engine/pull/Pulled.cpp
    live/engine/pull/Terms.cpp
    live/engine/trade/Attrib.cpp
    live/engine/trade/Board.cpp
    live/engine/trade/Quote.cpp
    live/engine/trade/Rebal.cpp
    # market: 行情 (缺口 = NaN) / CTA 模型 (NaN = 未就绪)
    market/engine/quote/base/Account.cpp
    market/engine/quote/base/Bars.cpp
    market/engine/quote/base/Fold.cpp
    market/engine/quote/base/Foreign.cpp
    market/engine/quote/base/Quote.cpp
    market/engine/quote/price/PriceLib.cpp
    market/engine/quote/price/Synth.cpp
    market/engine/quote/price/price_lib/Basket.cpp
    market/engine/quote/price/price_lib/Stock.cpp
    market/engine/quote/route/ForeignRoute.cpp
    market/engine/quote/route/IpPool.cpp
    market/engine/quote/route/StockRoute.cpp
    # alpha: 因子计算与读写; 成本模型 (parquet 缺失值 / 目标不可算 = NaN)
    alpha/engine/cost/Fit.cpp
    alpha/engine/cost/Model.cpp
    alpha/engine/cost/Sample.cpp
    alpha/engine/factors/evaluate/Engine.cpp
    alpha/engine/factors/evaluate/Forest.cpp
    alpha/engine/factors/evaluate/Probe.cpp
    alpha/engine/factors/jobs/Jobs.cpp
    alpha/engine/factors/library/File.cpp
    alpha/engine/factors/load/Domain.cpp
    alpha/engine/factors/load/Load.cpp
    alpha/engine/factors/model/Level.cpp
    alpha/engine/factors/model/Result.cpp
    alpha/engine/factors/model/Scope.cpp
    alpha/engine/factors/model/Table.cpp
    alpha/engine/portfolios/ledger/Ledger.cpp
    alpha/engine/portfolios/live/LiveFactor.cpp
    alpha/engine/portfolios/model/Portfolio.cpp
    # agent: 因子契约头与观察统计的消费者 / 研报统计 (原文没给 = NaN) / nlohmann 消费者 (请求 / 回复 / 落盘 JSON, isfinite)
    agent/engine/base/Config.cpp
    agent/engine/base/Text.cpp
    agent/engine/lab/Desk.cpp
    agent/engine/lab/Lab.cpp
    agent/engine/lab/Result.cpp
    agent/engine/lab/Scope.cpp
    agent/engine/mind/Mind.cpp
    agent/engine/rig/Feed.cpp
    agent/engine/rig/Notes.cpp
    agent/engine/rig/Page.cpp
    agent/engine/rig/Rig.cpp
    agent/engine/rig/Tools.cpp
    agent/engine/tools/ask_human/AskHuman.cpp
    agent/engine/tools/doc/Corpus.cpp
    agent/engine/tools/doc/Factors.cpp
    agent/engine/tools/doc/Read.cpp
    agent/engine/tools/doc/Reports.cpp
    agent/engine/tools/eval_factor/EvalFactor.cpp
    agent/engine/tools/find/Leaves.cpp
    agent/engine/tools/find/Library.cpp
    agent/engine/tools/find/Notes.cpp
    agent/engine/tools/find/Tried.cpp
    agent/engine/tools/finish/Finish.cpp
    agent/engine/tools/help/Help.cpp
    agent/engine/tools/note/Note.cpp
    agent/engine/tools/registry/Registry.cpp
    agent/engine/tools/view/Factor.cpp
    agent/engine/tools/view/Observe.cpp
    agent/engine/tools/view/Report.cpp
    agent/engine/tools/view/View.cpp
    agent/engine/tools/view_book/ViewBook.cpp
    agent/engine/tools/view_stock/ViewStock.cpp
    # 服务: 服务壳 (同其引擎)
    agent/app/Catalog.cpp
    agent/app/Journal.cpp
    agent/app/Mine.cpp
    agent/app/Output.cpp
    agent/app/Prompt.cpp
    agent/app/Remote.cpp
    alpha/app/hub/AlphaHub.cpp
    alpha/app/hub/PortfolioState.cpp
    alpha/app/service/CostService.cpp
    alpha/app/service/FactorsService.cpp
    alpha/app/service/InspectService.cpp
    alpha/app/service/KlineService.cpp
    alpha/app/service/LevelsService.cpp
    alpha/app/service/OperatorsService.cpp
    alpha/app/service/PortfolioService.cpp
    alpha/app/service/QuoteBooks.cpp
    beta/app/hub/RiskHub.cpp
    beta/app/service/MarksService.cpp
    beta/app/service/RiskService.cpp
    beta/app/service/StyleService.cpp
    data/app/hub/DataHub.cpp
    data/app/service/ScanService.cpp
    data/app/service/SyncService.cpp
    features/app/analysis/Correlation.cpp
    features/app/analysis/Distribution.cpp
    features/app/analysis/OrderFlow.cpp
    features/app/analysis/Preview.cpp
    features/app/analysis/Transform.cpp
    features/app/service/OrderFlowService.cpp
    live/app/hub/AccountHub.cpp
    live/app/hub/LiveHub.cpp
    live/app/hub/live_hub/Fund.cpp
    live/app/hub/live_hub/Quote.cpp
    live/app/hub/live_hub/Txn.cpp
    live/app/service/LiveFactorService.cpp
    live/app/service/QuoteFeed.cpp
    market/app/hub/MarketHub.cpp
    market/app/service/CtaService.cpp
    shared/app/Config.cpp
    shared/app/PoolOrder.cpp
    shared/app/TaskStatus.cpp
    # 界面: 表格 / 图表公共件头 (Sheet.hpp / Palette.hpp / DayAxis.hpp: 非有限值 = 不可算 / NaN = 未在框选 / 平移) 与统计展示 (NaN = 缺) 的消费者;
    #      microtex 头 (nums.h: POS_INF = infinity()) 的消费者, -ffinite-math-only 下是 UB
    agent/gui/tab/TabConfig.cpp
    agent/gui/tab/TabMine.cpp
    agent/gui/tab/TabTools.cpp
    agent/gui/tab/Workspace.cpp
    agent/gui/tab/mine/Now.cpp
    agent/gui/tab/mine/Refs.cpp
    agent/gui/tab/mine/Session.cpp
    agent/gui/tab/mine/Tables.cpp
    agent/gui/tab/mine/Timeline.cpp
    agent/gui/task/TaskAgent.cpp
    agent/gui/widget/Controls.cpp
    agent/gui/widget/tool_result/EvalFactor.cpp
    agent/gui/widget/tool_result/Page.cpp
    agent/gui/widget/tool_result/View.cpp
    agent/gui/widget/tool_result/ViewBook.cpp
    agent/gui/widget/tool_result/ViewStock.cpp
    alpha/gui/tab/TabCost.cpp
    alpha/gui/tab/TabFactors.cpp
    alpha/gui/tab/TabInspect.cpp
    alpha/gui/tab/TabOperators.cpp
    alpha/gui/tab/factors/Cells.cpp
    alpha/gui/tab/factors/Editor.cpp
    alpha/gui/tab/factors/Head.cpp
    alpha/gui/tab/factors/Popups.cpp
    alpha/gui/tab/factors/Table.cpp
    alpha/gui/tab/inspect/Derive.cpp
    alpha/gui/tab/inspect/Dist.cpp
    alpha/gui/tab/inspect/Grid.cpp
    alpha/gui/tab/inspect/Head.cpp
    alpha/gui/tab/inspect/Kline.cpp
    alpha/gui/tab/inspect/Term.cpp
    alpha/gui/task/TaskAlpha.cpp
    alpha/gui/widget/ExprCard.cpp
    alpha/gui/widget/FactorView.cpp
    alpha/gui/widget/Layers.cpp
    alpha/gui/widget/PortfolioBoxes.cpp
    alpha/gui/widget/ScopeBar.cpp
    beta/gui/tab/TabRisk.cpp
    beta/gui/tab/TabStyle.cpp
    beta/gui/tab/risk/Car.cpp
    beta/gui/tab/risk/Conditions.cpp
    beta/gui/tab/risk/Events.cpp
    beta/gui/tab/risk/Reviews.cpp
    beta/gui/tab/risk/Term.cpp
    beta/gui/tab/style/Controls.cpp
    beta/gui/tab/style/Plot.cpp
    beta/gui/tab/style/Table.cpp
    beta/gui/tab/style/View.cpp
    beta/gui/task/TaskBeta.cpp
    data/gui/tab/TabEncode.cpp
    data/gui/tab/encode/ByAsset.cpp
    data/gui/tab/encode/ByDate.cpp
    data/gui/tab/encode/Checks.cpp
    data/gui/tab/encode/Controls.cpp
    data/gui/tab/encode/Tables.cpp
    data/gui/task/TaskData.cpp
    features/gui/tab/TabCorrelation.cpp
    features/gui/tab/TabDistribution.cpp
    features/gui/tab/TabNodeTime.cpp
    features/gui/tab/TabOrderFlow.cpp
    features/gui/tab/TabTable.cpp
    features/gui/tab/TabTransform.cpp
    features/gui/tab/order_flow/Controls.cpp
    features/gui/tab/order_flow/Min.cpp
    features/gui/tab/order_flow/Sec.cpp
    features/gui/tab/table/Columns.cpp
    features/gui/tab/table/Export.cpp
    features/gui/tab/table/Filter.cpp
    features/gui/tab/table/Order.cpp
    features/gui/widget/Analysis.cpp
    features/gui/widget/FeatureFilter.cpp
    features/gui/widget/PoolTip.cpp
    features/gui/widget/Selection.cpp
    live/gui/tab/TabBoard.cpp
    live/gui/tab/TabClient.cpp
    live/gui/tab/board/Groups.cpp
    live/gui/tab/board/Overview.cpp
    live/gui/tab/board/Select.cpp
    live/gui/tab/board/Table.cpp
    live/gui/task/TaskLive.cpp
    market/gui/tab/TabAsset.cpp
    market/gui/tab/TabLines.cpp
    market/gui/tab/asset/Columns.cpp
    market/gui/tab/asset/Notices.cpp
    market/gui/tab/asset/Stats.cpp
    market/gui/tab/asset/Table.cpp
    market/gui/tab/asset/View.cpp
    market/gui/tab/lines/Cta.cpp
    market/gui/tab/lines/Paint.cpp
    market/gui/tab/lines/Plot.cpp
    market/gui/tab/lines/Project.cpp
    market/gui/tab/lines/Sheet.cpp
    market/gui/tab/lines/Valuation.cpp
    market/gui/tab/lines/View.cpp
    market/gui/task/TaskMarket.cpp
    market/gui/widget/Notice.cpp
    market/gui/widget/chart/Amount.cpp
    market/gui/widget/chart/Draw.cpp
    market/gui/widget/chart/Overlay.cpp
    market/gui/widget/chart/Spark.cpp
    market/gui/widget/chart/Status.cpp
    market/gui/widget/chart/Stock.cpp
    shared/gui/chart/Chart.cpp
    shared/gui/chart/DayAxis.cpp
    shared/gui/chart/Palette.cpp
    shared/gui/chart/Sparkline.cpp
    shared/gui/table/Columns.cpp
    shared/gui/table/Sheet.cpp
    shared/gui/table/Sort.cpp
    shared/gui/task/Task.cpp
    shared/gui/widget/Latex.cpp
    shared/gui/widget/Tip.cpp
    shared/gui/widget/Widget.cpp
    shell/gui/window/Gui.cpp
    shell/gui/window/Tasks.cpp
    tools/gui/tab/TabLatex.cpp
    tools/gui/task/TaskTools.cpp
    # 入口
    Main.cpp
)
assert_partition(数学档 SRC_ALL MATH_FAST MATH_PRECISE)

# 数学档 → 编译参数: C / C++ 直给, CUDA 经 -Xcompiler 逗号拼接转给宿主; src 按文件 / vendor 按目标, 同一份
function(math_options out math)
    set(cc ${MATH_${math}_FLAGS})
    list(TRANSFORM cc PREPEND "$<$<COMPILE_LANGUAGE:C,CXX>:")
    list(TRANSFORM cc APPEND ">")
    list(JOIN MATH_${math}_FLAGS "," nvcc)
    set(${out} ${cc} "$<$<COMPILE_LANGUAGE:CUDA>:-Xcompiler=${nvcc}>" PARENT_SCOPE)
endfunction()

foreach(math FAST PRECISE)
    math_options(math_opts ${math})
    set(math_files ${MATH_${math}})
    list(TRANSFORM math_files PREPEND ${SRC_ROOT}/)
    set_source_files_properties(${math_files} PROPERTIES COMPILE_OPTIONS "${math_opts}")
endforeach()

# 警告档: src/ 全量的 C / C++ (.cu 经 nvcc 给 g++ 宿主, 口径不同不加); vendor 目标不加 (三方代码不归本仓清理)
#   -Werror: 警告即构建失败 (头文件的警告随引入它的 TU 的数学档 / 宏而变, 只有编译器按真实参数判得全)
#   -Wno-missing-field-initializers: 聚合初始化只写要给的成员 (其余靠默认成员初值; 指定初始化 / 省略尾项) 是本仓写法
set(WARN_FLAGS -Wall -Wextra -Werror -Wno-missing-field-initializers)
list(TRANSFORM WARN_FLAGS PREPEND "$<$<COMPILE_LANGUAGE:C,CXX>:")
list(TRANSFORM WARN_FLAGS APPEND ">")
set(warn_files ${SRC_ALL})
list(TRANSFORM warn_files PREPEND ${SRC_ROOT}/)
set_property(SOURCE ${warn_files} APPEND PROPERTY COMPILE_OPTIONS ${WARN_FLAGS})
