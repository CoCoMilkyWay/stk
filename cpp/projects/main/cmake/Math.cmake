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

# 两表同一段序 (= 分层序: 底座 lib/{base, math, rule, factor, disk} → 引擎 data → features → beta → live → market → alpha → agent → 服务 (lib/state · <体系>/app) → 界面 (lib/kit · <体系>/gui) → 入口), 段内按路径序; 某档无文件的段留空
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
    # math
    # rule
    # factor
    # disk
    # data
    data/archive/Archive.cpp
    data/archive/Check.cpp
    data/archive/Repair.cpp
    data/asset/Asset.cpp
    data/encode/Pipeline.cpp
    data/orders/Day.cpp
    data/orders/Encoder.cpp
    data/orders/Frame.cpp
    data/orders/Validator.cpp
    # features: Lob 档管线 + 档无关的截面 / 落盘; 日内特征库的截面一侧 (同 StageCs)
    features/compute/Dashboard.cpp
    features/compute/FeedLob.cpp
    features/compute/StageCs.cpp
    features/compute/StageIo.cpp
    features/intraday/BarCs.cpp
    features/schema/Feature.cpp
    features/schema/Meta.cpp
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
    lib/base/time/Date.cpp
    # math
    lib/math/distribution/Kll.cpp
    # rule
    # factor: 因子契约头的消费者
    lib/factor/check/Main.cpp
    lib/factor/eval/GpuRun.cu
    lib/factor/eval/GpuRunStub.cpp
    lib/factor/expr/Expr.cpp
    lib/factor/expr/Format.cpp
    lib/factor/expr/Parse.cpp
    # disk
    lib/disk/Disk.cpp
    lib/disk/Tidy.cpp
    # data: 数据源回包与基本面 (parquet 缺失值 = NaN) / 资产元数据
    data/api/Bigquant.cpp
    data/api/Cninfo.cpp
    data/api/Kdl.cpp
    data/api/Sina.cpp
    data/api/Tushare.cpp
    data/asset/Concept.cpp
    data/asset/Info.cpp
    data/asset/Notice.cpp
    data/fund/Audit.cpp
    data/fund/Axis.cpp
    data/fund/Remote.cpp
    data/fund/Scan.cpp
    data/fund/Spec.cpp
    data/fund/Store.cpp
    data/fund/Sync.cpp
    # features: Bar 档管线 (TS: Fund 缺失值 / cs_valid 依赖 NaN 比较); 节点用时件 (nlohmann); 日内特征库的时序一侧 (同 FeedBar); 面板 / 存储
    features/bar/minute/Bar1mDay.cpp
    features/compute/FeedBar.cpp
    features/compute/NodeTime.cpp
    features/fund/Hist.cpp
    features/fund/Market.cpp
    features/fund/Panel.cpp
    features/fund/Scan.cpp
    features/intraday/Bar.cpp
    features/method/Cs.cpp
    features/pool/Basket.cpp
    features/pool/Panel.cpp
    features/pool/Select.cpp
    features/schema/Pool.cpp
    features/store/file/Day.cpp
    features/store/file/Lib.cpp
    features/store/read/Catalog.cpp
    features/store/read/Plane.cpp
    features/store/read/Reader.cpp
    features/store/read/Request.cpp
    # beta: 公告风控的事件研究 / 暴跌段 / 数据条件 / 训练 (parquet 缺失值 / 标签与价格不可算 = NaN)
    beta/risk/Crash.cpp
    beta/risk/Event.cpp
    beta/risk/Fact.cpp
    beta/risk/Fit.cpp
    beta/risk/Marks.cpp
    beta/risk/Model.cpp
    beta/risk/Study.cpp
    beta/risk/fit/Discover.cpp
    beta/risk/fit/Report.cpp
    # live: 实盘 (nlohmann 落盘 / 回包 JSON; 行情与账户缺失 = 无); 账户净值 (资金流水回放)
    live/broker/Base.cpp
    live/broker/Broker.cpp
    live/broker/Trace.cpp
    live/client/registry/Registry.cpp
    live/client/tdx/driver/Tdx.cpp
    live/client/tdx/link/Proc.cpp
    live/client/tdx/link/Shim.cpp
    live/client/tdx/probe/Heap.cpp
    live/client/tdx/read/Cols.cpp
    live/client/tdx/read/Tables.cpp
    live/client/tdx/req/Req.cpp
    live/client/tdx/req/Schema.cpp
    live/client/tdx/shim/Main.cpp
    live/client/tdx/shim/Probe.cpp
    live/client/tdx/shim/Rec.cpp
    live/client/tdx/shim/Test.cpp
    live/client/tdx/shim/Vt.cpp
    live/client/tdx/ui/Ui.cpp
    live/client/tdx/ui/Win.cpp
    live/client/tdx/write/Order.cpp
    live/client/tdx/write/Repay.cpp
    live/pull/Ledger.cpp
    live/pull/Nav.cpp
    live/pull/Pulled.cpp
    live/pull/Terms.cpp
    live/trade/Attrib.cpp
    live/trade/Board.cpp
    live/trade/Quote.cpp
    live/trade/Rebal.cpp
    # market: 行情 (缺口 = NaN) / CTA 模型 (NaN = 未就绪)
    market/quote/base/Account.cpp
    market/quote/base/Bars.cpp
    market/quote/base/Fold.cpp
    market/quote/base/Foreign.cpp
    market/quote/base/Quote.cpp
    market/quote/price/PriceLib.cpp
    market/quote/price/Synth.cpp
    market/quote/price/price_lib/Basket.cpp
    market/quote/price/price_lib/Stock.cpp
    market/quote/route/ForeignRoute.cpp
    market/quote/route/IpPool.cpp
    market/quote/route/StockRoute.cpp
    # alpha: 因子契约头 (Contract.hpp: isfinite 入口 / 出口) 的消费者; 成本模型 (parquet 缺失值 / 目标不可算 = NaN)
    alpha/cost/Fit.cpp
    alpha/cost/Model.cpp
    alpha/cost/Sample.cpp
    alpha/factors/engine/Engine.cpp
    alpha/factors/engine/Jobs.cpp
    alpha/factors/engine/Load.cpp
    alpha/factors/engine/Probe.cpp
    alpha/factors/library/File.cpp
    alpha/factors/model/Level.cpp
    alpha/factors/model/Result.cpp
    alpha/factors/model/Scope.cpp
    alpha/factors/model/Table.cpp
    alpha/portfolios/Ledger.cpp
    alpha/portfolios/LiveFactor.cpp
    alpha/portfolios/Portfolio.cpp
    # agent: 因子契约头与观察统计的消费者 / 研报统计 (原文没给 = NaN) / nlohmann 消费者 (请求 / 回复 / 落盘 JSON, isfinite)
    agent/lab/Desk.cpp
    agent/lab/Lab.cpp
    agent/lab/Result.cpp
    agent/lab/Scope.cpp
    agent/mind/Mind.cpp
    agent/rig/Feed.cpp
    agent/rig/Notes.cpp
    agent/rig/Page.cpp
    agent/rig/Rig.cpp
    agent/rig/Tools.cpp
    agent/tools/ask_human/AskHuman.cpp
    agent/tools/doc/Corpus.cpp
    agent/tools/doc/Factors.cpp
    agent/tools/doc/Read.cpp
    agent/tools/doc/Reports.cpp
    agent/tools/eval_factor/EvalFactor.cpp
    agent/tools/find/Leaves.cpp
    agent/tools/find/Library.cpp
    agent/tools/find/Notes.cpp
    agent/tools/find/Tried.cpp
    agent/tools/finish/Finish.cpp
    agent/tools/help/Help.cpp
    agent/tools/note/Note.cpp
    agent/tools/registry/Registry.cpp
    agent/tools/view/Factor.cpp
    agent/tools/view/Observe.cpp
    agent/tools/view/Report.cpp
    agent/tools/view/View.cpp
    agent/tools/view_book/ViewBook.cpp
    agent/tools/view_stock/ViewStock.cpp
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
    lib/state/Config.cpp
    lib/state/PoolOrder.cpp
    lib/state/TaskState.cpp
    live/app/hub/AccountHub.cpp
    live/app/hub/LiveHub.cpp
    live/app/hub/live_hub/Fund.cpp
    live/app/hub/live_hub/Quote.cpp
    live/app/hub/live_hub/Txn.cpp
    live/app/service/LiveFactorService.cpp
    live/app/service/QuoteFeed.cpp
    market/app/hub/MarketHub.cpp
    market/app/service/CtaService.cpp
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
    lib/kit/task/Task.cpp
    lib/kit/widget/Latex.cpp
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
    market/gui/widget/chart/Draw.cpp
    market/gui/widget/chart/Overlay.cpp
    market/gui/widget/chart/Spark.cpp
    market/gui/widget/chart/Stock.cpp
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
