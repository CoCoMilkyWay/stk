// Tools — 见头文件
#include "gui/task_agent/Tools.hpp"
#include "gui/task_agent/Config.hpp"
#include "gui/task_agent/Text.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstdint>
#include <iterator>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace GUI::Agent {

namespace {

using json = nlohmann::ordered_json;
using sv = std::string_view;

constexpr const char *kFactorDesc =
    "候选英文名 (取它在本持有期的最佳权重, 含方向) 或具体根式 (根须是归一算子, 参数写数字; 按原方向看)";
constexpr const char *kSideDesc = "看哪端: top = 做多端 (最高组 G20) / bottom = 最低组 G1";
constexpr const char *kExprsDesc = "特征式: 任意不含自由参数的子式, 不必套根, 单个叶也行";
constexpr const char *kRefDesc = "可选: 同类已有一条的编号 (find.notes 里的, 如 F3): 附议或补充它, 只写新的部分; 空 = 新提";
constexpr const char *kFromDesc = "可选: 只看此日 (YYYY-MM-DD) 及之后; 空 = 评估期首日";
constexpr const char *kToDesc = "可选: 只看此日及之前; 空 = 评估期末日";
constexpr const char *kListQueryDesc = "关键词, 查英文名 / 中文名 / 模板 / 思路; 空格隔开的几个须同时出现 (英文不分大小写); 空 = 不限";
constexpr const char *kSkipDesc = "跳过排在前面的几个 (接着看上次没列到的; 没列完时结果末尾会给)";

constexpr sv kSplitLayers[] = {"none", "tod", "month"};
constexpr sv kSides[] = {"top", "bottom"};
constexpr sv kTradeSorts[] = {"random", "worst", "best"};
constexpr sv kTradeMerges[] = {"none", "run", "day"};
constexpr sv kSplitResp[] = {"none", "tod"};
constexpr sv kDocIns[] = {"tag", "text"};
constexpr sv kStages[] = {"L0_data", "L1_factor", "L2_process", "L3_alpha", "L4_risk", "L5_portfolio", "L6_evaluation", "L7_execution", "L8_timing"};
constexpr sv kAssets[] = {"stock_cn", "stock_hk", "stock_us", "future_index", "future_commodity", "future_bond", "bond", "option", "convertible", "fund", "multi"};
constexpr sv kDocFreqs[] = {"l1", "l2", "minute", "daily", "weekly", "monthly", "quarterly", "mixed"};
constexpr sv kDocGenres[] = {"framework", "research", "handbook", "review"};
constexpr sv kFamilies[] = {"size", "value", "growth", "quality", "dividend", "carry", "analyst", "momentum", "reversal",
                            "volatility", "liquidity", "microstructure", "sentiment", "relation", "institution", "event", "composite", "other"};
constexpr sv kPeriods[] = {"second", "intraday", "daily", "weekly", "monthly", "quarterly", "event", "na"};
constexpr sv kFactorSorts[] = {"ic", "icir", "ls", "new"};
constexpr sv kReadParts[] = {"card", "outline", "text"};
// find.notes 的 kind = note 组除 help 外的 op (记录的类 id 与之一一对应, 见 Notes.hpp)
constexpr bool note_op(const ToolMeta &m) { return m.cat == Cat::Note && m.op() != "help"; }
constexpr auto kNoteKindChoices = [] {
  std::array<sv, static_cast<size_t>(std::ranges::count_if(kTools, note_op))> a{};
  size_t n = 0;
  for (const ToolMeta &m : kTools)
    if (note_op(m))
      a[n++] = m.op();
  return a;
}();
constexpr sv kNoteScopes[] = {"all", "here"};
constexpr sv kIssueTypes[] = {"bug", "idea"};

constexpr ArgDef kFeatureArgs[] = {{"exprs", "特征式", Arg::Strs, {}, 1, 4, {}, kExprsDesc},
                                   {"from", "起日", Arg::Str, sv{""}, 0, 0, {}, kFromDesc},
                                   {"to", "止日", Arg::Str, sv{""}, 0, 0, {}, kToDesc}};
constexpr ArgDef kLayersArgs[] = {
    {"factor", "因子", Arg::Str, {}, 0, 0, {}, kFactorDesc},
    {"split", "切分", Arg::Str, sv{"none"}, 0, 0, kSplitLayers, "切开看: none 不切 / tod 按日内时段 / month 按月"},
    {"cond", "条件", Arg::Str, sv{""}, 0, 0, {}, "可选: 条件特征式 (写法同 view_feature 的一个式子); 给了就每行按它把池子截面三等分 (低 / 中 / 高), 各段内把因子重新分 20 组看分层 —— 验证 \"在某类盘面 / 某类票上更强\" 的机制; 条件三段在抽样的行上近似算, 段间比较以 rIC 为主"},
    {"from", "起日", Arg::Str, sv{""}, 0, 0, {}, kFromDesc},
    {"to", "止日", Arg::Str, sv{""}, 0, 0, {}, kToDesc}};
constexpr ArgDef kTradesArgs[] = {
    {"factor", "因子", Arg::Str, {}, 0, 0, {}, kFactorDesc},
    {"side", "端", Arg::Str, sv{"top"}, 0, 0, kSides, kSideDesc},
    {"sort", "挑法", Arg::Str, sv{"random"}, 0, 0, kTradeSorts, "明细挑哪些段: random 随机 (固定种子, 看典型持仓) / worst 超额最低 / best 最高 (两端是尾部个例)"},
    {"n", "段数", Arg::Int, int{12}, 1, 30, {}, "明细段数"},
    {"merge", "合并", Arg::Str, sv{"run"}, 0, 0, kTradeMerges, "合并成段: none 每行一笔 / run 同一资产同日相邻行连成一段 / day 同一资产同日并成一段"},
    {"tod", "时段", Arg::Str, sv{""}, 0, 0, {}, "可选: 只看行末时刻在 HH:MM-HH:MM 内 (含两端) 的行 (日层不可用); 持仓格与对照的池内格同窗, 跨窗的段被窗口截断"},
    {"from", "起日", Arg::Str, sv{""}, 0, 0, {}, kFromDesc},
    {"to", "止日", Arg::Str, sv{""}, 0, 0, {}, kToDesc}};
constexpr ArgDef kHoldersArgs[] = {
    {"factor", "因子", Arg::Str, {}, 0, 0, {}, kFactorDesc},
    {"side", "端", Arg::Str, sv{"top"}, 0, 0, kSides, "看哪端: top = 做多端 (最高组 G20) / bottom = 最低组 G1; 给 date 时两端都列, 不看它"},
    {"n", "只数", Arg::Int, int{12}, 1, 30, {}, "列几只 (给 date 时两端各列几只)"},
    {"from", "起日", Arg::Str, sv{""}, 0, 0, {}, "可选: 只看此日 (YYYY-MM-DD) 及之后; 空 = 评估期首日 (给 date 时不给)"},
    {"to", "止日", Arg::Str, sv{""}, 0, 0, {}, "可选: 只看此日及之前; 空 = 评估期末日 (给 date 时不给)"},
    {"date", "日期", Arg::Str, sv{""}, 0, 0, {}, "可选: 交易日 YYYY-MM-DD (须在评估期内); 给了就不统计全期, 改看这一天 time 那一行的截面"},
    {"time", "时刻", Arg::Str, sv{""}, 0, 0, {}, "给 date 时: 日内层哪一行, 写该行的行末时刻 HH:MM (如 10:30); 日层不填"},
    {"exprs", "特征式", Arg::Strs, EmptyArr{}, 0, 3, {}, "给 date 时可选: 一并列出的特征式 (写法同 view_feature)"}};
constexpr ArgDef kResponseArgs[] = {{"factor", "因子", Arg::Str, {}, 0, 0, {}, kFactorDesc},
                                    {"side", "端", Arg::Str, sv{"top"}, 0, 0, kSides, kSideDesc},
                                    {"split", "切分", Arg::Str, sv{"none"}, 0, 0, kSplitResp, "切开看: none 不切 / tod 按开仓时段 (日层无时段, 同 none)"},
                                    {"from", "起日", Arg::Str, sv{""}, 0, 0, {}, kFromDesc},
                                    {"to", "止日", Arg::Str, sv{""}, 0, 0, {}, kToDesc}};
constexpr ArgDef kStockArgs[] = {
    {"code", "代码", Arg::Str, {}, 0, 0, {}, "6 位代码或 代码.交易所 (如 000001 / 000001.SZ)"},
    {"date", "日期", Arg::Str, sv{""}, 0, 0, {}, "看哪一天的逐行走势: 交易日 YYYY-MM-DD (须在评估期内; 日层不可用); 空 = 看多日"},
    {"from", "起日", Arg::Str, sv{""}, 0, 0, {}, "多日的首日 YYYY-MM-DD; 空 = 末日往前共 20 个交易日 (给 date 时不给)"},
    {"to", "止日", Arg::Str, sv{""}, 0, 0, {}, "多日的末日 YYYY-MM-DD; 空 = 评估期末日 (给 date 时不给)"},
    {"factor", "因子", Arg::Str, sv{""}, 0, 0, {}, "可选: 叠加看的因子, 写法同其他观察工具的 factor"},
    {"exprs", "特征式", Arg::Strs, EmptyArr{}, 0, 4, {}, "可选: 叠加看的特征式 (写法同 view_feature; 多日取各日收盘行的值)"},
    {"rows", "逐行时段", Arg::Str, sv{""}, 0, 0, {}, "给 date 时可选: 逐行细看的时段 HH:MM-HH:MM (按行末时刻, 含两端, 至多 {{stock_rows}} 行); 给了另附逐行表"}};
constexpr ArgDef kExplainArgs[] = {{"factor", "因子", Arg::Str, {}, 0, 0, {}, kFactorDesc},
                                   {"exprs", "基准式", Arg::Strs, EmptyArr{}, 0, 4, {}, "可选: 另加的基准特征式 (写法同 view_feature; 例: 主动买卖失衡、价差、市值), 与内置基准一起剥离"},
                                   {"from", "起日", Arg::Str, sv{""}, 0, 0, {}, kFromDesc},
                                   {"to", "止日", Arg::Str, sv{""}, 0, 0, {}, kToDesc}};
constexpr ArgDef kBookArgs[] = {
    {"code", "代码", Arg::Str, {}, 0, 0, {}, "6 位代码或 代码.交易所"},
    {"date", "日期", Arg::Str, {}, 0, 0, {}, "交易日 YYYY-MM-DD (有逐笔数据的日子, 不限评估期)"},
    {"time", "窗口", Arg::Str, {}, 0, 0, {}, "重放窗口 HH:MM-HH:MM 或 HH:MM:SS-HH:MM:SS (左闭右开), 在 09:15–11:30 / 13:00–15:00 内 (可跨午休), 至多 {{book_mins}} 分钟交易时间; 含 09:15–09:25 / 14:57–15:00 即看开盘 / 收盘集合竞价"},
    {"step", "步长", Arg::Int, int{0}, 0, 600, {}, "逐时表每行几秒; 0 = 自动 (窗口分成不超过 {{book_rows}} 行的整齐秒数)"},
    {"at", "剖面时刻", Arg::Str, sv{""}, 0, 0, {}, "可选: 全簿剖面的时刻 HH:MM:SS (取该秒末的簿, 须在窗口内); 空 = 窗口最后一秒"},
    {"big", "大单门槛", Arg::Int, int{0}, 0, 100000, {}, "大单门槛 (万元, 按委托额); 0 = 当日全部新挂单额的 99 分位"},
    {"n", "事件数", Arg::Int, int{20}, 1, 40, {}, "大单事件列几条 (按额取最大的, 再按时序列)"}};
constexpr ArgDef kLeavesArgs[] = {{"query", "关键词", Arg::Str, {}, 0, 0, {}, "关键词, 查叶名 / 中文名 / 公式 / 说明; 空格隔开的几个须同时出现 (英文不分大小写; 至多 3 个字母数字的短词如 ep / pb 只认整词), 都含的没有则列含任一词的"},
                                  {"n", "组数", Arg::Int, int{30}, 1, 60, {}, "列几组 (同组 = 只差计量 / 阈值的叶)"},
                                  {"skip", "跳过", Arg::Int, int{0}, 0, 9999, {}, kSkipDesc}};
constexpr ArgDef kListArgs[] = {{"query", "关键词", Arg::Str, sv{""}, 0, 0, {}, kListQueryDesc},
                                {"n", "个数", Arg::Int, int{20}, 1, kListTop, {}, "列几个"},
                                {"skip", "跳过", Arg::Int, int{0}, 0, 9999, {}, kSkipDesc}};
constexpr ArgDef kNotesArgs[] = {
    {"kind", "类", Arg::Str, sv{""}, 0, 0, kNoteKindChoices,
     "哪类 (同 note 的 op): insight 发现 / feature 特征申请 / issue 反馈; 空 = 各类的条数与最近几条的标题"},
    {"scope", "范围", Arg::Str, sv{"all"}, 0, 0, kNoteScopes, "all = 全部 / here = 只看本作用域 (池 / 层 / 持有期) 提的"},
    {"query", "关键词", Arg::Str, sv{""}, 0, 0, {}, "关键词, 查标题与正文; 空格隔开的几个须同时出现 (英文不分大小写); 空 = 不限"},
    {"n", "条数", Arg::Int, int{15}, 1, kNotesTop, {}, "每类列几条 (新到旧)"},
    {"skip", "跳过", Arg::Int, int{0}, 0, 9999, {}, "每类跳过最新的几条 (接着看上次没列到的; 没列完时结果末尾会给)"}};
constexpr ArgDef kReportsArgs[] = {
    {"query", "关键词", Arg::Str, sv{""}, 0, 0, {}, "关键词 (查哪见 in); 空格隔开的几个须同时出现 (英文不分大小写), 都含的没有则列含任一词的; 空 = 不限"},
    {"in", "查哪", Arg::Str, sv{"tag"}, 0, 0, kDocIns, "query 查哪: tag 标注 (id 里的日期·机构·系列·标题 / 结论 / 因子名) / text 全文 (须给 query; 另给命中处的小节与片段)"},
    {"stage", "阶段", Arg::Str, sv{""}, 0, 0, kStages, "涉及的流水线阶段; 空 = 不限"},
    {"approach", "流派", Arg::Str, sv{""}, 0, 0, {}, "流派 code (见分面的 阶段 → 流派); 空 = 不限"},
    {"asset", "资产", Arg::Str, sv{""}, 0, 0, kAssets, "资产; 空 = 不限"},
    {"freq", "频率", Arg::Str, sv{""}, 0, 0, kDocFreqs, "所用数据的频率 (l1 快照 / l2 逐笔 / minute 分钟 / mixed 混频); 空 = 不限"},
    {"genre", "体裁", Arg::Str, sv{""}, 0, 0, kDocGenres, "体裁: framework 体系搭建 / research 原创研究 / handbook 因子全集测试 / review 综述与文献解读; 空 = 不限"},
    {"n", "篇数", Arg::Int, int{10}, 1, 40, {}, "列几篇"},
    {"skip", "跳过", Arg::Int, int{0}, 0, 9999, {}, kSkipDesc}};
constexpr ArgDef kFactorsArgs[] = {
    {"query", "关键词", Arg::Str, sv{""}, 0, 0, {}, "关键词, 查因子名 / 公式 / 定义摘录; 空格隔开的几个须同时出现 (英文不分大小写), 都含的没有则列含任一词的; 空 = 不限"},
    {"family", "风格", Arg::Str, sv{""}, 0, 0, kFamilies, "风格桶 (microstructure = 订单流 / 订单簿 / 日内结构); 空 = 不限"},
    {"period", "数据周期", Arg::Str, sv{""}, 0, 0, kPeriods, "构造所用原始数据的周期含它 (second 逐笔 / 快照, intraday 分钟); 空 = 不限"},
    {"horizon", "预测期", Arg::Str, sv{""}, 0, 0, kPeriods, "预测期; 空 = 不限"},
    {"approach", "流派", Arg::Str, sv{""}, 0, 0, {}, "出处研报的因子构造流派 (L1_factor 下的流派 code, 见 doc.reports 的分面); 空 = 不限"},
    {"asset", "资产", Arg::Str, sv{""}, 0, 0, kAssets, "出处研报的资产; 空 = 不限"},
    {"sort", "排序", Arg::Str, sv{"ic"}, 0, 0, kFactorSorts, "排序: ic = |RankIC| (没有则 |IC|) / icir = |ICIR| / ls = 多空年化 / new = 研报新到旧; 没有该统计的排后"},
    {"n", "个数", Arg::Int, int{12}, 1, 40, {}, "列几个"},
    {"skip", "跳过", Arg::Int, int{0}, 0, 9999, {}, kSkipDesc}};
constexpr ArgDef kReadArgs[] = {
    {"id", "研报", Arg::Str, {}, 0, 0, {}, "研报 id (检索结果里反引号中的那串; 能唯一对上的一段也行)"},
    {"part", "部分", Arg::Str, sv{"card"}, 0, 0, kReadParts, "读哪部分: card 标注卡 / outline 目录 / text 原文"},
    {"sec", "节", Arg::Int, int{0}, 0, 999, {}, "text: 从第几节读起 (outline 的节号)"},
    {"skip", "跳过", Arg::Int, int{0}, 0, 1000000, {}, "跳过已读过的 (接着读上次没读完的; 没读完时结果末尾会给): card 跳过前几个因子 (0 = 整卡), text 跳过该节开头多少字"}};
constexpr ArgDef kEvalArgs[] = {
    {"name", "英文名", Arg::Str, {}, 0, 0, {}, "英文名: 仅 [A-Za-z0-9_], ≤ 64, 作文件名, 不能与已有的重复"},
    {"name_cn", "中文名", Arg::Str, {}, 0, 0, {}, "中文名: 1..10 字, 每字为汉字或 ASCII 字母数字 / #"},
    {"expr", "模板", Arg::Str, {}, 0, 0, {}, "模板 (待搜参数写裸键 d / k / k2 / w)"},
    {"note", "思路", Arg::Str, {}, 0, 0, {}, "思路: 检验什么机制或相对基准改了哪一处"}};
constexpr ArgDef kFinishArgs[] = {
    {"name", "英文名", Arg::Str, sv{""}, 0, 0, {}, "提交入库的已评候选英文名 (本作用域历次会话的都可以); 空 = 不提交只结束 (没有可交的候选时)"}};
constexpr ArgDef kFeatureReqArgs[] = {
    {"title", "标题", Arg::Str, {}, 0, 0, {}, "一句话: 要的是什么量 (例: 撤单前挂单存续时长的分布)"},
    {"define", "定义", Arg::Str, {}, 0, 0, {}, "怎么算: 哪类原料 (lob 逐笔 / 委托 / 撤单 / 快照; bar K 线 / 量额; fund 财务 / 估值 / 风格)、口径 (哪一侧 / 哪个周期)、窗口与归一、在哪个时点可见"},
    {"mechanism", "机制", Arg::Str, {}, 0, 0, {}, "它刻画的是什么 (谁的什么行为 / 什么价量状态 / 什么样的票), 为什么可能预示后续收益; 你打算拿它验证什么"},
    {"gap", "缺口", Arg::Str, {}, 0, 0, {}, "现有的叶为什么不够: 读过哪些族卡、查过哪些叶, 差在哪 (口径 / 维度 / 时点 / 根本没有)"},
    {"ref", "附议", Arg::Str, sv{""}, 0, 0, {}, kRefDesc}};
constexpr ArgDef kInsightArgs[] = {
    {"title", "标题", Arg::Str, {}, 0, 0, {}, "一句话结论 (被证实或被证伪的都算; 例: 尾盘 14:30 后主动买大单的信号在次日开盘前兑现完)"},
    {"evidence", "证据", Arg::Str, {}, 0, 0, {}, "证据: 哪个调用 (工具 + 因子 / 参数) 看到了哪些数; 有对照的写对照"},
    {"reach", "适用范围", Arg::Str, {}, 0, 0, {}, "适用范围: 在什么条件下成立 (本作用域 / 某类票 / 某时段 / 某类盘面), 哪里没验证过"},
    {"use", "含义", Arg::Str, {}, 0, 0, {}, "对挖因子意味着什么: 该做什么、别做什么"},
    {"ref", "附议", Arg::Str, sv{""}, 0, 0, {}, kRefDesc}};
constexpr ArgDef kIssueArgs[] = {
    {"title", "标题", Arg::Str, {}, 0, 0, {}, "一句话"},
    {"type", "类型", Arg::Str, {}, 0, 0, kIssueTypes, "bug 工具结果不对 / idea 对规则、系统或工具的改进建议 (含要个新工具、给现有工具加功能)"},
    {"detail", "详情", Arg::Str, {}, 0, 0, {}, "bug: 工具 + 参数 + 看到了什么 + 预期是什么; idea: 现在怎样、改成怎样、为什么 (要工具的: 想给什么参数、看到什么, 拿它验证什么机制, 现有工具试过哪些调用、差在哪)"},
    {"ref", "附议", Arg::Str, sv{""}, 0, 0, {}, kRefDesc}};
constexpr ArgDef kAskArgs[] = {{"questions", "问题", Arg::Questions, {}, 1, 8, {}, "问题数组, 每题 {\"prompt\": 题干, \"options\": [2..5 个字符串], \"multiple\": 可多选 (缺省 false), \"recommended\": [推荐的选项下标]}"}};

constexpr ToolDoc kDocs[] = {
    {Tool::ViewFeature, kFeatureArgs,
     "看特征长什么样: 池内分布 (分位) / 日内轮廓 (各行截面中位数; 日频慢变量不列) / 方差来自哪 (资产间 · 日间 · 日内) / 持续性 (同一资产的自相关) / 与本持有期收益的截面 rIC; "
     "给多个时附两两截面相关. 造新特征前先看原料, 造完看它是否如你所想",
     "每个式子一节 (写错的式子在它那节给原因, 其余照算): 有效占比 · 均值 · 标准差 / 方差来自 (截到 1~99% 分位) / 持续性 (去资产均值后同一资产的自相关) / "
     "rIC (原向, 逐行截面 Spearman 的均值; t 未折算行间重叠, 偏大) 与分时段 rIC / 日内轮廓 (各行截面中位数取日间中位数; 日层为逐日中位数) / 分位表; "
     "多个时另一节两两截面秩相关 (逐行 Spearman 的均值)",
     "原料的分布 / 日内轮廓 / 方差来源 / 持续性 / rIC, 多个时两两相关"},
    {Tool::ViewBook, kBookArgs,
     "逐笔重放一只股票一天里的一段 (至多 {{book_mins}} 分钟; 不经特征库, 任何有逐笔数据的日子都能看): 逐时表 (每行 step 秒: 末买一卖一 / 价差 / 末价 / 主动买卖额 / 新挂与撤单额 (分买卖侧) / 前五档挂单额, "
     "竞价段另有预撮合参考价与未匹配额), 大单事件 (≥ 门槛的新挂 / 撤单 / 被吃完, 带距盘口几档与挂了多久; 一个主动单连吃多个价位的扫单), 某一秒的全簿剖面 (盘口两侧各若干价位的挂单额). "
     "用来亲眼看特征叶背后的行为: 大单是挂在盘口还是远处、挂多久撤、被谁吃; 撤单是不是集中在价格变动之前; 主动扫单之后盘口怎么补; 竞价里谁在挂撤. "
     "挑 view_trades 明细 / view_holders 截面里的票与时刻来看",
     "当日与窗口概况 + 逐时表 (主买 / 主卖 = 主动成交额, 挂 / 撤 = 新挂 / 撤单额, 五档 = 前 5 价位挂单额; 竞价段另有参考价 / 匹配额 / 未匹配额 (+ 买剩 − 卖剩)) + "
     "大单事件 (计数; 额最大的若干起按时序: 侧 = 委托所在侧, 扫单的侧 = 主动方, 距盘口 = 与上一秒末同侧最优价差几跳 (0 在盘口, + 在盘口后方, − 越过盘口), "
     "寿命 = 挂出到撤 / 吃完的交易秒) + 全簿剖面 (盘口两侧各至多 8 价位). 额一律万元, 价差 / 距盘口按 0.01 元一跳",
     "逐笔重放: 大单挂撤 / 扫单 / 全簿剖面"},
    {Tool::EvalFactor, kEvalArgs,
     "把一个模板落成候选文件并回测: Search (采样自由参数, 每点按中位 {{target}} 定方向打分, 最高的一个成权重) → 权重全量分层回测. "
     "与已有候选同式 (含只换截面根 CsRank / CsNormRank / CsZ) 或算子超 {{max_ops}} 个的不落",
     "结局: 未落文件的原因 / BROKEN / 无权重 (没有一个点算得出滚动窗) / 最佳权重的具体式 (负 = 已整体取反, 式前写 -) + 频率 · 预测周期 + 各权重的统计 "
     "(rIC · mono · 中位 {{target}} · 每期毛多 / 毛空 / 毛多空 / 净多空 · 成本 = 每期单边换手 买 / 卖 × 各侧费率 (固定冲击 + 税佣)) + 是否达入库门槛 ({{gate_name}}) + 最佳权重的分年中位 {{target}} 与年换手 + Search 概况 (点数 · 中位 {{target}} 最高 / 次高 / 各点中位); "
     "最后两张正负柱图 (上行 |值| 的柱, 下行对齐写号): 最佳权重的累计分层 (G1 → G20 各组超额的对数累计) 与分年 rIC (年内 rIC 均值)",
     "模板落成候选: Search 采样自由参数 → 最佳权重全量分层回测"},
    {Tool::ViewExplain, kExplainArgs,
     "看因子是不是已知量的影子: 内置基准 (日内层: 近 5 / 30 行收益 (只列短于一日的窗)、当日至今收益、前 1 / 5 日收益、当日至今成交额、当日至今振幅、日内位置、价格; 日层: 当日 / 5 日 / 20 日收益、成交额、振幅、价格) "
     "加你给的特征式, 每个给与因子的截面秩相关、它自身的 rIC、只剥掉它之后因子剩下的 rIC; 再把全部基准一起剥掉 (每行截面回归取残差), 给剩余部分与原因子的 rIC / mono / 多空 对照. "
     "新方向起步、每次显著改进后都看一次: 剥掉之后还剩下的才是新信息, 被哪个基准吃掉就说明它是谁的影子",
     "抽样行数 + 基准表 (与因子的相关 / 基准自身 rIC / 只剥它后的因子 rIC) + 全部基准一起剥 (平均 R² · 剩余部分 rIC; 原因子与剩余部分的分层对照). "
     "每行取在池、标签有效且全部基准有值的格; 收益类基准 = 对数收益减同行在池均值 (跨日按昨收接); 相关与 rIC 都是逐行截面 Spearman 的均值; "
     "分层对照按标签逐行近似分组 (组内开仓可买的格的等权均值, 不追续持链), 只作两行之间对照",
     "剥掉内置基准 (短期收益 / 成交额 / 振幅 / 价格等) 后还剩多少 rIC, 看是不是已知量的影子"},
    {Tool::ViewLayers, kLayersArgs,
     "看因子的 20 组分层: 每组每期超额 / mono / 多空 / rIC, 做多端与最低组各贡献多少; 两端组内再截最极端的 50% / 20% / 5% 看尾部 (越极端越强 = 信号集中在极值, "
     "可加强截面根的区分度; 尾部反而回落 = 极值多是事件 / 数据噪声); 切开看分层在哪些时段 / 月份成立、哪些失效; 给 cond 再按条件三等分看各段的分层",
     "全期 20 组 + 两端尾部表 (两端组内按池内秩再截更极端的一截, 同一份真持有判据, 满仓按宽度折算) + 切分时每段一行 (行数 / mono / 多空 / rIC / 首中末组) + "
     "给 cond 时条件三段各一行 (抽样行上算: 每行按条件值三等分, 条件离散时并列落同一段, 段内按因子分位重分 20 组; 组超额 = 组内开仓可买的格的等权均值, 不追续持链、"
     "不按满仓折算, 与真持有口径略有出入; 抽样行少, 段间比较以 rIC 为主); 切分或给 cond 时全期部分照给, 不必另调一次不切的",
     "20 组分层 + 两端尾部, 按时段 / 月份 / 条件切开看在哪成立"},
    {Tool::ViewResponse, kResponseArgs,
     "看因子一端开仓前后全池平均的价格路径 (事件研究, 与分层回测同一份持仓): 以真持有段的开仓行为零点, 开仓前若干时点到开仓的累计超额 (因子是不是过去价格的影子: 反转 / 动量) "
     "与开仓后到若干时点的累计超额 (收益何时到、多快衰减、持有期是否合适), 各时点的因子分位 (信号能持续多久), 附开仓行因子分位与此前收益的截面相关; 可按开仓时段切开",
     "段数与开仓行因子分位跟此前收益的截面秩相关 (≈ −1 = 短期反转的代理, ≈ +1 = 动量的代理) + 时点表 (段数 / 累计超额 ± 按开仓日聚类的标准误 / 为正占比 / 因子分位) + 切分时的时段表. "
     "事件 = 真持有段 (同 view_trades merge=run) 的开仓行, 零点 = 开仓行收盘价; 累计超额 = 对数收益减同行在池均值逐行累计 (跨日按昨收接, 不含除权缺口, 没价的行记 0), "
     "开仓前的点 = 该点到开仓, 开仓后的点 = 开仓到该点",
     "事件研究: 开仓前后累计超额, 判断反转 / 动量影子、收益何时到、多快衰减"},
    {Tool::ViewTrades, kTradesArgs,
     "看因子一端真持有过的仓位 (与分层回测同一份持仓判据, 建不了仓的不算): 段收益的分布与集中度, 按开仓时段 / 标签 (涨跌停附近 · 当日大涨大跌 · 日内高低位 · 放量 · "
     "竞价段 · 尾盘) 的格占比提升 (本端真持有格对池内格) 与格超额 (按格加权, 与分层组超额同口径), 再列若干段的明细 (代码与日期可接 view_stock). 汇总与两张表看收益从哪类情形来、亏在哪类情形; "
     "明细只用来挑票对着盘面看机制, 尾部个例 (worst / best) 多是个股事件或数据缺失, 不代表信号",
     "汇总 (段超额 = 段内各格超额的均值, 段间不按行数加权, 可与格超额均值异号; 集中度按段贡献 = 段超额 × 行数) + 时段表 + 标签表 (这两张的超额按格加权, "
     "加回去即格超额均值, 与分层组超额同口径; 胜率按段) + 明细表; 给 tod 只看该时段 (看收益集中在开盘还是尾盘)",
     "真持有仓位的收益从哪类情形来 (时段 / 涨跌停 / 放量等标签)"},
    {Tool::ViewHolders, kHoldersArgs,
     "看哪些资产落在因子一端. 不给 date = 统计全期: 哪些资产最常落在 side 那端 (本端行数 / 占其在池行的比例 / 涉及天数 / 平均连续行数 / 本端持仓平均超额), 附集中度, "
     "看因子是否只在少数票上起作用、在挑哪类票. 给 date = 看那一天 time 那一行的截面: 因子分位最高 / 最低的各 n 只 (分位 · 组 · 是否真持有 · 当日涨跌 · 本行涨跌 · 日内位置 · "
     "当日至此成交额 · 后续超额 · 盘面标签 · 特征值), 中间夹一行池中位作对照, 附各列与因子分位的截面秩相关, 看同一时刻两端各是什么样的票 (同涨同跌的一批? 刚异动的? 小票?); "
     "与 view_trades 的明细互补: 那里是一只票的一段, 这里是一个时刻的全池",
     "不给 date: 集中度一行 + 资产表; 给 date: 本行概况 + 截面秩相关一行 + 两端表 (中夹池中位; 后续超额 = 本行开仓的持有期收益 − 在池均值)",
     "哪些票最常落在一端 + 集中度; 给 date 看某时刻全池两端各是什么票"},
    {Tool::ViewStock, kStockArgs,
     "看一只股票, 对照盘面现象与因子何时高、何时低. 给 date = 那一天的逐行走势: 价 / 量 / 因子分位 / 特征的火花线, 加分段表 (竞价段 + 每段约 30 分钟: 涨跌 / 段内高低 / 量占比 / 因子分位 / "
     "后续持有期超额 / 特征段末值); 再给 rows 另附该时段逐行表 (价 / 涨跌 / 高低 / 量额 / 因子分位与组 / 后续超额 / 特征值), 对着分钟看机制里说的那个行为是否真的发生. "
     "不给 date = 连续多日 (至多 {{stock_days}} 日) 的日级概况: 每日一行 (涨跌 / 振幅 / 成交额 / 在池 / 因子日均与收盘分位 / 两端行数 / 收盘开仓的后续超额 / 特征收盘值), 附日级火花线",
     "给 date: 当日概况 + 火花线 + 分段表 (+ 逐行表: 涨跌 = 对上一行收盘, 当日 = 对昨收, 额 万元); 不给: 日级火花线 + 逐日表",
     "给 date: 单票一天的分段 / 逐行走势; 不给: 多日的日级概况; 叠加因子与特征对照盘面"},
    {Tool::FindLeaves, kLeavesArgs,
     "查特征叶的公式与说明 (系统提示的特征表只列族卡、叶名与中文名): 用一个陌生的叶之前查清它怎么算、什么单位、在哪个时点可见、落盘值是不是原量. "
     "只差计量 (额 / 量 / 笔) 或阈值 / 窗口的同组叶合成一行, 公式与说明按组内首个写",
     "命中的叶数与组数 + 组行 (叶 (同组写成花括号式, 列出整组) / 中文名 / 公式 / 说明 / 落盘值; 公式与说明按组内首个命中的写, 其余照族卡换词); 零命中时给各词单独的命中数; 没列完时末尾给接着看的 skip",
     "查特征叶的公式 / 单位 / 可见时点 / 落盘值"},
    {Tool::FindTried, kListArgs,
     "列本作用域已评过的候选 (历次会话累积, 只列同一评估期的), 按 score (中位 {{target}}) 降序; 给 query 只列命中的; 可作起点接着做",
     "每个候选: 模板 + 思路 + 结局 (权重只写自由参数的取值) + 是否达入库门槛; 没列完时末尾给总数与接着看的 skip",
     "列本作用域已评过的候选 (按 score 降序)"},
    {Tool::FindLibrary, kListArgs,
     "列正式因子库里同一评估期、超额口径且算子不超上限、在本持有期有统计的因子, 按 score (中位 {{target}}) 降序; 给 query 只列命中的; 可作起点接着做",
     "每个因子: 模板 + 思路 + 最佳权重; 本持有期无统计的只报个数; 没列完时末尾给总数与接着看的 skip",
     "列正式因子库里同评估期的因子 (按 score 降序)"},
    {Tool::FindNotes, kNotesArgs,
     "查历次会话 (各作用域) 留下的全局记录: 发现 / 特征申请 / 反馈 (即 note 组提的三类). 起步时看前人的发现 (别重走证伪过的路); 提交记录前先查同类, 已有的用 ref 附议或补充, 不要重提",
     "不给 kind: 各类条数 + 每类最近几条的标题; 给 kind: 逐条全文 (编号 / 时间 / 作用域 / 附议关系 / 各字段); 每类没列完时给接着看的 skip",
     "查全局记录 (发现 / 特征申请 / 反馈)"},
    {Tool::FindHelp, {}, "交回 find 组各 op 的完整说明", "各 op 一节: 用途 / 参数 (类型 · 缺省 · 含义) / 返回", "本组各 op 的完整说明 (参数 / 返回)"},
    {Tool::DocReports, kReportsArgs,
     "查研报: 先给命中研报的分面 —— 阶段 → 流派树 (篇数) / 机构 / 年份 / 价值 (我们对研报的判断: high 可直接复用 / medium 有参考 / low 有水分), 再列研报. "
     "不带条件 = 全库版图; 从上往下逐层加条件 (阶段 → 流派 → 关键词) 收窄到感兴趣的几篇, 再用 doc.read 读",
     "分面 (阶段 → 流派的篇数: 一篇可落多处) + 研报行 (id / 价值 / 主阶段 / 流派 / 因子数 / 首条结论; 全文检索另给命中数与片段; 全文检索命中处多的在前, 再按价值高在前, 同价值新在前); "
     "没列完时末尾给接着看的 skip",
     "查研报 (阶段 → 流派 → 关键词逐层收窄; 不带条件 = 全库版图)"},
    {Tool::DocFactors, kFactorsArgs,
     "查研报里提出过的因子: 先给命中因子的分面 (类别 / 出处流派 / 数据周期 × 预测期), 再列因子 (名 / 类别 / 方向 / 数据周期 → 预测期 / 原文统计 / LaTeX 公式). "
     "造新特征或换思路前先查别人怎么定义同类东西、背后讲的什么机制. 统计是原文在其自己股票池与预测期 (多为月度) 上的数, 只用来理解机制, 与本会话的回测不可比",
     "分面 + 因子行 (出处研报 id 可接 doc.read); 没列完时末尾给接着看的 skip",
     "查研报里提出过的因子 (定义与机制; 原文统计不可比)"},
    {Tool::DocRead, kReadArgs,
     "读一篇研报: card 是标注卡 (各阶段的流派与设定 / 结论 / 库内前作与被引 / 因子与公式), 先看它判断值不值得细读; 要细节看 outline (节号 · 标题 · 字数) 挑节, "
     "再用 text 从那节读原文 (图片已去, 表格与公式保留); 每次读到字数上限为止",
     "标注卡 / 目录 / 原文一段; 没读完时末尾给接着读的 sec / skip",
     "读一篇研报 (标注卡 → 目录 → 原文)"},
    {Tool::DocHelp, {}, "交回 doc 组各 op 的完整说明", "各 op 一节: 用途 / 参数 (类型 · 缺省 · 含义) / 返回", "本组各 op 的完整说明 (参数 / 返回)"},
    {Tool::NoteInsight, kInsightArgs,
     "记下一条被观察 / 回测证实或证伪的规律 (市场微观结构、某类叶或算子的脾性、哪条路走不通), 对别的因子与后续会话也有用的才记",
     "编号",
     "记一条证实或证伪的规律 (带证据与适用范围)"},
    {Tool::NoteFeature, kFeatureReqArgs,
     "申请一个新特征叶: 想刻画的量 (lob / bar / fund 任一类) 现有叶没有、只能近似, 或信号卡在天花板要新信息源. 研究员据此加叶; 提完本会话照常用现有的叶接着做",
     "编号",
     "申请新特征叶 (现有叶没有或只能近似)"},
    {Tool::NoteIssue, kIssueArgs,
     "报工具结果不对 (bug)、对规则 / 系统 / 工具的改进建议 (idea: 哪条规则卡住了你、哪个结果不好读、哪里浪费了步数; 验证机制要看的东西现有工具看不到, 或要拼几个调用、绕弯才看到, "
     "就要个新工具或给现有工具加功能). 研究员据此改规则、加工具; 提完照常接着做",
     "编号",
     "报 bug / 提改进建议或要新工具 (idea)"},
    {Tool::NoteHelp, {}, "交回 note 组各 op 的完整说明", "各 op 一节: 用途 / 参数 (类型 · 缺省 · 含义) / 返回", "本组各 op 的完整说明 (参数 / 返回)"},
    {Tool::AskHuman, kAskArgs,
     "向研究员提问 (每题带推荐), 等他选答. 只在关键分岔问研究员才能定的事 (起步方向、换手与 rIC 取舍等); 系统提示已定的不问也不确认. "
     "研究员每题都能选 \"其他\" 自己写, 还能附言, 所以选项不必穷举, 不要列 \"其他\" / \"由你决定\" 之类的兜底项",
     "每题的选择 (没照推荐的附上推荐) + 附言",
     "关键分岔问研究员 (起步方向 / 换手与 rIC 取舍)"},
    {Tool::Finish, kFinishArgs,
     "收尾: 把按 \"判优\" 挑出的最好版本提交入库 (权重的{{gate_name}}过入库门槛才入; 没过也照交, 留在会话记录里), 做完即会话结束. 只在研究透了时调; "
     "name 对不上已评候选时不提交也不结束, 改了重交",
     "入库 / 未入库的原因 + 会话结束 (name 对不上时: 原因, 会话照常)",
     "按 \"判优\" 挑出的最好版本提交入库 (过门槛才入), 会话结束"},
};
static_assert(std::size(kDocs) == kNum<Tool>);
constexpr bool docs_in_order() {
  for (size_t i = 0; i < std::size(kDocs); ++i)
    if (static_cast<size_t>(kDocs[i].id) != i)
      return false;
  return true;
}
static_assert(docs_in_order(), "kDocs 下标 = Tool");
constexpr bool briefs_ok() {
  for (const ToolDoc &d : kDocs)
    if (d.brief[0] == '\0')
      return false;
  for (const CatDef &c : kCats)
    if ((c.group != nullptr) != (c.brief[0] != '\0'))
      return false;
  return true;
}
static_assert(briefs_ok(), "每个工具与每个组都有一行用途");

bool object_of(std::string_view text, json &j, std::string &error) {
  const size_t a = text.find('{'), b = text.rfind('}');
  if (a == std::string_view::npos || b == std::string_view::npos || b < a) {
    error = "回复里没有 JSON 对象";
    return false;
  }
  j = json::parse(text.substr(a, b - a + 1), nullptr, false);
  if (j.is_discarded() || !j.is_object()) {
    error = "回复不是合法的 JSON 对象";
    return false;
  }
  return true;
}

std::string at(const std::string &k, size_t i) { return k + "[" + std::to_string(i) + "]"; }

bool questions_of(const json &v, const std::string &path, Questions &out, std::string &error) {
  out.clear();
  for (size_t i = 0; i < v.size(); ++i) {
    const std::string p = at(path, i);
    const json &q = v[i];
    if (!q.is_object()) {
      error = p + " 须是 JSON 对象";
      return false;
    }
    Question x;
    if (!q.contains("prompt") || !q["prompt"].is_string() || q["prompt"].get_ref<const std::string &>().empty()) {
      error = p + ".prompt 须是非空字符串";
      return false;
    }
    x.prompt = q["prompt"].get<std::string>();
    if (!q.contains("options") || !q["options"].is_array() || q["options"].size() < 2 || q["options"].size() > 5 ||
        !std::all_of(q["options"].begin(), q["options"].end(), [](const json &o) { return o.is_string() && !o.get_ref<const std::string &>().empty(); })) {
      error = p + ".options 须是 2..5 个非空字符串的数组 (每项一句话写完这个决定, 不是对象)";
      return false;
    }
    for (const json &o : q["options"])
      x.options.push_back(o.get<std::string>());
    if (q.contains("multiple")) {
      if (!q["multiple"].is_boolean()) {
        error = p + ".multiple 须是布尔";
        return false;
      }
      x.multiple = q["multiple"].get<bool>();
    }
    x.recommended.assign(x.options.size(), false);
    bool ok = q.contains("recommended") && q["recommended"].is_array();
    if (ok) {
      const json &r = q["recommended"];
      ok = x.multiple ? !r.empty() : r.size() == 1;
      for (const json &k : r) {
        ok = ok && k.is_number_integer() && k.get<int64_t>() >= 0 && k.get<int64_t>() < static_cast<int64_t>(x.options.size()) &&
             !x.recommended[k.get<size_t>()];
        if (ok)
          x.recommended[k.get<size_t>()] = true;
      }
    }
    if (!ok) {
      error = p + ".recommended 须是选项下标数组 (从 0 起, 不重复; 单选恰 1 个, 多选至少 1 个)";
      return false;
    }
    out.push_back(std::move(x));
  }
  return true;
}

bool check(const ArgDef &a, const json &v, const std::string &path, std::string &error) {
  const auto fail = [&](std::string why) {
    error = path + " " + std::move(why);
    return false;
  };
  switch (a.type) {
  case Arg::Str: {
    if (!v.is_string())
      return fail("须是字符串");
    const std::string &s = v.get_ref<const std::string &>();
    if (s.empty() && a.empty_ok())
      return true;
    if (!a.choices.empty()) {
      if (!std::ranges::contains(a.choices, sv(s)))
        return fail("须是 " + text::join(a.choices, "|") + " 之一");
    } else if (s.empty()) {
      return fail("不能为空");
    }
    return true;
  }
  case Arg::Int:
    if (!v.is_number_integer() || v.get<int64_t>() < a.lo || v.get<int64_t>() > a.hi)
      return fail("须是 " + std::to_string(a.lo) + ".." + std::to_string(a.hi) + " 的整数");
    return true;
  case Arg::Bool:
    return v.is_boolean() || fail("须是布尔");
  case Arg::Obj:
    return v.is_object() || fail("须是 JSON 对象");
  case Arg::Strs:
    if (!v.is_array() || v.size() < static_cast<size_t>(a.lo) || v.size() > static_cast<size_t>(a.hi))
      return fail("须是 " + std::to_string(a.lo) + ".." + std::to_string(a.hi) + " 个字符串的数组");
    for (const json &x : v)
      if (!x.is_string() || x.get_ref<const std::string &>().empty())
        return fail("的每项须是非空字符串");
    return true;
  case Arg::Questions: {
    if (!v.is_array() || v.size() < static_cast<size_t>(a.lo) || v.size() > static_cast<size_t>(a.hi))
      return fail("须是 " + std::to_string(a.lo) + ".." + std::to_string(a.hi) + " 个问题的数组");
    Questions qs;
    return questions_of(v, path, qs, error);
  }
  }
  return true;
}

bool texty(const json &v) {
  return v.is_string() || (v.is_array() && std::all_of(v.begin(), v.end(), [](const json &x) { return x.is_string(); }));
}
std::string joined(const json &v) {
  if (v.is_string())
    return v.get<std::string>();
  std::string s;
  for (size_t i = 0; i < v.size(); ++i)
    s += (i ? ", " : "") + v[i].get_ref<const std::string &>();
  return s;
}
std::string brief(const json &v) {
  return !texty(v) ? v.dump() : v.is_string() ? joined(v)
                                              : "[" + joined(v) + "]";
}

std::string arg_type(const ArgDef &a) {
  switch (a.type) {
  case Arg::Str:
    return !a.choices.empty() ? "取 " + text::join(a.choices, "|") : "字符串";
  case Arg::Int:
    return "整数 " + std::to_string(a.lo) + ".." + std::to_string(a.hi);
  case Arg::Bool:
    return "布尔";
  case Arg::Strs:
    return "字符串数组, " + std::to_string(a.lo) + ".." + std::to_string(a.hi) + " 个";
  case Arg::Obj:
    return "JSON 对象";
  case Arg::Questions:
    return "数组, " + std::to_string(a.lo) + ".." + std::to_string(a.hi) + " 题";
  }
  assert(false && "未知参数类型");
  return {};
}

json default_json(const ArgDef &a) {
  assert(!a.required() && !a.unset());
  if (const auto *s = std::get_if<sv>(&a.def))
    return json(*s);
  if (const auto *n = std::get_if<int>(&a.def))
    return json(*n);
  if (const auto *b = std::get_if<bool>(&a.def))
    return json(*b);
  return json::array();
}

bool is_default(const ArgDef &a, const json &v) {
  if (a.required() || a.unset())
    return false;
  return v == default_json(a);
}

} // namespace

const ToolDoc &doc(Tool t) { return kDocs[static_cast<size_t>(t)]; }

const ArgDef &ArgOf(Tool t, std::string_view key) {
  const ArgDefs as = doc(t).args;
  const auto a = std::ranges::find_if(as, [&](const ArgDef &x) { return key == x.key; });
  assert(a != as.end() && "参数表里须有这个参数");
  return *a;
}

std::string ToolText(const char *s) {
  return text::fill(s, [](std::string_view key) {
    const ConstDef *c = const_of(key);
    assert(c && "工具说明的占位须是常量 (Config kConsts)");
    return c->str();
  });
}

std::string ArgText(const ArgDef &a) {
  return "`" + std::string(a.key) + "` (" + arg_type(a) + (a.required() ? std::string(", 必填") : a.unset() ? std::string(", 可不给")
                                                                                                            : ", 缺省 " + default_json(a).dump()) +
         "): " + ToolText(a.desc);
}

json SeedJson(const ArgDef &a) {
  if (!a.required() && !a.unset())
    return default_json(a);
  switch (a.type) {
  case Arg::Str:
    return json(a.choices.empty() ? sv{} : a.choices.front());
  case Arg::Int:
    return json(a.lo);
  case Arg::Bool:
    return json(false);
  case Arg::Obj:
    return json::object();
  case Arg::Strs:
  case Arg::Questions:
    break;
  }
  return json::array();
}

std::string FieldsText(Tool t, const json &args, std::initializer_list<std::string_view> skip, std::string_view bullet) {
  std::string s;
  for (const ArgDef &a : doc(t).args) {
    if (!args.contains(a.key) || std::ranges::contains(skip, sv(a.key)))
      continue;
    if (const json &v = args.at(a.key); texty(v))
      s += std::string(bullet) + a.cn + ": " + joined(v) + "\n";
  }
  return s;
}

std::string Call::str(const char *k) const { return args.at(k).get<std::string>(); }
int Call::num(const char *k) const { return args.at(k).get<int>(); }
std::vector<std::string> Call::strs(const char *k) const { return args.at(k).get<std::vector<std::string>>(); }

std::string Call::text(size_t cap) const {
  std::string s = std::string(def(tool).id) + "(";
  bool first = true;
  for (const ArgDef &a : doc(tool).args) {
    if (!args.contains(a.key))
      continue;
    const json &v = args.at(a.key);
    if (a.type == Arg::Questions) {
      s += (first ? "" : ", ") + std::to_string(v.size()) + " 个问题";
    } else {
      if (is_default(a, v))
        continue;
      s += (first ? "" : ", ") + std::string(a.key) + "=" + (cap ? text::head(brief(v), cap) : brief(v));
    }
    first = false;
  }
  return s + ")";
}

bool ArgsOf(ArgDefs spec, std::string_view owner, const json &args, const std::string &path, json &out, std::vector<std::string> &errs) {
  const size_t n0 = errs.size();
  for (const auto &[k, v] : args.items())
    if (std::none_of(spec.begin(), spec.end(), [&](const ArgDef &a) { return k == a.key; }))
      errs.push_back(path + "." + k + ": " + std::string(owner) + " 没有这个参数 (它的参数: " + (spec.empty() ? "无" : text::join(spec, " / ", &ArgDef::key)) + ")");
  out = json::object();
  for (const ArgDef &a : spec) {
    const std::string ap = path + "." + a.key;
    if (!args.contains(a.key)) {
      if (a.required())
        errs.push_back("缺参数 " + ap);
      else if (!a.unset())
        out[a.key] = default_json(a);
    } else if (std::string why; !check(a, args[a.key], ap, why)) {
      errs.push_back(std::move(why));
    } else {
      out[a.key] = args[a.key];
    }
  }
  return errs.size() == n0;
}

bool CallOf(Tool t, const json &args, const std::string &path, Call &out, std::vector<std::string> &errs) {
  out.tool = t;
  return ArgsOf(doc(t).args, def(t).id, args, path, out.args, errs);
}

json SchemaOf(ArgDefs spec) {
  json props = json::object(), req = json::array();
  for (const ArgDef &a : spec) {
    json p = {{"description", ToolText(a.desc)}};
    switch (a.type) {
    case Arg::Str:
      p["type"] = "string";
      if (!a.choices.empty()) {
        json e = a.empty_ok() ? json::array({""}) : json::array();
        for (const sv c : a.choices)
          e.push_back(c);
        p["enum"] = std::move(e);
      }
      break;
    case Arg::Int:
      p["type"] = "integer", p["minimum"] = a.lo, p["maximum"] = a.hi;
      break;
    case Arg::Bool:
      p["type"] = "boolean";
      break;
    case Arg::Strs:
      p["type"] = "array", p["items"] = {{"type", "string"}}, p["minItems"] = a.lo, p["maxItems"] = a.hi;
      break;
    case Arg::Obj:
      p["type"] = "object";
      break;
    case Arg::Questions:
      p["type"] = "array", p["items"] = {{"type", "object"}}, p["minItems"] = a.lo, p["maxItems"] = a.hi;
      break;
    }
    if (a.required())
      req.push_back(a.key);
    else if (!a.unset())
      p["default"] = default_json(a);
    props[a.key] = std::move(p);
  }
  json s = {{"type", "object"}, {"properties", std::move(props)}};
  if (!req.empty())
    s["required"] = std::move(req);
  s["additionalProperties"] = false;
  return s;
}

namespace {

// 组工具名 → 它的类 (不是组名 = 空)
std::optional<Cat> group_named(std::string_view name) {
  for (const Cat c : kVals<Cat>)
    if (def(c).group && name == def(c).group)
      return c;
  return std::nullopt;
}

// 一组的子操作名 "leaves|tried|…"
std::string ops_of(Cat c) {
  std::string s;
  for (const Tool t : kVals<Tool>)
    if (def(t).cat == c)
      s += (s.empty() ? "" : "|") + std::string(def(t).op());
  return s;
}

// 一个工具的完整说明节 (h = 节标题的井号: 不成组的在系统提示里低类别一级, 成组的在 help 里)
std::string tool_section(Tool t, std::string_view h) {
  const ToolMeta &m = def(t);
  const ToolDoc &d = doc(t);
  std::string s = std::string(h) + " " + m.id + " — " + m.cn + "\n" + ToolText(d.desc) + "\n\n";
  if (d.args.empty()) {
    s += "参数: 无\n";
  } else {
    s += "参数:\n";
    for (const ArgDef &a : d.args)
      s += "- " + ArgText(a) + "\n";
  }
  return s + "返回: " + ToolText(d.out) + "\n\n";
}

std::string call_form(Cat c) {
  const std::string g = def(c).group;
  return "调用写 `{\"tool\": \"" + g + "\", \"args\": {\"op\": 子操作, 其余参数}}`; 结果标题与日志里写作 " + g + ".<op>(参数)";
}

// 一组在系统提示里的节: 简介 + 调用写法 + 各 op 一行用途
std::string group_section(Cat c) {
  const CatDef &k = def(c);
  std::string s = "### " + std::string(k.group) + " — " + k.group_cn + "\n" + ToolText(k.desc) + "\n\n" + call_form(c) + "; 各 op 的参数与返回用 op=help 取\n\n子操作:\n";
  for (const Tool t : kVals<Tool>)
    if (def(t).cat == c)
      s += "- `" + std::string(def(t).op()) + "` " + def(t).cn + ": " + ToolText(doc(t).brief) + "\n";
  return s + "\n";
}

// 对外露出的一项: 不成组的工具各自一项, 成组的类在其首个子工具处露出一项 (组工具)
bool shown(Tool t, bool ask) {
  const size_t i = static_cast<size_t>(t);
  const ToolMeta &m = def(t);
  const bool first = i == 0 || def(static_cast<Tool>(i - 1)).cat != m.cat;
  return (t != Tool::AskHuman || ask) && (!m.group() || first);
}

} // namespace

std::string CatLabel(Cat c) { return std::string(def(def(c).tier).cn) + ": " + def(c).cn; }

CallCheck ParseCall(std::string_view reply, bool ask) {
  CallCheck out;
  json j;
  if (!object_of(reply, j, out.error))
    return out;
  if (!j.contains("tool") || !j["tool"].is_string()) {
    out.error = "须是一个调用 {\"tool\": 工具名, \"args\": {...}}";
    return out;
  }
  const std::string &name = j["tool"].get_ref<const std::string &>();
  json args = j.contains("args") ? j["args"] : json::object();
  if (!args.is_object()) {
    out.error = "args 须是 JSON 对象";
    return out;
  }
  std::optional<Tool> tid;
  if (const std::optional<Cat> g = group_named(name)) {
    if (!args.contains("op") || !args["op"].is_string()) {
      out.error = "缺参数 args.op (" + name + " 的子操作: " + ops_of(*g) + ")";
      return out;
    }
    tid = FindId<Tool>(name + "." + args["op"].get<std::string>());
    if (!tid) {
      out.error = "args.op: " + name + " 没有子操作 " + args["op"].get<std::string>() + " (只有 " + ops_of(*g) + ")";
      return out;
    }
    args.erase("op");
  } else {
    tid = FindId<Tool>(name);
    if (!tid || def(*tid).group() || (*tid == Tool::AskHuman && !ask)) {
      out.error = "tool: " + (tid && *tid == Tool::AskHuman ? std::string("ask_human 本会话不可用 (研究员没开提问)") : "没有工具 " + name + " (只有 " + ToolNames(ask) + ")");
      return out;
    }
  }
  std::vector<std::string> errs;
  if (!CallOf(*tid, args, "args", out.call, errs))
    out.error = text::join(errs, "\n");
  return out;
}

std::string ToolNames(bool ask) {
  std::string s;
  for (const Tool t : kVals<Tool>) {
    const ToolMeta &m = def(t);
    if (shown(t, ask))
      s += (s.empty() ? "" : ", ") + (m.group() ? std::string(m.group()) + " (" + ops_of(m.cat) + ")" : std::string(m.id));
  }
  return s;
}

std::string ToolsDoc(bool ask) {
  std::string s = "## 总览\n\n| 工具 | 中文名 | 类别 | 用途 |\n| --- | --- | --- | --- |\n";
  for (const Tool t : kVals<Tool>) {
    const ToolMeta &m = def(t);
    const CatDef &k = def(m.cat);
    if (shown(t, ask))
      s += "| `" + std::string(m.group() ? k.group : m.id) + "` | " + (m.group() ? k.group_cn : m.cn) + " | " + CatLabel(m.cat) + " | " + ToolText(m.group() ? k.brief : doc(t).brief) + " |\n";
  }
  s += "\n";
  for (const Cat c : kVals<Cat>) {
    std::string body;
    for (const Tool t : kVals<Tool>)
      if (def(t).cat == c && shown(t, ask))
        body += def(c).group ? group_section(c) : tool_section(t, "###");
    if (!body.empty())
      s += "## " + CatLabel(c) + "\n\n" + body;
  }
  return s;
}

std::string GroupHelp(Cat c) {
  assert(def(c).group && "只有成组的类有 help");
  std::string s = "# " + std::string(def(c).group) + " — " + def(c).group_cn + ": 各子操作的完整说明\n" + call_form(c) + "\n\n";
  for (const Tool t : kVals<Tool>)
    if (def(t).cat == c && def(t).op() != "help")
      s += tool_section(t, "##");
  return s;
}

Asked::Asked(Questions q) : qs(std::move(q)) {
  for (const Question &x : qs)
    picks.push_back({x.recommended, false, {}});
}

Questions QuestionsOf(const Call &c) {
  assert(c.tool == Tool::AskHuman);
  Questions qs;
  std::string error;
  [[maybe_unused]] const bool ok = questions_of(c.args.at("questions"), "questions", qs, error);
  assert(ok && "解析时已校验");
  return qs;
}

std::string Picked(const Question &q, const std::vector<bool> &mask) {
  assert(mask.size() == q.options.size());
  std::string s;
  for (size_t j = 0; j < q.options.size(); ++j)
    if (mask[j])
      s += (s.empty() ? "" : "; ") + q.options[j];
  return s;
}

std::string Answered(const Question &q, const Pick &p) {
  std::string s = Picked(q, p.on);
  if (p.other && !p.text.empty())
    s += (s.empty() ? "" : "; ") + ("其他: " + p.text);
  return s;
}

} // namespace GUI::Agent
