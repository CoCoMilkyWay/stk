// FactorView — Alpha→Factors / Inspect 两页的公共件 (两页只依赖它, 互不依赖):
//   · 作用域 FactorsUIContext (GUI 线程每帧从 SharedData 取)
//   · 共看态 FactorView = 服务行快照 + 选中 (锚点 / 多选) + 持有期 + 显示序: TabFactors SyncFactors 每帧先写, 两页读同一份
//   · 指标表 kMetrics: 因子表 Stat 列 / 持有期对比卡片 / Inspect stat 面板同一份 (定义 / 格式 / 着色区间)
//   · 调仓缓冲本 BufGrid: 因子表 buf~ / Inspect 热力图 / 期限结构的缓冲多头同一份
//   · 持有期控件 (cycler / hold_cycler / hold_points_line / hold_help)
//   · 日内轴 (tod_x / tod_span): Inspect 日内 rIC 与因子表 tod~ 同一套横坐标
//   · 表达式显示 (expr_line / expr_card): Inspect 头行 / 因子表名字悬停同一份卡片
#pragma once

#include "define/AClock.hpp"
#include "gui/engine/File.hpp" // FactorRow
#include "imgui.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

struct AssetItem;

namespace GUI::Alpha {

using namespace Engine;

inline constexpr ImVec4 kColHead(0.4f, 0.8f, 1.0f, 1.0f); // 段标题 ("1. Scope:" / "Factor:" …)

// 当前作用域: 显示 + 与文件里 stat 的作用域 (池 / 评估年数) 对比着色; 评估期按因子定 (所用库落盘日交集的最近 years 年), 不在这里
struct FactorsUIContext {
  FactorLevelId lv = 0;                           // 因子层 (本页已生效的, 跟页顶 / 特征面板选择走) = ft->lv
  std::shared_ptr<const FeatureTable> ft;         // 该层字段表 (各服务请求同一份)
  FactorDir dir;                                  // factor_dir_of(pool, lv) = 基 output/alpha/factors/<层名> × 权重 output/alpha/weights/<池>/<层名>
  std::string pool;                               // 本页已生效的池名
  int years = 0;                                  // 本页已生效的评估年数 (评估期只留最近几年)
  Fee fee;                                        // Config 费率 (缓冲本 / 期限结构净线的冲击 + 税佣; 纯显示平移, 不进请求, 改了即时生效)
  AmtId amt = kAmt5w;                             // Config 成本金额段 (缓冲本的净值)
  bool axis_ready = false;                        // 资产轴就绪 (数据库扫过) 才能读特征库评估
  const std::vector<AssetItem> *assets = nullptr; // 全局资产轴 (data.asset.items): Inspect 按全局 id 显示代码 / 名称
};

// ============================================================================
// 共看态
// ============================================================================
// 表的一行怎么画: 平铺 (单权重 / 文件级行) / 父 (多权重因子折成一行 = 在自身 *h 下 score 最高的权重) / 子 (展开后的一个权重)
enum class RowKind : uint8_t { Flat,
                               Parent,
                               Child };
struct Shown {
  int idx; // rows 下标
  RowKind kind;
  bool out = false; // 过滤掉的 (排在过的后面, 暗灰)
};
struct FactorView {
  std::vector<FactorRow> rows;     // 服务行快照 (FactorsService::epoch 变才持锁拷; 本帧两页只读它)
  FactorDir dir;                   // 快照所属目录 (= 服务 current.scope.dir; ≠ 作用域 = 旧作用域的表还没换掉)
  uint64_t epoch = ~0ull;          // 快照时的服务 epoch
  FactorDir scope;                 // 已跟上的作用域 (换作用域 → 选中作废, 快照重拷, 默认重定)
  bool defaulted = false;          // 本作用域已按扫出的表定过默认锚点 (当前 Hold 下 rIC 最高)
  int hold_idx = 0;                // ft.y.holds 下标 (换作用域 → T+1; 只随手改): 因子表 Stat 列 / Search / Inspect 各图同看
  std::string anchor;              // 锚点 = 点行高光的权重行 key (FactorRow::key): Inspect 的对象, Shift 片选的起点
  std::vector<std::string> picked; // 多选 (行 key, 选序), 恒含锚点 (锚点空 → 空); 所在文件 = Run / Search 的批量对象
  std::vector<Shown> order;        // 显示序: 组按代表行排, 展开组的子行紧随 (表 / 批量先后 / Inspect ◂ ▸ 同读)

  HoldId hold(const FeatureTable &ft) const { return ft.y.holds.n ? ft.y.holds.k[hold_idx] : kHoldT1; }
  const FactorRow *find(std::string_view key) const; // 无 → nullptr
  int at(std::string_view key) const;                // key 在显示序的位置: 显示着 → 它; 藏在折叠的父行里 → 父行; 没有 → −1
};

// ============================================================================
// 指标表: 加指标 = 加一行
//   group  分组, 按重要性排: 覆盖 (有效 / 可秩 / 触发 / 利用) → 形态 (单调) → 目标 → LS (能不能赚) → rIC (整体相关) → rAC (留仓程度) → 换手 → 样本;
//          卡片按组出标题行; 组底色卡片行 / 因子表列 / Inspect 面板共用; 覆盖组只在因子表的 cover% 列 (四项合一格, 无底色, 不进卡片)
//   desc / range / best  说明 / 取值范围 / 最优 (卡片三列, 列提示 / 面板悬停也由它们拼); 文案压短, 卡片宽度由它们定
//   get    (HoldStat (含平均满仓 cap), 该行 EvalStat: 行级 val% / rank%) → double (整数计数也走这里, fmt 用 %.0f)
//   grade  line(差端, 好端) (好端 < 差端 即越小越好); band(a, b) 中点最好 → 两端差; 默认不着色 (诊断量 / 尺度随 h 变的).
//          固定区间着色 (区间外钳位到端色): cover% / 卡片 / Inspect 面板; 因子表 Stat 列只取 line 的好坏方向, 按本页截面最差 → 最好渐变
//   lag    样本 = ok_rac 行 (n_rac; rAC 系), 否则 ok 行 (n); 对应行数 < 3 → 空
//   公式见 factor/Stat/Contract.hpp【持仓口径】/ Fold.hpp【三级 HoldStat】(rIC / rAC 同一套矩; t 值按 n/h 折算重叠持有期; LS% / SR = 日净值 LS
//   (不触发记 0, 每批 1/h̄) 的复利年化 / Sharpe, 与 Inspect 累计线 / Market / Beta 同一份 Daily)
// ============================================================================
using HS = factor::stat::HoldStat;
enum class Group : uint8_t { Cover,
                             Shape,
                             Score,
                             LS,
                             RIC,
                             RAC,
                             Turn,
                             Sample,
                             kCount };
struct GroupInfo {
  const char *name, *desc;
  ImVec4 bg; // 组底色 (淡)
  bool card; // 进卡片 + 带底色; false = 只在因子表显示
};
extern const GroupInfo kGroupInfo[static_cast<size_t>(Group::kCount)];
inline const GroupInfo &group_info(Group g) { return kGroupInfo[static_cast<size_t>(g)]; }
ImU32 group_bg(Group g);
struct Grade {
  enum Kind : uint8_t { None,
                        Line,
                        Band } kind = None;
  double a = 0.0, b = 0.0; // Line: a 差端, b 好端; Band: 两端 (a < b)
};
enum class MetricId : uint8_t { Val,
                                Rank,
                                Trig,
                                Util,
                                Mono,
                                Med,
                                LsAnn,
                                LsSr,
                                LsMean,
                                LsSd,
                                LsIr,
                                LsT,
                                LsPos,
                                LsBeta,
                                Top,
                                Bot,
                                RicMean,
                                RicSd,
                                RicIr,
                                RicT,
                                RicPos,
                                RacMean,
                                RacSd,
                                Turn,
                                N,
                                NRac,
                                kCount };
inline constexpr int kMetricN = static_cast<int>(MetricId::kCount);
struct Metric {
  MetricId id; // 须 = 下标 (static_assert)
  Group group;
  const char *name; // 组内短名 (卡片行名)
  const char *desc, *range, *best;
  const char *fmt;
  double (*get)(const HS &, const EvalStat &);
  Grade grade = {};
  bool lag = false;
};
extern const Metric kMetrics[kMetricN];
inline const Metric &metric(MetricId m) { return kMetrics[static_cast<size_t>(m)]; }
// 有值: 样本组照显; 其余看对应行数 ≥ 3 (lag 指标看 n_rac, 其余看 n)
bool has_value(const HS &h, const Metric &m);
// 好坏度 t ∈ [0, 1] → 红 → 文字色 → 绿 三段插值
ImVec4 bad_good(float t);
// 固定区间着色: 值按 grade 映射到 [0, 1]; 无区间 / 无值 → nullopt
std::optional<ImVec4> grade_color(const Metric &m, const HS *h, const EvalStat &e);
// 一格: 无值 → "-"; 否则按 fmt 打印 (color 空 = 原色)
void metric_cell(const HS *h, const Metric &m, const EvalStat &e, std::optional<ImVec4> color = std::nullopt);
// 单个持有期的 stat 面板 (Inspect 顶部右栏): 关键指标按组分列 (rIC | LS | 覆盖 | 形态), 每格 指标名 + 值; 悬停值给说明. h = e.hold[] 之一; 占满当前可用宽
void hold_stat_panel(const EvalStat &e, const HS &h);

// ============================================================================
// 调仓缓冲本 (EvalStat::buf): 持仓率行 (秩前 M) × 缓冲率档 N 各一本做多账
// ============================================================================
struct BufAt { // 一本 (持仓率行 r, 缓冲率档 n); r < 0 = 无
  int r = -1, n = -1;
};
struct BufCell { // 一本: 满仓年化 毛 / 成本 / 净 (比例) + 年换手 (倍, 单边) + 日均持仓只数
  double gross = 0.0, cost = 0.0, net = 0.0, turn = 0.0, hold = 0.0;
};
struct BufGrid {      // 一个持有期的全部本
  AmtId amt = kAmt5w; // 成本金额段 (Config)
  BufCell c[factor::stat::kBufRowN][factor::stat::kBufs];
  const BufCell &at(BufAt b) const { return c[b.r][b.n]; }
};
// 指标 (Inspect 热力图切换; 因子表恒 Net)
enum class BufMetric : uint8_t { Turn,
                                 Gross,
                                 Net,
                                 Hold };
inline constexpr int kBufMetrics = 4;
inline constexpr const char *kBufMetricNames[kBufMetrics] = {"年换手", "毛多头", "净多头", "持仓只数"};
inline constexpr double kBufColorSpan = 0.30; // 热力图毛 / 净多头的值色半幅: 年化 ±30% 即饱和
// 持有期 h (e.hold[] 之一) 的全部本, 成本按所要的口径段 amt. 有效行 < 3 → false
bool buf_grid(const EvalStat &e, const HS &h, const Fee &fee, AmtId amt, BufGrid &out);
// 有效本 (日均持仓 ≥ kBufMinHold) 里 by 最优的 (年换手越低越好, 其余越高越好); 无有效本 → r < 0
BufAt buf_best(const BufGrid &g, BufMetric by = BufMetric::Net);
// 行名 "前 5%"
std::string buf_row_name(int r);
// 热力图 (当前光标处 size 大小, 不占交互项: spark_hover): 无效本暗灰; 色按指标 (因子表迷你 / 悬停 / Inspect 同一规则) —
//   毛 / 净多头 (比例, 有正有负): 0 = 中灰, ≥ +kBufColorSpan 全红, ≤ −kBufColorSpan 全绿, 其间线性 (行间可比)
//   年换手 / 持仓只数 (恒正): 中灰 → 红, 按本图有效本的最大值归一
//   版式恒一 (因子表迷你 / 悬停 / Inspect): 横 = 缓冲率 (左 N = 0 … 右 N = 1), 纵 = 持仓率 (上 前 1% … 下 前 80%);
//   labels = 画持仓率 / N 与格内整数值 (放不下的格不写), 最优格描边. 返回悬停的本
BufAt buf_heat(const BufGrid &g, BufMetric m, ImVec2 size, bool labels);
// 一本的建清仓规则 + 账 (悬停提示的正文)
void buf_cell_tip(const BufGrid &g, BufAt at);

// ============================================================================
// 持有期控件
// ============================================================================
// hold_points 分色一行 (时点 / 价各一色), 从当前光标处画; 返回排版宽. draw = false 只量不画 (调用方定宽占位用)
float hold_points_line(const HoldPoints &p, bool draw = true);
// 紧凑切换控件 (替代下拉): "label ◂ value ▸", 方形箭头循环切, 值占位定宽 (最宽一项, 居中) → 按钮位置不随值跳;
// 只有两项时省掉箭头, 定宽按钮点一下 toggle. 返回是否切了. 整体一个 Group, 调用方紧接着 IsItemHovered() 对整个控件生效
bool cycler(const char *label, int &idx, const char *const *values, int n);
// 持有期切换 "Hold ◂ 周期名 ▸" (cycler, idx = ft.y.holds 下标); 不足两项只显示名字. 返回是否切了
bool hold_cycler(int &hold_idx, const FeatureTable &ft);
// Hold 说明 "(?)" (Factors / Inspect 同一份, 放在 Hold 切换前; 只悬停它才出卡片, 不挡控件旁的图):
//   卡片 = 标题 + 因子层 × 持有期矩阵 (hold_ok 现算: ✓ 支持 ⇄ — 不支持, 符号与色同 Market 状态行的路由表; 本层行名高亮, 当前 Hold 列淡铺, 交叉格深铺) + 两行对仗的图例
void hold_help(const FeatureTable &ft, HoldId cur);

// ============================================================================
// 日内轴 (Inspect 日内 rIC / 因子表 tod~ 同一份): 横坐标 = 钟点分钟 09:15–15:00, 午休 [11:30, 13:00) 压成 kTodLunch 分钟 (只示意)
// ============================================================================
inline constexpr double kTodLunch = 10.0; // 午休在轴上的宽 (分钟, 约一两柱)
inline constexpr int kTodBars = 40;       // 柱宽封顶 = 轴宽的 1 / kTodBars (粗层 / 日层只占行末一截)
// 横轴刻度 (钟点分钟): 午休两端只标 11:30 (轴上挨着)
inline constexpr double kTodTicks[] = {aclock::kAmOpen / 60.0, aclock::kAmOpen / 60.0 + 60, aclock::kAmClose / 60.0, aclock::kPmOpen / 60.0 + 60, aclock::kClose / 60.0};
double tod_x(double clock); // 钟点分钟 → 轴
double tod_clock(double x); // 轴 → 钟点分钟 (午休段内 = 11:30)
double tod_lo();            // 轴首 (09:15)
double tod_hi();            // 轴末 (15:00)
struct TodSpan {
  double a, b; // 轴上 [a, b): b = 末行行末时刻 (调仓时点), a = 首行行首
};
TodSpan tod_span(const Geo &g, int t0, int t1); // 层 g 的行 [t0, t1] 覆盖的一段

// ============================================================================
// 表达式显示 (s = 解析通过的规范串; 按语法着色, 写法见 FactorView.cpp)
// ============================================================================
// 一行 (根式, 复用的子式写名): 接在当前行后占满剩余宽, 过宽截断补 …; 悬停 = 卡片, 点击 = 卡片常驻 (点外面关)
void expr_line(std::string_view s);
// 卡片 (缩进树 + 复用子式的定义「其中」), 画在当前窗口 (调用方开 tooltip / popup); tips = 词上悬停给说明 (常驻卡片才开)
void expr_card(std::string_view s, bool tips);
// 多行缩进的源串 (编辑器载入 / 整理): 绑定一条一行起 ("$k = …;"), 末为根式; 放得下一行 (含缩进 72 字符) 的子式就地一行,
// 否则 "名(" 换行, 各项多缩进两格一行一项, ")" 独占一行. 解析同规范串
std::string expr_pretty(std::string_view s);

} // namespace GUI::Alpha
