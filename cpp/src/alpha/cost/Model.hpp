#pragma once

// ============================================================================
// 成本模型 — 即时吃单成本 (一侧): 吃 Q 元的成交均价相对中间价的偏离 (买 = VWAP/mid − 1, 卖 = 1 − VWAP/mid)
// ============================================================================
//   训练 (alpha/cost/Fit.hpp): 逐笔还原盘口作目标; 输入只取 Bar 库的列, 按来源两半 Half (训练 / 因子评估装载 / 可视化同一份):
//     日半 = 前一交易日的 L_1day 行 (amount_day / amt_20d / hl_20d / close_day / float_shares) + 全市场 (前一交易日 all.bar 截面的中位收益; 一日一值, 不落库, market 现算)
//     行半 = T 时已走完的 L_1min 行 (close / hl_30m) + 日半的昨收 + T 本身 (日内时刻)
//   c_s(Q_k) = h + e_s,k      Q_k = 金额网格 kWan 第 k 档
//     h     = tick / (2·px) · n           n = 价差跳数,  E[n − 1 | x] = exp(x·θ_0)              两侧共用
//     e_s,k = 超出半价差的走簿成本 ≥ 0    E[e_s,k | x] = exp(x·θ_form(s,k))                 逐侧逐金额档一式
//   各式对数链接的泊松伪极大似然 (PPML): 目标可为 0, 估条件均值 (账上扣的是均值)
//   列 / 输入 / 暴露同按两半切 (暴露的半界 kExpoAt) → 线性预测子 x·θ = 日半 (Day: 一资产一日一份) + 行半 (逐格)
//   预测: 暴露缩尾到拟合样本分位 (外推不出 exp 的爆值); h / e 各封顶 kCap; 总成本沿金额取累计最大 (成本随 Q 不降);
//     两个出口: 全网格曲线 curve (训练留出评估 / 可视化; 网格间按 ln Q 线性插值, 网格外取端点) ⇄
//               冲击金额段格点 impact (因子评估装载; rule/Label.hpp AmountId 恰在网格上, 累计最大只算到末段所在档)
//   落盘 output/alpha/cost.json (disk::CostModel): 系数 + 变换参数 + 输入分位 / 均值 / 分布 / 实测关系 / 金额网格各档的实测 · 模型成本分布 (可视化) + 留出年成绩
// ============================================================================

#include "base/Date.hpp"
#include "features/schema/Levels.hpp" // ColDef (列集)
#include "rule/AClock.hpp"
#include "rule/Fee.hpp" // Side / AmtId

#include <algorithm>
#include <array>
#include <cstddef>
#include <iterator>
#include <memory>
#include <optional>
#include <span>
#include <vector>

namespace alpha::cost {

inline constexpr int kWan[] = {1, 2, 3, 5, 10, 20, 30, 50, 100, 200, 500}; // 金额网格 (万元)
inline constexpr int kAmounts = static_cast<int>(std::size(kWan));
inline constexpr double kTick = 0.01; // A 股最小价位 (元)
inline constexpr double kCap = 0.02;  // h / e 封顶 (比例)

// 两半 (按来源): 日半 = 前一交易日 (一资产一日一份) ⇄ 行半 = T 时 (逐格)
enum Half : int { kDay,
                  kRow };
inline constexpr int kHalves = 2;

// 日内时刻 = 时段表自连续竞价起的折叠 (分; 午休压成一点, 13:00 = kTodNoon, 14:57 = kTodEnd; 界面日内轴 kTodCont 同一坐标)
inline constexpr double kTodNoon = rule::aclock::fold(rule::aclock::kPmOpen, rule::aclock::kAmOpen) / 60.0, kTodEnd = rule::aclock::fold(rule::aclock::kCloseCall, rule::aclock::kAmOpen) / 60.0;
double tod_of(std::size_t sec); // 交易秒 (L_sec) → 日内时刻 (钳到 [0, kTodEnd]: 开盘竞价 = 0, 收盘竞价 = kTodEnd)

// 事前输入 (T 时刻可知): 日半 kAdv … kMcap ⇄ 行半 kPx … kTod
enum Input : int {
  kAdv,   // 20 日均成交额 (元): amt_20d
  kHl,    // 20 日均振幅 ln(高 / 低): hl_20d
  kAmt1,  // 前一日成交额 / 20 日均: amount_day / amt_20d
  kMret1, // 前一日全市场中位收益 (%): market
  kMcap,  // 前一日收盘流通市值 (元): close_day × float_shares (当日适用的流通股本)
  kPx,    // 最新价 (元): close
  kHl1m,  // 近 30 个连续竞价分钟的振幅: hl_30m (无成交 = NaN)
  kRday,  // 今日至此涨跌 (%): ln(px / 前一日 close_day)
  kTod,   // 日内时刻 (分): tod_of(T)
  kInputs
};
// Bar 库列集: 日半 = 前一交易日的 L_1day 行 ⇄ 行半 = T 时已走完的 L_1min 行 (读法按 tf: 两额对数落盘)
inline constexpr features::ColDef kDayCols[] = {{"amount_day", features::ts::TfId::Log}, {"amt_20d", features::ts::TfId::Log}, {"hl_20d"}, {"close_day"}, {"float_shares"}};
inline constexpr features::ColDef kRowCols[] = {{"close"}, {"hl_30m"}};
inline constexpr std::size_t kDayN = std::size(kDayCols), kRowN = std::size(kRowCols);
struct InputDef {
  const char *name;  // JSON 键
  const char *label; // 显示名
  bool log;          // 显示轴取对数
  double scale;      // 显示值 = 输入 × scale
  const char *unit;
};
inline constexpr InputDef kInputDefs[kInputs] = {
    {"adv", "20 日均成交额", true, 1e-8, "亿"},
    {"hl", "20 日均振幅 ln(高/低)", true, 1e2, "%"},
    {"amt1", "昨量 / 20 日均量", true, 1.0, "倍"},
    {"mret1", "全市场昨日中位涨跌", false, 1.0, "%"},
    {"mcap", "流通市值 (昨收)", true, 1e-8, "亿"},
    {"px", "股价", true, 1.0, "元"},
    {"hl1m", "近 30 根分钟 K 振幅", true, 1e4, "bp"},
    {"rday", "今日至此涨跌", false, 1.0, "%"},
    {"tod", "日内时刻", false, 1.0, "分"},
};
using Inputs = std::array<double, kInputs>;

// 暴露 (首列常数): 半 h = [kExpoAt[h], kExpoAt[h + 1]) 只依赖本半输入 (行半的 lp² 取缩尾后的 lp); 缩尾只作用于连续列
//   日内时刻三列 (U 形: 开盘 / 午后开盘簿薄, 尾盘簿厚): 距本段 (上午 / 下午) 开盘 ln(1 + 分) · 距收盘 ln(1 + 分) · 下午哑变量
enum Expo : int { kConst,
                  kLadv,
                  kLhl,
                  kLamt1,
                  kMret1X,
                  kLmcap,
                  kLp,
                  kLhl1m,
                  kHlNa,
                  kRdayX,
                  kAbsRday,
                  kLopen,
                  kLclose,
                  kPm,
                  kLp2,
                  kExpos };
inline constexpr int kExpoAt[kHalves + 1] = {kConst, kLp, kExpos};
inline constexpr const char *kExpoNames[kExpos] = {"const", "ladv", "lhl", "lamt1", "m_ret1", "lmcap", "lp", "lhl1m", "hl_na", "rday", "absrday", "lopen", "lclose", "pm", "lp²"};
inline constexpr bool kWinsor[kExpos] = {false, true, true, true, true, true, true, true, false, true, true, false, false, false, false};
using Expos = std::array<double, kExpos>;

// 式: 0 = 价差 (n − 1), form(s, k) = 侧 s 金额档 k 的走簿
inline constexpr int kForms = 1 + rule::kSideCount * kAmounts;
constexpr int form(int s, int k) { return 1 + s * kAmounts + k; }

// 输入的取值分位 (训练样本): 可视化的取值范围 (首末) 与基点 (中位); 金额网格各档的实测 / 模型成本同一组分位
inline constexpr double kQs[] = {0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99};
inline constexpr int kNQ = static_cast<int>(std::size(kQs));
inline constexpr int kQMid = 3;
inline constexpr int kHistBins = 32; // 输入分布: [1%, 99%] 分位间等分 (对数轴的输入按对数等分) 的样本占比

// 输入 i 的分布第 b 格的下沿 (b = kHistBins 即上沿)
double hist_edge(const double (&q)[kNQ], int i, int b);

// 列值 → 本半输入 (各只写本半): 日列 (成交额两列落盘为 log1p) + 全市场 mret → 日半 + 昨收 pre ⇄ 行列 + 昨收 pre + 交易秒 sec (L_sec) → 行半;
//   不可用 (20 日窗不足 / 前一日无成交 / 无流通股本 / 全市场不可得 | 无价) → false
bool day_of(const float (&c)[kDayN], double mret, Inputs &in, double &pre);
bool row_of(const float (&c)[kRowN], double pre, std::size_t sec, Inputs &in);

// 各交易日的全市场昨日中位收益 (%): all.bar L_1day 在该日前两个交易日的截面 (close_adj_day / ts_valid) 的中位对数收益; 按日缓存, 不可得 → NaN
std::vector<double> market(std::span<const base::Ymd> dates);

// 缩尾 / 平方之前的暴露 (kLp2 留 0)
Expos raw(const Inputs &in);

// 日半 (一资产一日): 昨收 (行半的底) + 各式线性预测子在 (缩尾后的) 日暴露上的点积
struct Day {
  double pre = 0;
  double z[kForms] = {};
};
// 一格的成本曲线: 半价差 + 两侧各档的总成本 (比例; 已封顶, 沿金额累计最大)
struct Curve {
  double h = 0;
  double c[rule::kSideCount][kAmounts] = {};
  double at(rule::Side s, double amount) const; // 吃 amount 元: ln Q 线性插值, 网格外取端点
};
// 冲击金额段 AmountId 在网格上的档
inline constexpr auto kAmountGrid = [] {
  std::array<int, rule::kAmtCount> g{};
  for (int a = 0; a < rule::kAmtCount; ++a) {
    g[a] = -1;
    for (int k = 0; k < kAmounts; ++k)
      g[a] = kWan[k] == rule::kAmountWan[a] ? k : g[a];
  }
  return g;
}();
static_assert(std::ranges::none_of(kAmountGrid, [](int k) { return k < 0; }), "冲击金额段 LABEL_AMTS 须都在成本网格 kWan 上");
// 一格在各冲击金额段的两侧总成本 (= 曲线在 kAmountWan 处的格点)
using Impact = std::array<std::array<double, rule::kSideCount>, rule::kAmtCount>;

// 一维 (输入) 的实测关系 (训练样本; 可视化): 按输入分布的格 (hist_edge) 分箱的各侧各金额档的成本均值 (比例; 空格 NaN):
//   实测 ⇄ 模型 (同一批观测的逐条预测; 与实测对等, 其余维随样本, 可直接看校准)
struct Rel {
  double act[rule::kSideCount][kAmounts][kHistBins] = {};
  double fit[rule::kSideCount][kAmounts][kHistBins] = {};
};

struct Model {
  // 变换
  double lo[kExpos] = {}, hi[kExpos] = {}; // 缩尾界 (只连续列有意义)
  double lp_center = 0;                    // lp² = (lp − 中位)²
  // 系数 [式][暴露] (Side 下标同 Fee.hpp)
  double coef[kForms][kExpos] = {};
  // 输入分位 [输入][kQs] + 均值 + 分布
  double q[kInputs][kNQ] = {};
  double mean[kInputs] = {};
  double hist[kInputs][kHistBins] = {}; // 输入分布 (hist_edge 的格; 和 = 1)
  Rel rel[kInputs];                     // 各输入的实测关系
  // 金额网格各档的成本分布 (比例; 训练样本全部观测): 实测 ⇄ 模型 (逐条观测的预测) 各一份均值 + 分位 (kQs)
  double amount_act[rule::kSideCount][kAmounts] = {}, amount_fit[rule::kSideCount][kAmounts] = {};
  double amount_q[rule::kSideCount][kAmounts][kNQ] = {}, amount_fq[rule::kSideCount][kAmounts][kNQ] = {};
  // 训练样本 ⇄ 留出年 (拟合用之前各年: 各侧各档 R² / MAE 的均值; 对照 = 固定千 1 的 MAE); 与 cost.json 的 sample ⇄ test 两节同形
  struct Sample {
    int days = 0;
    base::Ymd first = 0, last = 0;
    std::size_t rows = 0;
  } sample;
  struct Test {
    int year = 0;
    std::size_t rows = 0;
    double r2 = 0, mae = 0, mae_fixed = 0;
  } test;

  Expos x(const Inputs &in) const;     // 全变换 (缩尾 + 平方): 拟合的设计行
  Curve curve(const Inputs &in) const; // 全部输入 → 全网格曲线
  // 列值 → 日半 (day_of 不可用 → 无) ⇄ 日半 + 行列值 + 交易秒 → 冲击金额段格点 (row_of 不可用 → 无)
  std::optional<Day> day(const float (&c)[kDayN], double mret) const;
  std::optional<Impact> impact(const Day &d, const float (&c)[kRowN], std::size_t sec) const;
};

std::optional<Model> load(); // 无件 / 读不回 (形状对不上: 暴露表 / 金额网格 / 分布格数 / 分位表 / 实测关系的字段改过, 或缺形状键; 坏 JSON / 清单不合; 已删) → 无
void save(const Model &m);
// 盘上当前的模型 (件的有无 / 写时刻变即重读; 训练落盘后下一次取即新); 无件 / 读不成 → 空
std::shared_ptr<const Model> cur();
// 当前模型的代号 (件每变一次 +1; 进程内): 依成本模型的缓存 / 结果把它放进键, 重训即失效
uint64_t cur_gen();

} // namespace alpha::cost
