#pragma once

// ============================================================================
// 成本模型 — 即时吃单成本 (一侧): 吃 Q 元的成交均价相对中间价的偏离 (买 = VWAP/mid − 1, 卖 = 1 − VWAP/mid)
// ============================================================================
//   训练 (cost/Fit.hpp): 逐笔还原盘口作目标; 输入只取 Bar 库的列 (inputs_of: 训练 / 因子评估装载同一份):
//     逐股 = T 时已走完的 L_1min 行 (close / hl_30m) + 前一交易日的 L_1day 行 (amount_day / amt_20d / hl_20d / close_day);
//     全市场 = 前一交易日 all.bar 截面的中位收益 (market_ret; 一日一值, 不落库, 用处现算)
//   c_s(Q_k) = h + e_s,k      Q_k = 金额网格 kWan 第 k 段
//     h     = tick / (2·px) · n           n = 价差跳数,  E[n − 1 | x] = exp(x·β)      两侧共用
//     e_s,k = 超出半价差的走簿成本 ≥ 0    E[e_s,k | x] = exp(x·γ_s,k)                 逐侧逐金额段一套
//   各式对数链接的泊松伪极大似然 (PPML): 目标可为 0, 估条件均值 (账上扣的是均值)
//   预测: 暴露缩尾到拟合样本分位 (外推不出 exp 的爆值); h / e 各封顶 kCap; 总成本沿金额取累计最大 (成本随 Q 不降);
//         网格间按 ln Q 线性插值, 网格外取端点
//   落盘 output/cost/model.json (disk::CostModel): 系数 + 变换参数 + 输入分位 (可视化) + 留出年成绩
// ============================================================================

#include "define/Fee.hpp" // Side
#include "misc/date.hpp"

#include <array>
#include <cstddef>
#include <iterator>
#include <memory>
#include <optional>

namespace cost {

inline constexpr int kWan[] = {1, 2, 3, 5, 10, 20, 30, 50, 100, 200, 500}; // 金额网格 (万元)
inline constexpr int kAmts = static_cast<int>(std::size(kWan));
inline constexpr double kTick = 0.01; // A 股最小价位 (元)
inline constexpr double kCap = 0.02;  // h / e 封顶 (比例)
inline constexpr int kWindow = 30;    // 盘中窗: 连续竞价的最近 kWindow 根分钟 K

// 事前输入 (T 时刻可知)
enum Input : int {
  kPx,    // 最新价 (元): L_1min close
  kAdv,   // 20 日均成交额 (元): 前一日 L_1day amt_20d
  kHl,    // 20 日均振幅 ln(高 / 低): 前一日 L_1day hl_20d
  kAmt1,  // 前一日成交额 / 20 日均: amount_day / amt_20d
  kHl1m,  // 近 30 个连续竞价分钟的振幅: L_1min hl_30m (无成交 = NaN)
  kRday,  // 今日至此涨跌 (%): ln(px / 前一日 close_day)
  kMret1, // 前一日全市场中位收益 (%): market_ret
  kInputs
};
// Bar 库列名 (inputs_of 的来源; L_1day 列一律取前一交易日的行)
inline constexpr const char *kMinCols[] = {"close", "hl_30m"};
inline constexpr const char *kDayCols[] = {"amount_day", "amt_20d", "hl_20d", "close_day"};
struct InputDef {
  const char *name;  // JSON 键
  const char *label; // 显示名
  bool log;          // 显示轴取对数
  double scale;      // 显示值 = 输入 × scale
  const char *unit;
};
inline constexpr InputDef kInputDefs[kInputs] = {
    {"px", "股价", true, 1.0, "元"},
    {"adv", "20 日均成交额", true, 1e-8, "亿"},
    {"hl", "20 日均振幅 ln(高/低)", true, 1e2, "%"},
    {"amt1", "昨量 / 20 日均量", true, 1.0, "倍"},
    {"hl1m", "近 30 根分钟 K 振幅", true, 1e4, "bp"},
    {"rday", "今日至此涨跌", false, 1.0, "%"},
    {"mret1", "全市场昨日中位涨跌", false, 1.0, "%"},
};
using Inputs = std::array<double, kInputs>;

// 暴露 (首列常数); 缩尾只作用于连续列
enum Expo : int { kConst,
                  kLp,
                  kLadv,
                  kLhl,
                  kLamt1,
                  kLhl1m,
                  kHlNa,
                  kRdayX,
                  kAbsRday,
                  kMret1X,
                  kLp2,
                  kExpos };
inline constexpr const char *kExpoNames[kExpos] = {"const", "lp", "ladv", "lhl", "lamt1", "lhl1m", "hl_na", "rday", "absrday", "m_ret1", "lp²"};
inline constexpr bool kWinsor[kExpos] = {false, true, true, true, true, true, false, true, true, true, false};
using Expos = std::array<double, kExpos>;

// 输入的取值分位 (训练样本): 可视化的取值范围 (首末) 与基点 (中位)
inline constexpr double kQs[] = {0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99};
inline constexpr int kNQ = static_cast<int>(std::size(kQs));
inline constexpr int kQMid = 3;
inline constexpr int kHistBins = 32; // 输入分布: [1%, 99%] 分位间等分 (对数轴的输入按对数等分) 的样本占比

// 输入 i 的分布第 b 格的下沿 (b = kHistBins 即上沿)
double hist_edge(const double (&q)[kNQ], int i, int b);

// Bar 库列的值 → 输入: min = kMinCols (T 时已走完的 L_1min 行), day = kDayCols (前一交易日 L_1day 行; 成交额两列落盘为 log1p), mret = market_ret;
//   不可用 (无价 / 20 日窗不足 / 前一日无成交) → 无
std::optional<Inputs> inputs_of(const float (&min)[std::size(kMinCols)], const float (&day)[std::size(kDayCols)], double mret);
// 前一交易日的全市场中位收益 (%): all.bar L_1day 的 close_adj_day / ts_valid, 前一日 (c1, v1) 与再前一日 (c2, v2) 的 [A] 截面; 无有效股 → NaN
double market_ret(const float *c1, const float *v1, const float *c2, const float *v2, std::size_t A);
inline constexpr const char *kMarketCols[] = {"close_adj_day", "ts_valid"};

// 缩尾 / 平方之前的暴露 (kLp2 留 0)
Expos raw(const Inputs &in);

// 一次预测: 半价差 + 各侧各档总成本 (比例; 已封顶, 沿金额累计最大)
struct Cost {
  double h = 0;
  double c[kSides][kAmts] = {};
};

struct Model {
  // 变换
  double lo[kExpos] = {}, hi[kExpos] = {}; // 缩尾界 (只连续列有意义)
  double lp_center = 0;                    // lp² = (lp − 中位)²
  // 系数 (Side 下标同 Fee.hpp)
  double spread[kExpos] = {};
  double walk[kSides][kAmts][kExpos] = {};
  // 输入分位 [输入][kQs] + 分布
  double q[kInputs][kNQ] = {};
  double hist[kInputs][kHistBins] = {}; // 输入分布 (hist_edge 的格; 和 = 1)
  // 训练样本
  int days = 0;
  misc::Ymd first = 0, last = 0;
  std::size_t rows = 0;
  // 留出年 (拟合用之前各年): 各侧各档 R² / MAE 的均值; 固定冲击 = Fee 默认千 1 的 MAE
  int test_year = 0;
  std::size_t test_rows = 0;
  double r2 = 0, mae = 0, mae_fixed = 0;

  Expos x(const Inputs &in) const; // 全变换 (缩尾 + 平方)
  Cost predict(const Inputs &in) const;
};

// 一侧吃 amount 元的成本 (比例): ln Q 线性插值, 网格外取端点
double cost_at(const Cost &c, Side s, double amount);

std::optional<Model> load(); // 无件 / 形状对不上 (暴露表或金额网格改过) → 无
void save(const Model &m);
// 盘上当前的模型 (件变即重读; 训练落盘后下一次取即新); 无件 → 空
std::shared_ptr<const Model> current();
// 交易日 d 的全市场昨日中位收益 (%): all.bar L_1day 在 d 的前两个交易日的截面 (market_ret; 按日缓存); 不可得 → NaN
double market_on(misc::Ymd d);

} // namespace cost
