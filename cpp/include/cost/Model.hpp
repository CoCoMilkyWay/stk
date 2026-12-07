#pragma once

// ============================================================================
// 成本模型 — 即时吃单成本 (一侧): 吃 Q 元的成交均价相对中间价的偏离 (买 = VWAP/mid − 1, 卖 = 1 − VWAP/mid)
// ============================================================================
//   训练 (cost/Fit.hpp): 逐笔还原盘口作目标; 输入只取实盘可得的日线 + 当日分钟 K (T 时已走完的 bar), 回测 / 实盘同一份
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
#include <optional>

namespace cost {

inline constexpr int kWan[] = {1, 2, 3, 5, 10, 20, 30, 50, 100, 200, 500}; // 金额网格 (万元)
inline constexpr int kAmts = static_cast<int>(std::size(kWan));
inline constexpr double kTick = 0.01; // A 股最小价位 (元)
inline constexpr double kCap = 0.02;  // h / e 封顶 (比例)
inline constexpr int kWindow = 30;    // 盘中窗: 连续竞价的最近 kWindow 根分钟 K

// 事前输入 (T 时刻可知): 日线 D 盘前 + 当日分钟 K (结束时刻 ≤ T 的 bar)
enum Input : int {
  kPx,    // 最新价 (元): 最近一根分钟 K 的收盘
  kAdv,   // 前 20 日均成交额 (元)
  kHl,    // 前 20 日均日内高低幅 ln(高 / 低)
  kAts,   // 前 20 日笔均成交额 (元)
  kAmt1,  // 前一日成交额 / ADV
  kHl1m,  // 近 kWindow 根分钟 K 有成交的 bar 的 ln(高 / 低) 均值; 无成交 = NaN
  kRday,  // 今日至此涨跌 (%): ln(px / 前收)
  kMret1, // 前一日全市场中位收益 (%)
  kInputs
};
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
    {"ats", "20 日笔均成交额", true, 1e-4, "万"},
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
                  kLats,
                  kLamt1,
                  kLhl1m,
                  kHlNa,
                  kRdayX,
                  kAbsRday,
                  kMret1X,
                  kLp2,
                  kExpos };
inline constexpr const char *kExpoNames[kExpos] = {"const", "lp", "ladv", "lhl", "lats", "lamt1", "lhl1m", "hl_na", "rday", "absrday", "m_ret1", "lp²"};
inline constexpr bool kWinsor[kExpos] = {false, true, true, true, true, true, true, false, true, true, true, false};
using Expos = std::array<double, kExpos>;

// 输入的取值分位 (训练样本): 可视化的取值范围 (首末) 与基点 (中位)
inline constexpr double kQs[] = {0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99};
inline constexpr int kNQ = static_cast<int>(std::size(kQs));
inline constexpr int kQMid = 3;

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
  // 输入分位 [输入][kQs]
  double q[kInputs][kNQ] = {};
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

} // namespace cost
