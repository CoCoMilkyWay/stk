#pragma once

// view 的流式扫描 (两种模式共用, 只给 tools/view/*.cpp): 表达式解析 → 叶与表达式项 → 分布账目 + 方差分解 / 记忆 / 平稳 / 结构 / 相关
//   一个块 (ChunkView) 进来逐项归约; 特征模式另开结构类, 因子模式只要分布 (结构用特征模式看)

#include "agent/engine/rig/Page.hpp"
#include "agent/engine/rig/Stream.hpp"
#include "agent/engine/tools/view/View.hpp"

#include "features/engine/schema/Integrity.hpp"

#include <array>
#include <map>
#include <string>
#include <vector>

namespace agent::view {

using namespace stream;

inline constexpr int kLags = 40;          // 记忆 / 相关扫到的行数
inline constexpr int kAnchors = 120;      // 相关的锚行数
inline constexpr int kAssetRows = 400;    // 结构 · 资产的抽样行数
inline constexpr int kResident = 20;      // 两端常驻: 隔几日
inline constexpr int kPdfBins = 10;       // 分布图格数 (0 居中时 11)
inline constexpr int kStatRows = 20;      // 平稳段一段至少几行
inline constexpr double kZeroNote = 0.01; // 折叠行写零值占比的下限
inline constexpr double kOkRows = 0.95;   // 因子模式: 有统计的行占比低于它即提醒
inline constexpr int kEndMin = 50;        // 因子模式: 每端每行平均只数低于它即提醒

// 平稳段一段几日 (日内层并到至少 kStatRows 行; 日层 kStatRows 日)
inline int stat_days(int seg) { return seg > 1 ? std::max(1, (kStatRows + seg - 1) / seg) : kStatRows; }

// 一个平面的分布账目: 值账目 (features/engine/schema/Integrity.hpp, 与看板 Table / Distribution 同一份; n_total = 在池格) + 有效值的矩 + 抽样
struct Acc : features::Integrity {
  math::MeanSd mom;
  std::vector<double> smp;
  bool add(float v) {
    if (!features::Integrity::add(v))
      return false;
    mom.add(v);
    return true;
  }
  void merge(const Acc &o);
};

struct LeafTerm {
  std::string tag, raw, used;
  alpha::factors::LeafId id;
  Acc acc;
};

struct Term {
  const FeatureSpec &spec;
  std::string tag;
  Acc acc;
  double lo_c = -INFINITY, hi_c = INFINITY; // 方差与记忆用的截尾界 (首块定)
  bool bounded = false;
  math::MeanSd clip; // 截尾值的矩 (方差分解)
  double day_sq = 0; // 逐资产逐日 (日和)² / 日格数 之和
  std::vector<double> sa;
  std::vector<size_t> na;
  std::vector<std::array<math::PairSums, kLags + 1>> lag; // [资产][滞后 1..kLags, 额外的日滞后]
  size_t st_n = 0, st_ok = 0;                             // 平稳段: 测了几段 / 平稳几段
  std::vector<double> med;                                // [统计行] 截面中位数
  double ind = 0, mcap = 0;                               // 行业 / 市值解释度 (行和)
  size_t ind_n = 0, mcap_n = 0;
  double res_hit = 0;
  size_t res_n = 0;
  struct Bias {
    double diff = 0, n = 0;
    size_t rows = 0;
    std::map<int, double> month; // 月 → 偏离和
  };
  std::map<int, Bias> bias; // 申万一级 → 偏离
};

// 每对表达式一条有符号滞后轴: 正 = 后一式落后, 负 = 前一式落后, 0 共用。
using Correlation = std::array<math::MeanSd, 2 * kLags + 1>;

struct Scan {
  const ViewEnv &env;
  bool factor;                       // 因子模式: 首个表达式是根的输入 (标 "根的输入"), 只要分布; 特征模式另开结构 · 时间 / 资产 / 记忆 / 相关
  std::vector<FeatureSpec> features; // 表达式 (流式核按它建森林, 跑完补上没算成的原因)
  std::vector<LeafTerm> leaves;      // 按首次出现去重
  std::vector<Term> exprs;           // 与 features / ChunkView::feature_pl 同序
  size_t gate_cells = 0;             // 统计行在池格之和
  std::vector<Correlation> corr;

  Scan(const ViewEnv &env, bool factor, const std::vector<std::string> &raws); // 解析表达式 (exprs 不收根式 / 候选名) → 叶与表达式项
  Scan(const Scan &) = delete;
  size_t chunk(const ChunkView &cv, alpha::factors::Lease &F); // 本块在池格数
  std::vector<Item> expr_items() const;                        // 表达式一节的逐项 (因子模式的根的输入由因子一行写)
  std::vector<ViewRes::Dist> dists() const;                    // 算成的表达式的分布 (展示)
  bool has_daily_leaf() const;                                 // 日内层用到了日层叶
};

void tensor_part(Page &pg, const Stream &stream, const Scan &s, const std::string &cut);
std::string stats6(const Acc &a, std::string (*num)(double)); // min,-1std,mean,median,+1std,max
std::string bad5(const Acc &a);
std::string pdf(const Acc &a, bool centered);
std::string var3(const Term &it, int seg);
void dist_parts(Page &pg, const Scan &s);

} // namespace agent::view
