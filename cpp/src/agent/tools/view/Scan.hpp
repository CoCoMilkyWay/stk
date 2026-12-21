#pragma once

// view 的流式扫描 (两种模式共用, 只给 tools/view/*.cpp): 表达式解析 → 叶与表达式项 → 分布账目 + 方差分解 / 记忆 / 平稳 / 结构 / 相关
//   一个块 (ChunkView) 进来逐项归约; 特征模式另开结构类, 因子模式只要分布 (结构用特征模式看)

#include "agent/app/rig/Page.hpp"
#include "agent/app/rig/Stream.hpp"
#include "agent/app/tools/view/View.hpp"

#include "features/schema/Integrity.hpp"

#include <map>
#include <string>
#include <vector>

namespace agent::app::view {

using namespace stream;

inline constexpr int kLags = 40;          // 记忆 / 相关扫到的行数
inline constexpr int kAnchors = 120;      // 相关的锚行数
inline constexpr int kAssetRows = 400;    // 结构 · 资产的抽样行数
inline constexpr int kStatSegs = 3000;    // 平稳段的抽样段数
inline constexpr int kResident = 20;      // 两端常驻: 隔几日
inline constexpr int kPdfBins = 10;       // 分布图格数 (0 居中时 11)
inline constexpr int kStatRows = 20;      // 平稳段一段至少几行
inline constexpr double kZeroNote = 0.01; // 折叠行写零值占比的下限
inline constexpr double kOkRows = 0.95;   // 因子模式: 有统计的行占比低于它即提醒
inline constexpr int kEndMin = 50;        // 因子模式: 每端每行平均只数低于它即提醒

// 平稳段一段几日 (日内层并到至少 kStatRows 行; 日层 kStatRows 日)
inline int stat_days(int seg) { return seg > 1 ? std::max(1, (kStatRows + seg - 1) / seg) : kStatRows; }

// 一个平面的分布账目: 值账目 (features/schema/Integrity.hpp, 与看板 Table / Distribution 同一份; n_total = 在池格) + 有效值的矩 + 抽样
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

// 一行要点里的一项: 叶 L<k> / 表达式 E<k> (或因子模式的根的输入)
struct Term {
  std::string tag, raw; // 编号 (L1 / E1 / 根的输入) · 叶名或式子
  bool leaf = false;
  alpha::factors::LeafId id = alpha::factors::kNoCol; // 叶
  int feature = -1;                                   // 表达式: FeatureSpec 下标
  std::string err, used;                              // 没算成的原因 / 叶用在哪些表达式
  Acc acc;
  // 以下只表达式
  double lo_c = -INFINITY, hi_c = INFINITY; // 方差与记忆用的截尾界 (首块定)
  bool bounded = false;
  math::MeanSd clip; // 截尾值的矩 (方差分解)
  double day_sq = 0; // 逐资产逐日 (日和)² / 日格数 之和
  std::vector<double> sa;
  std::vector<size_t> na;
  std::vector<std::vector<math::PairSums>> lag; // [滞后 1..kLags, 1 日][资产] (x = 本行, y = 滞后行)
  size_t st_n = 0, st_ok = 0;                   // 平稳段: 测了几段 / 平稳几段
  std::vector<double> med;                      // [统计行] 截面中位数
  double ind = 0, mcap = 0;                     // 行业 / 市值解释度 (行和)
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

struct Scan {
  const ViewEnv &env;
  bool factor;                       // 因子模式: 首个表达式是根的输入 (标 "根的输入"), 只要分布; 特征模式另开结构 · 时间 / 资产 / 记忆 / 相关
  std::vector<FeatureSpec> features; // 表达式 (流式核按它建森林, 跑完补上没算成的原因)
  std::vector<Term> items;           // 叶在前 (表达式里用到的叶去重编号), 表达式在后
  size_t gate_cells = 0;             // 统计行在池格之和
  int w_rows = 0;                    // 日段统计行数
  std::vector<double> corr;          // [对][2 向][0..kLags] 相关和
  std::vector<size_t> corr_n;

  Scan(const ViewEnv &env, bool factor, const std::vector<std::string> &raws); // 解析表达式 (exprs 不收根式 / 候选名) → 叶与表达式项
  void chunk(const ChunkView &cv, alpha::factors::Lease &F);
  void settle();                            // 流式跑完: 表达式项补上没算成的原因
  std::vector<size_t> exprs() const;        // 表达式项下标
  std::vector<Item> expr_items() const;     // 表达式一节的逐项 (因子模式的根的输入由因子一行写)
  std::vector<ViewRes::Dist> dists() const; // 算成的表达式的分布 (展示)
  bool has_daily_leaf() const;              // 日内层用到了日层叶
};

void tensor_part(Page &pg, const std::vector<base::Ymd> &dates, const alpha::factors::Job &job, const Scan &s, const std::string &cut); // 评估张量; cut = 截取用的参数 (from / to / from / to; 空 = 不截)
std::string cat2_of(const Term &it, const alpha::factors::FeatureTable &ft);
std::string stats6(const Acc &a, std::string (*num)(double)); // min,-1std,mean,median,+1std,max
std::string bad5(const Acc &a);
std::string pdf(const Acc &a, bool centered);
std::string var3(const Term &it, int seg);
void dist_parts(Page &pg, const Scan &s);

} // namespace agent::app::view
