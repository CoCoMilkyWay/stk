// SampleService — 因子表 采样: 手动 的薄线程壳 (FactorWorker<SampleService, SampleRequest>): 一个请求 = 段内行 × 表里择时口径的有效权重 (按因子分组, 表的显示序)
//   → 逐因子 sample_factor (alpha/factors/Jobs.hpp; 不碰盘) → 每个因子算完即进缓存重发. 缓存 = 作用域内最近 kSampleKeep 个行 × 权重 (已算的不重算; 作用域变整体作废)
#pragma once

#include "alpha/app/FactorWorker.hpp"
#include "alpha/factors/Jobs.hpp"
#include "alpha/factors/Table.hpp"

#include <atomic>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}

namespace alpha::app {

inline constexpr size_t kSampleKeep = 4; // 缓存留最近几个行

// 缓存的作用域: 层 / 池 / 年数 + 成本模型代号 (缓冲本的冲击依它)
inline std::string sample_of(factors::FactorLevelId lv, const std::string &pool, int years) {
  return std::string(factors::factor_level(lv).name) + "|" + pool + "|" + std::to_string(years) + "y|c" + std::to_string(cost::cur_gen());
}
// 一个权重在缓存里的身份 (行内): 收益口径 + 具体规范串 (含方向)
inline std::string sample_key(const factors::FactorRef &f) { return std::string(factor::stat::ret_token(f.ret)) + "|" + f.expr; }

struct SampleSpec {
  std::string of;                                    // 作用域 (sample_of)
  int row = -1;                                      // 段内行
  std::vector<std::vector<factors::FactorRef>> refs; // 一个因子一组 (其择时口径的有效权重)
  bool operator==(const SampleSpec &) const = default;
};
using SampleRequest = factors::Request<SampleSpec>;
// 作用域建不成 (资产轴 / 标签库) → false
bool make_sample_req(const state::SharedData &data, std::shared_ptr<const factors::FeatureTable> ft, const std::string &pool, int years, bool gpu, SampleSpec spec,
                     SampleRequest &req);

class SampleService : public FactorWorker<SampleService, SampleRequest> {
  friend base::Service<SampleService, SampleRequest>;

public:
  static constexpr const char *kName = "SampleWorker";
  SampleService() : FactorWorker(factors::Prio::Interactive) { start(); }
  ~SampleService() { stop(); }

  std::atomic<uint64_t> gen{0}; // 缓存代: 进了新结果 / 作废即 +1 (UI 据它重叠采样的行)
  // 以下持 mutex 读
  std::string of;                                                                       // 缓存所属作用域
  std::map<int, std::map<std::string, std::shared_ptr<const factors::EvalStat>>> cache; // 行 → sample_key → 统计 (算不出 = 空)
  size_t step_i = 0, step_n = 0;                                                        // 本请求第 i / 共 n 个因子 (n = 要算的)

private:
  static constexpr base::Phase kStart = base::Phase::Running;
  bool run(SampleRequest &req);

  std::deque<int> recent_; // 缓存的行, 新近在前
};

} // namespace alpha::app
