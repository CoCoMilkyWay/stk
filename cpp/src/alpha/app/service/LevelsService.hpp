// LevelsService — Alpha 页顶层条的汇总 (后台单 worker, 整件发布): 池 × 因子文件代 → 各层没搜全的因子基数 (factors::unsearched_levels).
//   要读全部层的权重文件, 不占 GUI 线程; 新请求覆盖旧的 (lib/base/thread/Service.hpp).
#pragma once

#include "alpha/engine/factors/model/Level.hpp"
#include "lib/base/thread/Service.hpp"

#include <cstddef>
#include <cstdint>
#include <string>

namespace features {
struct Feature;
}

namespace alpha::app {

struct LevelsRequest {
  const features::Feature *feature = nullptr;
  std::string pool;
  uint64_t files = 0; // 正式库文件代
  uint64_t gen = 0;   // base::Sent
  bool operator==(const LevelsRequest &) const = default;
};
struct LevelsResult {
  LevelsRequest req;                          // 汇总所按的请求
  factors::PerFactorLevel<size_t> unsearched; // [层] 没搜全的因子基数 (> 0 = 层条警示色)
};

class LevelsService : public base::Service<LevelsService, LevelsRequest>, public base::Latest<LevelsResult> {
  friend base::Service<LevelsService, LevelsRequest>;

public:
  static constexpr const char *kName = "LevelsWorker";
  LevelsService() { start(); }
  ~LevelsService() { stop(); }

private:
  static constexpr base::Phase kStart = base::Phase::Scanning;
  bool run(LevelsRequest &req);
};

} // namespace alpha::app
