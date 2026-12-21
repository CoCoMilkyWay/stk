// LevelsService — Alpha 页顶层条的汇总 (后台单 worker, 整件发布): 池 × 因子文件代 × 费率 / 成本口径段 → factors::scan_levels 的计数
//   (各层没搜全的因子基数 + live 档入选的权重数 / 基数). 要读全部层的权重文件, 不占 GUI 线程; 新请求覆盖旧的 (lib/base/thread/Service.hpp).
#pragma once

#include "alpha/factors/Table.hpp"
#include "lib/base/thread/Service.hpp"

#include <cstddef>
#include <cstdint>
#include <string>

namespace alpha::app {

struct LevelsRequest {
  const features::Feature *feature = nullptr;
  std::string pool;
  rule::Fee fee;                        // Config 费率
  rule::AmountId amount = rule::kAmt5w; // Config 成本口径段
  uint64_t files = 0;                   // AlphaHub::files_gen (因子文件代)
  uint64_t gen = 0;                     // base::Sent
  bool operator==(const LevelsRequest &) const = default;
};
struct Levels {
  LevelsRequest req;                          // 汇总所按的请求
  factors::PerFactorLevel<size_t> unsearched; // [层] 没搜全的因子基数 (> 0 = 层条警示色)
  size_t live_weights = 0, live_files = 0;    // live 档入选的权重数 / 基数 (各持有期合计)
};

class LevelsService : public base::Service<LevelsService, LevelsRequest>, public base::Latest<Levels> {
  friend base::Service<LevelsService, LevelsRequest>;

public:
  static constexpr const char *kName = "LevelsWorker";
  LevelsService() { start(); }
  ~LevelsService() { stop(); }

private:
  static constexpr base::Phase kStart = base::Phase::Scanning;
  Progress &board() { return *this; }
  bool run(LevelsRequest &req);
};

} // namespace alpha::app
