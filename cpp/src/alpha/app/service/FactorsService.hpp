// FactorsService — 因子表的薄线程壳: 扫描 + 文件作业 → 重发表; 样本外只读本轮行快照, 逐行发布临时缓冲图
#pragma once

#include "alpha/app/service/FactorWorker.hpp"
#include "alpha/factors/File.hpp"
#include "alpha/factors/Jobs.hpp"
#include "alpha/factors/Table.hpp"

#include <atomic>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}

namespace alpha::app {

// 点击时定序, worker 只写未完成的后缀, GUI 只读 [0, done)。暂停释放计算权, 续算从 done 起。
struct OosBatch {
  struct Entry {
    size_t idx; // 本次表快照的行号
    std::unique_ptr<factors::BufGrid> grid;
  };
  uint64_t epoch = 0;
  rule::HoldId hold = rule::kHoldT1;
  rule::Fee fee;
  rule::CostSpec cost;
  uint64_t cost_gen = 0;
  std::vector<Entry> order;
  std::atomic<size_t> done{0};
};

struct FactorsSpec {
  std::vector<factors::FileJob> jobs;
  std::shared_ptr<OosBatch> oos; // 与文件作业互斥; 两者皆空 = 只扫描
};
using FactorsRequest = factors::Request<FactorsSpec>;
// 作用域建不成 (资产轴 / 标签库) → false, 只扫描不受限
bool make_factors_req(const state::SharedData &data, std::shared_ptr<const factors::FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorsSpec spec,
                      FactorsRequest &req);

class FactorsService : public FactorWorker<FactorsService, FactorsRequest> {
  friend base::Service<FactorsService, FactorsRequest>;

public:
  static constexpr const char *kName = "FactorsWorker";
  FactorsService() : FactorWorker(factors::Prio::Batch) { start(); }
  ~FactorsService() { stop(); }

  int broken() const;                  // BROKEN 行数
  std::atomic<uint64_t> rows_epoch{0}; // 只在重发表时变, 不跟随块进度

  // 以下持 mutex 读
  std::vector<factors::FactorRow> rows;
  FactorsRequest cur;
  // 在做的一步 (WorkHooks::at): 哪一核 (空 = 无) · 哪个因子 · 第 i / 共 n 个文件作业
  std::optional<factors::Core> step;
  std::string step_file;
  size_t step_i = 0, step_n = 0;

private:
  static constexpr base::Phase kStart = base::Phase::Scanning;
  bool run(FactorsRequest &req);
  bool run_oos(factors::FactorScope &sc, OosBatch &batch);
};

} // namespace alpha::app
