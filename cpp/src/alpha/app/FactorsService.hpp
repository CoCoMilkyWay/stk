// FactorsService — 因子表的薄线程壳 (FactorWorker<FactorsService, FactorsRequest>): 一个请求 = 扫描 + 作业表 → run_jobs (alpha/factors/Jobs.hpp), 每个单位做完即重发表;
//   live 档 (Table.hpp【提频】) = 扫描换成搜全的层里过线的权重 (File.hpp scan_levels), 按层各在提频表上 Run, 不落盘 (结果只在本服务的行里)
#pragma once

#include "alpha/app/FactorWorker.hpp"
#include "alpha/factors/File.hpp"
#include "alpha/factors/Jobs.hpp"
#include "alpha/factors/Table.hpp"

#include <memory>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}

namespace alpha::app {

struct FactorsSpec {
  std::vector<factors::FileJob> jobs; // 按序做; 空 = 只扫描
  rule::Fee fee;             // Config 费率 (live 档入选的缓冲本净多头; make_factors_req 填)
};
using FactorsRequest = factors::Request<FactorsSpec>;
// 作用域建不成 (资产轴 / 标签库) → false, 只扫描 (jobs 空) 不受限
bool make_factors_req(const state::SharedData &data, std::shared_ptr<const factors::FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorsSpec spec,
                      FactorsRequest &req);

class FactorsService : public FactorWorker<FactorsService, FactorsRequest> {
  friend base::Service<FactorsService, FactorsRequest>;

public:
  static constexpr const char *kName = "FactorsWorker";
  FactorsService() : FactorWorker(factors::Prio::Batch) { start(); }
  ~FactorsService() { stop(); }

  int broken() const; // BROKEN 行数

  // 以下持 mutex 读
  std::vector<factors::FactorRow> rows;
  FactorsRequest cur;
  // 在做的一步 (WorkHooks::at): 做什么 "Search" / "Run" (空 = 无) · 哪个因子 · 第 i / 共 n 个文件作业
  std::string step, step_file;
  size_t step_i = 0, step_n = 0;

private:
  static constexpr base::Phase kStart = base::Phase::Scanning;
  bool run(FactorsRequest &req);
};

} // namespace alpha::app
