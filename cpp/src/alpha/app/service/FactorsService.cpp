// FactorsService — 线程壳: 扫描 → run_jobs (alpha/factors/Jobs.hpp) → 逐单位重发表.
#include "alpha/app/service/FactorsService.hpp"

#include "lib/state/SharedData.hpp"

#include <algorithm>
#include <map>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace alpha::app {

namespace {

// 跨文件查重: 同一模板 (不看参数 / 方向 / 持有期) 的两边都标: 后来者各行指向首个用它的文件, 首个文件各行 (连续) 指向它遇到的第一个后来者
void mark_dups(std::vector<factors::FactorRow> &rows) {
  for (factors::FactorRow &w : rows)
    w.dup_of.clear();
  std::map<std::string, size_t> seen; // 模板 → 首个用它的文件的首行
  for (size_t i = 0; i < rows.size(); ++i) {
    factors::FactorRow &w = rows[i];
    if (w.tmpl.empty())
      continue;
    const auto [it, added] = seen.try_emplace(w.tmpl, i);
    const std::string &first = rows[it->second].file;
    if (added || first == w.file)
      continue;
    w.dup_of = first;
    for (size_t j = it->second; j < rows.size() && rows[j].file == first && rows[j].dup_of.empty(); ++j)
      rows[j].dup_of = w.file;
  }
}

// 一个因子的行追加进 out, 带本池缺库 (lack_of)
void rows_of(const factors::FactorScope &sc, const factors::Factor &f, std::vector<factors::FactorRow> &out) {
  const size_t b = out.size();
  factors::rows_of(f, *sc.ft, out);
  const std::string lack = factors::lack_of(sc, f);
  for (size_t i = b; i < out.size(); ++i)
    out[i].lack = lack;
}

} // namespace

// ============================================================================
// 线程壳
// ============================================================================

bool make_factors_req(const state::SharedData &data, std::shared_ptr<const factors::FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorsSpec spec,
                      FactorsRequest &req) {
  req = FactorsRequest{.spec = std::move(spec)};
  return factors::make_factor_scope(!data.asset.items.empty(), data.cfg.cost, std::move(ft), pool, years, gpu, req.scope) || req.spec.jobs.empty();
}

int FactorsService::broken() const {
  std::lock_guard<std::mutex> lock(mutex);
  return static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const factors::FactorRow &r) { return !r.error.empty(); }));
}

// 扫描 → run_jobs; fs 是 worker 的底稿 (work = 其行, 一个因子的行连续), rows 是它的发布: 每个单位做完即换上该因子的行重发
bool FactorsService::run(FactorsRequest &req) {
  const factors::FactorScope &sc = req.scope;
  factors::prune_factor_dir(sc.dir);
  std::vector<factors::Factor> fs;
  for (const std::string &file : sc.dir.files())
    fs.push_back(factors::load_factor(sc.dir, file, *sc.ft));
  std::vector<factors::FactorRow> work;
  for (const factors::Factor &f : fs)
    rows_of(sc, f, work);
  const auto sync = [&] {
    mark_dups(work);
    edit([&] { rows = work; });
  };
  const auto refresh = [&](const factors::Factor &f) {
    const auto b = std::ranges::find(work, f.file, &factors::FactorRow::file);
    const auto e = std::find_if(b, work.end(), [&](const factors::FactorRow &r) { return r.file != f.file; });
    std::vector<factors::FactorRow> fr;
    rows_of(sc, f, fr);
    work.insert(work.erase(b, e), fr.begin(), fr.end());
  };
  {
    std::lock_guard<std::mutex> lock(mutex);
    cur = req;
    msg.clear();
    step.reset(), step_file.clear(), step_i = step_n = 0;
  }
  sync();
  const factors::WorkHooks hooks{.at =
                                     [&](factors::Core c, const std::string &file, size_t i, size_t n) {
                                       edit([&] { step = c, step_file = file, step_i = i, step_n = n; });
                                     },
                                 .searched =
                                     [&](const factors::Factor &f, const factors::SearchTrace &tr) {
                                       std::string why;
                                       for (const factors::SearchHold &x : tr.holds)
                                         if (!x.why.empty())
                                           why += (why.empty() ? "" : "; ") + hold_name(x.hold) + ": " + x.why;
                                       if (!why.empty()) {
                                         std::lock_guard<std::mutex> lock(mutex);
                                         msg = f.file + " " + why;
                                       }
                                       refresh(f);
                                       sync();
                                     },
                                 .ran =
                                     [&](const factors::Factor &f, const factors::RunTrace &) {
                                       refresh(f);
                                       sync();
                                     }};
  const factors::Rc rc = factors::run_jobs(sc, flow(), fs, req.spec.jobs, /*save=*/true, hooks);
  // 中断前也可能已有文件落盘；由实际完成这一轮的线程发布。
  ++factors::files_gen;
  {
    std::lock_guard<std::mutex> lock(mutex);
    step.reset(), step_file.clear(), step_i = step_n = 0;
  }
  if (!settle(rc))
    return false;
  publish();
  return true;
}

} // namespace alpha::app
