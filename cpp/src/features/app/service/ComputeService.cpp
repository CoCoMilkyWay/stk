#include "features/app/service/ComputeService.hpp"
#include "data/engine/fund/Axis.hpp"
#include "features/engine/fund/Panel.hpp"
#include "features/engine/pool/Panel.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "features/engine/store/read/Catalog.hpp"
#include "features/engine/store/read/Reader.hpp"
#include "lib/base/file/Parquet.hpp"
#include "lib/base/log/Log.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/disk/Tidy.hpp"
#include "shared/app/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <iostream>
#include <iterator>
#include <mutex>
#include <string>
#include <vector>

namespace features::app {

namespace {
using Clock = std::chrono::steady_clock;
double secs(Clock::time_point a, Clock::time_point b) { return std::chrono::duration<double>(b - a).count(); }

// 进程级轮次表 (跨进程内重启)
struct Rounds {
  std::mutex mu;
  std::vector<ComputeRound> list;
} g_rounds;

// 一轮一行: 库 模式 日 · 等待 · 各步 · 接回 · 共
void print_round(const ComputeRound &r) {
  std::string s = "[compute] " + r.lib + (r.resume ? " 续算 " + std::to_string(r.days) + " 日 + 尾窗 " + std::to_string(r.tail) : " 全量 " + std::to_string(r.days) + " 日") +
                  (r.completed ? "" : " (取消)");
  char buf[64];
  std::snprintf(buf, sizeof(buf), " · 点下 → 开跑 %.1fs · ", r.wait);
  s += buf;
  for (size_t i = 0; i < features::compute::kSteps; ++i)
    if (r.secs[i] >= 0.0f) {
      std::snprintf(buf, sizeof(buf), "%s %.1f | ", features::compute::kStepDefs[i].name, r.secs[i]);
      s += buf;
    }
  std::snprintf(buf, sizeof(buf), "接回 %.1f · 共 %.1fs", r.init, r.total());
  std::printf("%s%s\n", s.c_str(), buf);
}
} // namespace

float ComputeRound::total() const {
  float t = 0.0f;
  for (const float s : secs)
    t += std::max(s, 0.0f);
  return t;
}

Cores &cores() {
  static Cores c;
  return c;
}

std::vector<ComputeRound> compute_rounds() {
  std::lock_guard<std::mutex> lock(g_rounds.mu);
  return g_rounds.list;
}

ComputeService::ComputeService(state::SharedData &data)
    : data_(data) {
  start();
}

features::PerLib<LibPlan> plan_libs(const state::SharedData &data) {
  features::PerTier<std::vector<base::Ymd>> source;
  const features::compute::SourceCtx src{data.asset, data.asset_info, data.cfg.start_date};
  for (const features::TierId t : features::kTierIds)
    source[t] = features::compute::tier_ops(t).src_dates(src);
  features::PerLib<LibPlan> out;
  for (const features::LibId l : features::store::lib_order()) {
    LibPlan &p = out[l];
    p.lib = features::store::load_lib(l);
    std::vector<base::Ymd> landed; // 已落盘日 (升序)
    if (p.lib.ready()) {
      landed = features::store::landed_dates(p.lib);
      p.done = landed.size();
      p.resumable = features::compute::resumable(p.lib);
    }
    p.plan = source[p.lib.tier()];
    if (const auto up = features::store::lib_parent(l)) {
      const LibPlan &u = out[up->lib];
      if (!u.complete()) {
        p.plan.clear();
        p.blocked = up->lib;
      } else
        std::erase_if(p.plan, [&](base::Ymd d) { return !features::store::parent_covers(u.lib.dates, up->prev, d); });
    }
    p.pending = static_cast<size_t>(std::ranges::count_if(p.plan, [&](base::Ymd d) { return !std::ranges::binary_search(landed, d); }));
  }
  return out;
}

LibRun lib_run(features::LibId id, std::vector<base::Ymd> plan, bool resume) {
  assert(!plan.empty() && std::is_sorted(plan.begin(), plan.end()) && "规划日期轴为空 / 非升序");
  LibRun r;
  r.lib = features::store::Lib{.id = id, .dir = features::store::lib_dir(id), .dates = std::move(plan)};
  if (const auto up = features::store::lib_parent(id)) {
    const features::store::Lib u = features::store::load_lib(up->lib);
    assert(u.ready() && std::ranges::all_of(r.lib.dates, [&](base::Ymd d) { return features::store::parent_covers(u.dates, up->prev, d); }) &&
           "日期轴越出上游库 (先把上游库算到这天)");
  }
  if (resume) {
    r.old = features::store::load_lib(id);
    assert(features::compute::resumable(r.old) && "续算: 库没有对得上的续算点 (先全量)");
    assert(r.lib.dates.size() > r.old.dates.size() && std::equal(r.old.dates.begin(), r.old.dates.end(), r.lib.dates.begin()) &&
           "续算: 库日期轴须是规划的真前缀");
    r.tail = std::min(r.old.dates.size(), features::compute::tier_ops(r.lib.tier()).pend_days);
  }
  r.dates.assign(r.lib.dates.begin() + static_cast<std::ptrdiff_t>(r.old.dates.size() - r.tail), r.lib.dates.end());
  return r;
}

void remove_lib(features::LibId id) {
  disk::remove(disk::Lib, features::store::lib_key(id)); // 可能与 reader 判废删库并发
  disk::remove(disk::RunLib, features::store::lib_key(id));
  features::store::Reader::set_lib_stale(id, false);
  std::cout << "[features] 删库 " << features::store::lib_name(id) << ": " << features::store::lib_dir(id) << std::endl;
  disk::prune(disk::Features);
  disk::prune(disk::RunFeatures);
}

void ComputeService::req(ComputeRequest cfg) {
  for (const features::TierId t : features::kTierIds)
    assert(cfg.cores.pf[t] >= 1 && cfg.cores.cs[t] >= 1 && cfg.cores.io[t] >= 1 && "预取 / 截面 / 落盘各至少 1 核");
  assert(!cfg.dates.empty() && std::is_sorted(cfg.dates.begin(), cfg.dates.end()) && "日期轴为空 / 非升序");
  Service::request(cfg);
}

void ComputeService::release() {
  assert(!busy() && "release: 在算");
  fund_.reset();
}

// 每库同一流程: 本轮规划 (lib_run) → 基本面面板 (起点同上轮即沿用) → 池面板 (A 轴 + 逐日成员 + 轴外) → 清库 + 落清单 → 日志 → 档的管线 (tier_ops)
// 一库一趟 TS + CS, 不拆不跨池共享 (约束与理由见 store/file/Lib.hpp 文件头)
// 续算同一流程, 只差: 轴冻结为旧清单轴, 管线日期轴 = 尾窗 + 新日, 不清库, 跑完才落新清单
// 只在写库段跑 (TaskState::flow): 读端未起, 规划读旧清单 → 落新清单无人并发读
bool ComputeService::run(ComputeRequest &cfg) {
  const float wait = static_cast<float>(secs(cfg.asked, Clock::now()));
  round_.open(wait);
  // 写库清单 = 读端唯一来源 (见 store/file/Lib.hpp); 张量/调度/落盘全按本库 A 轴, 需要 items/码表/基本面时经 axis.global() 映射.
  // 库集 = 本库 + 同池旁读档的库, 余档空
  const features::PoolId pool = features::lib_pool(cfg.lib);
  const features::TierId tier = features::lib_tier(cfg.lib);
  LibRun r = lib_run(cfg.lib, std::move(cfg.dates), cfg.resume);
  round_.plan(r.dates.size() - r.tail, r.tail);

  // Enable High Performance Mode: GUI low-refresh, compute owns cores
  data_.high_performance_mode = true;
  std::cout << "[High Performance Mode] Enabled - GUI low-refresh\n"
            << std::endl;
  begin(base::Phase::Running, r.dates.size());

  bool completed = false;
  {
    // 日频 PIT 基本面数据源 (全市场 × 库日期轴: 切片起点 / 复权锚随库首日, 续算与全量同一面板), Fund 节点在 worker 内逐日推进; worker 只读
    // 面板只随切片起点变 (写库段内数据冻结): 起点同上轮即沿用
    round_.enter(features::compute::Step::Fund);
    if (!fund_ || fund_->origin() != features::fund::Panel::origin(r.lib.dates)) {
      fund_ = std::make_unique<features::fund::Panel>();
      fund_->build(r.lib.dates);
    }
    const features::fund::Panel &fund = *fund_;
    // 池面板 (本库 A 轴 × 管线日期轴逐日成员 + 轴外, 见 features/engine/pool/Panel.hpp)
    round_.enter(features::compute::Step::Pool);
    const features::pool::Panel members = features::pool::Panel::build(r.lib.id, fund, r.dates, r.old);
    round_.enter(features::compute::Step::Prep);
    r.lib.axis = members.axis();
    r.lib.outside = members.outside();
    features::PerTier<features::store::Lib> libs;
    for (const features::TierId s : features::kTierIds)
      if (features::tier_side(tier, s))
        libs[s] = features::store::load_lib(features::lib_id(pool, s));
    features::store::Lib &lib = libs[tier] = std::move(r.lib);
    std::cout << "Lib " << features::store::lib_name(lib.id) << ": " << lib.dir << " → " << lib.axis.size() << " / "
              << data::fund::asset_axis().size() << " assets (轴外 " << lib.outside.size() << ")"
              << (cfg.resume ? " | 续算 " + std::to_string(r.dates.size() - r.tail) + " 日 + 尾窗 " + std::to_string(r.tail) + " 日" : "") << "\n"
              << std::endl;

    // 全量重算: 显式清本库 (清库是调用方的决定, 不是 store 构造的副作用;
    // 别的库不碰 —— 按目录分片, 见 lib_dir), 随即落新清单 (读端此后按它读; 中途取消 = 清单在, 已落盘日是其子集).
    // 续算: 不清库, 跑完才落新清单 (中途取消 = 旧清单 + 旧续算点仍对得上, 再续即可; 已重落盘的尾窗日标签按新日结清, 再续同值重写)
    if (!cfg.resume) {
      disk::remove(disk::Lib, features::store::lib_key(lib.id)); // 可能与 reader 判废删库并发
      disk::remove(disk::RunLibCache, features::store::lib_key(lib.id));
      features::store::Reader::set_lib_stale(lib.id, false);
      features::store::save_lib(lib);
    }

    // 日志: 先关 (释放上一轮文件句柄), 清空重建本库日志目录, 全部 worker 共用
    base::log::close();
    disk::remove(disk::RunLibLog, features::store::lib_key(lib.id));
    base::log::init(disk::ensure(disk::RunLibLog, features::store::lib_key(lib.id)).string());

    // 已落盘天数镜像进进度面; 管线自走源 → … → 收尾各步
    const features::compute::SourceCtx src{data_.asset, data_.asset_info, data_.cfg.start_date};
    const features::compute::PipelineArgs args{src, libs, fund, members, r.dates, r.tail,
                                               cfg.cores.pf[tier], cfg.cores.cs[tier], cfg.cores.io[tier], cancel_,
                                               [this](size_t io_done) { publish(io_done - done.load(std::memory_order_relaxed)); }, round_};
    completed = features::compute::tier_ops(tier).pipeline(args);
    if (completed && cfg.resume)
      features::store::save_lib(lib);
  }
  base::parquet::release_unused_mem();
  round_.close();

  ComputeRound done_round{.lib = features::store::lib_name(cfg.lib), .cn = features::store::lib_cn(cfg.lib), .resume = cfg.resume, .completed = completed, .days = round_.days(), .tail = round_.tail(), .wait = wait, .init = round_.init()};
  for (size_t i = 0; i < features::compute::kSteps; ++i)
    done_round.secs[i] = round_.secs(i);
  print_round(done_round);
  {
    std::lock_guard<std::mutex> lock(g_rounds.mu);
    g_rounds.list.push_back(std::move(done_round));
  }

  // Disable High Performance Mode: GUI resumes
  data_.high_performance_mode = false;
  std::cout << "[High Performance Mode] Disabled - GUI full-refresh\n"
            << std::endl;
  return completed;
}

} // namespace features::app