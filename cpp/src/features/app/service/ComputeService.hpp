// ComputeService — 特征计算服务: 一轮 = 一个库, 档的管线多核并行
// 四角色: Prefetch + TS / CS / IO workers (两档同一管线, 见 features/engine/compute/batch/Pipeline.hpp)
// 线程模型 (lib/base/thread/Service.hpp, 随对象): 进度面 = 自身 (done/total = 已落盘天 / 档的日期轴) + 本轮步骤与管线实况 round() (见 features/engine/compute/batch/Dashboard.hpp);
//   store / 调度面 / 采样线程全是档的管线 (tier_ops) 的局部, 一轮一建; 收尾的各轮记进进程级轮次表 (compute_rounds, 跨进程内重启)
//   基本面面板跨轮复用: 写库段各轮网格切片起点 (fund::Panel::origin) 相同即沿用 (续算链 all.bar → 子池同一份), 段末 release
#pragma once

#include "features/engine/compute/batch/Dashboard.hpp" // compute::Board / compute::Step
#include "features/engine/compute/batch/TierOps.hpp"   // tier_ops
#include "features/engine/fund/Panel.hpp"
#include "features/engine/schema/Identity.hpp" // TierId / PerTier / PerLib
#include "features/engine/store/file/Lib.hpp"
#include "lib/base/thread/Service.hpp"
#include "lib/base/time/Date.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <vector>

// Forward declarations
namespace state {
struct Config;
}
namespace state {
struct SharedData;
}

namespace features::app {

// ============================================================================
// 库规划 (库表; GUI 线程: 源日历只读数据层已换进的产物; 扫盘有成本, 只在进页 / 一轮算完 / 数据换进 / Refresh 时调)
//   规划日期轴 = 本档源日历 (tier_ops(t).src_dates, 随同步 / 编码前移) ∩ 上游库日期轴 (lib_parent; prev: 前一交易日也在其上);
//   上游未落盘齐 → 空 (blocked). 请求带走规划日期轴的快照, worker 按它跑 (lib_run)
// ============================================================================
struct LibPlan {
  features::store::Lib lib;               // 现清单 (load_lib; 未建库 = 空轴)
  size_t done = 0;                        // 已落盘日数 (以档内末层日文件为 commit 标记, 见 store::Reader::has_date)
  size_t pending = 0;                     // 未落盘: 规划日期轴上尚未落盘的日数 (未建库 = 整轴)
  bool resumable = false;                 // 续算点对得上 (features/engine/compute/batch/TierOps.hpp resumable)
  std::vector<base::Ymd> plan;            // 规划日期轴 (空 = 不可算), 末日 > 库末日即落后
  std::optional<features::LibId> blocked; // 未落盘齐的上游库 (非空 ⇒ plan 空)
  bool complete() const { return lib.ready() && done == lib.dates.size(); }
  // 可续算: 落盘齐 + 续算点在 + 库日期轴是规划的真前缀 (有新日)
  bool appendable() const {
    return complete() && resumable && plan.size() > lib.dates.size() && std::equal(lib.dates.begin(), lib.dates.end(), plan.begin());
  }
};
features::PerLib<LibPlan> plan_libs(const state::SharedData &data); // 按规划序 (lib_order, 上游先) 逐库规划

// 一轮的写端规划 (worker 线程; 请求 = 规划日期轴快照 + 全量 / 续算):
//   lib   新清单 = 本库 + 规划日期轴 (A 轴 / 轴外由池面板定, 见 features/engine/pool/Panel.hpp)
//   old   旧清单 (续算; 全量 = 未建库)
//   dates 管线日期轴 = 规划日期轴从尾窗起; 尾窗 tail = 旧末 min(悬挂日环, 旧日数) 日 (标签可能仍悬挂, 此轮结清; 全量 0 = 整轴)
// 越出上游库 / 不可续算 / 旧日期轴不是规划的真前缀 → assert
struct LibRun {
  features::store::Lib lib, old;
  std::vector<base::Ymd> dates;
  size_t tail = 0;
};
LibRun lib_run(features::LibId id, std::vector<base::Ymd> plan, bool resume);

// 删库 (GUI 线程, 写库段的写库请求: 读端未起, 不在算): 库目录整个删 (清单 / 日文件 / 续算点 / 缓存) 连同其运行产物, 撤销判废登记 → 未建; 随后整理 features/ 与 run/features/ (disk::prune: 空目录 / 残留 / 不合布局的一并删). 下游库不动 (本库重新落盘齐前它们不可算)
void remove_lib(features::LibId id);

// ============================================================================
// Compute Config (= 请求)
// ============================================================================

// 核布局: 按档. 预取 / 截面 / 落盘核数: 各自按日轮转, 从时序让核 (Lob 时序是瓶颈, 不让).
// 日环深 / 领养不在这里: 环深启动时按内存预算一次定死, 领养由领跑核在日环边自收敛 (见 store/write/Store.hpp / TsSchedule)
struct Cores {
  features::PerTier<int> pf{{1, 1}};
  features::PerTier<int> cs{{1, 1}};
  features::PerTier<int> io{{1, 1}};
};
// 进程级 (GUI 线程读写; 跨进程内重启: 库表操作经重启到新一代写库段才开跑), 起轮时快照进请求
Cores &cores();

struct ComputeRequest {
  Cores cores;                                 // 本轮核布局 (起轮时 cores() 的快照)
  features::LibId lib = features::kAllBar;     // 算哪个库 (Compute 页每库一行)
  std::vector<base::Ymd> dates;                // 规划日期轴 (LibPlan::plan 的快照)
  bool resume = false;                         // 续算 (库末日之后接着算, 须 resumable); 否则全量 (清库重算)
  std::chrono::steady_clock::time_point asked; // 点下时刻 (ComputeState::begin 记; 等待 = 它 → 本轮开跑)
};

// ============================================================================
// 轮次表: 本进程已收尾的各轮 (老 → 新; 进程级, 跨进程内重启 —— 池表随重启换代, 故记库名不记库号)
//   等待 = 点下 (手动 / 自动续算) → 本轮开跑 (弹窗首帧 + 服务线程接单)
// ============================================================================
struct ComputeRound {
  std::string lib; // lib_name
  std::string cn;  // lib_cn
  bool resume = false, completed = false;
  size_t days = 0, tail = 0;                           // 管线日期轴 = 新日 + 尾窗
  float wait = 0.0f;                                   // 点下 → 开跑 (秒)
  std::array<float, features::compute::kSteps> secs{}; // 各步用时 (秒; −1 = 未走)
  float init = -1.0f;                                  // 接回: 最慢时序核 (计算步内, 不另计入总用时)
  float total() const;                                 // 各步之和 (不含等待)
};
std::vector<ComputeRound> compute_rounds();

// ============================================================================
// Compute Service
// ============================================================================

class ComputeService : public base::Service<ComputeService, ComputeRequest>, public base::Progress {
  friend base::Service<ComputeService, ComputeRequest>;

public:
  static constexpr const char *kName = "ComputeWorker";
  explicit ComputeService(state::SharedData &data); // 末尾 start
  ~ComputeService() { stop(); }

  // 核布局由机器核数 + 本档预取 / 截面 / 落盘核数推导 (compute::Layout::make), UI 只交 ComputeRequest; 先断言再转 Service::req
  void req(ComputeRequest cfg);
  bool cancelling() const { return busy() && cancel_.load(std::memory_order_relaxed); }
  const features::compute::Board &round() const { return round_; } // 本轮步骤 + 管线实况 (UI 读)
  void release();                                                  // 写库段收尾 (GUI 线程, 不在算): 放掉复用的基本面面板

private:
  static constexpr base::Phase kStart = base::Phase::Running;
  bool run(ComputeRequest &cfg);

  state::SharedData &data_;
  features::compute::Board round_;
  std::unique_ptr<features::fund::Panel> fund_; // 跨轮复用的基本面面板 (worker 用; 起点不同即重建)
};

} // namespace features::app