// FeaturesHub — 特征计算面 (一个 ComputeService + 一张库表), Beta / Alpha 两个 Compute 页同一份; 推进本代流程 (TaskState::flow, 唯一的流程锁):
//   Data → Write  数据层落定 (asset::Info 已换进 + 扫描过 + 同步 / 扫描 / 编码都不在飞); 无计算输入 (orders / 回测日历) 直接 Ready
//   Write         先执行重启带来的写库请求 (Reinit::write), 再按规划序依次续算可续算且未判废的库; 一轮收尾即重扫库表接着找, 不重启
//                 (同一服务复用基本面面板, 选股表随进程代增量补); 无可续算 / 取消 → Ready
//   Ready         读库方起; 库表操作 (request_write) 或数据换进后有可续算 → 带请求进程内重启, 新一代走到 Write 执行
// 一张库表分两页: Beta → Compute = all.bar (全市场根库, 算完即可 Style 调优 / 看 Market);
//                 Alpha → Compute = 其余全部库 (all.lob + 子池各档: 因子挖掘的张量)
#pragma once

#include "features/app/service/ComputeService.hpp"
#include "features/engine/schema/Identity.hpp" // LibId / PerLib
#include "shared/app/Reinit.hpp"               // LibWrite
#include "shared/app/TaskStatus.hpp"           // TaskStatus

#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace features::app {

enum class LibSide { Beta,
                     Alpha };
inline bool on_side(LibSide s, features::LibId l) { return (l == features::kAllBar) == (s == LibSide::Beta); }

enum class ComputeUIState {
  Idle,         // 等点开始
  ShowingPopup, // 弹窗已显, 画首帧
  WaitingStart, // 已触发, 等计算起
  Computing     // 计算中 (界面冻结)
};

struct ComputeState {
  // 本轮请求 (核布局 = 起轮时 cores() 的快照)
  ComputeRequest cfg;

  // State machine
  ComputeUIState ui_state = ComputeUIState::Idle;
  int n_popup_frames = 0; // 帧计数: 保证弹窗先画出来

  std::optional<features::LibId> confirm;        // 待确认全量计算的库 (空 = 无确认弹窗)
  std::optional<features::LibId> confirm_remove; // 待确认删除的库 (空 = 无确认弹窗)

  // 库表 (plan_libs; 未扫 = 空): 一行一池, 每池各档一库
  std::optional<features::PerLib<LibPlan>> libs;
  bool libs_dirty = true;           // 下一帧重扫
  uint64_t generation = 0;          // 对应的 Asset::generation (数据换进即重扫)
  char pool_filter[32] = {};        // 库表行过滤 (池名 / 中文名子串; 空 = 全部)
  std::vector<size_t> factor_files; // [PoolId] 库表因子列: 该池各因子层的权重文件数 (盘上现数, 每 kFactorRecount 秒重数)
  double factor_files_at = -1e9;    // 上次重数的 ImGui 时刻

  // 写库段: 重启带来的写库请求 (进段时取走, 先于续算链) / 续算链 (取消一轮即止)
  std::optional<state::LibWrite> write;
  bool auto_append = true;
  uint64_t ready_generation = 0; // 进 Ready 时的 Asset::generation (之后数据换进且有可续算 → 带请求重启)

  // 起一轮 (写库段内: 写库请求 / 续算链; 记起轮时刻, 弹窗状态机从 ShowingPopup 走)
  void begin(const LibPlan &s, bool resume);
};

// create_all_tasks 建, 三任务各持一个 shared_ptr
struct FeaturesHub {
  std::unique_ptr<ComputeService> service; // 输入就绪即建 (写库段不等进页)
  ComputeState state;
  bool inputs_ready = false; // 数据库扫描完 + 回测日历就绪 (帧首 tick_compute 写)
};

// 每帧 (Beta Update, 不论 Compute 页画没画; Data 已先 tick): 建服务 + 弹窗状态机 + 库表重扫 + 推进流程 (task_state.flow)
void tick_compute(FeaturesHub &hub, state::SharedData &data);

// 就绪后发起写库 (库表 Rebuild / Append / Remove): 带着它进程内重启, 新一代写库段执行
void request_write(state::SharedData &data, state::LibWrite w);

// 左栏 Compute 子行标签 (本页库集): 有库被读端判废 → pending; 在算 / 刚算完的库在本页 → 进度 (准备 / 收尾各步报步名, 计算步报落盘百分比)
state::TaskStatus compute_status(const FeaturesHub &hub, LibSide side);

} // namespace features::app