// ComputeHub: 特征计算面 (一个 ComputeService + 一张库表), Beta / Alpha 两个 Compute 页同一份; 推进本代流程 (TaskState::flow, 唯一的流程锁):
//   Data → Write  数据层落定 (AssetInfo 已换进 + 扫描过 + 同步 / 扫描 / 编码都不在飞); 无计算输入 (orders / 回测日历) 直接 Ready
//   Write         先执行重启带来的写库请求 (Reinit::write), 再按规划序依次续算可续算且未判废的库; 一轮收尾即重扫库表接着找, 不重启
//                 (同一服务复用基本面面板, 选股表随进程代增量补); 无可续算 / 取消 → Ready
//   Ready         读库方起; 库表操作 (request_write) 或数据换进后有可续算 → 带请求进程内重启, 新一代走到 Write 执行
// 一张库表分两页: Beta → Compute = all.bar (全市场根库, 算完即可 Style 调优 / 看 Market);
//                 Alpha → Compute = 其余全部库 (all.lob + 子池各档: 因子挖掘的张量)
#pragma once

#include "features/Storage/FeatureLevels.hpp" // LibId / PerLib
#include "gui/Tasks.hpp"                      // TaskStatus
#include "gui/compute/services/ComputeService.hpp"
#include "shared/SharedData.hpp" // LibWrite

#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace GUI::Compute {

enum class LibSide { Beta,
                     Alpha };
inline bool on_side(LibSide s, LibId l) { return (l == kAllBar) == (s == LibSide::Beta); }

enum class ComputeUIState {
  Idle,         // Waiting for user to click start
  ShowingPopup, // Popup displayed, rendering first frame
  WaitingStart, // Triggered, waiting for computation to start
  Computing     // Computation running (GUI frozen)
};

struct ComputeState {
  // 核布局由机器核数 + 按档截面核数推导 (StageLayout::make)
  ComputeConfig config;

  // State machine
  ComputeUIState ui_state = ComputeUIState::Idle;
  int popup_frame_count = 0; // Frame counter to ensure popup is rendered

  std::optional<LibId> confirm;        // 待确认全量计算的库 (空 = 无确认弹窗)
  std::optional<LibId> confirm_remove; // 待确认删除的库 (空 = 无确认弹窗)

  // 库表 (plan_libs; 未扫 = 空): 一行一池, 每池各档一库
  std::optional<PerLib<LibPlan>> libs;
  bool libs_dirty = true;           // 下一帧重扫
  uint64_t generation = 0;          // 对应的 Asset::generation (数据换进即重扫)
  char pool_filter[32] = {};        // 库表行过滤 (池名 / 中文名子串; 空 = 全部)
  std::vector<size_t> factor_files; // [PoolId] 库表因子列: 该池各因子层的权重文件数 (盘上现数, 每 kFactorRecount 秒重数)
  double factor_files_at = -1e9;    // 上次重数的 ImGui 时刻

  // 写库段: 重启带来的写库请求 (进段时取走, 先于续算链) / 续算链 (取消一轮即止)
  std::optional<LibWrite> write;
  bool auto_append = true;
  uint64_t ready_generation = 0; // 进 Ready 时的 Asset::generation (之后数据换进且有可续算 → 带请求重启)

  // 起一轮 (写库段内: 写库请求 / 续算链; 记起轮时刻, 弹窗状态机从 ShowingPopup 走)
  void begin(const LibPlan &s, bool resume);
};

// CreateAllTasks 建, 三任务各持一个 shared_ptr
struct ComputeHub {
  std::unique_ptr<ComputeService> service; // 输入就绪即建 (写库段不等进页)
  ComputeState state;
  bool inputs_ready = false; // 数据库扫描完 + 回测日历就绪 (帧首 TickCompute 写)
};

// 每帧 (Beta Update, 不论 Compute 页画没画; Database 已先 tick): 建服务 + 弹窗状态机 + 库表重扫 + 推进流程 (task_state.flow)
void TickCompute(ComputeHub &hub, SharedData &data);

// 就绪后发起写库 (库表 Rebuild / Append / Remove): 带着它进程内重启, 新一代写库段执行
void request_write(SharedData &data, LibWrite w);

// 左栏 Compute 子行标签 (本页库集): 有库被读端判废 → pending; 在算 / 刚算完的库在本页 → 进度 (准备 / 收尾各步报步名, 计算步报落盘百分比)
TaskStatus ComputeStatus(const ComputeHub &hub, const SharedData &data, LibSide side);

} // namespace GUI::Compute