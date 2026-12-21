#pragma once

#include "data/asset/Asset.hpp"
#include "data/asset/Info.hpp"
#include "features/schema/Feature.hpp"
#include "features/schema/Levels.hpp" // LibId
#include "lib/state/Config.hpp"
#include "lib/state/TaskState.hpp"

#include <atomic>
#include <optional>

namespace state {

// 写库请求 (Compute 库表操作 / 就绪后数据换进有可续算): 随进程内重启带到新一代写库段 (TaskState::Flow::Write), 先于续算链执行
struct LibWrite {
  enum class Op { Append,
                  Rebuild,
                  Remove };
  features::LibId lib;
  Op op;
};

// 进程内重启 (主循环帧首 shell::reinit_all_tasks): 任务 / 服务 / SharedData / 进程级缓存 (base::Epochal) 全部按盘重建, 流程从 Data 重走.
//   起因 = 盘上状态变了 / 要变: 配置保存 / 子池表落地 / 池表调序 / 就绪后要写库. online / write 随重建带过去, 新一代首次用掉即复位
struct Reinit {
  bool requested = false;
  bool on_leave = false;         // 盘上已变, 左栏换页时才重启 (池表调序: 连拖不打断, 本代内各池列表按 state::pool_order 画)
  bool online = true;            // 重建后首轮基本面同步按配置联网 (false = 只本地构建)
  std::optional<LibWrite> write; // 新一代写库段先执行的库表操作 (空 = 只续算)
};

struct SharedData {
  Config cfg;
  TaskState task_state;
  data::asset::Asset asset;
  data::asset::Info asset_info;
  features::Feature feature;

  Reinit reinit;
  std::atomic<bool> high_performance_mode{false}; // 编码 / 特征计算在飞 (各服务 run 首尾写), 渲染循环读以降帧率
};

} // namespace state
