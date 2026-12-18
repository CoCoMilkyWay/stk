#pragma once

// ============================================================================
// Task State - 统一的任务状态管理 (纯数据, 跨任务通信面)
// 各 Task 写入自己的状态，读取其他 Task 的状态
// 通过 data.task_state.xxx 直接访问，无需设计 API
// 显示层 (文字/颜色) 在各任务的 TaskHandle::Status 回调里 (见 gui/Tasks.hpp)
// ============================================================================

struct TaskState {
  // ==========================================================================
  // 流程 (唯一的流程锁; ComputeHub 帧首推进, 见 gui/compute/ComputeHub.hpp): 每进程代自 Data 单调走到 Ready
  //   Data  数据层: 本地构建 AssetInfo → 联网同步 (首代 / 配置保存后) → 覆盖扫描
  //   Write 写库段: 重启带来的写库请求 → 依次续算可续算的库 (同一计算服务, 不重启); 共享数据冻结 (Database 件留邮箱, 不发编码)
  //   Ready 读特征库的 (价格库 / 实盘因子 / Style / Features / Alpha 因子页 / Market 组合 / Agent) 只在此起;
  //         再要写库 → 带请求进程内重启 (Reinit::write), 新一代写库段执行 ⇒ 读写永不同代, 不另设库盘锁
  // ==========================================================================
  enum class Flow { Data,
                    Write,
                    Ready };
  Flow flow = Flow::Data;
  bool ready() const { return flow == Flow::Ready; }

  // ==========================================================================
  // Settings Task
  // ==========================================================================
  struct Settings {
    enum class Status { None,
                        Initializing,
                        Syncing,
                        Synced };
    Status status = Status::None;
    bool initialized = false;
  } settings;

  // ==========================================================================
  // Database Task
  // ==========================================================================
  struct Database {
    // 产物就绪 (其他 Task 可读取)
    bool asset_info_ready = false; // AssetInfo 已从 parquet 构建并换进
    bool scanned = false;          // orders / 归档覆盖扫描至少收过一件

    // 流水线在飞 (StateManager 每帧写)
    bool sync_inflight = false;
    bool scan_inflight = false;
    bool encode_inflight = false; // 编码改写日文件: 在飞时特征计算不开跑
  } database;

  // ==========================================================================
  // Features Task
  // ==========================================================================
  struct Features {
    bool has_selection = false; // 主 feature 已选好
  } features;
};
