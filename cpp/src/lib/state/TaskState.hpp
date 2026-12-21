#pragma once
#include "lib/base/thread/Progress.hpp"

#include <string>

namespace state {

// ============================================================================
// Task State - 统一的任务状态管理 (纯数据, 跨任务通信面)
// 各 Task 写入自己的状态，读取其他 Task 的状态
// 通过 data.task_state.xxx 直接访问，无需设计 API
// 显示层 (文字/颜色) 在各任务的 TaskHandle::Status 回调里 (见 shell/gui/window/Tasks.hpp)
// ============================================================================

struct TaskState {
  // ==========================================================================
  // 流程 (唯一的流程锁; FeaturesHub 帧首推进, 见 features/app/compute/FeaturesHub.hpp): 每进程代自 Data 单调走到 Ready
  //   Data  数据层: 本地构建 asset::Info → 联网同步 (首代 / 配置保存后) → 覆盖扫描
  //   Write 写库段: 重启带来的写库请求 → 依次续算可续算的库 (同一计算服务, 不重启); 共享数据冻结 (Data 件留邮箱, 不发编码)
  //   Ready 读特征库的 (价格库 / 实盘因子 / Style / Features / Alpha 因子页 / Market 组合 / Agent) 只在此起;
  //         再要写库 → 带请求进程内重启 (Reinit::write), 新一代写库段执行 ⇒ 读写永不同代, 不另设库盘锁
  // ==========================================================================
  enum class Flow { Data,
                    Write,
                    Ready };
  Flow flow = Flow::Data;
  bool ready() const { return flow == Flow::Ready; }

  // ==========================================================================
  // Data Task
  // ==========================================================================
  struct Data {
    // 产物就绪 (其他 Task 可读取)
    bool asset_info_ready = false; // asset::Info 已从 parquet 构建并换进
    bool scanned = false;          // orders / 归档覆盖扫描至少收过一件

    // 流水线在飞 (DataHub 每帧写)
    bool sync_inflight = false;
    bool scan_inflight = false;
    bool encode_inflight = false; // 编码改写日文件: 在飞时特征计算不开跑
  } data;

  // ==========================================================================
  // Features Task
  // ==========================================================================
  struct Features {
    bool has_selection = false; // 主 feature 已选好
  } features;
};

// ============================================================================
// 状态标签: 左栏每行名字后的 [text] 彩色标签.
// 文字各任务自定义 (支持动态进度如 "encoding 45%"), 颜色只由 Kind 决定 (shell/gui/window/Tasks.hpp status_color 一张色表).
// ============================================================================
struct TaskStatus {
  enum class Kind { // 声明序 = 聚合档位 (后者压前者)
    None,           // 无标签
    Muted,          // 灰: 前置未满足 / 已取消 / 背景常态 (waiting / cancelled / live)
    Ready,          // 绿: 产物齐全 (done / selected)
    Warn,           // 黄: 需要用户点一下 (pending / unselected / no key / N broken)
    Error,          // 红: 出错 (failed / sniff failed / no data / N failed)
    Busy,           // 紫: 进行中, 动词 -ing (+ 百分比) (syncing / encoding 45% / cancelling)
  };
  Kind kind = Kind::None;
  std::string text;
  bool quiet = false; // 进行中但不弹进度气泡 (随交互的短读, 如选中标的时行情读价格库; 后台例行的一拍, 如实盘因子逐拍打分 / 券商定时刷新)
};

// 后台进度 (lib/base/thread/Progress.hpp) → 状态标签: phase_kind 阶段的档 (Idle / Cancelled 灰 / 忙 紫 / Done 绿); progress_status 行标签 = 阶段名 (忙时有 verb 则换成 verb) + 忙且有总量时百分比; Idle 无标签; 带业务结论的 Done (broken / failed) 由调用方先判
TaskStatus::Kind phase_kind(base::Phase p);
TaskStatus progress_status(const base::Progress &p, const char *verb = nullptr);

} // namespace state
