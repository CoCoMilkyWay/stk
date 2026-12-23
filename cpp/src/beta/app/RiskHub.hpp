// RiskHub — 风控标志 (Beta / Market / Live 三任务共用一份; create_all_tasks 建, 各任务各持一个 shared_ptr): 模型 × 当日警示表 (beta/risk/Marks.hpp) → 今日在挂的
//   模型: 首帧读盘 (model.json) ⇄ Risk 页算完的新模型 (set); 警示表: 首帧读盘 (marks.json) ⇄ 日结 (MarksService, 本对象持有) 发布的
//   日结: 流程就绪 (TaskState::ready) 即后台默认跑 —— 刚就绪 (开程序 / 每次 sync 建库后) / 个股事件换代 / 就绪中每 kRound 一轮; 服务按指纹判要不要真算
//   在挂: 模型 / 警示表 / 今日 / 资产轴 / 交易日历换了才重算 (GUI 线程, 毫秒级); 在挂 = 事件日后的交易日数 ≤ 该池标定的解除日 (不挂的条件不计); 同条件多件只留最近的
//   查法: 池名 (模型里没有的池按全市场) × 标的 (全局 id 或代码) → 在挂各件, [0] = 最强 (档降序 → 危险在前 → 最近)
#pragma once

#include "beta/app/MarksService.hpp"
#include "lib/base/thread/Service.hpp" // Sent

#include <chrono>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace state {
struct SharedData;
}

namespace beta::app {

// 在挂的一件
struct MarkOn {
  risk::CondId cond = 0;
  base::Ymd d = 0;    // 事件日
  int left = 0;       // 距解除的交易日 (≥ 0)
  risk::MarkCond cal; // 所在池的标定
};
// 标的的在挂各件 ([0] = 最强)
struct Mark {
  std::vector<MarkOn> on;
};

class RiskHub {
public:
  static constexpr std::chrono::minutes kRound{10}; // 就绪中日结的轮距 (库落新日不一定伴随就绪翻转)

  void frame(const state::SharedData &data);                                    // 任务级 update 每帧调 (三任务各调, 键不变即空转)
  void set(std::shared_ptr<const risk::MarkModel> m) { model_ = std::move(m); } // Risk 页算完的新模型 (已落盘)
  const Mark *find(std::string_view pool, uint32_t id) const;                   // 无在挂 → nullptr
  const Mark *find(std::string_view pool, const std::string &code) const;       // 代码 "600000.SH"; 不在资产轴 → nullptr

private:
  void build(const state::SharedData &data);

  bool loaded_ = false;
  std::shared_ptr<const risk::MarkModel> model_;
  std::shared_ptr<const risk::MarkList> list_;
  // 日结
  std::unique_ptr<MarksService> service_;
  base::Sent<MarksRequest> sent_;
  std::shared_ptr<const risk::Facts> facts_;
  bool ready_ = false;
  uint32_t round_ = 0;
  std::chrono::steady_clock::time_point last_{};
  // 在挂 (键: 模型 / 警示表 / 今日 / 资产轴长 / 日历长)
  std::shared_ptr<const risk::MarkModel> built_model_;
  std::shared_ptr<const risk::MarkList> built_list_;
  base::Ymd today_ = 0;
  size_t axis_ = 0, days_ = 0;
  std::vector<std::unordered_map<uint32_t, Mark>> on_; // [模型的池] 标的 → 在挂
  std::unordered_map<std::string, uint32_t> ids_;      // 代码 → 全局 id
};

} // namespace beta::app
