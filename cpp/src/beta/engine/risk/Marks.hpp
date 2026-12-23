// Marks — 模型日用: 近期事件 (落盘, 各池共用) × 模型标定 × 交易日历 → 当日在挂 (只读快照)
#pragma once

#include "beta/engine/risk/Event.hpp"
#include "beta/engine/risk/Model.hpp"

#include <functional>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace beta::risk {

struct Facts;

struct MarkOn {
  CondId cond = 0;
  base::Ymd d = 0;
  int left = 0; // 距解除的交易日
  MarkCond cal;
};
struct Mark {
  std::vector<MarkOn> on; // 档降序 → 危险在前 → 最近
};
struct Marks {
  std::shared_ptr<const Model> model;
  std::map<std::string, std::unordered_map<uint32_t, Mark>, std::less<>> pools;
  const Mark *find(std::string_view pool, uint32_t id) const; // 未标定的池按全市场
};

// output/run/beta/risk/marks.json: 只缓存事件, 不固化各池的档或剩余天数
struct MarkList {
  base::Ymd end = 0;
  uint64_t rules = 0, source = 0;
  std::vector<Event> events; // (条件, 标的, 事件日) 升序
};
MarkList load_list();
// 就绪前只用盘上的事件; 就绪后源变才更新。取消 → 空
std::shared_ptr<const Marks> marks(MarkList &list, std::shared_ptr<const Model> model, const Facts &facts, base::Ymd today, bool ready,
                                   const std::atomic<bool> &cancel, base::Progress &prog);

} // namespace beta::risk
