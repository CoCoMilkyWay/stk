//   Drill = 工作台 / 输出样例同一个底座: Rig + 随机源, 调用一律不落记录 (Seat::dry), 执行同会话一条路径 (工具本身无后门)
//   会话里不出现的只有两处, 都在工具之外: 门槛改写 (finish 入库 / 未入库; 输出样例与工作台) / ask_human 自动作答 (只输出样例)
#pragma once

#include "agent/engine/rig/Feed.hpp"
#include "agent/engine/rig/Rig.hpp"

namespace agent {

// 工作台 / 输出样例的底座
struct Drill : Rig {
  std::mt19937_64 rng{std::random_device{}()};
  Draw sample(Mode m);                          // 本台面取材的一组随机输入
  void run(Call c, const Gate &gate, bool gpu); // 末尾追加一个调用并开拍 (gate = 改写后的门槛)
};

} // namespace agent
