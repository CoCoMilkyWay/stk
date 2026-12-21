// Catalog — 作用域目录 (读进程态, 不持状态) + 进程态 → 引擎的外部输入 Ground
//   catalog   池 / 因子层 / 持有期的可选项 · 池表调序 · GPU 可用 · 就绪判据 (Mine / Remote / 界面同一份)
//   ground_of 绑作用域 (Rig::bind) 的外部输入: 资产 · 特征元数据 · 费率 · 成本口径
#pragma once

#include "agent/base/Enum.hpp"
#include "agent/lab/Scope.hpp"
#include "lib/rule/Label.hpp"

#include <memory>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}

namespace alpha::factors {
struct FeatureTable;
}

namespace agent::app {

Ground ground_of(const state::SharedData &data);

struct Choice {
  int key = 0; // 池 / 层下标, 或 HoldId
  std::string name;
};

namespace catalog {
std::vector<Choice> pools();
struct PoolRow {
  int key = 0;
  std::string name, name_cn;
  Per<Src, bool> built{};
  size_t factors = 0;
};
std::vector<PoolRow> pool_rows(int level);
bool pool_movable(int at);
void move_pool(state::SharedData &data, int from, int to);
std::string pool_cn(const std::string &pool);
std::vector<Choice> levels();
std::shared_ptr<const alpha::factors::FeatureTable> table(const state::SharedData &data, int level); // 该层的特征表
std::vector<Choice> holds(const state::SharedData &data, int level);
std::string hold_desc(rule::HoldId hold, int level);
void fit(const state::SharedData &data, Scope &sc); // 池 / 层 / 持有期不在目录里的取首个 (该层无可搜持有期则持有期不动)
bool gpu();
bool ready(const state::SharedData &data, const Scope &sc, bool gpu);
std::string hold_miss(const state::SharedData &data, const Scope &sc); // 持有期在该层不可搜的原因 (空 = 可搜)
std::string open_miss(const state::SharedData &data, const Scope &sc); // 没有开放的本层叶或算子时的原因 (空 = 都有)
} // namespace catalog

} // namespace agent::app
