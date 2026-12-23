// ScopeBar — Alpha → Factors / Inspect 的页顶条: 池 + 因子层 + 评估年数 (条上选的 = 想要的; 已生效的作用域由 TaskAlpha 在所有服务空闲时追上)
//   池: 下拉 (features/gui/widget/PoolTip.hpp pool_items); 首次进页默认 = 因子最多的池
//   层: 档位按钮条, 细 → 粗, 项带 本池权重数 / 因子基数; 没搜全的层字标警示色 (LevelsService 后台汇总); 进页 / 换池切到最低频的有权重的层
//   年数: 封顶于 alpha::factors::year_cap (Inspect 整期装不下时记下)
#pragma once

#include "alpha/app/service/LevelsService.hpp"
#include "alpha/engine/factors/model/Scope.hpp"
#include "features/gui/widget/PoolTip.hpp" // PoolMarks

#include <cstdint>
#include <memory>
#include <string>

namespace state {
struct SharedData;
}

namespace alpha::gui {

struct ScopeBarState {
  features::PoolId pool = features::kAllPool;
  factors::FactorLevelId lv = factors::factor_level_of(features::L_1min);
  int years = factors::kEvalYears; // 评估期只留最近几年 (ui.json)
  // 层按钮后的计数 (各因子层, 全局共享): 池变 / 因子文件代变时重数
  std::string counted_key;                                    // 所选池; 空 = 没数过. 变 (进页 / 换池) → 按该池权重数重定默认层
  uint64_t counted_gen = ~0ull;                               // 数时的因子文件代
  factors::PerFactorLevel<size_t> level_files, level_weights; // 各层的因子基数 / 所选池的权重文件数
  std::unique_ptr<app::LevelsService> levels_service;         // 层条汇总 (没搜全的层): 首次画条时建
  base::Sent<app::LevelsRequest> levels_sent;
  features::gui::PoolMarks pools; // 池下拉的行标 (各池因子数 / Bar 库已建): 首次进页 / 每次打开下拉重数
  bool pool_defaulted = false;    // 首次进页已把所选池定成因子最多的池
};

// files_gen = 正式库文件代; 返回 true = 年数变了 (调用方落 ui.json)
bool scope_bar(ScopeBarState &s, state::SharedData &data, uint64_t files_gen);

} // namespace alpha::gui
