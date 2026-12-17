// Alpha→Factors 页 1. 区右侧的两个组合小框 + 当前组合 (Market Lines 页的因子 / 策略两组读它; Live Board 的策略 = 组合, 因子 = 其条目).
//   小框 1: 选组合 (output/market/portfolios/<name>.json; 名后括注条目的池显示名) / New / Rename / Del;  小框 2: 当前组合的条目 "中文名 (持有期)", Add = 加入 Factors 表里高光的
//   权重 (持有期 = Factors 页 Hold), 连同其缓冲热力图的最优格 (实盘调仓的进 / 出线); Del = 删选中条目; 失效条目 (因子文件里找不到该规范串等) 红. 组合选择在内存, 内容即文件.
#pragma once

#include "gui/engine/File.hpp" // FactorRow
#include "gui/engine/services/PortfolioService.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace GUI::Engine {

struct PortfolioUIState {
  bool listed = false;                 // 列过组合目录
  std::vector<std::string> names;      // 目录下的组合 (主干名)
  std::vector<std::string> pools;      // 与 names 同序: 各组合条目的池显示名 (去重, "/" 连; 空组合 = 空)
  std::string name;                    // 当前组合; 空 = 无
  std::vector<PortfolioEntry> entries; // 当前组合内容 (= 文件)
  std::vector<PortfolioItem> items;    // 解析结果 (SyncPortfolio 在内容变 / 因子重扫后重解析; 与 entries 同序, 可能落后一帧)
  uint64_t content_gen = 0;            // 换组合 / 改内容 +1
  uint64_t items_gen = 0;              // items 每改一次 +1 (解析 / 建请求时标失效)
  int sel = -1;                        // 小框 2 选中条目
  char name_buf[64] = "";              // New / Rename 的名字
  std::string msg;                     // 上次操作结果
  bool confirm_delete = false;
};

// 条目标签 "中文名 (持有期)"; name_cn 空 (未解析 / 失效) → 文件名主干
std::string EntryLabel(const PortfolioEntry &e, const std::string &name_cn);
// GUI 线程每帧 (Alpha / Market 都调): 首次列组合目录, 选第一个 (载入内容, content_gen +1)
void SyncPortfolioList(PortfolioUIState &ui);
// Factors 页 1. 区右侧两框. view_row = Factors 表高光行 (nullptr = 无); (pool, lv, hold) = Factors 页当前池 / 层 / Hold;
//   (m, n) = 该行在 Hold 下缓冲热力图的最优格 (m < 0 = 无有效本: 加不了)
void RenderPortfolioBoxes(PortfolioUIState &ui, const FactorRow *view_row, const std::string &pool, FactorLevelId lv, HoldId hold, int m, int n);

} // namespace GUI::Engine
