// Alpha→Factors 页 1. 区右侧的两个组合小框 + 当前组合 (Market Lines 页的因子 / 策略两组读它; Live Board 的策略 = 组合, 因子 = 其条目).
//   两框同形 = 小表, 按钮在表头首格:
//   小框 1: 组合小表 (output/market/portfolios/<name>.json: 名 · 池显示名 · 条目数), 表头 = Portfolio (组合数) · New · Del | 池 | 因子; 点行 = 选为当前组合,
//     双击名 = 就地改名, New = 末行就地输入新名 (回车定, Esc / 点开 = 弃), Del = 删当前组合 (表头就地确认);
//   小框 2: 当前组合的条目小表 (中文名 · 周期 · 容量 · 年换手), 表头 = Factors (条目数) · Add · Del | 周期 | 容量 (各条目之和) | 换手; Add = 加入 Factors 表里高光的
//     权重 (持有期 = Factors 页 Hold), 连同其缓冲热力图的最优格 (实盘调仓的进 / 出线); Del = 删选中条目; 失效条目 (因子文件里找不到该规范串等) 红.
//     选中与 Factors 表高光行同步: 点条目 → 表里选中该权重 (本池本层才有), 表里换了高光行 → 条目跟到该权重 (不在组合里 = 不选). 组合选择在内存, 内容即文件.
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
  std::vector<size_t> sizes;           // 与 names 同序: 各组合的条目数
  std::string name;                    // 当前组合; 空 = 无
  std::vector<PortfolioEntry> entries; // 当前组合内容 (= 文件)
  std::vector<PortfolioItem> items;    // 解析结果 (SyncPortfolio 在内容变 / 因子重扫后重解析; 与 entries 同序, 可能落后一帧)
  uint64_t content_gen = 0;            // 换组合 / 改内容 +1
  uint64_t items_gen = 0;              // items 每改一次 +1 (解析 / 建请求时标失效)
  int sel = -1;                        // 小框 2 选中条目
  std::string view_key;                // 上帧 Factors 表高光行 (池|层|行 key): 变了 → sel 跟过去
  int edit = -1;                       // 小框 1 就地编辑的行: −1 = 无, < names.size() = 改该组合的名, = names.size() = 新建
  bool edit_focus = false;             // 编辑框下一帧取焦点
  char name_buf[64] = "";              // 就地编辑的名字
  bool confirm_delete = false;
};

// 条目标签 "中文名 (持有期)"; name_cn 空 (未解析 / 失效) → 文件名主干
std::string EntryLabel(const PortfolioEntry &e, const std::string &name_cn);
// GUI 线程每帧 (Alpha / Market 都调): 首次列组合目录, 选第一个 (载入内容, content_gen +1)
void SyncPortfolioList(PortfolioUIState &ui);
inline constexpr float kPortfolioBoxW[2] = {270.0f, 330.0f}; // 两框宽 (调用方按它右对齐; 框间再隔一个 ItemSpacing)
// Factors 页 1. 区右侧两框. view_row = Factors 表高光行 (nullptr = 无); (pool, lv, hold) = Factors 页当前池 / 层 / Hold;
//   (m, n) = 该行在 Hold 下缓冲热力图的最优格 (m < 0 = 无有效本: 加不了). 返回本帧点选的条目下标 (−1 = 无): 调用方在表里选中它
int RenderPortfolioBoxes(PortfolioUIState &ui, const FactorRow *view_row, const std::string &pool, FactorLevelId lv, HoldId hold, int m, int n);

} // namespace GUI::Engine
