// 组合的编辑态 (Alpha → Factors 的两个组合小框 / Market Lines 页 / Live Board 同读一份, 由 AlphaHub 持有): 组合目录 · 当前组合 (内容即文件) · 解析结果 · 两框的就地编辑
#pragma once

#include "alpha/engine/portfolios/model/Portfolio.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace alpha::app {

struct PortfolioBrief { // 组合小表的一行
  std::string name;     // 组合名 (主干)
  std::vector<portfolios::PortfolioEntry> entries;
  std::vector<std::string> pools; // 条目的池名 (去重, 首现序)
  size_t n = 0;                   // 条目数
  double cap = 0;                 // 总容量 = 各条目容量之和 (只, 不去重; sync_portfolio 按因子文件算, 没统计的条目不计)
  size_t lack = 0;                // 没统计的条目数
};
struct PortfolioState {
  bool listed = false;                             // 列过组合目录
  std::vector<PortfolioBrief> list;                // 目录下的组合 (名序)
  uint64_t list_gen = 0;                           // 目录或任一组合内容变 +1 (sync_portfolio 据此重算总容量)
  std::string name;                                // 当前组合; 空 = 无
  std::vector<portfolios::PortfolioEntry> entries; // 当前组合内容 (= 文件)
  std::vector<portfolios::PortfolioItem> items;    // 解析结果 (sync_portfolio 在内容变 / 因子重扫后重解析; 与 entries 同序, 可能落后一帧)
  uint64_t content_gen = 0;                        // 换组合 / 改内容 +1
  uint64_t items_gen = 0;                          // items 每改一次 +1 (解析 / 建请求时标失效)
  int sel = -1;                                    // 小框 2 选中条目
  std::string view_key;                            // 上帧 Factors 表高光行 (池|层|行 key): 变了 → sel 跟过去
  int edit = -1;                                   // 小框 1 就地编辑的行: −1 = 无, < list.size() = 改该组合的名, = list.size() = 新建
  bool edit_focus = false;                         // 编辑框下一帧取焦点
  char name_buf[64] = "";                          // 就地编辑的名字
  std::string del_name;                            // 待确认删除的组合 (右键 删除 → 表头确认); 空 = 无
};

// 条目的因子名: 中文名; 空 (未解析 / 失效) → 文件名主干
std::string entry_name(const portfolios::PortfolioEntry &e, const std::string &name_cn);
// 条目标签 "中文名 (持有期)"
std::string entry_label(const portfolios::PortfolioEntry &e, const std::string &name_cn);
// 条目的池名: 去重 (首现序)
std::vector<std::string> entry_pools(const std::vector<portfolios::PortfolioEntry> &es);
// 第 i 条的解析结果 (items 落后于 entries → nullptr)
const portfolios::PortfolioItem *item_of(const PortfolioState &ui, size_t i);
// 组合名在列表中的下标 (−1 = 无)
int find_portfolio(const PortfolioState &ui, const std::string &name);
// GUI 线程每帧 (Alpha / Market 都调): 首次列组合目录, 选第一个 (载入内容, content_gen +1)
void sync_portfolio_list(PortfolioState &ui);
// 重列目录, 选 want (不在 → 第一个 / 无) 并载入 ⇄ 载入当前组合 ⇄ 写回当前组合 (列表行 / 内容代随之)
void relist_portfolios(PortfolioState &ui, const std::string &want);
void load_cur(PortfolioState &ui);
void save_cur(PortfolioState &ui);

} // namespace alpha::app
