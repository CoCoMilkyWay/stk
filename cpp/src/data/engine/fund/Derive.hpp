// 基本面的派生口径 (日频面板 features/engine/fund/Panel ⇄ 资产元数据 data/engine/asset/Info 同一式): 申万一级行业表 + 行业进入判据 · 股息 TTM
#pragma once

#include "lib/base/time/Date.hpp"

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <string_view>

namespace data::fund {

// ============================================================================
// SW2021 一级行业 (下标即落盘 ID, 顺序不得改动)
//   落盘列 ind_l1 的取值域: 0 = 未知, 1..31; GUI 行业筛选按此显示中文名
// ============================================================================
inline constexpr std::string_view kSw2021L1Names[] = {
    "未知", "交通运输", "传媒", "公用事业", "农林牧渔", "医药生物", "商贸零售",
    "国防军工", "基础化工", "家用电器", "建筑材料", "建筑装饰", "房地产",
    "有色金属", "机械设备", "汽车", "煤炭", "环保", "电力设备", "电子",
    "石油石化", "社会服务", "纺织服饰", "综合", "美容护理", "计算机",
    "轻工制造", "通信", "钢铁", "银行", "非银金融", "食品饮料"};
inline constexpr std::size_t kSw2021L1Count = std::size(kSw2021L1Names);

inline std::uint8_t sw2021_l1_name_to_id(std::string_view name) {
  for (std::uint8_t i = 1; i < kSw2021L1Count; ++i)
    if (kSw2021L1Names[i] == name)
      return i;
  return 0;
}
// 申万源行口径 (Panel 行业链 ⇄ asset::Info 行业变更事件同一判据): 成分表取 sw2021 的行; 变更表取 sw2021 一级的进入行 (change_flag = 1)
inline constexpr std::string_view kSw2021 = "sw2021";
inline bool sw2021_l1_enter(std::string_view industry, int level, int change_flag) { return industry == kSw2021 && level == 1 && change_flag == 1; }

// 股息 TTM (dy_ttm 与 asset::Info 股息 1 年同一式): 分红按报告期归会计年度当作年内累计的流量, 同利润表 TTM 的写法
//   = 本年度 (锚 y0 + 1) 截至 q 的已公告 + 上年度 (锚 y0) 全年 − 上年度截至 q; q = 本年度已公告分红的最晚报告期 (月日; 无 → 只剩上年度全年).
//   上年度截至 q 无分红 (首年加发中期 / 中期换了报告期) → 无从对冲 → 只用上年度全年: 年末分红的报告期是 1231 但分的是全年, 直接相加会叠两年.
//   y0 = 最新已披露年报的会计年度 (0 = 无 → 0); each(f) 对每笔已公告分红调 f(报告期, 金额), 须可调两遍
template <class Each>
double div_ttm(int y0, const Each &each) {
  double fy = 0.0, ytd1 = 0.0, ytd0 = 0.0;
  int q = 0;
  each([&](base::Ymd rd, double x) {
    if (base::year_of(rd) == y0)
      fy += x;
    else if (base::year_of(rd) == y0 + 1)
      ytd1 += x, q = rd % 10000 > q ? rd % 10000 : q;
  });
  each([&](base::Ymd rd, double x) {
    if (base::year_of(rd) == y0 && rd % 10000 <= q)
      ytd0 += x;
  });
  return ytd0 > 0.0 ? fy + ytd1 - ytd0 : fy;
}

} // namespace data::fund
