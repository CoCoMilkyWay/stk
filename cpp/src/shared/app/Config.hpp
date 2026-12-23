#pragma once
#include "data/engine/fund/Spec.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/rule/Fee.hpp"

#include <array>
#include <chrono>
#include <filesystem>
#include <string>

namespace state {

struct Config {

  // 回测日历起点 (settings.json 里存 "YYYY-MM-DD"); 末日由数据定 (Asset::Backtest = 末个 L2 日, Lob 库 = 末个已编码日)
  base::Ymd start_date = 20250101;

  // L2 原始归档 (仓库外, 本机路径); 仓库内 output/ 的路径一律出自 lib/disk/Disk.hpp
  std::string archive_dir = "/mnt/dev/sde/A_stock/L2";

  // L2 Raw Data
  std::string csv_market_data = "行情.csv";
  std::string csv_market_trade = "逐笔成交.csv";
  std::string csv_market_order = "逐笔委托.csv";

  // 联网同步开关 [道] (fund::kLaneDefs; 各道独立, 全关 = 只本地构建 asset::Info, 零网络): 本地 parquet 照常消费
  std::array<bool, data::fund::kLanes> sync = [] {
    std::array<bool, data::fund::kLanes> on;
    on.fill(true);
    return on;
  }();

  // 提取代理 (快代理, market/engine/quote/route/IpPool.hpp): 开 = 直连判坏后提 IP (耗余量); 关 = 不碰快代理 API, 只直连 (盘上未到期的 IP 照用)
  bool proxy = false;

  // 交易费率 (lib/rule/Fee.hpp; 全仓唯一一份: 因子换手成本 / 组合净线 / CTA / 实盘调仓试算 / 账户日内回推同用):
  //   佣金双边 + 过户费双边 + 印花税卖出单边 (标签是毛收益不含费)
  rule::Fee fee;
  // 成本口径 (lib/rule/Fee.hpp CostSpec): 金额段 amt (每笔吃单金额; 冲击 = 成本模型 alpha/engine/cost/Model.hpp 在价点的两侧冲击) +
  //   冲击封顶 top (深度吃穿 / 涨跌停成交的格冲击可到百分之几, 原值进均值把净线整体砸穿; 封顶后那些格最多扣这么多; 两侧同封; 卖不出的量付它, 默认 1%)
  rule::CostSpec cost;

  // 落盘: 件 output/config/settings/settings.json; dirty = 内存改了未落盘
  std::string filepath;
  bool dirty = false;
  std::chrono::steady_clock::time_point last_modified;
  std::filesystem::file_time_type last_file_time;

  // 读盘 (无件 / 读不回 → 按默认值生成)
  void init();

  // 内存改了 (静置 200ms 后落盘)
  void mark_dirty();

  // 每帧: 盘上被外部改了 → 读回; 内存改了且已静置 → 落盘. 返回 = 落了盘 (改动随进程内重启生效)
  bool auto_sync();

private:
  // 按字段读回 (缺 / 型不对 / 值域不合 → 默认值)
  bool load();

  void save();
};

} // namespace state
