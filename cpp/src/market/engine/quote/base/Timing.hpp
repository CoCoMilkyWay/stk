#pragma once

namespace market::quote::timing {

// 路由与状态展示使用同一套间隔 (秒)。
inline constexpr int kStall = 15; // 快照距今超过轮询间隔再加此值判停滞
inline constexpr int kAgain = 1;  // 单批快照失败后的重试间隔
inline constexpr int kStockTick = 3, kStockIdle = 30;
inline constexpr int kStockPoll = 5; // 分钟 K 补缺扫描
inline constexpr int kForeignTick = 3;
inline constexpr int kForeignPoll = 5, kForeignRetry = 60;
inline constexpr int kIpWindow = 5;  // 连续网络失败判坏
inline constexpr int kIpMargin = 10; // 到期前弃用的最大余量

} // namespace market::quote::timing
