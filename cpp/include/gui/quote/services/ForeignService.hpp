// 外盘的一路 (见 Foreign.hpp; 与 A 股当日一路 QuoteService 对仗): 品种表全部品种的原始 1 分钟根, 近日窗常驻内存 + 盘上缓存, 有变即发布一份 ForeignView.
//   取数 (新浪, 一拍一试, 取不到就是这一拍没有; 缺的由下一拍的 1 分钟 K 补回):
//     快照线程: 每 kTick 一批全部品种 (hq.sinajs.cn) → 快照时刻所在槽 (未定稿的才写): 开取先, 高 / 低取极, 收取后;
//     分钟 K 线程: 起时先 5 分钟 K (外盘期货; 约 4 天) 补近日窗里未定稿的槽 (粗), 之后每 kBarTick 一轮各品种 1 分钟 K (外盘期货 / 国内期货约 1023 根, 全球指数 = 当日分时):
//       回包 [首根, 定稿线] 内各槽定稿 (有根写根, 无根 = 确知无根), 定稿线后的根暂写; 定稿线 = 此刻 − kSettle.
//     开关程序之间的空档: 1 分钟 K 补得到 (外盘期货约 17 小时) 的精确, 5 分钟 K 补得到 (约 4 天) 的粗, 更早的永久缺口.
//   盘上缓存 (同 QuoteService: 定长整份映射 misc::Mapped, 改一处当场写一处 misc::store; 进程被杀 / 崩溃不丢):
//     output/data/foreign/live.bin = 近日窗 (今天及其前 kWindow − 1 个自然日); 起时 / 过零点读回窗内的日, 出窗的日原样转作往日归档 YYYYMMDD.bin, 再重写成本次布局.
//   发布: ForeignView = 近日窗各日 (未变的品种与上一份共享) + 今天之前的根变的次数 (价格库的历史投影随它).
//   线程: 快照 1 + 分钟 K 1, 随对象.
#pragma once

#include "api/sina/client.hpp"
#include "gui/quote/Foreign.hpp"
#include "misc/mapped.hpp"

#include <array>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace GUI::Quote {

class ForeignService {
public:
  static constexpr int kTick = 3;     // 快照间隔 [s]
  static constexpr int kBarTick = 60; // 1 分钟 K 一轮的间隔 [s]
  static constexpr int kSettle = 90;  // 定稿延迟 [s] (同 QuoteService)

  ForeignService(); // 当场读回盘上缓存并发布首份, 再起线程
  ~ForeignService();
  ForeignService(const ForeignService &) = delete;
  ForeignService &operator=(const ForeignService &) = delete;

  std::shared_ptr<const ForeignView> view() const; // 末份 (恒非空)

private:
  using Window = std::array<Strip, kForeigns>; // 窗内一日 [品种]

  void ticker(); // 快照线程
  void barker(); // 分钟 K 线程
  // 以下须持 mu_
  void roll(misc::Ymd today);   // 窗对到今天: 出窗的日转归档, 重写盘上布局 (起时 / 过零点)
  void relayout();              // 本次窗 → 新的盘上件 (写满再换上)
  int index(misc::Ymd d) const; // 窗内第几日; 窗外 → −1
  // 改一槽的唯一入口: f(Strip &, size_t 槽) → 有变; 有变即落盘 + 记脏
  template <class F>
  bool touch(size_t k, Wall w, F &&f);
  void take(const std::vector<sina::Tick> &ts);                                // 快照
  void take_1m(size_t k, const std::vector<sina::FutBar> &bars, Wall settled); // 1 分钟 K (定稿 / 暂写)
  void take_5m(size_t k, const std::vector<sina::FutBar> &bars);               // 5 分钟 K (粗)
  void publish();                                                              // 有脏即发一份

  mutable std::mutex mu_;
  std::condition_variable rest_; // 两线程的节拍间歇: 停
  bool stop_ = false;
  misc::Ymd first_ = 0;                            // 窗首日
  std::vector<Window> win_;                        // [kWindow]
  std::vector<std::array<bool, kForeigns>> dirty_; // [窗内日][品种] 上次发布后变了
  misc::Mapped map_;
  uint64_t past_ = 0;                       // ForeignView::past
  std::shared_ptr<const ForeignView> view_; // mu_

  std::thread ticker_, barker_;
};

} // namespace GUI::Quote
