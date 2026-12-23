#pragma once

#include "lib/base/thread/Progress.hpp"

#include <atomic>
#include <cstdint>

namespace alpha::factors {

// ---- 评估结局 (装载 / 评估 / 全部服务同一个) ----
enum class Rc : uint8_t { Ok,
                          Empty,  // 评估域不成 (所用库未建 / 无共同落盘日 / 整期一块装不下 / 要冲击平面而成本模型未训练), why
                          Broken, // 特征叶值域越界 (全部根), why
                          Cancel,
                          Stale }; // 库判废 (弃平面缓存 + 置 kStaleMsg)
inline constexpr const char *kStaleMsg = "特征库判废 (池轴/字段表与当前不符), 需重算特征";
inline bool aborted(Rc rc) { return rc == Rc::Cancel || rc == Rc::Stale; }

enum class Prio : uint8_t { Batch,
                            Interactive };

class Store;

// 计算请求 (服务 / Lab 各持一份, 不碰 Store): 取消位 + 进度面 + 优先级
struct FactorFlow {
  const std::atomic<bool> &cancel;
  base::Progress &progress;
  Prio prio;
  FactorFlow(const std::atomic<bool> &cancel, base::Progress &progress, Prio prio = Prio::Interactive) : cancel(cancel), progress(progress), prio(prio) {}
};

// 计算句柄 = 独占租约: 按请求的优先级排到计算权才成 (取消即不成); 计算面 S 与请求的取消 / 进度都经它, 计算核一律收它 (持句柄即持计算权)
class Lease {
public:
  Store &S;
  const std::atomic<bool> &cancel;
  base::Progress &progress;

  explicit Lease(const FactorFlow &f);
  ~Lease();
  Lease(const Lease &) = delete;
  Lease &operator=(const Lease &) = delete;
  explicit operator bool() const { return held_; }

private:
  const bool held_;
};

} // namespace alpha::factors
