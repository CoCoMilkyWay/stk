#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace base {

// PrefixPub — 单调前缀发布字 (流式 K 线): 数组按满容量预留后只 push_back → data() 稳定,
// worker 写完一批 release pub (store), GUI acquire 读 pub (prefix) 只画前缀. 换代: 先零计数再置 gen (GUI 见到新 gen 时旧计数必已归零)
struct PrefixPub {
  // pub word: [gen:16][days:16][pts:32]
  static constexpr uint64_t pack(uint64_t gen, size_t days, size_t pts) {
    return ((gen & 0xFFFF) << 48) | (static_cast<uint64_t>(days & 0xFFFF) << 32) | static_cast<uint64_t>(pts & 0xFFFFFFFF);
  }
  void store(uint64_t gen, size_t days, size_t pts) { pub.store(pack(gen, days, pts), std::memory_order_release); }

  // GUI: 已发布前缀 (发布代 ≠ 请求代 → 未就绪, 计数归零: 数组正在重建)
  struct Prefix {
    bool ready = false;
    size_t days = 0, pts = 0;
  };
  Prefix prefix(uint64_t gen) const {
    const uint64_t w = pub.load(std::memory_order_acquire);
    if ((w >> 48) != (gen & 0xFFFF))
      return {};
    return {true, static_cast<size_t>((w >> 32) & 0xFFFF), static_cast<size_t>(w & 0xFFFFFFFF)};
  }

  std::atomic<uint64_t> pub{0};
};

} // namespace base
