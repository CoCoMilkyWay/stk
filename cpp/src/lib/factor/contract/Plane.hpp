#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace factor {

// ---- 调用形状 (文件头【调用形状】; 指针是宿主还是设备地址由后端定) ----
struct In {
  const float *v = nullptr;
  const uint8_t *m = nullptr;
};
struct Out {
  float *v = nullptr;
  uint8_t *m = nullptr;
};

// 宿主 SoA 平面 [T][A] (值 + 有效位, 拥有; In / Out 是它的视图): 对拍造数 / CPU evaluator 槽池 / 引擎宿主平面同一型
struct HostPlane {
  std::vector<float> v;
  std::vector<uint8_t> m;
  void resize(size_t n) { v.assign(n, 0.f), m.assign(n, 1); }
  // 只保证尺寸, 不清 (输出缓冲跨算子复用: 契约是后端写满每格, 清零 + 首次触页不该混进算子计时)
  void ensure(size_t n) {
    if (v.size() != n)
      resize(n);
  }
};
// 每线程暂存 (算子 scratch 声明的字节数, Bump 在其上切): 只增不缩, 返回 64B 对齐首址 (Bump 的对齐以它为基)
struct Arena {
  std::vector<char> buf;
  void *get(size_t n) {
    if (buf.size() < n + 64)
      buf.resize(n + 64);
    const uintptr_t p = reinterpret_cast<uintptr_t>(buf.data());
    return reinterpret_cast<void *>((p + 63) & ~static_cast<uintptr_t>(63));
  }
};

} // namespace factor
