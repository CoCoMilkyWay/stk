#pragma once

#include "lib/base/os/HostDev.hpp"
#include "lib/rule/Side.hpp"
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <vector>

namespace factor::stat {

// ---- 输入: 一个持有期的标签 = [T][A] 平面的指针 (宿主或设备, 由后端定); 建仓可成交码 eo 各持有期共用, 在 Labels ----
struct Label {
  const uint16_t *lv = nullptr;       // 做多收益 fp16 位 (毛, 顺延)
  const uint16_t *nv = nullptr;       // 名义收益 fp16 位 (只偏移型; 锚点型空)
  const uint8_t *m = nullptr;         // 有效位
  const uint16_t *ry = nullptr;       // 做多收益逐行 r16 (后端 prep_label 填; 与因子无关, 常驻期一次)
  const float *mk = nullptr;          // [T] 池基准 (逐行, 不随格偏; 装载时一次)
  const float *cap = nullptr;         // [T] 满仓只数 (逐行, 不随格偏; 与 mk 同时算)
  HOST_DEV Label at(size_t i) const { // 格平面偏到第 i 格 (行首 = t·A); mk / cap 按行取, 不偏
    return {lv + i, nv ? nv + i : nullptr, m + i, ry ? ry + i : nullptr, mk, cap};
  }
};
// 账只需逐格标签; 截面统计另有逐行池属性 mk / cap (Book.hpp pool_mean)。
struct LabelData {
  std::vector<uint16_t> lv, nv;
  std::vector<uint8_t> m;
  Label at(size_t i) const { return {lv.data() + i, nv.empty() ? nullptr : nv.data() + i, m.data() + i}; }
};
struct LabelPlanes : LabelData {
  std::vector<float> mk, cap;
  void assign(size_t T, size_t A, bool nom) {
    lv.assign(T * A, 0), m.assign(T * A, 0), mk.assign(T, 0.f), cap.assign(T, 0.f);
    nom ? nv.assign(T * A, 0) : nv.clear();
  }
  size_t A() const { return lv.size() / mk.size(); }
};
// 平面 p 自第 t0 行起的契约视图 (ry 是与 p 同形的整平面, 同偏; 空 = 未预处理)
inline Label label_of(const LabelPlanes &p, const uint16_t *ry = nullptr, size_t t0 = 0) {
  const size_t o = t0 * p.A();
  Label l = p.at(o);
  l.ry = ry ? ry + o : nullptr;
  l.mk = p.mk.data() + t0, l.cap = p.cap.data() + t0;
  return l;
}

namespace cpu {
inline float h2f(uint16_t b) {
  _Float16 h;
  std::memcpy(&h, &b, sizeof(h));
  return static_cast<float>(h);
}
struct H2F {
  float operator()(uint16_t b) const { return h2f(b); }
};
} // namespace cpu

// 块内的冲击平面: p = [金额段][侧][n] (n = 块格数 T·A; 成本模型, fp16 位; 输入不可用 = +inf → 封顶); 空 = 不付冲击. 封顶 top
struct Impact {
  const uint16_t *p = nullptr;
  size_t n = 0;
  float top = 0.f;
  Impact at(size_t i) const { return {p ? p + i : nullptr, n, top}; }
  double of(int k, int s, uint32_t a) const {
    return std::min(static_cast<double>(cpu::h2f(p[(static_cast<size_t>(k) * rule::kSideCount + static_cast<size_t>(s)) * n + a])), static_cast<double>(top));
  }
};

} // namespace factor::stat
