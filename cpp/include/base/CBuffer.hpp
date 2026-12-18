#pragma once

// =============================================================================
// CBuffer<T, N> — 定长环形缓冲 (逻辑下标 0 = front): 两端进 + 中间插删, 满则挤掉另一端
// =============================================================================
//   push_back 满 → 挤掉 front (滑窗: 特征节点的回看窗, back() = 最新) ⇄ push_front 满 → 挤掉 back
//   insert(i) 满 → 先丢 back 再插 (订单簿 N 档深度: 挤出档外的一端) ⇄ erase(i) = 后段左移补位
//   成员只有 数组 + 头 + 长: 平凡可拷贝, 快照原样字节 (base/Snap.hpp)
// =============================================================================

#include <array>
#include <cassert>
#include <cstddef>

namespace base {

template <class T, size_t N>
class CBuffer {
  static_assert(N > 0);

public:
  size_t size() const { return size_; }
  void clear() { head_ = size_ = 0; }

  T &operator[](size_t i) { return data_[at(i)]; }
  const T &operator[](size_t i) const { return data_[at(i)]; }
  T &front() { return data_[head_]; }
  const T &front() const { return data_[head_]; }
  T &back() { return data_[at(size_ - 1)]; }
  const T &back() const { return data_[at(size_ - 1)]; }

  void push_back(const T &v) {
    if (size_ < N) {
      data_[at(size_++)] = v;
    } else {
      data_[head_] = v;
      head_ = head_ == N - 1 ? 0 : head_ + 1;
    }
  }
  void push_front(const T &v) {
    head_ = head_ == 0 ? N - 1 : head_ - 1;
    data_[head_] = v;
    size_ += size_ < N;
  }
  void insert(size_t i, const T &v) {
    assert(i <= size_);
    size_ -= size_ == N;
    for (size_t k = size_++; k > i; --k)
      (*this)[k] = (*this)[k - 1];
    (*this)[i] = v;
  }
  void erase(size_t i) {
    assert(i < size_);
    for (--size_; i < size_; ++i)
      (*this)[i] = (*this)[i + 1];
  }

private:
  std::array<T, N> data_;
  size_t head_ = 0, size_ = 0;

  size_t at(size_t i) const {
    const size_t p = head_ + i;
    return p >= N ? p - N : p;
  }
};

} // namespace base
