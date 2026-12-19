#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace base {

// 定长位图 (64 位字): set / clear / test O(1), find_next / find_prev 逐字 ctz / clz 扫 (比 std::bitset 扫得快); 订单簿的可见价位用

template <size_t N>
class Bitmap {
public:
  static constexpr size_t kSize = N;
  static constexpr size_t kNumWords = (N + 63) / 64;

  Bitmap() : words_(kNumWords, 0) {}

  // 置位
  inline void set(size_t idx) {
    assert(idx < kSize);
    words_[idx / 64] |= (1ULL << (idx % 64));
  }

  // 清位
  inline void clear(size_t idx) {
    assert(idx < kSize);
    words_[idx / 64] &= ~(1ULL << (idx % 64));
  }

  // 查位
  inline bool test(size_t idx) const {
    assert(idx < kSize);
    return (words_[idx / 64] >> (idx % 64)) & 1;
  }

  // 全清
  inline void reset() {
    std::fill(words_.begin(), words_.end(), 0);
  }

  // idx 之后 (不含) 的下一个置位
  // 没有 → kSize
  size_t find_next(size_t idx) const {
    size_t start_bit = idx + 1;
    if (start_bit >= kSize)
      return kSize;

    size_t start_word = start_bit / 64;
    size_t bit_offset = start_bit % 64;

    // 首字: 屏蔽起点之前的位
    uint64_t word = words_[start_word];
    word &= (~0ULL << bit_offset); // 清起点之前的位

    if (word != 0) {
      size_t bit_idx = __builtin_ctzll(word); // 最低置位
      size_t result = start_word * 64 + bit_idx;
      if (result < kSize)
        return result;
    }

    // 扫其余各字
    for (size_t word_idx = start_word + 1; word_idx < kNumWords; ++word_idx) {
      word = words_[word_idx];
      if (word != 0) {
        size_t bit_idx = __builtin_ctzll(word);
        size_t result = word_idx * 64 + bit_idx;
        if (result < kSize)
          return result;
      }
    }

    return kSize; // 没有
  }

  // idx 之前 (不含) 的上一个置位
  // 没有 → kSize
  size_t find_prev(size_t idx) const {
    if (idx == 0)
      return kSize;

    size_t start_bit = idx - 1;
    size_t start_word = start_bit / 64;
    size_t bit_offset = start_bit % 64;

    // 首字: 屏蔽起点之后的位
    uint64_t word = words_[start_word];
    word &= ((1ULL << (bit_offset + 1)) - 1); // 清起点之后的位

    if (word != 0) {
      size_t bit_idx = 63 - __builtin_clzll(word); // 最高置位
      return start_word * 64 + bit_idx;
    }

    // 倒扫其余各字
    for (size_t word_idx = start_word; word_idx > 0; --word_idx) {
      word = words_[word_idx - 1];
      if (word != 0) {
        size_t bit_idx = 63 - __builtin_clzll(word);
        return (word_idx - 1) * 64 + bit_idx;
      }
    }

    return kSize; // 没有
  }

  // 收集全部置位 (建缓存用)
  template <typename Func>
  void for_each_set(Func &&callback) const {
    for (size_t word_idx = 0; word_idx < kNumWords; ++word_idx) {
      uint64_t word = words_[word_idx];
      if (word == 0)
        continue; // 空字跳过

      // 扫本字各位
      size_t base_idx = word_idx * 64;
      while (word) {
        size_t bit_idx = __builtin_ctzll(word); // 最低置位
        size_t idx = base_idx + bit_idx;
        if (idx < kSize) {
          callback(idx);
        }
        word &= (word - 1); // 清最低置位
      }
    }
  }

private:
  std::vector<uint64_t> words_;
};

} // namespace base
