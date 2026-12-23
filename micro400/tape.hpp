#pragma once
#include <array>
#include <cassert>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <type_traits>

namespace fs = std::filesystem;
constexpr int N = 400, M = 236;
constexpr int clock_min(int m) { return m < 120 ? 571 + m : 781 + m - 120; }
constexpr int hhmm(int m) { return clock_min(m) / 60 * 100 + clock_min(m) % 60; }

struct Minute {
  float mark, spread, bid, ask, bid1, ask1, buy, sell, addB, addA, pullB, pullA, last;
  uint32_t bidQty, askQty;
  bool quoted() const { return spread > 0; }
};

struct Stock {
  uint32_t id;
  float pre, shares, auction;
  std::array<Minute, M> bars;
};
struct Stamp {
  int date, prev;
  int64_t orders, daily;
  uint64_t axis;
  bool operator==(const Stamp &) const = default;
};
struct Tape {
  Stamp stamp;
  std::array<Stock, N> stocks;
};
static_assert(std::is_trivially_copyable_v<Tape>);

inline fs::path cache(int date) { return fs::path("cache") / (std::to_string(date) + ".bin"); }
inline void read_at(std::ifstream &in, int64_t offset, void *dst, size_t bytes) {
  in.seekg(offset);
  in.read(static_cast<char *>(dst), bytes);
  assert(in.good());
}
