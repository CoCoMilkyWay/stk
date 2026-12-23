#pragma once
#include "data/tape.hpp"
#include "features/store/SparseCodec.hpp"
#include <algorithm>
#include <bit>
#include <iomanip>
#include <sstream>
#include <unordered_map>
#include <vector>

struct Schema {
  std::vector<int> days;
  std::vector<std::string> codes, cols;
  std::vector<uint32_t> ids;
  uint64_t axis, fingerprint;

  static std::string text(const fs::path &path) {
    std::ifstream in(path);
    assert(in.good());
    return {std::istreambuf_iterator<char>(in), {}};
  }
  static std::string field(const std::string &s, const std::string &key) {
    auto i = s.find("\"" + key + "\"");
    assert(i != s.npos);
    auto p = s.find(':', i);
    assert(p != s.npos);
    return s.substr(p + 1);
  }
  template <class T> static std::vector<T> array(const std::string &s, const std::string &key) {
    std::istringstream in(field(s, key));
    char c;
    in >> c;
    assert(c == '[');
    std::vector<T> out;
    do {
      T v;
      if constexpr (std::is_same_v<T, std::string>)
        in >> std::quoted(v);
      else
        in >> v;
      in >> c;
      assert(in.good() && (c == ',' || c == ']'));
      out.push_back(v);
    } while (c == ',');
    return out;
  }
  static uint64_t chain(const std::vector<std::string> &codes) {
    uint64_t h = 1469598103934665603ULL;
    for (auto &code : codes)
      for (size_t i = 0; i <= code.size(); ++i)
        h = (h ^ code[i]) * 0x100000001b3ULL;
    return h;
  }
  Schema(const fs::path &bar, const fs::path &axis_file) {
    auto lib = text(bar / "lib.json"), registry = text(axis_file);
    auto daily = field(lib, "L_1day");
    days = array<int>(lib, "dates");
    codes = array<std::string>(lib, "codes");
    cols = array<std::string>(daily, "cols");
    axis = chain(codes);
    fingerprint = std::stoull(field(daily, "fingerprint"));
    auto assets = array<std::string>(registry, "assets");
    assert(chain(assets) == std::stoull(field(registry, "hash")));
    std::unordered_map<std::string, uint32_t> map;
    for (size_t i = 0; i < assets.size(); ++i)
      map.emplace(assets[i], i);
    for (auto &code : codes)
      ids.push_back(map.at(code));
    assert(std::ranges::is_sorted(ids) && std::ranges::is_sorted(days));
  }
};

struct Daily {
  struct Header {
    uint64_t magic, rows, cols, width, axis, fingerprint;
  } h;
  struct Span {
    uint64_t offset;
    uint32_t bytes, delta;
  };
  const Schema &schema;
  std::ifstream file;
  std::vector<Span> dir;
  std::vector<uint16_t> raw;
  std::vector<uint64_t> buf;
  Daily(const Schema &s, const fs::path &path) : schema(s), file(path, std::ios::binary) {
    read_at(file, 0, &h, sizeof h);
    assert(h.magic == 0x325941445446 && h.rows == 2 && h.cols == schema.cols.size());
    assert(h.width == schema.codes.size() && h.axis == schema.axis && h.fingerprint == schema.fingerprint);
    dir.resize(h.cols);
    read_at(file, sizeof h, dir.data(), h.cols * sizeof(Span));
    raw.resize(h.width * h.rows);
    buf.resize((features::store::SparseCodec::bound(raw.size()) + 7) / 8);
  }
  std::vector<float> operator()(const char *name) {
    auto it = std::ranges::find(schema.cols, name);
    assert(it != schema.cols.end());
    auto s = dir[it - schema.cols.begin()];
    assert(s.bytes <= buf.size() * 8);
    read_at(file, s.offset, buf.data(), s.bytes);
    features::store::SparseCodec::decode(buf.data(), s.bytes, raw.data(), h.rows, h.width, s.delta);
    std::vector<float> out(h.width);
    for (size_t i = 0; i < h.width; ++i)
      out[i] = std::bit_cast<_Float16>(raw[i]);
    return out;
  }
};
