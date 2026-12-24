#pragma once

#include "lib/disk/Snap.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace disk {

inline constexpr size_t kStripe = 64;

// 前 sealed 块, 其后单日。封块只收已定稿的日。
template <class F>
void stripes(size_t days, size_t sealed, F &&f) {
  assert(sealed <= days / kStripe);
  for (size_t i = 0; i < sealed; ++i)
    f(i * kStripe, kStripe);
  for (size_t i = sealed * kStripe; i < days; ++i)
    f(i, size_t{1});
}

inline Key numbered(Key key, uint64_t id) {
  key.name = std::to_string(id);
  return key;
}

struct Rekey {
  std::vector<uint32_t> from, fresh; // 新号 → 旧号; 另列要算的新号 (升序)
  Rekey(std::span<const uint64_t> old, std::span<const uint64_t> now) {
    std::map<uint64_t, uint32_t> at;
    for (uint32_t i = 0; i < old.size(); ++i)
      at.emplace(old[i], i);
    assert(at.size() == old.size());
    for (uint32_t i = 0; i < now.size(); ++i) {
      const auto it = at.find(now[i]);
      from.push_back(it == at.end() ? UINT32_MAX : it->second);
      if (it == at.end())
        fresh.push_back(i);
    }
  }
};

// 一次换表一包, 各时间段顺序写。行表按段首日寻址; 0 号件是原段, 未列的段按本表直读。
struct Layers {
  struct Source {
    uint32_t file, row;
  };
  struct Piece {
    uint32_t file;
    size_t start, bytes;
  };
  struct Page {
    std::vector<Source> rows;
    std::vector<Piece> pieces;
    Source at(uint32_t key) const { return rows.empty() ? Source{0, key} : rows[key]; }
  };
  std::map<size_t, Page> pages;
  template <class Ar>
  void snap(Ar &ar) {
    size_t count = pages.size();
    ar(count);
    const auto page = [&](Page &p) {
      base::snap::items(ar, p.rows);
      base::snap::items(ar, p.pieces);
    };
    if constexpr (Ar::kLoad) {
      pages.clear();
      while (count--) {
        size_t day;
        ar(day);
        page(pages[day]);
      }
    } else
      for (auto &[day, p] : pages)
        ar(day), page(p);
  }
  std::set<uint32_t> files() const {
    std::set<uint32_t> ids;
    for (const auto &[day, p] : pages)
      for (const Piece &s : p.pieces)
        ids.insert(s.file);
    return ids;
  }
  void prune(Node node, const Key &key) const {
    std::set<std::string> live;
    for (uint32_t id : files())
      live.insert(std::to_string(id));
    for (const Key &k : list(node, key))
      if (!live.contains(k.name))
        remove(node, k);
  }
  // 每包只映射一次; 各段的视图共持映射, 换件不动已发布的读者。
  template <class F>
  bool open(Node node, const Key &key, [[maybe_unused]] size_t rows, F &&bind) const {
    struct Map {
      size_t bytes;
      std::shared_ptr<const std::byte> data;
    };
    std::map<uint32_t, Map> maps;
    for (const uint32_t id : files()) {
      base::snap::FileLoad ar(path(node, numbered(key, id)));
      if (!ar.ok() || !ar.left()) {
        if (ar.there())
          bad(node, numbered(key, id), "覆盖包不完整");
        return false;
      }
      maps.emplace(id, Map{ar.left(), ar.view<std::byte>(ar.left())});
    }
    for (const auto &[day, p] : pages) {
      assert(p.rows.size() == rows);
      for (const Piece &s : p.pieces) {
        const Map &m = maps.at(s.file);
        assert(s.start <= m.bytes && s.bytes <= m.bytes - s.start);
        bind(day, s.file, std::shared_ptr<const std::byte>(m.data, m.data.get() + s.start), s.bytes);
      }
    }
    return true;
  }
};

// 先写新包与新行表, 调用方提交头后再清无引用包。凑满 16 包只归并仍活着的覆盖行, 不搬原段。
class Patch {
public:
  Patch(const Layers &old, const Rekey &keys, Node node, const Key &key) : old_(old), keys_(keys) {
    if (!keys.fresh.empty()) {
      const auto used = old.files();
      compact_ = used.size() >= 16;
      while (used.contains(id_))
        ++id_;
      out_ = base::TmpFile(path(node, numbered(key, id_)));
    }
  }
  template <class F>
  void add(size_t day, F &&write) {
    const auto it = old_.pages.find(day);
    const Layers::Page &src = it == old_.pages.end() ? empty_ : it->second;
    auto &dst = next_.pages[day];
    std::vector<uint32_t> put;
    for (uint32_t k = 0; k < keys_.from.size(); ++k) {
      const uint32_t r = keys_.from[k];
      Layers::Source x = r == UINT32_MAX ? Layers::Source{} : src.at(r);
      if (r == UINT32_MAX || (compact_ && x.file)) {
        x = {id_, static_cast<uint32_t>(put.size())};
        put.push_back(k);
      }
      dst.rows.push_back(x);
    }
    for (const auto &s : src.pieces)
      if (std::ranges::any_of(dst.rows, [&](auto x) { return x.file == s.file; }))
        dst.pieces.push_back(s);
    if (!put.empty()) {
      const size_t start = out_.size();
      write(out_, std::span<const uint32_t>(put));
      dst.pieces.push_back({id_, start, out_.size() - start});
    }
  }
  Layers finish() {
    if (out_ && out_.size()) {
      out_.put(base::snap::Tail{.bytes = out_.size()});
      out_.done();
    }
    return std::move(next_);
  }

private:
  const Layers &old_;
  const Rekey &keys_;
  Layers::Page empty_;
  Layers next_;
  uint32_t id_ = 1;
  bool compact_ = false;
  base::TmpFile out_;
};

} // namespace disk
