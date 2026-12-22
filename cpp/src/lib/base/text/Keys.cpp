#include "lib/base/text/Keys.hpp"

#include <cassert>
#include <deque>
#include <iterator>
#include <map>
#include <string_view>

namespace base::keys {

Rules::Rules(std::span<const Rule> rules) : rules_(rules.begin(), rules.end()) {
  // 词表 (去重) + 各词所在的备选
  std::map<std::string_view, uint32_t> words;
  std::vector<std::vector<uint32_t>> from;
  for (size_t r = 0; r < rules_.size(); ++r)
    for (const bool none : {false, true})
      each(none ? rules_[r].none : rules_[r].any, [&](std::string_view alt) {
        const uint32_t a = static_cast<uint32_t>(ar_.size());
        ar_.push_back(static_cast<uint32_t>(r * 2 + none));
        std::vector<std::string_view> seen;
        each(alt, [&](std::string_view k) {
          assert(!k.empty() && "keys: 关键词为空 (多了 '|' 或 '&')");
          assert(std::ranges::find(seen, k) == seen.end() && "keys: 同一备选里词重复");
          seen.push_back(k);
          const auto [it, fresh] = words.try_emplace(k, static_cast<uint32_t>(from.size()));
          if (fresh)
            from.emplace_back();
          from[it->second].push_back(a);
          return false; }, '&');
        assert(seen.size() <= UINT8_MAX);
        an_.push_back(static_cast<uint8_t>(seen.size()));
        return false;
      });
  ro_.assign(1, 0);
  for (const std::vector<uint32_t> &f : from) {
    ra_.insert(ra_.end(), f.begin(), f.end());
    ro_.push_back(static_cast<uint32_t>(ra_.size()));
  }

  // 字典树
  std::vector<std::map<uint8_t, uint32_t>> kids(1);
  std::vector<std::vector<uint32_t>> out(1);
  for (const auto &[k, w] : words) {
    uint32_t n = 0;
    for (const char ch : k) {
      const uint8_t c = static_cast<uint8_t>(ch);
      const auto it = kids[n].find(c);
      if (it != kids[n].end())
        n = it->second;
      else {
        const uint32_t m = static_cast<uint32_t>(kids.size());
        kids[n].emplace(c, m);
        kids.emplace_back(), out.emplace_back();
        n = m;
      }
    }
    out[n].push_back(w);
  }
  const size_t N = kids.size();
  eo_.assign(1, 0);
  for (size_t n = 0; n < N; ++n) {
    for (const auto &[c, m] : kids[n])
      eb_.push_back(c), en_.push_back(m);
    eo_.push_back(static_cast<uint32_t>(en_.size()));
  }
  for (const auto &[c, m] : kids[0])
    root_[c] = m;

  // 失配 (按层 BFS: 失配点恒浅一层以上, 其输出已并好)
  fail_.assign(N, 0);
  std::deque<uint32_t> q;
  for (const auto &[c, m] : kids[0])
    q.push_back(m);
  while (!q.empty()) {
    const uint32_t n = q.front();
    q.pop_front();
    out[n].insert(out[n].end(), out[fail_[n]].begin(), out[fail_[n]].end());
    for (const auto &[c, m] : kids[n]) {
      fail_[m] = step(fail_[n], c);
      q.push_back(m);
    }
  }
  oo_.assign(1, 0);
  for (const std::vector<uint32_t> &o : out) {
    ow_.insert(ow_.end(), o.begin(), o.end());
    oo_.push_back(static_cast<uint32_t>(ow_.size()));
  }
}

uint32_t Rules::step(uint32_t n, uint8_t c) const {
  while (n) {
    const auto b = eb_.begin() + eo_[n], e = eb_.begin() + eo_[n + 1];
    const auto it = std::lower_bound(b, e, c);
    if (it != e && *it == c)
      return en_[static_cast<size_t>(it - eb_.begin())];
    n = fail_[n];
  }
  return root_[c];
}

void Rules::match(std::string_view s, std::vector<uint32_t> &hit, std::vector<uint32_t> *blocked) const {
  thread_local std::vector<uint32_t> words, alts, any, none;
  thread_local std::vector<uint8_t> got;
  words.clear(), alts.clear(), any.clear(), none.clear();
  got.resize(ar_.size());
  uint32_t n = 0;
  for (const char ch : s) {
    n = step(n, static_cast<uint8_t>(ch));
    words.insert(words.end(), ow_.begin() + oo_[n], ow_.begin() + oo_[n + 1]);
  }
  std::ranges::sort(words);
  words.erase(std::unique(words.begin(), words.end()), words.end());
  // 备选: 含的不同词数 = 其词数 即含
  for (const uint32_t w : words)
    for (uint32_t i = ro_[w]; i < ro_[w + 1]; ++i)
      if (const uint32_t a = ra_[i]; got[a]++ == 0)
        alts.push_back(a);
  for (const uint32_t a : alts) {
    if (got[a] == an_[a])
      (ar_[a] & 1 ? none : any).push_back(ar_[a] >> 1);
    got[a] = 0;
  }
  for (std::vector<uint32_t> *v : {&any, &none}) {
    std::ranges::sort(*v);
    v->erase(std::unique(v->begin(), v->end()), v->end());
  }
  hit.clear();
  std::ranges::set_difference(any, none, std::back_inserter(hit));
  if (blocked) {
    blocked->clear();
    std::ranges::set_intersection(any, none, std::back_inserter(*blocked));
  }
#ifndef NDEBUG
  for (const uint32_t r : hit)
    assert(keys::hit(s, rules_[r]) && "keys: 自动机与 has_any 不符");
#endif
}

size_t Rules::first(std::string_view s) const {
  thread_local std::vector<uint32_t> hit;
  match(s, hit);
  return hit.empty() ? rules_.size() : hit.front();
}

} // namespace base::keys
