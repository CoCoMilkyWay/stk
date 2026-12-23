// 关键词规则 (全仓唯一): 一条规则 Rule = 含 any 任一 ∧ 不含 none 任一; 公告分类 (data/engine/asset/Notice) 与公告风控条件 (beta/engine/risk/Cond) 同一份
//   备选以 '|' 分隔, 一个备选 = 以 '&' 连的若干词, 各词皆含 (按字节的子串) 即含该备选: "控股股东&减持|大股东减持"
//   口径 = has_any / hit (constexpr: 条件表的正反例在编译期核); 批量 = Rules: 全部词一张 Aho-Corasick 自动机, 一串扫一遍出各规则的 命中 ⇄ 被挡 (含 any 任一 ∧ 含 none 任一)
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

namespace base::keys {

// keys 按 sep 切开的各段依次 fn(段); fn 返回 true = 停
template <class Fn>
constexpr bool each(std::string_view keys, Fn &&fn, char sep = '|') {
  for (size_t i = 0; i < keys.size();) {
    const size_t j = std::min(keys.find(sep, i), keys.size());
    if (fn(keys.substr(i, j - i)))
      return true;
    i = j + 1;
  }
  return false;
}
// s 含备选 alt (以 '&' 连的各词皆含)
constexpr bool has_all(std::string_view s, std::string_view alt) {
  return !each(alt, [&](std::string_view w) { return s.find(w) == std::string_view::npos; }, '&');
}
// s 含的 keys 里首个备选 (无 = 空)
constexpr std::string_view first_key(std::string_view s, std::string_view keys) {
  std::string_view out;
  each(keys, [&](std::string_view k) { return has_all(s, k) && (out = k, true); });
  return out;
}
constexpr bool has_any(std::string_view s, std::string_view keys) { return !first_key(s, keys).empty(); }

struct Rule {
  std::string_view any, none;
};
constexpr bool hit(std::string_view s, const Rule &r) { return has_any(s, r.any) && !has_any(s, r.none); }

class Rules {
public:
  explicit Rules(std::span<const Rule> rules);
  size_t size() const { return rules_.size(); }
  // s 的 命中 hit ⇄ 被挡 blocked (可空) 规则下标, 各升序 (先清)
  void match(std::string_view s, std::vector<uint32_t> &hit, std::vector<uint32_t> *blocked = nullptr) const;
  // 首个命中的规则; 无 = size()
  size_t first(std::string_view s) const;

private:
  uint32_t step(uint32_t n, uint8_t c) const;

  std::vector<Rule> rules_;
  // 自动机: 节点 n 的边 = [eo_[n], eo_[n + 1]) (字节 eb_ 升序 → 子 en_); 失配 fail_; 输出 = 词 ow_[oo_[n], oo_[n + 1]) (含失配链上的); 根的边另铺一张满表 root_
  std::vector<uint32_t> eo_, en_, fail_, oo_, ow_;
  std::vector<uint8_t> eb_;
  uint32_t root_[256]{};
  // 词 w 所在的备选 = ra_[ro_[w], ro_[w + 1]); 备选 a 属规则 ar_[a] (规则下标 · 2 + 是否排除词), 共 an_[a] 个不同的词
  std::vector<uint32_t> ro_, ra_, ar_;
  std::vector<uint8_t> an_;
};

} // namespace base::keys
