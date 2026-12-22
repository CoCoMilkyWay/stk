// 关键词规则 (全仓唯一): 一条规则 Rule = 含 any 任一 ∧ 不含 none 任一 (关键词以 '|' 分隔, 按字节的子串); 公告分类 (data/asset/Notice) 与公告风控条件 (beta/risk/Cond) 同一份
//   口径 = has_any / hit (constexpr: 条件表的正反例在编译期核); 批量 = Rules: 全部关键词一张 Aho-Corasick 自动机, 一串扫一遍出各规则的 命中 ⇄ 被挡 (含 any 任一 ∧ 含 none 任一)
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

namespace base::keys {

// keys 里各关键词依次 fn(词); fn 返回 true = 停
template <class Fn>
constexpr bool each(std::string_view keys, Fn &&fn) {
  for (size_t i = 0; i < keys.size();) {
    const size_t j = std::min(keys.find('|', i), keys.size());
    if (fn(keys.substr(i, j - i)))
      return true;
    i = j + 1;
  }
  return false;
}
// s 含的 keys 里首个关键词 (无 = 空)
constexpr std::string_view first_key(std::string_view s, std::string_view keys) {
  std::string_view out;
  each(keys, [&](std::string_view k) { return s.find(k) != std::string_view::npos && (out = k, true); });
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
  // 词 w 的出处 = rr_[ro_[w], ro_[w + 1]) (规则下标 · 2 + 是否排除词)
  std::vector<uint32_t> ro_, rr_;
};

} // namespace base::keys
