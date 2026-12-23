#pragma once

// 悬停提示 = 小卡 (各页同一种): 固定宽度处折行 (SetTooltip 不折行, 长句会被视口裁掉).
// 写法约定: 首行一句话说用途 (卡的标题, 亮); 多个方面要讲时一方面一行, "• " 开头 (次要色), 同类行对仗;
//   "名\t值" 一行 = 一对读数 (名淡、值右对齐, 连着的几行成一张两列小表); 其余行照常
// Card = 同一张卡的结构化写法 (标题 · 读数 · 注), 读数多 / 值要算时用它
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kit {

inline constexpr float kTipWrapEm = 48.0f;

void tip(const char *fmt, ...) __attribute__((format(printf, 1, 2)));

// 结构化的卡: 标题 (亮) · 读数 (名淡、值右对齐) · 注 (淡); 链式 row / note, show 画
struct Card {
  std::string title;
  std::vector<std::pair<std::string, std::string>> kv;
  std::vector<std::string> notes;
  Card &row(std::string k, std::string v) {
    kv.emplace_back(std::move(k), std::move(v));
    return *this;
  }
  Card &note(std::string s) {
    notes.push_back(std::move(s));
    return *this;
  }
  void show() const;
};

} // namespace kit
