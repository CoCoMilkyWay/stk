// Page — 原文 (展示见 agent/gui/widget/tool_result/Page.cpp)
#include "agent/engine/rig/Page.hpp"
#include "agent/engine/base/Text.hpp"

#include <cassert>

namespace agent {

namespace {

Block &push(Page &p, BlockKind k) {
  std::vector<Block> &bs = p.nodes.back().blocks;
  bs.push_back(Block{.kind = k});
  return bs.back();
}

void bullet_text(const Item &it, int depth, std::string &o) {
  o += std::string(static_cast<size_t>(depth) * 2, ' ') + "- " + it.s + "\n";
  for (const Item &k : it.kids)
    bullet_text(k, depth + 1, o);
}

} // namespace

Page &Page::h3(std::string t) {
  nodes.push_back({3, std::move(t), {}});
  return *this;
}
Page &Page::h4(std::string t) {
  nodes.push_back({4, std::move(t), {}});
  return *this;
}
Page &Page::bullets(std::vector<Item> v) {
  std::vector<Block> &bs = nodes.back().blocks;
  if (bs.empty() || bs.back().kind != BlockKind::Bullets)
    push(*this, BlockKind::Bullets);
  for (Item &x : v)
    bs.back().items.push_back(std::move(x));
  return *this;
}
Page &Page::table(Tab t) {
  assert(!t.head.empty());
  push(*this, BlockKind::Table).tab = std::move(t);
  return *this;
}
Page &Page::lines(std::vector<std::string> v) {
  push(*this, BlockKind::Lines).lines = std::move(v);
  return *this;
}
Page &Page::tensor(const std::string &name, const std::vector<Dim> &dims) {
  assert(!dims.empty());
  std::string head;
  double cells = 1.0;
  for (const Dim &d : dims)
    head += (head.empty() ? "" : " × ") + d.name + " " + base::thou(d.n), cells *= d.n;
  std::vector<std::string> v{name + ": " + head + " = " + base::count(cells) + " 格"};
  for (const Dim &d : dims)
    v.push_back("- " + d.name + " " + base::thou(d.n) + (d.note.empty() ? "" : ": " + d.note));
  return lines(std::move(v));
}
Page &Page::plot(int i) {
  push(*this, BlockKind::Plot).plot = i;
  return *this;
}

std::vector<Cell> spark_row(const std::string &name, const std::vector<double> &v, std::string (*f)(double)) {
  const auto [lo, hi] = text::range(v);
  if (!(lo <= hi))
    return {name, "— (无值)", "—"};
  return {name, text::bars(v), "[" + f(lo) + ", " + f(hi) + "]"};
}

std::string Page::text(bool aligned) const {
  std::string o;
  for (const Node &n : nodes) {
    if (n.level > 0)
      o += (o.empty() ? "" : "\n") + std::string(static_cast<size_t>(n.level), '#') + " " + n.title + "\n";
    bool first = true;
    for (const Block &b : n.blocks) {
      if (b.kind == BlockKind::Plot)
        continue;
      if (!first)
        o += "\n";
      first = false;
      switch (b.kind) {
      case BlockKind::Bullets:
        for (const Item &it : b.items)
          bullet_text(it, 0, o);
        break;
      case BlockKind::Table: {
        text::Table t(b.tab.head);
        for (const std::vector<Cell> &r : b.tab.rows) {
          std::vector<std::string> v;
          for (const Cell &c : r)
            v.push_back(c.s);
          t.add(v);
        }
        o += aligned ? t.pretty() : t.str();
        break;
      }
      case BlockKind::Lines:
        for (const std::string &l : b.lines)
          o += l + "\n";
        break;
      case BlockKind::Plot:
        break;
      }
    }
  }
  return o;
}

} // namespace agent
