#include "agent/engine/tools/doc/Corpus.hpp"
#include "agent/engine/base/Text.hpp"
#include "lib/base/os/Sys.hpp" // file_text
#include "lib/base/text/Str.hpp"
#include "lib/disk/Disk.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <filesystem>
#include <memory>
#include <span>
#include <sstream>

namespace agent {

namespace corpus {

namespace {

namespace fs = std::filesystem;
using json = nlohmann::json;
using base::str::flat;
using base::str::join;
using base::str::lower;
using text::fmt;

std::vector<std::string> strs(const json &j) { return j.get<std::vector<std::string>>(); }

Text load_text(const Doc &d) {
  std::istringstream in(base::file_text((disk::path(disk::Doc) / "resources-proc" / "report" / d.dir / d.id / "report.md").c_str()));
  Text t;
  t.at.push_back(0);
  bool blank = true;
  for (std::string line; std::getline(in, line);) {
    if (!line.empty() && line.back() == '\r')
      line.pop_back();
    const size_t a = line.find_first_not_of(' ');
    const std::string_view s = a == std::string::npos ? std::string_view() : std::string_view(line).substr(a);
    if (s.starts_with("![") && s.ends_with(")"))
      continue;
    if (s.empty()) {
      if (!blank)
        t.body += '\n';
      blank = true;
      continue;
    }
    if (const size_t h = line.find_first_not_of('#'); h > 0 && h != std::string::npos && line[h] == ' ')
      t.at.push_back(t.body.size());
    t.body += line + '\n';
    blank = false;
  }
  return t;
}

void names_of(Lib &L) {
  std::istringstream in(base::file_text((disk::path(disk::Doc) / "resources-tag" / "tag_stat.md").c_str()));
  bool on = false;
  for (std::string line; std::getline(in, line);) {
    if (line.starts_with("[按阶段]")) {
      on = true;
      continue;
    }
    if (!on || line.empty())
      continue;
    if (line.starts_with("["))
      break;
    std::istringstream w(line);
    std::string branch, code, cn;
    if (line.starts_with("L")) {
      w >> code >> cn;
      L.stages.push_back({code, cn, {}});
    } else {
      w >> branch >> code >> cn;
      assert(!L.stages.empty() && (branch == "├──" || branch == "└──") && "tag_stat.md 的 [按阶段] 段格式不对");
      L.stages.back().approaches.push_back(code);
      L.stage_of[code] = L.stages.back().code;
    }
    assert(!cn.empty() && !L.cn.count(code) && "tag_stat.md 的 [按阶段] 段格式不对");
    L.cn[code] = cn;
  }
  assert(L.stages.size() == 9 && "tag_stat.md 缺 [按阶段] 段");
}

double stat_of(const json &v) { return v.is_null() ? NAN : v.get<double>(); }

} // namespace

std::string Text::title(size_t k) const { return k == 0 ? std::string("(卷首)") : flat(std::string_view(body).substr(at[k], body.find('\n', at[k]) - at[k])); }

const Text &Lib::text_at(size_t i) const {
  std::lock_guard<std::mutex> lock(mu);
  if (!texts[i])
    texts[i] = load_text(docs[i]);
  return *texts[i];
}

const Lib &lib() {
  static const std::unique_ptr<const Lib> L = [] {
    auto p = std::make_unique<Lib>();
    Lib &x = *p;
    names_of(x);
    const fs::path root = disk::path(disk::Doc) / "resources-tag" / "report";
    assert(fs::is_directory(root) && "研报标注不在 output/data/doc");
    std::vector<fs::path> files;
    for (const auto &e : fs::recursive_directory_iterator(root, fs::directory_options::follow_directory_symlink))
      if (e.is_regular_file() && e.path().extension() == ".json")
        files.push_back(e.path());
    std::sort(files.begin(), files.end());
    for (const fs::path &f : files) {
      Doc d;
      d.tag = json::parse(base::file_text(f.c_str()));
      const json &j = d.tag;
      d.id = j.at("id").get<std::string>();
      assert(d.id == f.stem().string() && d.id.size() > 9 && d.id[8] == '-' && "研报 id 须 = 文件名, 以 YYYYMMDD- 起头");
      d.dir = f.parent_path().lexically_relative(root).generic_string();
      d.year = std::stoi(d.id.substr(0, 4));
      const size_t b = d.id.find('-', 9);
      d.broker = d.id.substr(9, b == std::string::npos ? std::string::npos : b - 9);
      d.primary = j.at("primary").get<std::string>(), d.value = j.at("value").get<std::string>();
      for (const auto &[k, v] : j.at("pipe").items()) {
        assert(x.cn.count(k) && "研报阶段不在 tag_stat.md");
        d.stages.push_back(k);
        for (const std::string &a : strs(v.at("approach"))) {
          assert(x.stage_of.count(a) && "研报流派不在 tag_stat.md");
          d.approaches.push_back(a);
          if (k == "L1_factor")
            d.l1.push_back(a);
        }
      }
      for (const json &it : j.at("findings"))
        d.findings.push_back(it.at("text").get<std::string>());
      d.builds_on = strs(j.at("builds_on")), d.external = strs(j.at("external_ref"));
      d.hay = d.id + "\n" + d.broker + "\n" + std::to_string(d.year) + "\n" + d.value + "\n" + join(d.findings, "\n");
      for (const std::string &s : d.stages)
        d.hay += "\n" + s + " " + x.cn.at(s);
      for (const std::string &a : d.approaches)
        d.hay += "\n" + a + " " + x.cn.at(a);
      const size_t di = x.docs.size();
      if (j.at("pipe").contains("L1_factor"))
        for (const json &it : j.at("pipe").at("L1_factor").at("factors")) {
          Factor fa{.doc = di};
          fa.name = it.at("name").get<std::string>(), fa.family = it.at("family").get<std::string>(), fa.direction = it.at("direction").get<std::string>();
          fa.horizon = it.at("horizon").get<std::string>(), fa.formula = it.at("formula").get<std::string>(), fa.evidence = it.at("evidence").get<std::string>();
          fa.period = strs(it.at("data_period"));
          const json &s = it.at("stats");
          assert(s.size() == kStats.size());
          for (size_t i = 0; i < kStats.size(); ++i)
            fa.stats[i] = stat_of(s[i]);
          fa.hay = lower(fa.name + "\n" + fa.family + "\n" + join(fa.period, " ") + "\n" + fa.horizon + "\n" + fa.formula + "\n" + fa.evidence);
          for (const std::string &a : d.l1)
            fa.hay += "\n" + lower(a + " " + x.cn.at(a));
          d.hay += "\n" + fa.name;
          d.factors.push_back(x.factors.size());
          x.factors.push_back(std::move(fa));
        }
      d.hay = lower(d.hay);
      assert(!x.by_id.count(d.id) && "研报 id 重复");
      x.by_id[d.id] = di;
      x.docs.push_back(std::move(d));
    }
    for (size_t i = 0; i < x.docs.size(); ++i)
      for (const std::string &b : x.docs[i].builds_on)
        if (const auto it = x.by_id.find(b); it != x.by_id.end())
          x.docs[it->second].cited_by.push_back(i);
    x.texts.resize(x.docs.size());
    return p;
  }();
  return *L;
}

Ranks ranked(const Count &c) {
  Ranks v(c.begin(), c.end());
  std::stable_sort(v.begin(), v.end(), [](const auto &a, const auto &b) { return a.second > b.second; });
  return v;
}
std::string ranked_text(const Ranks &v, size_t top) {
  std::string s;
  for (size_t i = 0; i < v.size() && i < top; ++i)
    s += (i ? " · " : "") + v[i].first + " " + std::to_string(v[i].second);
  if (v.size() > top)
    s += " · …另 " + std::to_string(v.size() - top) + " 项";
  return s;
}

namespace {
constexpr std::string_view kPeriods[] = {"second", "intraday", "daily", "weekly", "monthly", "quarterly", "event", "na"};
constexpr const char *kPeriodCn[] = {"秒 / 逐笔", "日内", "日", "周", "月", "季", "事件", "—"};
static_assert(std::size(kPeriods) == std::size(kPeriodCn));
} // namespace

Choices periods() { return kPeriods; }
std::string period_cn(const std::string &p) { return kPeriodCn[period_index(p)]; }
std::string value_cn(const std::string &v) { return v == "high" ? "高" : v == "medium" ? "中"
                                                                     : v == "low"      ? "低"
                                                                                       : v; }

namespace {
// 标注里的枚举写法 → 中文名
struct Cn {
  std::string_view k;
  const char *cn;
};
constexpr Cn kDirections[] = {{"positive", "正"}, {"negative", "负"}, {"nonmonotonic", "非单调"}, {"unknown", "—"}};
constexpr Cn kUniverses[] = {{"all", "全A"}, {"csi300", "沪深 300"}, {"csi500", "中证 500"}, {"csi800", "中证 800"}, {"csi1000", "中证 1000"}, {"csi2000", "中证 2000"}, {"sse50", "上证 50"}, {"large", "大盘"}, {"micro", "微盘"}, {"growth", "成长"}, {"dividend", "红利"}, {"sector", "行业"}, {"hk_connect", "港股通"}, {"other", "其他"}, {"na", "—"}};
constexpr Cn kSrcs[] = {{"market_daily", "日行情"}, {"market_minute", "分钟行情"}, {"market_l1_l2", "L1 / L2 行情"}, {"statement", "财报"}, {"analyst", "分析师"}, {"flow", "资金流"}, {"macro", "宏观"}, {"text", "文本"}, {"alt", "另类"}, {"none", "—"}};
constexpr Cn kFreqs[] = {{"l2", "L2"}, {"l1", "L1"}, {"minute", "分钟"}, {"daily", "日"}, {"weekly", "周"}, {"monthly", "月"}, {"quarterly", "季"}, {"mixed", "混合"}};
const char *cn_of(std::span<const Cn> t, const std::string &v) {
  const auto it = std::ranges::find(t, std::string_view(v), &Cn::k);
  assert(it != t.end() && "标注里的枚举不在中文名表里");
  return it->cn;
}
} // namespace

std::string direction_cn(const std::string &d) { return cn_of(kDirections, d); }
std::string universe_cn(const std::string &u) { return cn_of(kUniverses, u); }
std::string src_cn(const std::string &s) { return cn_of(kSrcs, s); }
std::string freq_cn(const std::string &f) { return cn_of(kFreqs, f); }

size_t period_index(const std::string &p) {
  const Choices ps = periods();
  const auto it = std::ranges::find(ps, std::string_view(p));
  assert(it != ps.end() && "未知周期");
  return static_cast<size_t>(it - ps.begin());
}

std::string stats_of(const std::array<double, 4> &s) {
  std::string o;
  for (size_t i = 0; i < kStats.size(); ++i)
    if (std::isfinite(s[i]))
      o += (o.empty() ? "" : " · ") + std::string(kStats[i]) + " " + (i == 3 ? fmt("%+.1f%%", s[i] * 100.0) : fmt("%.4g", s[i]));
  return o.empty() ? "原文无统计" : o;
}
int value_rank(const std::string &v) { return v == "high" ? 0 : v == "medium" ? 1
                                                                              : 2; }

std::optional<size_t> doc_index(const Lib &L, const std::string &id, std::string &err) {
  if (const auto it = L.by_id.find(id); it != L.by_id.end())
    return it->second;
  std::vector<size_t> m;
  for (size_t i = 0; i < L.docs.size(); ++i)
    if (L.docs[i].id.find(id) != std::string::npos)
      m.push_back(i);
  if (m.size() == 1)
    return m[0];
  if (m.empty()) {
    err = "没有研报 " + id + " (id 照检索结果写)";
  } else {
    err = id + " 对上 " + std::to_string(m.size()) + " 篇, 写全 id:\n";
    for (size_t k = 0; k < m.size() && k < 8; ++k)
      err += "- `" + L.docs[m[k]].id + "`\n";
  }
  return std::nullopt;
}

} // namespace corpus

} // namespace agent
