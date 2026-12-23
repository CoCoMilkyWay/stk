// doc.read — 读研报: id / part / sec / skip → 标注卡 (元信息 · 阶段 · 结论 · 引用 · 因子) / 目录 / 某节原文 → 列表版式 ⇄ 没做成 (id / sec / skip 不成)
#include "agent/engine/base/Config.hpp"
#include "agent/engine/rig/Feed.hpp"
#include "agent/engine/tools/doc/Corpus.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/base/text/Str.hpp"

#include "lib/base/time/Date.hpp"

#include <cassert>

namespace agent {

using namespace corpus;
using json = nlohmann::ordered_json;

namespace {

// 一组枚举写成中文名以 " + " 连
std::string strs_of(const nlohmann::json &j, std::string (*cn)(const std::string &)) {
  std::vector<std::string> v;
  for (const std::string &x : j.get<std::vector<std::string>>())
    v.push_back(cn(x));
  return base::str::join(v, " + ");
}

// 各阶段设定里第一处给出的 股票池 / 数据
std::string setup_field(const Doc &d, const char *key) {
  for (const auto &[k, v] : d.tag.at("pipe").items()) {
    if (!v.contains("setup") || !v["setup"].contains(key))
      continue;
    const nlohmann::json &s = v["setup"][key];
    return std::string(key) == "data" ? strs_of(s.at("source"), src_cn) + " (" + freq_cn(s.at("freq").get<std::string>()) + ")" : strs_of(s, universe_cn);
  }
  return "—";
}

// 第 k 节的字数
size_t sec_chars(const corpus::Text &t, size_t k) { return base::str::chars(std::string_view(t.body).substr(t.at[k], t.end(k) - t.at[k])); }
// 目录里列的节: 第 0 节 (节前的引子) 空着不列
bool listed(const corpus::Text &t, size_t k) { return k > 0 || sec_chars(t, k) > 0; }
size_t n_secs(const corpus::Text &t) {
  size_t n = 0;
  for (size_t k = 0; k < t.at.size(); ++k)
    n += listed(t, k);
  return n;
}

std::string sec_title(const corpus::Text &t, size_t k) {
  std::string s = t.title(k);
  const size_t h = s.find_first_not_of('#');
  return h != std::string::npos && h > 0 ? std::string(base::str::trim(std::string_view(s).substr(h))) : s;
}

} // namespace

ResPtr run_doc_read(const Call &c, Bay &) {
  const Lib &L = lib();
  std::string err;
  const std::optional<size_t> di = doc_index(L, c.str("id"), err);
  if (!di)
    return fail("id: " + err, "没有研报 " + c.str("id"));
  const corpus::Doc &d = L.docs[*di];
  const std::string part = c.str("part");
  const size_t sec = static_cast<size_t>(c.num("sec")), skip = static_cast<size_t>(c.num("skip"));
  if (part != "text" && sec > 0)
    return fail("sec: 只在 part=text 时用 (读第几节原文)", "sec 只在 part=text 时用");
  if (part == "outline" && skip > 0)
    return fail("skip: 只在 part=card / text 时用 (outline 一次给全)", "skip 不用于 outline");
  auto res = std::make_shared<Res>();
  Res &R = *res;
  const corpus::Text &t = L.text_at(*di);
  const size_t chars = base::str::chars(t.body);
  if (part == "card") {
    const size_t nf = d.factors.size();
    if (skip >= nf && skip > 0)
      return fail("skip: " + std::to_string(skip) + " 超出, 本篇标注卡共 " + std::to_string(nf) + " 个因子", "skip 超出因子数");
    R.list(Mode::DocCard, "标注卡: " + std::to_string(d.findings.size()) + " 条结论 · " + std::to_string(nf) + " 个因子");
    R.pg.h3("卡片");
    if (skip == 0) {
      R.pg.h4("元信息").table({{"机构", "日期", "价值", "股票池", "数据", "全文"},
                               {{d.broker, base::dash(std::stoi(d.id.substr(0, 8))), value_cn(d.value), setup_field(d, "universe"), setup_field(d, "data"),
                                 base::thou(static_cast<double>(chars)) + " 字 · " + std::to_string(n_secs(t)) + " 节"}}});
      std::vector<Item> st;
      for (const auto &[k, v] : d.tag.at("pipe").items()) {
        std::vector<std::string> aps;
        for (const std::string &a : v.at("approach").get<std::vector<std::string>>())
          aps.push_back(L.cn.at(a));
        st.emplace_back(k + ": " + base::str::join(aps, " · "));
      }
      R.pg.h4("涉及阶段").bullets(std::move(st));
      std::vector<std::string> fs;
      for (size_t i = 0; i < d.findings.size(); ++i)
        fs.push_back(std::to_string(i + 1) + ". " + base::str::flat(d.findings[i]));
      R.pg.h4("结论").lines(fs.empty() ? std::vector<std::string>{"(无)"} : std::move(fs));
      Tab cite{{"关系", "研报"}, {}};
      for (const std::string &b : d.builds_on)
        if (L.by_id.count(b))
          cite.rows.push_back({"前作 (库内)", "`" + b + "`"});
      for (const std::string &x : d.external)
        cite.rows.push_back({"前作 (库外)", x});
      for (const size_t i : d.cited_by)
        cite.rows.push_back({"被引 (库内)", "`" + L.docs[i].id + "`"});
      R.pg.h4("引用");
      if (cite.rows.empty())
        R.pg.bullets({"没有库内外的引用"});
      else
        R.pg.table(std::move(cite));
    }
    R.pg.h4("因子");
    if (!nf) {
      R.pg.bullets({"本篇没有标注因子"});
      return res;
    }
    Tab ft{{"序", "因子", "公式", "摘录"}, {}};
    size_t used = base::str::chars(R.pg.text(false)), k = skip;
    for (; k < nf; ++k) {
      const corpus::Factor &fa = L.factors[d.factors[k]];
      const std::string ev = "\"" + base::str::head(base::str::flat(fa.evidence), kEvidence) + "\"", fm = "$" + base::str::flat(fa.formula) + "$";
      const size_t add = base::str::chars(fa.name) + base::str::chars(ev) + base::str::chars(fm) + 20;
      if (k > skip && used + add > static_cast<size_t>(kOutChars) - kReadTail)
        break;
      used += add;
      ft.rows.push_back({std::to_string(k + 1), fa.name, fm, ev});
    }
    R.pg.bullets({how_of({"统计是原文在其股票池与预测期上的数, 只看机制"})}).table(std::move(ft));
    if (k < nf)
      R.pg.bullets({"没读完: 共 " + std::to_string(nf) + " 个因子, 接着读 part=card skip=" + std::to_string(k)});
    return res;
  }
  if (part == "outline") {
    R.list(Mode::DocOutline, "目录 " + std::to_string(n_secs(t)) + " 节");
    Tab o{{"节", "标题", "字数"}, {}};
    for (size_t k = 0; k < t.at.size(); ++k) {
      if (listed(t, k))
        o.rows.push_back({std::to_string(k), sec_title(t, k), base::thou(static_cast<double>(sec_chars(t, k)))});
    }
    R.pg.h3("目录").bullets({how_of({"每节一行: 节号 · 标题 · 字数", "读原文用 part=text sec=节号"}), "全文 " + base::thou(static_cast<double>(chars)) + " 字 · " + std::to_string(n_secs(t)) + " 节"}).table(std::move(o));
    return res;
  }
  if (sec >= t.at.size())
    return fail("sec: " + std::to_string(sec) + " 超出, 本篇共 " + std::to_string(t.at.size()) + " 节 (0.." + std::to_string(t.at.size() - 1) + ")", "sec 超出节数");
  const size_t p = base::str::fwd(t.body, t.at[sec], skip), e = t.end(sec);
  if (skip > 0 && p >= e)
    return fail("skip: " + std::to_string(skip) + " 超出, 第 " + std::to_string(sec) + " 节共 " + std::to_string(base::str::chars(std::string_view(t.body).substr(t.at[sec], e - t.at[sec]))) + " 字",
                "skip 超出本节字数");
  size_t q = std::min(e, base::str::fwd(t.body, p, static_cast<size_t>(kOutChars) - kReadTail));
  if (q < e)
    if (const size_t nl = t.body.rfind('\n', q); nl != std::string::npos && nl > p)
      q = nl + 1;
  std::vector<std::string> body;
  std::string_view s = std::string_view(t.body).substr(p, q - p);
  if (skip == 0 && sec > 0) // 节首的标题行已写在节名里
    s = s.substr(std::min(s.size(), s.find('\n') == std::string_view::npos ? s.size() : s.find('\n') + 1));
  for (const std::string_view l : base::str::lines(s))
    if (const std::string_view line = base::str::trim(l); !line.empty())
      body.push_back(std::string(line)), body.emplace_back();
  if (!body.empty())
    body.pop_back();
  R.list(Mode::DocText, "第 " + std::to_string(sec) + " 节原文");
  R.pg.h3("原文").h4("第 " + std::to_string(sec) + " 节 " + sec_title(t, sec)).bullets({how_of({"原文照录; 每次至多 " + std::to_string(kOutChars - static_cast<int>(kReadTail)) + " 字"})});
  R.pg.lines(body.empty() ? std::vector<std::string>{"(本节无正文)"} : std::move(body));
  if (q < e)
    R.pg.bullets({"没读完: 接着读 sec=" + std::to_string(sec) + " skip=" + std::to_string(base::str::chars(std::string_view(t.body).substr(t.at[sec], q - t.at[sec])))});
  return res;
}

namespace {
std::string some_id(Feed &p) {
  const Lib &L = lib();
  assert(!L.docs.empty() && "研报库为空");
  return L.docs[static_cast<size_t>(p.below(static_cast<int>(L.docs.size())))].id;
}
} // namespace

template <>
Draw sample<Mode::DocCard>(Feed &p) { return {.tool = Tool::DocRead, .args = {{"id", some_id(p)}}}; }
template <>
Draw sample<Mode::DocOutline>(Feed &p) { return {.tool = Tool::DocRead, .args = {{"id", some_id(p)}, {"part", "outline"}}}; }
template <>
Draw sample<Mode::DocText>(Feed &p) {
  const std::string id = some_id(p);
  const Lib &L = lib();
  const size_t n = L.text_at(L.by_id.at(id)).at.size();
  return {.tool = Tool::DocRead, .args = {{"id", id}, {"part", "text"}, {"sec", n > 1 ? 1 + p.below(static_cast<int>(n - 1)) : 0}}};
}
template <>
Draw sample<Mode::DocFail>(Feed &) { return {.tool = Tool::DocRead, .args = {{"id", "00000000_nonexist"}}}; }

} // namespace agent
