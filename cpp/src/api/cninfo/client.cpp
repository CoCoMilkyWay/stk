#include "api/cninfo/client.hpp"
#include "misc/netlog.hpp"
#include "nlohmann/json.hpp"

#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/type.h>

#include <algorithm>
#include <cassert>
#include <cctype>
#include <chrono>
#include <cstdio>
#include <iterator>
#include <map>
#include <set>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

namespace cninfo {

using json = nlohmann::json;

namespace {

static_assert(kPort == 80, "cninfo: Conn 走明文 HTTP");

constexpr const char *kQuery = "/new/hisAnnouncement/query";
constexpr const char *kStocks = "/new/data/szse_stock.json";
constexpr const char *kPlates[] = {"szmb", "szcy", "shmb", "shkcp", "bj"}; // 深主板 (含中小板与深 B) / 创业板 / 沪主板 (含沪 B) / 科创板 / 北交所: 互斥, 之和 = 全市场
constexpr std::string_view kRelationType = "0120"; // 投资者关系栏的类型码段前缀
constexpr const char *kDropNull[] = {"id", "storageTime", "important", "batchNum", "orgName", "announcementTypeName", "secNameList"};
// 由别列推出的字段: 为空 / 与 same 相同 / trim 的还可为 same 去掉尾部 kTrail 字符 ("…法律意见书致：" → "…法律意见书致")
struct Same {
  const char *key, *same;
  bool trim;
};
constexpr Same kDropSame[] = {{"tileSecName", "secName", false}, {"shortTitle", "announcementTitle", true}};
constexpr std::string_view kTrail[] = {" ", ":", "：", ",", "，", ".", "。", ";", "；", "、", "!", "！", "?", "？"};
constexpr const char *kContent = "announcementContent"; // 恒空 (null 或 "")
constexpr std::int64_t kBeijingMs = 8LL * 3600 * 1000;

const misc::http::Headers kForm = {{"Content-Type", "application/x-www-form-urlencoded; charset=UTF-8"},
                                   {"X-Requested-With", "XMLHttpRequest"},
                                   {"Referer", "http://www.cninfo.com.cn/new/commonUrl/pageOfSearch?url=disclosure/list/search"}};

using Orgs = std::unordered_set<std::string>;

// 一次查询 (翻页之外的全部表单项): 栏 × 日区间 [lo, hi] × 板块 × 公司批 × 序 ("" 默认序 / "asc" / "desc": 按代码)
struct Ask {
  std::string_view tab;
  misc::Ymd lo = 0, hi = 0;
  std::string_view plate = {}, stock = {}, sort = {};
};

// 表单值的百分号编码 (application/x-www-form-urlencoded)
std::string enc(std::string_view s) {
  std::string o;
  for (const unsigned char c : s) {
    if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '*') {
      o += static_cast<char>(c);
    } else {
      char b[4];
      std::snprintf(b, sizeof(b), "%%%02X", c);
      o += b;
    }
  }
  return o;
}

std::string form(const Ask &a, int page) {
  assert((a.tab == kFulltext || a.tab == kRelation) && a.lo > 0 && a.lo <= a.hi && misc::ym_of(a.lo) == misc::ym_of(a.hi) && "cninfo: 栏未知 / 区间不在同月");
  const std::pair<const char *, std::string> kv[] = {
      {"pageNum", std::to_string(page)}, {"pageSize", std::to_string(kPage)}, {"column", "szse"}, {"tabName", std::string(a.tab)}, {"plate", std::string(a.plate)}, {"stock", std::string(a.stock)}, {"searchkey", ""}, {"secid", ""}, {"category", ""}, {"trade", ""}, {"seDate", misc::dash(a.lo) + "~" + misc::dash(a.hi)}, {"sortName", a.sort.empty() ? "" : "code"}, {"sortType", std::string(a.sort)}, {"isHLtitle", "true"}};
  std::string o;
  for (const auto &[k, v] : kv)
    o += (o.empty() ? "" : "&") + std::string(k) + "=" + enc(v);
  return o;
}

// 响应的 announcementTime (UTC 毫秒) → 北京时间的日
misc::Ymd day_of(std::int64_t ms) {
  using namespace std::chrono;
  return misc::from_days(floor<days>(sys_time<milliseconds>(milliseconds(ms + kBeijingMs))));
}

std::vector<std::string> split(std::string_view s, std::string_view sep) {
  std::vector<std::string> out;
  for (std::size_t i = 0;;) {
    const std::size_t j = s.find(sep, i);
    out.emplace_back(s.substr(i, j == std::string_view::npos ? std::string_view::npos : j - i));
    if (j == std::string_view::npos)
      return out;
    i = j + sep.size();
  }
}

const std::string &str(const json &r, const char *k) {
  assert(r.contains(k) && r[k].is_string() && "cninfo: 字段不是串");
  return r[k].get_ref<const std::string &>();
}

// 行挂的各代码 (secCode 空 / null → {""}) / 首码 (sortName=code 的排序键; 空排最前)
std::vector<std::string> codes(const json &r) {
  assert(r.contains("secCode") && (r["secCode"].is_string() || r["secCode"].is_null()) && "cninfo: secCode 不是串");
  return split(r["secCode"].is_string() ? r["secCode"].get_ref<const std::string &>() : std::string(), ",");
}
std::string lead(const json &r) { return codes(r).front(); }

// 回包的总数; 缺 / 不是整数 → -1
std::int64_t total(const json &j) {
  const auto it = j.find("totalAnnouncement");
  return it != j.end() && it->is_number_integer() ? it->get<std::int64_t>() : -1;
}

// 第 p 页的回包合不合: 总数 = n, 条数恰为该页应有 (n > kCap 时前 100 页都满 kPage), 行的日 = d, 行的 orgId 在 orgs 内 (nullptr = 不限)
bool fits(const json &j, std::int64_t n, int p, misc::Ymd d, const Orgs *orgs) {
  const auto it = j.find("announcements");
  if (n < 0 || total(j) != n || it == j.end() || !(it->is_array() || it->is_null()))
    return false;
  const json &a = *it;
  const std::int64_t want = n > kCap ? kPage : std::min<std::int64_t>(kPage, n - (p - 1) * kPage);
  if (static_cast<std::int64_t>(a.is_array() ? a.size() : 0) != want)
    return false;
  return a.is_null() || std::ranges::all_of(a, [&](const json &r) {
           return r.is_object() && r.contains("announcementTime") && r["announcementTime"].is_number_integer() && day_of(r["announcementTime"].get<std::int64_t>()) == d &&
                  (!orgs || (r.contains("orgId") && r["orgId"].is_string() && orgs->contains(r["orgId"].get<std::string>())));
         });
}

void take(std::vector<json> &rows, json &&j) {
  if (j["announcements"].is_array())
    for (json &r : j["announcements"])
      rows.push_back(std::move(r));
}

// 按篇去重 (announcementId 升序); 同一篇在不同查询里 secCode 可能一短一长: 留码多的那份 (须为另一份的超集), 其余字段须相同
std::map<std::string, json> merge(std::vector<json> rows) {
  std::map<std::string, json> out;
  for (json &r : rows) {
    const auto [it, fresh] = out.try_emplace(str(r, "announcementId"), r);
    if (fresh || it->second == r)
      continue;
    json a = it->second, b = r;
    a.erase("secCode"), b.erase("secCode");
    const std::vector<std::string> ca = codes(it->second), cb = codes(r);
    const std::set<std::string> sa(ca.begin(), ca.end()), sb(cb.begin(), cb.end());
    assert(a == b && (std::ranges::includes(sa, sb) || std::ranges::includes(sb, sa)) && "cninfo: 同一篇两样");
    if (sb.size() > sa.size())
      it->second = std::move(r);
  }
  return out;
}

// 公司表里代码在 [lo, hi] 的公司 → [(stock 参数, 该批 orgId 集)], 每批 ≤ kStockChars 字
std::vector<std::pair<std::string, Orgs>> batches(const Client::Firms &firms, const std::string &lo, const std::string &hi) {
  std::vector<std::pair<std::string, Orgs>> out;
  std::string cur;
  Orgs orgs;
  for (const auto &[code, org] : firms) {
    if (code < lo || code > hi)
      continue;
    const std::string item = code + "," + org;
    if (!cur.empty() && cur.size() + 1 + item.size() > static_cast<std::size_t>(kStockChars)) {
      out.emplace_back(std::move(cur), std::move(orgs));
      cur.clear(), orgs.clear();
    }
    cur += (cur.empty() ? "" : ";") + item;
    orgs.insert(org);
  }
  if (!cur.empty())
    out.emplace_back(std::move(cur), std::move(orgs));
  return out;
}

// v 由 ref 推出: 为空 / 相同 / (trim) ref 去掉尾部若干 kTrail 字符
bool derived(const json &v, const json &ref, bool trim) {
  if (v.is_null() || v == ref)
    return true;
  if (!trim || !v.is_string() || !ref.is_string())
    return false;
  const std::string &a = v.get_ref<const std::string &>(), &b = ref.get_ref<const std::string &>();
  if (!b.starts_with(a))
    return false;
  for (std::string_view s = std::string_view(b).substr(a.size()); !s.empty();) {
    const auto t = std::ranges::find_if(kTrail, [&](std::string_view x) { return s.starts_with(x); });
    if (t == std::end(kTrail))
      return false;
    s.remove_prefix(t->size());
  }
  return true;
}

// 一行 → Ann (逐行断言: 字段集不变 / 去掉的字段确为空或由别列推出 / secCode 形 / 日 = d / 类型码与栏相符)
Ann convert(const json &r, misc::Ymd d, std::string_view tab) {
  assert(r.size() == kFieldCount + std::size(kDropNull) + std::size(kDropSame) + 1 && "cninfo: 响应字段变了");
  for (const Field &f : kFields)
    assert(r.contains(f.name) && "cninfo: 响应字段变了");
  for (const char *k : kDropNull)
    assert(r.contains(k) && r[k].is_null() && "cninfo: 恒空的字段有了值");
  assert(r.contains(kContent) && (r[kContent].is_null() || r[kContent] == "") && "cninfo: announcementContent 有了值");
  for (const Same &x : kDropSame)
    assert(r.contains(x.key) && derived(r[x.key], r[x.same], x.trim) && "cninfo: 由别列推出的字段推不出了");
  if (const std::vector<std::string> cs = codes(r); cs != std::vector<std::string>{""}) // 空 = 退市公司的发行人公告等, 不挂代码
    for ([[maybe_unused]] const std::string &c : cs)
      assert(!c.empty() && std::ranges::all_of(c, [](unsigned char x) { return std::isalnum(x) || x == '_'; }) && "cninfo: secCode 形不符");
  assert(day_of(r["announcementTime"].get<std::int64_t>()) == d);
  assert(tab_of(r["announcementType"].is_string() ? r["announcementType"].get_ref<const std::string &>() : std::string_view()) == tab && "cninfo: 类型码与所查栏不符");

  Ann a;
  for (std::size_t i = 0; i < kFieldCount; ++i) {
    const json &v = r[kFields[i].name];
    if (v.is_null())
      continue;
    switch (kFields[i].kind) {
    case Kind::Str:
      assert((v.is_string() || v.is_number_integer()) && "cninfo: 串列的值既不是串也不是整数");
      a.v[i] = v.is_string() ? v.get<std::string>() : std::to_string(v.get<std::int64_t>());
      break;
    case Kind::Int:
      assert(v.is_number_integer() && "cninfo: 整数列的值不是整数");
      a.v[i] = v.get<std::int64_t>();
      break;
    case Kind::Time:
      assert(v.is_number_integer());
      a.v[i] = (v.get<std::int64_t>() + kBeijingMs) * 1'000'000;
      break;
    }
  }
  assert(std::holds_alternative<std::string>(a.v[kFieldId]) && std::holds_alternative<std::int64_t>(a.v[kFieldTime]));
  return a;
}

} // namespace

std::string_view tab_of(std::string_view type) {
  bool any = false, all = true;
  for (const std::string &s : split(type, "||")) {
    const bool rel = s.starts_with(kRelationType);
    any |= rel, all &= rel;
  }
  assert(any == all && "cninfo: 类型码两栏混着");
  return all ? kRelation : kFulltext;
}

Client::Client() : conn_(kHost, false) {}

std::optional<std::int64_t> Client::count(std::string_view tab, misc::Ymd lo, misc::Ymd hi) {
  const std::string body = form({tab, lo, hi}, 1);
  for (int bad = 0;; ++bad) {
    const std::optional<std::string> raw = send(misc::http::Verb::Post, kQuery, body);
    if (!raw)
      return std::nullopt;
    const json j = json::parse(*raw);
    if (const std::int64_t n = total(j); n >= 0)
      return n;
    assert(bad + 1 < kChecks && "cninfo: 回包内容连续不符 (远端口径变了)");
  }
}

std::optional<std::string> Client::send(misc::http::Verb m, const char *target, const std::string &body) {
  for (int attempt = 0;; ++attempt) {
    if (down_)
      return std::nullopt;
    const auto now = std::chrono::steady_clock::now();
    const auto at = std::max(now, next_);
    next_ = at + std::chrono::milliseconds(kGapMs);
    std::this_thread::sleep_until(at);
    misc::http::Res r = conn_.send({.method = m, .target = target, .body = body, .headers = body.empty() ? misc::http::Headers{} : kForm, .timeout = kTimeoutSeconds});
    std::string why;
    if (!r.ok())
      why = "网络 " + r.why;
    else if (r.status != 200)
      why = "HTTP " + std::to_string(r.status);
    else if (json::parse(r.body, nullptr, false).is_object())
      return std::move(r.body);
    else
      why = "回包不是 JSON 对象: " + netlog::clip(r.body);
    if (attempt >= kRetryMax) {
      down_ = true;
      netlog::fail("cninfo", target, why + ", 本轮余下的请求跳过");
      return std::nullopt;
    }
    misc::http::pause("cninfo", target, why, attempt, kRetrySeconds);
  }
}

const Client::Firms *Client::firms() {
  if (firms_)
    return &*firms_;
  const std::optional<std::string> raw = send(misc::http::Verb::Get, kStocks, {});
  if (!raw)
    return nullptr;
  const json j = json::parse(*raw);
  assert(j.contains("stockList") && j["stockList"].is_array() && "cninfo: 公司表不是 {stockList: […]}");
  std::map<std::string, std::string> first; // orgId → 首见的代码
  for (const json &x : j["stockList"])
    first.try_emplace(str(x, "orgId"), str(x, "code"));
  Firms f;
  for (const auto &[org, code] : first)
    f.emplace_back(code, org);
  std::ranges::sort(f);
  firms_ = std::move(f);
  return &*firms_;
}

std::optional<std::vector<Ann>> Client::day(std::string_view tab, misc::Ymd d) {
  // 一页: 回包过 check 才收 (内容不符同一请求重发, 连续 kChecks 次 → assert); 远端挂了 → 空
  const auto page = [&](const Ask &a, int p, const auto &check) -> std::optional<json> {
    const std::string body = form(a, p);
    for (int bad = 0;; ++bad) {
      const std::optional<std::string> raw = send(misc::http::Verb::Post, kQuery, body);
      if (!raw)
        return std::nullopt;
      json j = json::parse(*raw);
      if (check(j))
        return j;
      assert(bad + 1 < kChecks && "cninfo: 回包内容连续不符 (远端口径变了)");
    }
  };
  // 一次查询 → (前 min(总数, kCap) 条, 总数, 是否全); 总数 > kCap 且默认序 → 只取总数 (再翻也只是重复第 1 页)
  struct Hit {
    std::vector<json> rows;
    std::int64_t n = 0;
    bool whole = true;
  };
  const auto scan = [&](const Ask &a, const Orgs *orgs) -> std::optional<Hit> {
    std::optional<json> first = page(a, 1, [&](const json &j) { return fits(j, total(j), 1, d, orgs); });
    if (!first)
      return std::nullopt;
    Hit h{.n = total(*first)};
    if (h.n > kCap && a.sort.empty())
      return Hit{.n = h.n, .whole = false};
    take(h.rows, std::move(*first));
    const std::int64_t pages = (std::min<std::int64_t>(h.n, kCap) + kPage - 1) / kPage;
    for (int p = 2; p <= pages; ++p) {
      std::optional<json> j = page(a, p, [&](const json &x) { return fits(x, h.n, p, d, orgs); });
      if (!j)
        return std::nullopt;
      take(h.rows, std::move(*j));
    }
    return h;
  };
  // 一板块: 直接翻页 / 代码两端 / 再补中段公司批; 去重后须等于板块总数
  const auto plate = [&](std::string_view pl, std::vector<json> &rows) -> std::optional<std::int64_t> {
    std::optional<Hit> h = scan({tab, d, d, pl}, nullptr);
    if (!h)
      return std::nullopt;
    std::vector<json> mine = std::move(h->rows);
    if (!h->whole) {
      std::optional<Hit> lo = scan({tab, d, d, pl, {}, "asc"}, nullptr), hi = lo ? scan({tab, d, d, pl, {}, "desc"}, nullptr) : std::nullopt;
      if (!hi)
        return std::nullopt;
      if (h->n > 2 * kCap) {
        const Firms *f = firms();
        if (!f)
          return std::nullopt;
        for (const auto &[stock, orgs] : batches(*f, lead(lo->rows.back()), lead(hi->rows.back()))) {
          std::optional<Hit> part = scan({tab, d, d, pl, stock}, &orgs);
          if (!part)
            return std::nullopt;
          assert(part->whole && "cninfo: 一批公司超 kCap 条 (调小 kStockChars)");
          std::ranges::move(part->rows, std::back_inserter(mine));
        }
      }
      std::ranges::move(lo->rows, std::back_inserter(mine));
      std::ranges::move(hi->rows, std::back_inserter(mine));
    }
    assert(static_cast<std::int64_t>(merge(mine).size()) == h->n && "cninfo: 板块去重后篇数 ≠ 板块总数");
    std::ranges::move(mine, std::back_inserter(rows));
    return h->n;
  };

  std::optional<Hit> all = scan({tab, d, d}, nullptr);
  if (!all)
    return std::nullopt;
  std::vector<json> rows = std::move(all->rows);
  if (!all->whole) {
    std::int64_t total = 0;
    for (const char *pl : kPlates) {
      const std::optional<std::int64_t> n = plate(pl, rows);
      if (!n)
        return std::nullopt;
      total += *n;
    }
    assert(total == all->n && "cninfo: 各板块之和 ≠ 全市场 (kPlates 不全?)");
  }
  const std::map<std::string, json> uniq = merge(std::move(rows));
  assert(static_cast<std::int64_t>(uniq.size()) == all->n && "cninfo: 去重后篇数 ≠ 该日总数");
  std::vector<Ann> out;
  out.reserve(uniq.size());
  for (const auto &[id, r] : uniq)
    out.push_back(convert(r, d, tab));
  return out;
}

std::shared_ptr<arrow::Table> table(const std::vector<Ann> &rows) {
  std::vector<std::shared_ptr<arrow::Field>> fields;
  std::vector<std::shared_ptr<arrow::Array>> cols;
  for (std::size_t i = 0; i < kFieldCount; ++i) {
    const auto fill = [&](auto &b, auto put) {
      for (const Ann &a : rows) {
        [[maybe_unused]] const arrow::Status st = std::holds_alternative<std::monostate>(a.v[i]) ? b.AppendNull() : put(b, a.v[i]);
        assert(st.ok());
      }
      std::shared_ptr<arrow::Array> arr;
      [[maybe_unused]] const arrow::Status done = b.Finish(&arr);
      assert(done.ok());
      cols.push_back(std::move(arr));
    };
    switch (kFields[i].kind) {
    case Kind::Str: {
      arrow::StringBuilder b;
      fill(b, [](arrow::StringBuilder &x, const Cell &c) { return x.Append(std::get<std::string>(c)); });
      fields.push_back(arrow::field(kFields[i].name, arrow::utf8()));
      break;
    }
    case Kind::Int: {
      arrow::Int64Builder b;
      fill(b, [](arrow::Int64Builder &x, const Cell &c) { return x.Append(std::get<std::int64_t>(c)); });
      fields.push_back(arrow::field(kFields[i].name, arrow::int64()));
      break;
    }
    case Kind::Time: {
      arrow::TimestampBuilder b(arrow::timestamp(arrow::TimeUnit::NANO), arrow::default_memory_pool());
      fill(b, [](arrow::TimestampBuilder &x, const Cell &c) { return x.Append(std::get<std::int64_t>(c)); });
      fields.push_back(arrow::field(kFields[i].name, arrow::timestamp(arrow::TimeUnit::NANO)));
      break;
    }
    }
  }
  return arrow::Table::Make(arrow::schema(fields), cols, static_cast<std::int64_t>(rows.size()));
}

} // namespace cninfo
