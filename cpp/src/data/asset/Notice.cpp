// Notice — announcement 月分片 → 按股月件 (构建) ⇄ 月件 → 一只的公告 / 全市场风险类 (读)
//
// 月件 (base::snap 文件档: 记录 + 尾标, 原子换上) = Head · [u64 nc · CodeAt × nc] · [u64 nr · Rec × nr] · [u64 nt · 文本 nt 字节]
//   CodeAt 按轴码升序, 组 k 的记录 = [lo_k, lo_{k+1}) (末组到 nr); 组内发布时刻降序; 一条的文本 = 标题 + 附件路径, 按记录序紧排
//   读只 pread 件头 / 码表 / 所需的记录段与文本段 —— 选中一只只碰各月件的几段
#include "data/asset/Notice.hpp"

#include "data/api/Cninfo.hpp"
#include "data/fund/Store.hpp"
#include "lib/base/file/Parquet.hpp"
#include "lib/base/file/Snap.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/os/Sys.hpp"
#include "lib/base/text/Keys.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/rule/Sec.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstring>
#include <filesystem>
#include <iterator>
#include <set>
#include <tuple>
#include <utility>

#include <sys/stat.h>

namespace data::asset {

namespace {

namespace pq = base::parquet;
namespace snap = base::snap;
using base::Ymd;

constexpr std::string_view kHost = "http://static.cninfo.com.cn/"; // 附件地址 = 它 + adjunctUrl

// ----------------------------------------------------------------------------
// 分类: 标题含 any 任一 ∧ 不含 none 任一 → cat (关键词以 '|' 分隔), 自上而下先命中先得
//   程序类排在实义类之前 (董事会决议 / 中介意见 / 例行授信理财多半复述别的公告); 风险 / 监管 / 调研 / 其他里的债券与异动排在程序类之前
// ----------------------------------------------------------------------------
struct Rule {
  NoticeCat cat;
  std::string_view any, none;
};
// clang-format off
constexpr Rule kRules[] = {
    {NoticeCat::Risk,    "风险警示|退市|终止上市|暂停上市|立案|行政处罚|处罚事先告知|破产|重整|冻结|失信|被执行|无法表示意见|否定意见|持续经营能力|违规担保|重要事项提示",
                         "最近五年"},
    {NoticeCat::Watch,   "问询函|关注函|监管函|警示函|工作函|纪律处分|公开谴责|通报批评|监管措施|诉讼|仲裁",
                         "审核问询|异常波动|最近五年"},
    {NoticeCat::Rel,     "投资者关系|调研活动|接待|投资者关注", ""},
    {NoticeCat::Other,   "债券|融资券|票据|异常波动|异动", ""},
    {NoticeCat::Routine, "法律意见|核查意见|专项意见|独立意见|审核意见|审查意见|意见函|反馈意见|事前认可|专门会议|声明|鉴证报告|审计报告|审核报告|专项|决议|"
                         "会议资料|会议材料|大会资料|履职|履行|述职|工作报告|跟踪报告|受托管理|督导|保荐|评估报告|评价报告|可行性|社会责任|ESG|可持续发展|"
                         "投资者保护|制度|细则|规则|办法|规范|章程|条例|英文版|汇总表|自查|承诺|提示性公告|网络投票|登记|会计政策|会计估计|现金管理|理财|"
                         "授信|融资额度|担保|套期保值|薪酬|减值|核销|会计师事务所|审计机构|募集资金|说明会|日常关联交易|责任险|财务顾问", ""},
    {NoticeCat::Perf,    "年度报告|季度报告|年报|业绩|预亏|预盈|预增|预减|扭亏|财务决算|财务预算|财务报表|财务报告|财务信息|经营数据|运营数据|经营情况|销售情况|产销|快报|简报", ""},
    {NoticeCat::Div,     "利润分配|权益分派|分红|派息|送股|转增|股息", ""},
    {NoticeCat::Equity,  "增持|减持|回购|解除限售|限售股|解禁|上市流通|质押|股权激励|期权|限制性股票|员工持股|发行|定增|配股|可转债|可转换|权益变动|持股|股东户数|股份变动|股本", ""},
    {NoticeCat::Deal,    "重组|收购|出售|购买|股权转让|转让|合并|吸收|增资|投资|设立|子公司|合同|中标|合作|协议|项目|资产|交易", ""},
    {NoticeCat::Gov,     "股东大会|股东会|董事会|监事会|选举|换届|辞职|离职|离任|聘任|任命|董事|监事|高级管理|变更", ""},
};
// clang-format on

const base::keys::Rules &matcher() {
  static const base::keys::Rules m = [] {
    std::vector<base::keys::Rule> r;
    for (const Rule &x : kRules)
      r.push_back({x.any, x.none});
    return base::keys::Rules(r);
  }();
  return m;
}

// ----------------------------------------------------------------------------
// 月件
// ----------------------------------------------------------------------------
constexpr std::uint64_t kMagic = 0x5845444E4943544EULL; // "NTCINDEX" 小端

struct Head {
  std::uint64_t magic = kMagic;
  std::uint64_t rules = 0; // 规则表 + 件布局的指纹
  std::uint64_t bytes = 0; // 源分片字节数
  std::int64_t mtime = 0;  // 源分片 mtime (file_time_type 计数)
  bool operator==(const Head &) const = default;
};
struct CodeAt {
  std::array<char, 12> code{}; // 轴码, NUL 补齐
  std::uint32_t lo = 0;        // 组首条记录下标
};
struct Rec {
  Ymd d;
  std::uint32_t off; // 文本偏移 (标题起点, 附件路径紧随)
  std::uint32_t kb;
  std::uint16_t minute, title_n;
  std::uint8_t url_n;
  NoticeCat cat;
  std::uint16_t pad;
};
static_assert(sizeof(Head) == 32 && sizeof(CodeAt) == 16 && sizeof(Rec) == 20, "月件布局");

std::uint64_t rules_fp() {
  static const std::uint64_t fp = [] {
    std::uint64_t h = 0xcbf29ce484222325ULL;
    const auto mix = [&h](std::string_view s) {
      for (const char c : s)
        h = (h ^ static_cast<unsigned char>(c)) * 0x100000001b3ULL;
      h = (h ^ 0xffu) * 0x100000001b3ULL;
    };
    for (const Rule &r : kRules) {
      mix(notice_def(r.cat).name);
      mix(r.any);
      mix(r.none);
    }
    mix(std::to_string(sizeof(Head)) + "/" + std::to_string(sizeof(CodeAt)) + "/" + std::to_string(sizeof(Rec)));
    return h;
  }();
  return fp;
}

std::string_view code_view(const CodeAt &c) { return {c.code.data(), ::strnlen(c.code.data(), c.code.size())}; }

// 一个月件的只读视图 (pread): 件完整 (尾标对) ∧ 头的 magic / 规则指纹对 → ok, 码表已读进; 否则 (无件 / 不完整 / 旧规则) 当无
class Month {
public:
  explicit Month(const std::filesystem::path &p) : fd_(base::file_open_read(p.c_str())) {
    struct stat st{};
    if (fd_ < 0 || ::fstat(fd_, &st) != 0)
      return;
    const std::uint64_t n = static_cast<std::uint64_t>(st.st_size);
    snap::Tail t;
    if (n < sizeof(Head) + 3 * sizeof(std::uint64_t) + sizeof(t) || !get(&t, sizeof(t), n - sizeof(t)) || t.magic != snap::Tail::kMagic ||
        t.bytes != n - sizeof(t) || !get(&head_, sizeof(head_), 0) || head_.magic != kMagic || head_.rules != rules_fp())
      return;
    std::uint64_t nc = 0, nt = 0;
    get(&nc, sizeof(nc), sizeof(Head));
    codes_.resize(nc);
    get(codes_.data(), nc * sizeof(CodeAt), sizeof(Head) + sizeof(nc));
    rec0_ = sizeof(Head) + sizeof(nc) + nc * sizeof(CodeAt);
    get(&nr_, sizeof(nr_), rec0_);
    rec0_ += sizeof(nr_);
    get(&nt, sizeof(nt), rec0_ + nr_ * sizeof(Rec));
    text0_ = rec0_ + nr_ * sizeof(Rec) + sizeof(nt);
    assert(text0_ + nt == t.bytes && "公告月件: 段长与件长不符");
    ok_ = true;
  }
  ~Month() {
    if (fd_ >= 0)
      base::file_close(fd_);
  }
  Month(const Month &) = delete;
  Month &operator=(const Month &) = delete;

  bool ok() const { return ok_; }
  const Head &head() const { return head_; }
  const std::vector<CodeAt> &codes() const { return codes_; }
  std::uint64_t size() const { return nr_; } // 记录数

  // 组 k 的记录区间
  std::pair<std::uint64_t, std::uint64_t> span(std::size_t k) const { return {codes_[k].lo, k + 1 < codes_.size() ? codes_[k + 1].lo : nr_}; }
  // 轴码的组下标; 无 → codes().size()
  std::size_t find(std::string_view code) const {
    const auto it = std::ranges::lower_bound(codes_, code, {}, code_view);
    return it != codes_.end() && code_view(*it) == code ? static_cast<std::size_t>(it - codes_.begin()) : codes_.size();
  }
  std::vector<Rec> recs(std::uint64_t lo, std::uint64_t hi) const {
    std::vector<Rec> out(hi - lo);
    read(out.data(), out.size() * sizeof(Rec), rec0_ + lo * sizeof(Rec));
    return out;
  }
  std::string text(std::uint64_t off, std::uint64_t n) const {
    std::string s(n, '\0');
    read(s.data(), n, text0_ + off);
    return s;
  }

private:
  bool get(void *p, std::uint64_t n, std::uint64_t off) const { return base::file_pread(fd_, p, n, off) == n; }
  void read(void *p, std::uint64_t n, std::uint64_t off) const {
    [[maybe_unused]] const bool got = get(p, n, off);
    assert(got && "公告月件: 读不满");
  }

  int fd_ = -1;
  bool ok_ = false;
  Head head_;
  std::vector<CodeAt> codes_;
  std::uint64_t nr_ = 0, rec0_ = 0, text0_ = 0;
};

// secCode (可多码, ',' 分隔) 里首个 A 股 6 位码 → 轴码; 无 → 空
std::string code_of(std::string_view sec) {
  for (std::size_t i = 0; i < sec.size();) {
    const std::size_t j = std::min(sec.find(',', i), sec.size());
    const std::string_view c = sec.substr(i, j - i);
    if (c.size() == 6 && std::ranges::all_of(c, [](char x) { return x >= '0' && x <= '9'; }) && rule::board_of(c) != rule::kBoardNone)
      return rule::code_ex(c, rule::exch_of(c));
    i = j + 1;
  }
  return {};
}

std::string_view trim(std::string_view s) {
  const std::size_t a = s.find_first_not_of(" \t\r\n"), b = s.find_last_not_of(" \t\r\n");
  return a == std::string_view::npos ? std::string_view() : s.substr(a, b - a + 1);
}

// 源分片 sh → 月件 p (头 = head)
void build(const data::fund::Shard &sh, const std::filesystem::path &p, const Head &head) {
  const pq::TableView t(data::fund::read(sh, {"secCode", "announcementTitle", "announcementTime", "adjunctUrl", "adjunctSize", "announcementType"}));
  struct Row {
    std::array<char, 12> code;
    Ymd d;
    int minute;
    NoticeCat cat;
    std::int64_t i;
  };
  std::vector<Row> rows;
  std::vector<CodeAt> codes;
  std::vector<Rec> recs;
  std::vector<char> text;
  if (t.rows() > 0) {
    const pq::Col sec = t.col("secCode"), title = t.col("announcementTitle"), at = t.col("announcementTime"), url = t.col("adjunctUrl"),
                  kb = t.col("adjunctSize"), type = t.col("announcementType");
    rows.reserve(static_cast<std::size_t>(t.rows()));
    for (std::int64_t i = 0; i < t.rows(); ++i) {
      const std::string code = code_of(sec.str(i));
      const Ymd d = at.yyyymmdd(i);
      if (code.empty() || d == 0)
        continue;
      Row r{{}, d, at.minute_of_day(i), notice_cat(title.str(i), type.str(i)), i};
      assert(code.size() < r.code.size());
      std::memcpy(r.code.data(), code.data(), code.size());
      rows.push_back(r);
    }
    std::ranges::sort(rows, [](const Row &a, const Row &b) { return std::tie(a.code, b.d, b.minute, a.i) < std::tie(b.code, a.d, a.minute, b.i); });
    recs.reserve(rows.size());
    for (const Row &r : rows) {
      if (codes.empty() || codes.back().code != r.code)
        codes.push_back({r.code, static_cast<std::uint32_t>(recs.size())});
      const std::string_view s = trim(title.str(r.i)), u = url.str(r.i);
      assert(s.size() <= UINT16_MAX && u.size() <= UINT8_MAX && text.size() + s.size() + u.size() <= UINT32_MAX && "公告月件: 字段超宽");
      recs.push_back({r.d, static_cast<std::uint32_t>(text.size()), static_cast<std::uint32_t>(std::max(kb.i32(r.i, 0), 0)), static_cast<std::uint16_t>(r.minute),
                      static_cast<std::uint16_t>(s.size()), static_cast<std::uint8_t>(u.size()), r.cat, 0});
      text.insert(text.end(), s.begin(), s.end());
      text.insert(text.end(), u.begin(), u.end());
    }
  }
  snap::write_file(p, head, [&](snap::FileSave &ar) {
    snap::items(ar, codes);
    snap::items(ar, recs);
    snap::items(ar, text);
  });
}

// 一条记录 r (其文本起于 s: 标题 + 附件路径) → 公告
Notice notice_of(const Rec &r, const char *s) {
  const std::string_view t(s, r.title_n + r.url_n);
  return {r.d, r.minute, r.kb, r.cat, std::string(t.substr(0, r.title_n)), r.url_n ? std::string(kHost).append(t.substr(r.title_n)) : std::string()};
}

// 月件里的风险类
void risks_of(const Month &m, std::vector<RiskNotice> &out) {
  const std::vector<Rec> rs = m.recs(0, m.size());
  for (std::size_t k = 0; k < m.codes().size(); ++k) {
    const auto [lo, hi] = m.span(k);
    for (std::uint64_t j = lo; j < hi; ++j)
      if (const Rec &r = rs[j]; r.cat == NoticeCat::Risk)
        out.push_back({std::string(code_view(m.codes()[k])), r.d, m.text(r.off, r.title_n)});
  }
}

} // namespace

NoticeCat notice_cat(std::string_view title, std::string_view type) {
  if (data::api::cninfo::tab_of(type) == data::api::cninfo::kRelation)
    return NoticeCat::Rel;
  const std::size_t r = matcher().first(title);
  return r < std::size(kRules) ? kRules[r].cat : NoticeCat::Other;
}

std::vector<Notice> load_notices(std::string_view code) {
  std::vector<disk::Key> months = disk::list(disk::RunNoticeMonth);
  std::ranges::sort(months, std::greater{}, &disk::Key::date);
  std::vector<Notice> out;
  for (const disk::Key &k : months) {
    const Month m(disk::path(disk::RunNoticeMonth, k));
    const std::size_t g = m.ok() ? m.find(code) : m.codes().size();
    if (g == m.codes().size())
      continue;
    const auto [lo, hi] = m.span(g);
    const std::vector<Rec> rs = m.recs(lo, hi);
    const std::uint32_t t0 = rs.front().off;
    const std::string text = m.text(t0, rs.back().off + rs.back().title_n + rs.back().url_n - t0);
    for (const Rec &r : rs)
      out.push_back(notice_of(r, text.data() + (r.off - t0)));
  }
  return out;
}

std::vector<Ymd> notice_months() {
  std::vector<Ymd> out;
  for (const disk::Key &k : disk::list(disk::RunNoticeMonth))
    out.push_back(k.date);
  std::ranges::sort(out);
  return out;
}

std::uint64_t notices_fp() {
  std::uint64_t h = base::hash::kFnv;
  for (const Ymd d : notice_months())
    if (const Month m(disk::path(disk::RunNoticeMonth, {.date = d})); m.ok())
      h = base::hash::sep(base::hash::fnv_u64(base::hash::fnv_u64(base::hash::fnv_u64(base::hash::fnv_u64(h, static_cast<std::uint64_t>(d)), m.head().rules), m.head().bytes),
                                              static_cast<std::uint64_t>(m.head().mtime)));
  return h;
}

MonthNotices month_notices(Ymd month) {
  const Month m(disk::path(disk::RunNoticeMonth, {.date = month}));
  MonthNotices out;
  if (!m.ok() || m.size() == 0)
    return out;
  const std::vector<Rec> rs = m.recs(0, m.size());
  const std::string text = m.text(0, rs.back().off + rs.back().title_n + rs.back().url_n);
  out.of.v.reserve(rs.size());
  for (std::size_t k = 0; k < m.codes().size(); ++k) {
    out.codes.emplace_back(code_view(m.codes()[k]));
    const auto [lo, hi] = m.span(k);
    for (std::uint64_t j = lo; j < hi; ++j)
      out.of.v.push_back(notice_of(rs[j], text.data() + rs[j].off));
    out.of.off.push_back(static_cast<std::uint32_t>(out.of.v.size()));
  }
  return out;
}

std::vector<RiskNotice> refresh_notices(const data::fund::Catalog &cat) {
  const std::vector<data::fund::Shard> &shards = cat.shards("announcement");
  std::set<Ymd> have;
  for (const data::fund::Shard &sh : shards)
    have.insert(sh.at);
  for (const disk::Key &k : disk::list(disk::RunNoticeMonth))
    if (!have.contains(k.date))
      disk::remove(disk::RunNoticeMonth, k);

  std::vector<std::vector<RiskNotice>> risks(shards.size());
  base::exec::ForkJoin ex(base::exec::fit(shards.size()));
  ex.tasks(static_cast<int>(shards.size()), [&](int i, int) {
    const data::fund::Shard &sh = shards[static_cast<std::size_t>(i)];
    const std::filesystem::path p = disk::path(disk::RunNoticeMonth, {.date = sh.at});
    const Head want{.rules = rules_fp(), .bytes = sh.bytes, .mtime = static_cast<std::int64_t>(sh.mtime.time_since_epoch().count())};
    if (const Month old(p); !old.ok() || !(old.head() == want))
      build(sh, p, want);
    const Month m(p);
    assert(m.ok() && m.head() == want && "公告月件: 刚写的读不回");
    risks_of(m, risks[static_cast<std::size_t>(i)]);
  });
  std::vector<RiskNotice> out;
  for (std::vector<RiskNotice> &r : risks)
    out.insert(out.end(), std::make_move_iterator(r.begin()), std::make_move_iterator(r.end()));
  return out;
}

} // namespace data::asset
