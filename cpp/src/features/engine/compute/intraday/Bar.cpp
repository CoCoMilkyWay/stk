// 实盘 Bar 档一库: TS 一侧 + 骨架 (见 features/engine/compute/intraday/Bar.hpp). 本 TU precise-math (同 FeedBar.cpp): Fund 缺失值 / cs_valid 依赖 NaN 比较.
#include "features/engine/compute/intraday/Bar.hpp"
#include "features/engine/store/file/Pools.hpp"

#include "data/engine/fund/Axis.hpp"
#include "data/engine/fund/Scan.hpp"
#include "data/engine/fund/Store.hpp"
#include "features/engine/compute/batch/TierOps.hpp"
#include "features/engine/compute/intraday/Status.hpp"
#include "features/engine/fund/Panel.hpp"
#include "features/engine/schema/MetaCol.hpp"
#include "features/engine/store/file/Day.hpp"
#include "features/engine/store/read/Reader.hpp"
#include "features/engine/store/write/Snap.hpp"
#include "features/engine/tier/bar/core/Core.hpp"
#include "lib/base/file/Snap.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <iterator>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <utility>

namespace features::intraday {

struct Bar::Ts {
  std::optional<store::Snap> snap;          // 库末日续算点 (盘上; 记了临时续算点即弃)
  std::vector<std::vector<std::byte>> recs; // [A] 临时续算点 = 末个临时整日收盘态 (无临时整日 = 空)
  size_t recs_bytes = 0;
  std::vector<std::unique_ptr<bar::Core>> cores;
  std::span<const std::byte> rec(size_t a) const { return recs.empty() ? snap->rec(a) : std::span<const std::byte>(recs[a]); }
  size_t bytes() const { return snap ? snap->bytes() : recs_bytes; }
};

void Bar::TsDel::operator()(Ts *p) const { delete p; }

size_t Bar::rows_at(int sec) {
  size_t n = 0;
  for (; n < kRows; ++n)
    if (L_1min_end_clock(n) > sec)
      break;
  return n;
}

std::vector<base::Ymd> Bar::tmp_days(const store::Lib &lib, base::Ymd today) {
  assert(lib.ready());
  std::vector<base::Ymd> out;
  for (const base::Ymd d : data::fund::calendar(data::fund::Catalog{}, today))
    if (d > lib.dates.back() && d < today)
      out.push_back(d);
  return out;
}

std::string Bar::why(const std::string &pool, base::Ymd today) {
  if (std::ranges::none_of(store::feature_pools(), [&](const store::PoolDef &p) { return p.name == pool; }))
    return "池 " + pool + " 不在池表";
  const store::Lib lib = store::load_lib(lib_id(store::pool_id(pool), TierId::Bar));
  if (!lib.ready())
    return store::lib_name(lib.id) + " 特征库未建";
  const base::Ymd end = lib.dates.back();
  if (!store::Reader::has_date(lib.id, end))
    return store::lib_name(lib.id) + " 特征库末日 " + std::to_string(end) + " 未落盘 (先续算)";
  if (end >= today)
    return store::lib_name(lib.id) + " 特征库末日 " + std::to_string(end) + " 不早于行情日 " + std::to_string(today);
  if (!compute::resumable(lib))
    return store::lib_name(lib.id) + " 续算点对不上 (先续算)";
  const std::vector<base::Ymd> tmp = tmp_days(lib, today);
  if (tmp.size() + 1 > rule::kPendDays)
    return store::lib_name(lib.id) + " 特征库末日 " + std::to_string(end) + " 落后行情日 " + std::to_string(tmp.size() + 1) + " 个交易日 (先同步并续算)";
  const data::fund::Catalog cat;
  const std::vector<data::fund::Shard> &bars = cat.shards("bar1m");
  const base::Ymd live = fund::live_day(cat, data::fund::calendar(cat, today));
  for (const base::Ymd d : tmp) {
    if (!cat.find("bar1m", d))
      return store::lib_name(lib.id) + " 临时日 " + std::to_string(d) + " 的 bar1m 未同步 (本地至 " + std::to_string(bars.empty() ? 0 : bars.back().at) +
             "; Data → Sync)";
    if (d > live)
      return store::lib_name(lib.id) + " 临时日 " + std::to_string(d) + " 的基本面未同步 (临时末日 " + std::to_string(live) + "; Data → Sync)";
  }
  if (const std::optional<store::LibParent> up = store::lib_parent(lib.id)) // 子池成员 = 上游 all.bar 选股表 (源行可落在其临时整日)
    return why(store::pool_def(lib_pool(up->lib)).name, today);
  return {};
}

Bar::Bar(base::exec::ForkJoin &ex, const store::Lib &lib, base::Ymd today, std::shared_future<std::shared_ptr<const fund::Panel>> fund, const Bar *up)
    : ex_(ex), lib_(lib) {
  assert(lib_.ready() && lib_.tier() == TierId::Bar && store::axis_lib(lib_.id) == lib_.id && "实盘: 只定轴 Bar 库");
  assert(lib_.dates.back() < today && fund.valid());
  assert(store::lib_parent(lib_.id).has_value() == (up != nullptr) && "实盘: 子池须带上游 all.bar 的日内特征库");
  days_.push_back(lib_.dates.back());
  std::ranges::copy(tmp_days(lib_, today), std::back_inserter(days_));
  days_.push_back(today);
  status::put(lib_.id, {.phase = status::Phase::Panel, .days = days_});
  const size_t A = this->A(), K = days_.size() - 2, S = days_.size() + 1;
  assert(K + 1 <= rule::kPendDays && "实盘: 临时整日多过悬挂日环 (why 已核)");
  all_.resize(A);
  std::iota(all_.begin(), all_.end(), size_t{0});
  // 各格分配清零 (库末日格随即读回) ∥ 续算点整读 ∥ 临时整日的 bar1m 解码; 面板同时在建
  const data::fund::Catalog cat;
  data::fund::Ids ids(lib_.pool() == kAllPool ? data::fund::Ids::Cover::Full : data::fund::Ids::Cover::Part);
  for (size_t a = 0; a < A; ++a)
    ids.add(data::fund::asset_axis().code(lib_.axis.global(a)));
  slots_.resize(S);
  std::vector<bar::Bar1mDay> src(K);
  std::optional<store::Snap> snap;
  ex_.tasks(static_cast<int>(S + 1 + K), [&](int i, int) {
    const size_t k = static_cast<size_t>(i);
    if (k == S) {
      snap.emplace(store::lib_snap_file(lib_.id), compute::tier_ops(TierId::Bar).snap_header(lib_, days_[0]));
    } else if (k > S) {
      thread_local data::fund::Scratch x;
      src[k - S - 1].load(cat, ids, x, days_[k - S]);
    } else {
      auto s = std::make_unique<Slot>();
      s->allocate(A);
      s->reset(A);
      if (k == 1)
        s->load(lib_.id, days_[0], A, lib_.axis.hash);
      slots_[k] = std::move(s);
    }
  });
  ts_.reset(new Ts{std::move(snap), {}, 0, std::vector<std::unique_ptr<bar::Core>>(A)});
  fund_ = fund.get();
  assert(fund_ && "实盘: 基本面面板没建成");
  // 临时整日: 核由库末日续算点接回, 逐日整日推进 + 收盘; 收完记临时续算点 (今天的重放从它接回)
  rebuild(all_);
  for (size_t j = 0; j < K; ++j) {
    status::put(lib_.id, {.phase = status::Phase::Whole, .days = days_, .at = 1 + j});
    whole(src[j], 1 + j);
  }
  if (K > 0) {
    std::vector<std::vector<std::byte>> recs(A);
    ex_.tasks(static_cast<int>(A), [&](int a, int) {
      base::snap::Save out(recs[static_cast<size_t>(a)]);
      ts_->cores[static_cast<size_t>(a)]->snap(out);
    });
    for (const std::vector<std::byte> &r : recs)
      ts_->recs_bytes += r.size();
    ts_->recs = std::move(recs);
    ts_->snap.reset();
  }
  open(all_);
  // 截面: 临时整日逐拍 (同 StageCs 的整日), 今天开着等逐拍
  const pool::Tmp up_tmp = up ? up->tmp() : pool::Tmp{};
  cs_.reset(cs_open(lib_, *fund_, std::span(days_).subspan(1), up ? &up_tmp : nullptr));
  for (size_t i = 1; i < days_.size(); ++i) {
    cs_begin(*cs_, day(i), day(i - 1), days_[i], days_[i - 1]);
    if (i + 1 == days_.size())
      break;
    for (size_t t = 0; t < level_valid_rows(L_1min); ++t)
      cs_beat(*cs_, t);
    cs_end(*cs_);
  }
  fed_.reset(today, A);
  status::put(lib_.id, state(false, 0));
}

Bar::~Bar() = default;

status::State Bar::state(bool feed, size_t holes) const {
  size_t tensor = 0;
  for (size_t level = 0; level < kLevelCount; ++level)
    if (bar::Tier::has(level))
      tensor += store::store_level_bytes<bar::Tier>(level, A());
  return {.phase = status::Phase::Today,
          .days = days_,
          .feed = feed,
          .rows = n_,
          .replays = replays_,
          .holes = holes,
          .tensor = tensor * slots_.size(),
          .snap = ts_->bytes()};
}

Bar::Day Bar::day(size_t i) const {
  assert(i < days_.size());
  return Day{slots_[1 + i].get(), A(), 1 + i};
}

size_t Bar::base() const { return ts_->recs.empty() ? 0 : days_.size() - 2; }

void Bar::rebuild(std::span<const size_t> as) {
  const size_t b = base();
  std::array<Day, rule::kPendDays> tail; // 老 → 新: 末个 = 续算点所在链日, 往前依次是更早的链日, 再早的全落垫格
  tail.fill(Day{slots_[0].get(), A(), 0});
  for (size_t age = 0; age <= b && age < rule::kPendDays; ++age)
    tail[rule::kPendDays - 1 - age] = day(b - age);
  ex_.tasks(static_cast<int>(as.size()), [&](int i, int) {
    const size_t a = as[static_cast<size_t>(i)];
    auto c = std::make_unique<bar::Core>(*fund_, lib_.axis, a);
    c->resume(ts_->rec(a), tail);
    ts_->cores[a] = std::move(c);
  });
}

void Bar::open(std::span<const size_t> as) {
  const Day d = day(days_.size() - 1);
  ex_.tasks(static_cast<int>(as.size()), [&](int i, int) { ts_->cores[as[static_cast<size_t>(i)]]->begin_day(today(), d); });
}

void Bar::whole(const bar::Bar1mDay &src, size_t i) {
  constexpr size_t G = bar::Core::kGroup;
  assert(src.date == days_[i] && src.A == A());
  const Day d = day(i);
  ex_.tasks(static_cast<int>((A() + G - 1) / G), [&](int g, int) {
    const size_t a0 = static_cast<size_t>(g) * G, k = std::min(A(), a0 + G) - a0;
    std::array<bar::Core *, G> cores;
    std::array<const bar::Bar1m *, G> bars;
    for (size_t j = 0; j < k; ++j) {
      cores[j] = ts_->cores[a0 + j].get(), bars[j] = src.asset(a0 + j);
      cores[j]->begin_day(days_[i], d);
    }
    bar::Core::feed(std::span<bar::Core *const>(cores.data(), k), std::span<const bar::Bar1m *const>(bars.data(), k), 0, kTradeMinutesPerDay);
    for (size_t j = 0; j < k; ++j)
      cores[j]->end_day();
  });
}

void Bar::advance(const bar::Bar1mDay &src, std::span<const size_t> as, size_t m0, size_t m1) {
  constexpr size_t G = bar::Core::kGroup;
  ex_.tasks(static_cast<int>((as.size() + G - 1) / G), [&](int g, int) {
    const size_t i0 = static_cast<size_t>(g) * G, k = std::min(as.size(), i0 + G) - i0;
    std::array<bar::Core *, G> cores;
    std::array<const bar::Bar1m *, G> bars;
    for (size_t i = 0; i < k; ++i)
      cores[i] = ts_->cores[as[i0 + i]].get(), bars[i] = src.asset(as[i0 + i]);
    bar::Core::feed(std::span<bar::Core *const>(cores.data(), k), std::span<const bar::Bar1m *const>(bars.data(), k), m0, m1);
    for (size_t i = 0; i < k; ++i)
      cores[i]->advance(m1); // 收行 m1 − 1 (回测由下一分钟的源单位 / end_day 触发, 同序同值)
  });
}

void Bar::feed(bar::Bar1mDay &src, size_t n) {
  assert(src.date == today() && src.A == A() && n <= kRows);
  std::vector<size_t> redo; // 已推进行的源变了的资产
  size_t t0 = n_;           // 截面重算的首拍 = 最早变动的分钟
  for (const size_t a : all_)
    if (const size_t m = src.diff(fed_, a, n_); m < n_)
      redo.push_back(a), t0 = std::min(t0, m);
  if (!redo.empty()) {
    rebuild(redo);
    open(redo);
    advance(src, redo, 0, n_);
    ++replays_;
  }
  const size_t n1 = std::max(n, n_);
  if (n1 > n_)
    advance(src, all_, n_, n1);
  for (size_t t = t0; t < n1; ++t)
    cs_beat(*cs_, t);
  n_ = n1;
  std::swap(fed_, src);
}

pool::Tmp Bar::tmp() const {
  assert(lib_.id == kAllBar && "临时日的选股源行只出自 all.bar");
  return {{days_.begin() + 1, days_.end() - 1}, [this](base::Ymd d, size_t c) {
            const size_t k = base::index(days_, d);
            assert(k < days_.size() && "不是临时整日");
            return col(L_1day, 0, c, k);
          }};
}

void Bar::tradable(std::vector<uint8_t> &out) const {
  namespace FO = bar::L_5min_Field;
  const size_t c = closed(L_5min), i = days_.size() - (c == 0 ? 2 : 1);
  const size_t r = c == 0 ? level_valid_rows(L_5min) - 1 : c - 1;
  const FeatureFloat *buy = col(L_5min, r, FO::can_buy_5min, i), *sell = col(L_5min, r, FO::can_sell_5min, i);
  out.resize(A());
  for (size_t a = 0; a < A(); ++a)
    out[a] = static_cast<uint8_t>((static_cast<float>(buy[a]) == 1.f ? 1 : 0) | (static_cast<float>(sell[a]) == 1.f ? 2 : 0));
}

std::string Bar::check() const {
  const size_t A = this->A();
  struct Bad {
    size_t level, f, n, diff;
    double max;
  };
  store::DayFile::Scratch sc;
  std::vector<FeatureFloat> disk;
  std::string out;
  for (size_t i = 1; i < days_.size(); ++i) {
    if (!store::Reader::has_date(lib_.id, days_[i]))
      continue;
    const bool now = i + 1 == days_.size();
    std::vector<Bad> bad;
    out += "## " + store::lib_name(lib_.id) + " " + std::to_string(days_[i]) +
           (now ? " (今天)\n\n实盘推进到 L_1min 行 " + std::to_string(n_) + " · 重放 " + std::to_string(replays_) + " 次" : " (临时整日)") +
           "\n\n| 层 | 已收行 | 列 | 格 | 不同格 | 不同列 |\n|---|---|---|---|---|---|\n";
    for (size_t level = L_1min; level < kLevelCount; ++level) {
      if (!bar::Tier::has(level))
        continue;
      const LevelInfo &L = bar::Tier::kLevels[level];
      const size_t R = now ? closed(level) : level_valid_rows(level), F = L.n_fields;
      if (R == 0)
        continue;
      disk.assign(L.rows * F * A, FeatureFloat{});
      if (const store::DayFile::Status st = store::DayFile::read_layer(store::lib_day_file(lib_.id, days_[i], level), L, disk.data(), A, lib_.axis.hash, sc);
          st != store::DayFile::Status::Ok) { // 正式库该日读不回: 头不符 / 截断按布局表处置 (删整库), 本层不对拍
        if (st != store::DayFile::Status::Missing && st != store::DayFile::Status::AxisSize && st != store::DayFile::Status::AxisHash)
          disk::bad(disk::LibDayFile, store::lib_day_key(lib_.id, days_[i], level), store::DayFile::why(st));
        out += "| " + std::string(level_name(level)) + " | 读不回: " + store::DayFile::why(st) + " | | | | |\n";
        continue;
      }
      size_t cells = 0, diff = 0, cols = 0;
      for (size_t f = 0; f < F; ++f) {
        if (L.fields[f].kind == FeatureDataType::LB) // 标签实盘不结算
          continue;
        Bad b{level, f, 0, 0, 0};
        for (size_t t = 0; t < R; ++t) {
          const FeatureFloat *x = col(level, t, f, i), *y = disk.data() + (t * F + f) * A;
          for (size_t a = 0; a < A; ++a) {
            ++b.n;
            const bool nx = metacol::nan(x[a]), ny = metacol::nan(y[a]);
            if (nx && ny)
              continue;
            if (nx != ny || std::bit_cast<uint16_t>(x[a]) != std::bit_cast<uint16_t>(y[a])) {
              ++b.diff;
              if (!nx && !ny)
                b.max = std::max(b.max, std::abs(static_cast<double>(x[a]) - static_cast<double>(y[a])));
            }
          }
        }
        cells += b.n, diff += b.diff, cols += b.diff > 0;
        if (b.diff)
          bad.push_back(b);
      }
      out += "| " + std::string(level_name(level)) + " | " + std::to_string(R) + " | " + std::to_string(F) + " | " + std::to_string(cells) + " | " +
             std::to_string(diff) + " | " + std::to_string(cols) + " |\n";
    }
    std::ranges::sort(bad, [](const Bad &x, const Bad &y) { return x.diff * y.n > y.diff * x.n; });
    out += "\n不同格占比最高的列 (前 40):\n\n| 层 | 列 | 不同格 / 格 | 最大差 (两侧都有值) |\n|---|---|---|---|\n";
    for (size_t k = 0; k < std::min<size_t>(bad.size(), 40); ++k) {
      const Bad &b = bad[k];
      char buf[64];
      std::snprintf(buf, sizeof(buf), "%.2f%% | %.4g", 100.0 * static_cast<double>(b.diff) / static_cast<double>(b.n), b.max);
      out += "| " + std::string(level_name(b.level)) + " | " + bar::Tier::kLevels[b.level].fields[b.f].code + " | " + buf + " |\n";
    }
    out += "\n";
  }
  return out;
}

const FeatureFloat *Bar::col(size_t level, size_t t, size_t f, size_t i) const {
  assert(bar::Tier::has(level) && f < bar::Tier::kLevels[level].n_fields && t < level_valid_rows(level) && i < days_.size());
  assert((i + 1 < days_.size() || t < closed(level)) && "实盘: 该行今日尚未收");
  return slots_[1 + i]->data[level] + (t * bar::Tier::kLevels[level].n_fields + f) * A();
}

} // namespace features::intraday
