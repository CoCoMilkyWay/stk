// 实盘 Bar 档一库: TS 一侧 + 骨架 (见 worker/live/LiveBar.hpp). 本 TU precise-math (同 FeedBar.cpp): Fund 缺失值 / cs_valid 依赖 NaN 比较.
#include "worker/live/LiveBar.hpp"

#include "features/CoreBar.hpp"
#include "features/MetaFlag.hpp"
#include "features/Panel/Fund.hpp"
#include "features/Storage/FeatureDay.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "features/Storage/FeatureSnap.hpp"
#include "worker/compute/TierOps.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <utility>

namespace {

enum : size_t { kToday,
                kPrev,
                kPad,
                kSlotCount };

} // namespace

struct LiveBar::Ts {
  FeatureSnap snap;
  std::vector<std::unique_ptr<CoreBar>> cores;
};

void LiveBar::TsDel::operator()(Ts *p) const { delete p; }

size_t LiveBar::rows_at(int sec) {
  size_t n = 0;
  for (; n < kRows; ++n)
    if (const ClockTime c = L_1min_to_Clock(n); (c.hour * 60 + c.minute + 1) * 60 > sec)
      break;
  return n;
}

std::string LiveBar::why(const std::string &pool, misc::Ymd prev) {
  if (std::ranges::none_of(feature_pools(), [&](const PoolDef &p) { return p.name == pool; }))
    return "池 " + pool + " 不在池表";
  const auto landed = [&](const FeatureLib &l) -> std::string {
    if (!l.ready())
      return lib_name(l.id) + " 特征库未建";
    if (l.dates.back() != prev || !FeatureRead::has_date(l.id, prev))
      return lib_name(l.id) + " 特征库末日 " + std::to_string(l.dates.back()) + " ≠ 前一交易日 " + std::to_string(prev) + " (先续算)";
    return {};
  };
  const FeatureLib lib = load_lib(lib_id(pool_id(pool), TierId::Bar));
  if (std::string w = landed(lib); !w.empty())
    return w;
  if (!resumable(lib))
    return lib_name(lib.id) + " 续算点对不上 (先续算)";
  if (const std::optional<LibParent> up = lib_parent(lib.id)) // 子池成员 = 上游 all.bar 选股表 (读到前一交易日)
    return landed(load_lib(up->lib));
  return {};
}

LiveBar::LiveBar(misc::exec::ForkJoin &ex, const FeatureLib &lib, misc::Ymd today, std::shared_future<std::shared_ptr<const fund::Panel>> fund)
    : ex_(ex), lib_(lib), today_(today) {
  assert(lib_.ready() && lib_.tier() == TierId::Bar && axis_lib(lib_.id) == lib_.id && "实盘: 只定轴 Bar 库");
  assert(lib_.dates.back() < today_ && fund.valid());
  const size_t A = this->A();
  all_.resize(A);
  std::iota(all_.begin(), all_.end(), size_t{0});
  // 各格分配清零 (库末日格随即读回) ∥ 续算点整读; 面板同时在建
  slots_.resize(kSlotCount);
  std::optional<FeatureSnap> snap;
  ex_.tasks(static_cast<int>(kSlotCount) + 1, [&](int i, int) {
    const size_t k = static_cast<size_t>(i);
    if (k == kSlotCount) {
      snap.emplace(lib_snap_file(lib_.id), tier_ops(TierId::Bar).snap_header(lib_, prev()));
      return;
    }
    auto s = std::make_unique<Slot>();
    s->allocate(A);
    s->reset(A);
    if (k == kPrev)
      s->load(lib_.id, prev(), A, lib_.axis.hash);
    slots_[k] = std::move(s);
  });
  ts_.reset(new Ts{std::move(*snap), std::vector<std::unique_ptr<CoreBar>>(A)});
  fund_ = fund.get();
  assert(fund_ && "实盘: 基本面面板没建成");
  resume(all_);
  const auto day = [&](size_t k, size_t d) { return Day{slots_[k].get(), A, d}; };
  cs_.reset(cs_open(lib_, *fund_, today_, day(kToday, kPendDays), day(kPrev, kPendDays - 1)));
  fed_.reset(today_, A);
}

LiveBar::~LiveBar() = default;

void LiveBar::resume(std::span<const size_t> as) {
  const size_t A = this->A();
  const Day pad{slots_[kPad].get(), A, 0}, prev{slots_[kPrev].get(), A, kPendDays - 1}, today{slots_[kToday].get(), A, kPendDays};
  std::array<Day, kPendDays> tail; // 老 → 新: 更早尾窗日全落垫格, 末个 = 库末日
  tail.fill(pad);
  tail.back() = prev;
  ex_.tasks(static_cast<int>(as.size()), [&](int i, int) {
    const size_t a = as[static_cast<size_t>(i)];
    auto c = std::make_unique<CoreBar>(*fund_, lib_.axis, a);
    c->resume(ts_->snap.record(a), tail);
    c->begin_day(today_, today);
    ts_->cores[a] = std::move(c);
  });
}

void LiveBar::advance(const Bar1mDay &src, std::span<const size_t> as, size_t m0, size_t m1) {
  constexpr size_t G = CoreBar::kGroup;
  ex_.tasks(static_cast<int>((as.size() + G - 1) / G), [&](int g, int) {
    const size_t i0 = static_cast<size_t>(g) * G, k = std::min(as.size(), i0 + G) - i0;
    std::array<CoreBar *, G> cores;
    std::array<const Bar1m *, G> bars;
    for (size_t i = 0; i < k; ++i)
      cores[i] = ts_->cores[as[i0 + i]].get(), bars[i] = src.asset(as[i0 + i]);
    CoreBar::feed(std::span<CoreBar *const>(cores.data(), k), std::span<const Bar1m *const>(bars.data(), k), m0, m1);
    for (size_t i = 0; i < k; ++i)
      cores[i]->advance(m1); // 收行 m1 − 1 (回测由下一分钟的源单位 / end_day 触发, 同序同值)
  });
}

void LiveBar::feed(Bar1mDay &src, size_t n) {
  assert(src.date == today_ && src.A == A() && n <= kRows);
  std::vector<size_t> redo; // 已推进行的源变了的资产
  size_t t0 = n_;           // 截面重算的首拍 = 最早变动的分钟
  for (const size_t a : all_)
    if (const size_t m = src.diff(fed_, a, n_); m < n_)
      redo.push_back(a), t0 = std::min(t0, m);
  if (!redo.empty()) {
    resume(redo);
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

void LiveBar::tradable(std::vector<uint8_t> &out) const {
  namespace FO = bar::L_5min_Field;
  const size_t c = closed(L_5min);
  const bool prev = c == 0;
  const size_t r = prev ? level_valid_rows(L_5min) - 1 : c - 1;
  const feature_storage_t *buy = col(L_5min, r, FO::can_buy_5min, prev), *sell = col(L_5min, r, FO::can_sell_5min, prev);
  out.resize(A());
  for (size_t a = 0; a < A(); ++a)
    out[a] = static_cast<uint8_t>((static_cast<float>(buy[a]) == 1.f ? 1 : 0) | (static_cast<float>(sell[a]) == 1.f ? 2 : 0));
}

std::string LiveBar::check() const {
  if (!FeatureRead::has_date(lib_.id, today_))
    return {};
  const size_t A = this->A();
  struct Bad {
    size_t lvl, f, n, diff;
    double max;
  };
  std::vector<Bad> bad;
  std::string out = "## " + lib_name(lib_.id) + " " + std::to_string(today_) + "\n\n实盘推进到 L_1min 行 " + std::to_string(n_) + " · 重放 " +
                    std::to_string(replays_) + " 次\n\n| 层 | 已收行 | 列 | 格 | 不同格 | 不同列 |\n|---|---|---|---|---|---|\n";
  FeatureDay::Scratch sc;
  std::vector<feature_storage_t> disk;
  for (size_t lvl = L_1min; lvl < LEVEL_COUNT; ++lvl) {
    if (!bar::Tier::has(lvl))
      continue;
    const LevelInfo &L = bar::Tier::LEVELS[lvl];
    const size_t R = closed(lvl), F = L.field_count;
    if (R == 0)
      continue;
    disk.assign(L.rows * F * A, feature_storage_t{});
    [[maybe_unused]] const FeatureDay::Status st = FeatureDay::read_layer(lib_day_file(lib_.id, today_, lvl), L, disk.data(), A, lib_.axis.hash, sc);
    assert(st == FeatureDay::Status::Ok && "对拍: 正式库今日日文件读不回");
    size_t cells = 0, diff = 0, cols = 0;
    for (size_t f = 0; f < F; ++f) {
      if (L.fields[f].kind == FeatureDataType::LB) // 标签实盘不结算
        continue;
      Bad b{lvl, f, 0, 0, 0};
      for (size_t t = 0; t < R; ++t) {
        const feature_storage_t *x = col(lvl, t, f, false), *y = disk.data() + (t * F + f) * A;
        for (size_t a = 0; a < A; ++a) {
          ++b.n;
          const bool nx = fmeta::nan(x[a]), ny = fmeta::nan(y[a]);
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
    out += "| " + std::string(level_name(lvl)) + " | " + std::to_string(R) + " | " + std::to_string(F) + " | " + std::to_string(cells) + " | " +
           std::to_string(diff) + " | " + std::to_string(cols) + " |\n";
  }
  std::ranges::sort(bad, [](const Bad &x, const Bad &y) { return x.diff * y.n > y.diff * x.n; });
  out += "\n不同格占比最高的列 (前 40):\n\n| 层 | 列 | 不同格 / 格 | 最大差 (两侧都有值) |\n|---|---|---|---|\n";
  for (size_t i = 0; i < std::min<size_t>(bad.size(), 40); ++i) {
    const Bad &b = bad[i];
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%.2f%% | %.4g", 100.0 * static_cast<double>(b.diff) / static_cast<double>(b.n), b.max);
    out += "| " + std::string(level_name(b.lvl)) + " | " + bar::Tier::LEVELS[b.lvl].fields[b.f].code + " | " + buf + " |\n";
  }
  return out + "\n";
}

const feature_storage_t *LiveBar::col(size_t lvl, size_t t, size_t f, bool prev) const {
  assert(bar::Tier::has(lvl) && f < bar::Tier::LEVELS[lvl].field_count && t < level_valid_rows(lvl));
  assert((prev || t < closed(lvl)) && "实盘: 该行今日尚未收");
  return slots_[prev ? kPrev : kToday]->data[lvl] + (t * bar::Tier::LEVELS[lvl].field_count + f) * A();
}
