// 实盘 Bar 档一库: TS 一侧 + 骨架 (见 worker/live/LiveBar.hpp). 本 TU precise-math (同 FeedBar.cpp): Fund 缺失值 / cs_valid 依赖 NaN 比较.
#include "worker/live/LiveBar.hpp"

#include "disk/Disk.hpp"
#include "features/CoreBar.hpp"
#include "features/Panel/Fund.hpp"
#include "features/MetaFlag.hpp"
#include "features/Storage/FeatureDay.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "features/Storage/FeatureSnap.hpp"
#include "misc/exec.hpp"
#include "misc/snap.hpp"
#include "worker/compute/TierOps.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <new>
#include <string>
#include <utility>

namespace {

enum : size_t { kToday,
                kPrev,
                kPad,
                kSlotCount };

// 组宽 = 张量一条缓存行上的资产数 (同 FeedBar kGroup): 组内逐分钟轮流推进, 每条缓存行在 L1 里被组内写满
constexpr size_t kGroup = std::hardware_constructive_interference_size / sizeof(feature_storage_t);

} // namespace

struct LiveBar::Ts {
  FeatureSnap snap;
  std::vector<std::unique_ptr<CoreBar>> cores;
  misc::exec::ForkJoin ex{misc::exec::hw()};
  Ts(const std::string &path, const SnapHeader &h, size_t A) : snap(path, h), cores(A) {}
};

void LiveBar::TsDel::operator()(Ts *p) const { delete p; }

LiveBar::LiveBar(const FeatureLib &lib, misc::Ymd today, std::shared_ptr<const fund::Panel> fund)
    : lib_(lib), today_(today), fund_(std::move(fund)) {
  assert(lib_.ready() && lib_.tier() == TierId::Bar && axis_lib(lib_.id) == lib_.id && "实盘: 只定轴 Bar 库");
  assert(!lib_.dates.empty() && lib_.dates.back() < today_ && fund_);
  const SnapHeader h = tier_ops(TierId::Bar).snap_header(lib_, prev());
  const std::string path = disk::path(disk::LibSnapshot, lib_key(lib_.id)).string();
  assert(FeatureSnap::head(path) == h && "实盘: 库没有对得上的续算点 (先续算到前一交易日)");
  const size_t A = this->A();
  slots_.resize(kSlotCount);
  for (std::unique_ptr<Slot> &s : slots_) {
    s = std::make_unique<Slot>();
    s->allocate(A);
    s->reset(A);
  }
  FeatureDay::Scratch sc;
  for (size_t lvl = 0; lvl < LEVEL_COUNT; ++lvl)
    if (bar::Tier::has(lvl)) {
      [[maybe_unused]] const FeatureDay::Status st =
          FeatureDay::read_layer(lib_day_file(lib_.id, prev(), lvl), bar::Tier::LEVELS[lvl], slots_[kPrev]->data[lvl], A, lib_.axis.hash, sc);
      assert(st == FeatureDay::Status::Ok && "实盘: 库末日日文件读不回");
    }
  ts_.reset(new Ts(path, h, A));
  rebuild();
  const auto day = [&](size_t k, size_t d) { return Day{slots_[k].get(), A, d}; };
  cs_.reset(cs_open(lib_, *fund_, today_, day(kToday, kPendDays), day(kPrev, kPendDays - 1)));
  fed_.assign(A * TRADE_MINUTES_PER_DAY, Bar1m{});
  has_.assign(A, 0);
}

LiveBar::~LiveBar() = default;

void LiveBar::rebuild() {
  const size_t A = this->A();
  const Day pad{slots_[kPad].get(), A, 0}, prev{slots_[kPrev].get(), A, kPendDays - 1}, today{slots_[kToday].get(), A, kPendDays};
  std::array<Day, kPendDays> tail; // 老 → 新: 更早尾窗日全落垫格, 末个 = 库末日
  tail.fill(pad);
  tail.back() = prev;
  ts_->ex.tasks(static_cast<int>(A), [&](int i, int) {
    const size_t a = static_cast<size_t>(i);
    auto c = std::make_unique<CoreBar>(*fund_, lib_.axis, a);
    misc::snap::Load in(ts_->snap.record(a));
    c->snap(in);
    assert(in.done() && "续算点记录长于核的 snap 清单");
    c->relink(tail);
    c->begin_day(today_, today);
    ts_->cores[a] = std::move(c);
  });
}

void LiveBar::advance(const Bar1mDay &src, size_t n0, size_t n1) {
  const size_t A = this->A();
  ts_->ex.tasks(static_cast<int>((A + kGroup - 1) / kGroup), [&](int g, int) {
    const size_t a0 = static_cast<size_t>(g) * kGroup, a1 = std::min(A, a0 + kGroup);
    for (size_t m = n0; m < n1; ++m)
      for (size_t a = a0; a < a1; ++a) {
        CoreBar &c = *ts_->cores[a];
        if (const Bar1m *b = src.asset(a))
          c.compute_and_store(m, b[m]);
        else
          c.advance(m);
        c.advance(m + 1); // 收行 m (回测由下一分钟的源单位触发, 同序同值)
      }
  });
  for (size_t m = n0; m < n1; ++m)
    cs_beat(*cs_, m);
}

void LiveBar::feed(const Bar1mDay &src, size_t n) {
  const size_t A = this->A(), R = TRADE_MINUTES_PER_DAY;
  assert(src.date == today_ && src.A == A && n <= kRows);
  static constexpr Bar1m kNone{};
  bool same = true;
  for (size_t a = 0; a < A && same; ++a) {
    const Bar1m *b = src.asset(a), *f = has_[a] ? fed_.data() + a * R : nullptr;
    for (size_t m = 0; m < n_ && same; ++m)
      same = (b ? b[m] : kNone) == (f ? f[m] : kNone);
  }
  if (!same) {
    rebuild();
    n_ = 0;
    ++replays_;
  }
  if (n > n_) {
    advance(src, n_, n);
    n_ = n;
  }
  for (size_t a = 0; a < A; ++a) {
    const Bar1m *b = src.asset(a);
    has_[a] = b != nullptr;
    if (b)
      std::copy_n(b, n_, fed_.data() + a * R);
  }
}

size_t LiveBar::closed(size_t lvl) const {
  assert(lvl >= L_1min && lvl < LEVEL_COUNT);
  size_t c = 0;
  for (size_t m = 0; m < n_; ++m)
    if (MINUTE_CLOSE[m].mask >> lvl & 1u)
      c = MINUTE_CLOSE[m].row[lvl] + size_t{1};
  return c;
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
