#include "live/app/service/QuoteFeed.hpp"
#include "lib/base/thread/Detach.hpp"
#include "live/engine/broker/Base.hpp"
#include "market/engine/quote/route/IpPool.hpp"

#include <mutex>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>

namespace live::app {

namespace {

using Secs = std::chrono::duration<double>;
constexpr Secs kGap{0.5}, kStale{5};

} // namespace

void merge(live::Quotes &q, const std::vector<data::api::sina::Quote> &xs) {
  for (const data::api::sina::Quote &x : xs)
    q[x.sym.substr(2)] = live::quote_of(x);
}

std::optional<live::Quotes> quotes_of(data::api::sina::Client &cl, const std::vector<live::Sec> &secs) {
  live::Quotes q;
  std::vector<std::string> syms;
  for (size_t i = 0; i < secs.size(); ++i) {
    syms.push_back(sina_sym(secs[i].code, secs[i].exch));
    if (syms.size() == static_cast<size_t>(data::api::sina::kQuoteMax) || i + 1 == secs.size()) {
      const std::optional<std::vector<data::api::sina::Quote>> got = cl.quotes(syms);
      if (!got)
        return std::nullopt;
      merge(q, *got);
      syms.clear();
    }
  }
  return q;
}

struct QuoteFeed::Stream : base::Detached {
  struct Got {
    live::Quote q;
    Clock::time_point at; // 收到于
  };
  std::unordered_map<std::string, Got> q; // 代码 → 最近收到的
};

QuoteFeed::QuoteFeed(const std::vector<live::Sec> &secs) : stream_(std::make_shared<Stream>()) {
  std::vector<live::Sec> uniq;
  std::unordered_set<std::string> seen;
  for (const live::Sec &s : secs)
    if (seen.insert(s.code).second)
      uniq.push_back(s);
  if (uniq.empty())
    return;
  base::detach(stream_, [uniq = std::move(uniq)](Stream &f) {
    data::api::sina::Client cl(data::api::sina::kQuoteHost, market::quote::ip_pool().relay());
    std::unique_lock lk(f.mu);
    while (!f.stop) {
      lk.unlock();
      std::optional<live::Quotes> got;
      std::ignore = live::guard([&] { got = quotes_of(cl, uniq); });
      const Clock::time_point now = Clock::now();
      lk.lock();
      if (got)
        for (auto &[code, q] : *got)
          f.q[code] = {std::move(q), now};
      f.cv.wait_for(lk, kGap, [&] { return f.stop; });
    }
  });
}

QuoteFeed::~QuoteFeed() { stream_->halt(); }

QuoteFeed::Snap QuoteFeed::get(const live::Sec &s) {
  {
    std::lock_guard lk(stream_->mu);
    const auto i = stream_->q.find(s.code);
    if (i != stream_->q.end())
      if (const Secs age = Clock::now() - i->second.at; age <= kStale)
        return {i->second.q, age.count(), true};
  }
  live::need(!down_ || Clock::now() - *down_ > kStale, "新浪 %.0fs 内刚取不到行情, 本单不再现取", kStale.count());
  if (!cl_)
    cl_.emplace(data::api::sina::kQuoteHost, market::quote::ip_pool().relay());
  const std::optional<live::Quotes> got = quotes_of(*cl_, {s});
  if (!got)
    down_ = Clock::now();
  live::need(got.has_value(), "新浪取不到行情");
  const auto i = got->find(s.code);
  live::need(i != got->end(), "新浪查无此码");
  return {i->second};
}

} // namespace live::app
