#include "gui/quote/services/IpPool.hpp"

#include "disk/Disk.hpp"
#include "nlohmann/json.hpp"

#include <algorithm>
#include <cassert>
#include <string_view>

namespace GUI::Quote {

using json = nlohmann::ordered_json;

namespace {

std::string base64(std::string_view s) {
  static constexpr char kAbc[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string o;
  for (size_t i = 0; i < s.size(); i += 3) {
    const size_t n = std::min<size_t>(3, s.size() - i);
    uint32_t v = 0;
    for (size_t k = 0; k < 3; ++k)
      v = v << 8 | (k < n ? static_cast<unsigned char>(s[i + k]) : 0u);
    for (size_t k = 0; k < 4; ++k)
      o += k <= n ? kAbc[v >> (18 - 6 * k) & 63] : '=';
  }
  return o;
}

} // namespace

IpPool::IpPool() {
  if (!disk::exists(disk::IpPoolFile)) {
    save();
    return;
  }
  const json j = json::parse(disk::read(disk::IpPoolFile), nullptr, false);
  assert(!j.is_discarded() && j.is_object() && "output/config/market/IP_pool.json 须是 JSON 对象");
  const auto str = [&](const char *k) { return j.value(k, std::string()); };
  id_ = str("secret_id"), key_ = str("secret_key"), user_ = str("user"), pass_ = str("pass");
  addr_ = str("ip"), got_ = j.value("got", std::time_t{0}), expire_ = j.value("expire", std::time_t{0});
  date_ = j.value("date", misc::Ymd{0}), used_ = j.value("used", 0), bad_ = j.value("bad", 0), left_ = j.value("left", -1);
  if (id_.empty())
    return;
  assert(!key_.empty() && !user_.empty() && !pass_.empty() && "IP_pool.json: 填了 secret_id 则 secret_key / user / pass 也须填");
  kdl_.emplace(id_, key_);
  auth_ = "Basic " + base64(user_ + ":" + pass_);
  if (!live(std::time(nullptr)))
    addr_.clear();
  direct_ = addr_.empty(), seq_ = 1;
}

IpStatus IpPool::status() const {
  std::lock_guard<std::mutex> lock(mu_);
  const bool today = date_ == misc::today_ymd();
  const bool up = live(std::time(nullptr));
  return {.on = kdl_.has_value(),
          .direct = !up && direct_,
          .addr = up ? addr_ : std::string(),
          .got = got_,
          .expire = expire_,
          .used = today ? used_ : 0,
          .bad = today ? bad_ : 0,
          .left = left_,
          .why = why_};
}

sina::Hop IpPool::out() const {
  const size_t c = addr_.rfind(':');
  assert(c != std::string::npos);
  return {addr_.substr(0, c), addr_.substr(c + 1), auth_, seq_};
}

std::optional<sina::Hop> IpPool::hop() {
  std::unique_lock<std::mutex> lock(mu_);
  cv_.wait(lock, [&] { return !fetching_; });
  if (live(std::time(nullptr)))
    return out();
  if (!addr_.empty()) { // 到期: 换 IP 之前先试直连
    addr_.clear(), direct_ = true, ++seq_, strikes_ = 0;
    save();
  }
  if (direct_)
    return sina::Hop{.id = seq_};
  if (std::time(nullptr) < hold_)
    return std::nullopt;
  fetching_ = true;
  lock.unlock();
  const std::optional<kdl::Got> g = kdl_->extract(); // 只本线程在用 kdl_ (fetching_)
  lock.lock();
  fetching_ = false;
  cv_.notify_all();
  const std::time_t now = std::time(nullptr);
  if (!g) {
    hold_ = now + kRetry, why_ = kdl_->why();
    return std::nullopt;
  }
  roll(misc::today_ymd());
  addr_ = g->addr, got_ = now, expire_ = now + g->secs, left_ = g->left, why_.clear();
  ++seq_, ++used_, strikes_ = 0;
  save();
  return out();
}

void IpPool::report(uint64_t id, sina::Via v) {
  std::lock_guard<std::mutex> lock(mu_);
  if (id != seq_ || (addr_.empty() && !direct_)) // 已换掉 / 已弃的出口上的在途请求
    return;
  if (v == sina::Via::Ok) {
    strikes_ = 0, chain_ = 0;
    return;
  }
  if (v == sina::Via::Busy || (v == sina::Via::Flaky && ++strikes_ < kStrikes))
    return;
  if (direct_) { // 直连不通: 下次请求提 IP
    direct_ = false, ++seq_, strikes_ = 0;
    return;
  }
  drop(std::time(nullptr));
}

void IpPool::drop(std::time_t now) {
  ++chain_;
  hold_ = chain_ >= 2 ? now + std::min(kCool << std::min(chain_ - 2, 6), kCoolCap) : 0;
  roll(misc::today_ymd());
  ++bad_;
  addr_.clear(), direct_ = true, ++seq_, strikes_ = 0;
  save();
}

void IpPool::roll(misc::Ymd today) {
  if (date_ != today)
    date_ = today, used_ = bad_ = 0;
}

void IpPool::save() const {
  const json j = {{"secret_id", id_}, {"secret_key", key_}, {"user", user_}, {"pass", pass_}, {"ip", addr_}, {"got", got_}, {"expire", expire_}, {"date", date_}, {"used", used_}, {"bad", bad_}, {"left", left_}};
  disk::write(disk::IpPoolFile, {}, j.dump(2) + "\n");
}

} // namespace GUI::Quote
