#include "gui/quote/services/IpPool.hpp"

#include "disk/Disk.hpp"
#include "nlohmann/json.hpp"

#include <algorithm>
#include <cassert>
#include <string_view>

namespace GUI::Quote {

using json = nlohmann::ordered_json;

namespace {

constexpr int kSaveGap = 10; // 只是请求计数变了: 至多这么久落一次盘 [s]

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
  sent_ = j.value("sent", 0), ok_ = j.value("ok", 0);
  date_ = j.value("date", misc::Ymd{0}), used_ = j.value("used", 0), bad_ = j.value("bad", 0), left_ = j.value("left", -1);
  if (id_.empty())
    return;
  assert(!key_.empty() && !user_.empty() && !pass_.empty() && "IP_pool.json: 填了 secret_id 则 secret_key / user / pass 也须填");
  kdl_.emplace(id_, key_);
  auth_ = "Basic " + base64(user_ + ":" + pass_);
  seq_ = 1;
  mode_ = addr_.empty() ? Mode::Direct : Mode::Ip;
  if (const std::time_t now = std::time(nullptr); mode_ == Mode::Ip && !live(now)) // 盘上的 IP 已到期: 起手直连
    turn(Mode::Direct, now);
}

IpStatus IpPool::status() const {
  std::lock_guard<std::mutex> lock(mu_);
  const bool today = date_ == misc::today_ymd(), up = live(std::time(nullptr));
  const bool direct = mode_ == Mode::Direct || (mode_ == Mode::Ip && !up); // 到期未换的 IP: 下一次请求即回直连
  return {.on = on(),
          .direct = direct,
          .addr = up ? addr_ : std::string(),
          .got = got_,
          .expire = expire_,
          .sent = up || mode_ == Mode::Direct ? sent_ : 0,
          .ok = up || mode_ == Mode::Direct ? ok_ : 0,
          .used = today ? used_ : 0,
          .bad = today ? bad_ : 0,
          .left = left_,
          .why = why_};
}

sina::Hop IpPool::out() const {
  assert(mode_ != Mode::Want);
  if (mode_ == Mode::Direct)
    return {.id = seq_};
  const size_t c = addr_.rfind(':');
  assert(c != std::string::npos);
  return {addr_.substr(0, c), addr_.substr(c + 1), auth_, seq_};
}

void IpPool::turn(Mode m, std::time_t now) {
  if (m != Mode::Ip)
    addr_.clear(), expire_ = 0;
  mode_ = m, got_ = now, ++seq_, sent_ = ok_ = 0, fail_ = {};
  save();
}

std::optional<sina::Hop> IpPool::hop() {
  std::unique_lock<std::mutex> lock(mu_);
  cv_.wait(lock, [&] { return !fetching_; });
  if (const std::time_t now = std::time(nullptr); mode_ == Mode::Ip && !live(now)) // 到期: 换 IP 之前先试直连
    turn(Mode::Direct, now);
  if (mode_ != Mode::Want)
    return out();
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
  ++used_, addr_ = g->addr, expire_ = now + g->secs, left_ = g->left, why_.clear();
  turn(Mode::Ip, now);
  const sina::Hop h = out();
  lock.unlock();
  moved();
  return h;
}

void IpPool::report(uint64_t id, sina::Via v) {
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (id != seq_ || mode_ == Mode::Want) // 已换掉的出口上的在途请求
      return;
    ++sent_;
    const std::time_t now = std::time(nullptr);
    const bool bad = [&] {
      switch (v) {
      case sina::Via::Ok:
        ++ok_, fail_ = {}, chain_ = 0;
        return false;
      case sina::Via::Busy:
        return false;
      case sina::Via::Flaky: {
        const auto t = std::chrono::steady_clock::now();
        if (fail_ == std::chrono::steady_clock::time_point{})
          fail_ = t;
        return t - fail_ >= std::chrono::seconds(kWindow);
      }
      case sina::Via::Dead:
        return true;
      }
      return false;
    }();
    if (!bad) {
      if (now - saved_ >= kSaveGap)
        save();
      return;
    }
    if (mode_ == Mode::Direct)
      turn(Mode::Want, now);
    else
      drop(now);
  }
  moved();
}

int IpPool::listen(std::function<void()> f) {
  std::lock_guard<std::mutex> lock(ear_mu_);
  ears_.emplace_back(ear_, std::move(f));
  return ear_++;
}

void IpPool::unlisten(int ear) {
  std::lock_guard<std::mutex> lock(ear_mu_);
  [[maybe_unused]] const size_t n = std::erase_if(ears_, [&](const auto &e) { return e.first == ear; });
  assert(n == 1u && "IpPool::unlisten: 凭据不在");
}

void IpPool::moved() {
  std::lock_guard<std::mutex> lock(ear_mu_);
  for (const auto &[ear, f] : ears_)
    f();
}

IpPool &ip_pool() {
  static IpPool *const p = new IpPool();
  return *p;
}

void IpPool::drop(std::time_t now) {
  ++chain_;
  hold_ = chain_ >= 2 ? now + std::min(kCool << std::min(chain_ - 2, 6), kCoolCap) : 0;
  roll(misc::today_ymd());
  ++bad_;
  turn(Mode::Direct, now);
}

void IpPool::roll(misc::Ymd today) {
  if (date_ != today)
    date_ = today, used_ = bad_ = 0;
}

void IpPool::save() const {
  const json j = {{"secret_id", id_}, {"secret_key", key_}, {"user", user_}, {"pass", pass_}, {"ip", addr_}, {"got", got_}, {"expire", expire_}, {"sent", sent_}, {"ok", ok_}, {"date", date_}, {"used", used_}, {"bad", bad_}, {"left", left_}};
  disk::write(disk::IpPoolFile, {}, j.dump(2) + "\n");
  saved_ = std::time(nullptr);
}

} // namespace GUI::Quote
