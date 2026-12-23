#include "market/engine/quote/route/IpPool.hpp"

#include "lib/disk/Json.hpp"

#include <algorithm>
#include <cassert>
#include <map>
#include <string_view>
#include <thread>

namespace market::quote {

namespace {

// 盘上件 output/data/quote/ip_pool.json: 当前出口与今日计数 (成员见 IpPool.hpp; 读写同一份清单)
struct IpFile {
  std::string ip;
  std::time_t got = 0, expire = 0;
  int sent = 0, ok = 0;
  base::Ymd date = 0;
  int used = 0, bad = 0, left = -1;
  bool daily = false;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(IpFile, ip, got, expire, sent, ok, date, used, bad, left, daily)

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

IpPool::IpPool() : auth_("Basic " + base64(std::string(data::api::kdl::kUser) + ":" + data::api::kdl::kPass)) {
  seq_ = 1;
  IpFile f;
  if (!disk::load_json(disk::QuoteIpPool, f)) // 无件 / 读不回 (已删): 起手直连
    return;
  addr_ = f.ip, got_ = f.got, expire_ = f.expire, sent_ = f.sent, ok_ = f.ok, date_ = f.date, used_ = f.used, bad_ = f.bad, left_ = f.left, daily_ = f.daily;
  mode_ = addr_.empty() ? Mode::Direct : Mode::Ip;
  if (const std::time_t now = std::time(nullptr); mode_ == Mode::Ip && !live(now)) // 盘上的 IP 已到期: 起手直连
    turn(Mode::Direct, now);
}

IpStatus IpPool::status() const {
  std::lock_guard<std::mutex> lock(mu_);
  const bool today = date_ == base::today_ymd(), up = live(std::time(nullptr));
  const bool direct = mode_ == Mode::Direct || (mode_ == Mode::Ip && !up); // 到期未换的 IP: 下一次请求即回直连
  return {.direct = direct,
          .addr = up ? addr_ : std::string(),
          .got = got_,
          .expire = expire_,
          .sent = up || mode_ == Mode::Direct ? sent_ : 0,
          .ok = up || mode_ == Mode::Direct ? ok_ : 0,
          .used = today ? used_ : 0,
          .bad = today ? bad_ : 0,
          .left = left_,
          .daily = daily_,
          .why = why_,
          .asking = fetching_};
}

data::api::sina::Hop IpPool::out() const {
  assert(mode_ != Mode::Want);
  if (mode_ == Mode::Direct)
    return {.id = seq_};
  const size_t c = addr_.rfind(':');
  assert(c != std::string::npos);
  return {base::http::Proxy{addr_.substr(0, c), std::stoi(addr_.substr(c + 1)), auth_}, seq_};
}

void IpPool::turn(Mode m, std::time_t now) {
  if (m != Mode::Ip)
    addr_.clear(), expire_ = 0;
  mode_ = m, got_ = now, ++seq_, sent_ = ok_ = 0;
  for (auto &[who, l] : lanes_)
    l.fail = {};
  save();
}

void IpPool::allow(bool on) {
  std::lock_guard<std::mutex> lock(mu_);
  if (on == allow_)
    return;
  allow_ = on;
  why_ = on ? std::string() : std::string("提取代理已关 (设置)");
}

void IpPool::query() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (fetching_)
      return;
    fetching_ = true;
  }
  std::thread([this] {                        // 池不析构 (ip_pool), 脱离线程持 this 不悬空
    const std::optional<int> n = kdl_.left(); // 只本线程在用 kdl_ (fetching_)
    {
      std::lock_guard<std::mutex> lock(mu_);
      fetching_ = false;
      if (n)
        left_ = *n;
      else
        why_ = kdl_.why();
      save();
    }
    cv_.notify_all();
  })
      .detach();
}

std::optional<data::api::sina::Hop> IpPool::hop() {
  std::unique_lock<std::mutex> lock(mu_);
  cv_.wait(lock, [&] { return !fetching_; });
  if (!checked_ && allow_) { // 首个请求前核对一次 (同提取: 只本线程在用 kdl_, 不持锁); 查不到的项照旧 (盘上的到期 / 末次提取的余量)
    checked_ = fetching_ = true;
    const std::string addr = mode_ == Mode::Ip ? addr_ : std::string();
    lock.unlock();
    const std::optional<int> n = kdl_.left();
    const std::optional<std::map<std::string, int>> s = addr.empty() ? std::nullopt : kdl_.secs({addr});
    lock.lock();
    fetching_ = false;
    cv_.notify_all();
    if (n)
      left_ = *n;
    if (s && mode_ == Mode::Ip && addr_ == addr) // 剩余时长以快代理为准 (0 = 已失效 → 下面即回直连)
      expire_ = std::time(nullptr) + s->at(addr);
    save();
  }
  if (const std::time_t now = std::time(nullptr); mode_ == Mode::Ip && !live(now)) // 到期: 换 IP 之前先试直连
    turn(Mode::Direct, now);
  if (mode_ != Mode::Want)
    return out();
  if (std::time(nullptr) < hold_)
    return std::nullopt;
  if (!allow_) { // 不提: 回直连再试, 下回判坏隔 kRetry
    const std::time_t now = std::time(nullptr);
    hold_ = now + kRetry;
    turn(Mode::Direct, now);
    const data::api::sina::Hop h = out();
    lock.unlock();
    moved();
    return h;
  }
  fetching_ = true;
  lock.unlock();
  const std::optional<data::api::kdl::Got> g = kdl_.extract(); // 只本线程在用 kdl_ (fetching_)
  lock.lock();
  fetching_ = false;
  cv_.notify_all();
  const std::time_t now = std::time(nullptr);
  if (!g) {
    hold_ = now + kRetry, why_ = kdl_.why();
    return std::nullopt;
  }
  roll(base::today_ymd());
  ++used_, addr_ = g->addr, expire_ = now + g->secs, left_ = g->left, daily_ = g->daily, why_.clear();
  turn(Mode::Ip, now);
  const data::api::sina::Hop h = out();
  lock.unlock();
  moved();
  return h;
}

uint64_t IpPool::join() {
  std::lock_guard<std::mutex> lock(mu_);
  lanes_.emplace(++lane_, Lane{});
  return lane_;
}

void IpPool::leave(uint64_t who) {
  std::lock_guard<std::mutex> lock(mu_);
  [[maybe_unused]] const size_t n = lanes_.erase(who);
  assert(n == 1u && "IpPool::leave: 请求方不在");
}

void IpPool::report(uint64_t who, uint64_t id, data::api::sina::Via v) {
  {
    std::lock_guard<std::mutex> lock(mu_);
    const auto it = lanes_.find(who);
    assert(it != lanes_.end() && "IpPool::report: 请求方未登记");
    Lane &l = it->second;
    if (id != seq_ || mode_ == Mode::Want) // 已换掉的出口上的在途请求
      return;
    ++sent_;
    const std::time_t now = std::time(nullptr);
    const bool bad = [&] {
      switch (v) {
      case data::api::sina::Via::Ok:
        ++ok_, l = {}, chain_ = 0;
        return false;
      case data::api::sina::Via::Busy:
        return false;
      case data::api::sina::Via::Flaky: { // 连败满 timing::kIpWindow; 已归咎过的这段连败, 只在当前出口无一成过时再归咎
        const auto t = std::chrono::steady_clock::now();
        if (l.fail == std::chrono::steady_clock::time_point{})
          l.fail = t;
        return t - l.fail >= std::chrono::seconds(timing::kIpWindow) && (!l.blamed || ok_ == 0);
      }
      case data::api::sina::Via::Dead:
        return true;
      }
      return false;
    }();
    if (!bad) {
      if (now - saved_ >= kSaveGap)
        save();
      return;
    }
    l.blamed = true;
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
  roll(base::today_ymd());
  ++bad_;
  turn(Mode::Direct, now);
}

void IpPool::roll(base::Ymd today) {
  if (date_ != today)
    date_ = today, used_ = bad_ = 0;
}

void IpPool::save() const {
  disk::write_json(disk::QuoteIpPool, {}, IpFile{addr_, got_, expire_, sent_, ok_, date_, used_, bad_, left_, daily_});
  saved_ = std::time(nullptr);
}

} // namespace market::quote
