#include "misc/tick.hpp"

#include "misc/cross_platform.hpp"

#include <cstdio>
#include <deque>
#include <map>
#include <memory>
#include <string_view>
#include <vector>

namespace misc::tick {

namespace {

using Clock = std::chrono::steady_clock;

// 还原滚动区 + 清底行, 光标原位; 单次 write, 致命信号里照样能用
constexpr std::string_view kRestore = "\0337\033[r\033[999;1H\033[2K\0338";

void put(std::string_view s) { stdout_write(s.data(), s.size()); }

std::string bytes(double b) {
  char buf[24];
  if (b < 1024.0)
    std::snprintf(buf, sizeof(buf), "%.0fB", b);
  else if (b < 1024.0 * 1024.0)
    std::snprintf(buf, sizeof(buf), "%.1fKB", b / 1024.0);
  else if (b < 1024.0 * 1024.0 * 1024.0)
    std::snprintf(buf, sizeof(buf), "%.1fMB", b / (1024.0 * 1024.0));
  else
    std::snprintf(buf, sizeof(buf), "%.2fGB", b / (1024.0 * 1024.0 * 1024.0));
  return buf;
}

std::string dur(Clock::duration d) {
  const double s = std::chrono::duration<double>(d).count();
  const int n = static_cast<int>(s);
  char buf[24];
  if (n < 60)
    std::snprintf(buf, sizeof(buf), "%.1fs", s);
  else if (n < 3600)
    std::snprintf(buf, sizeof(buf), "%dm%02ds", n / 60, n % 60);
  else
    std::snprintf(buf, sizeof(buf), "%dh%02dm", n / 3600, n % 3600 / 60);
  return buf;
}

// 一步与对端的收字节计 + 速率采样窗 (只底行线程读写)
class Rx {
public:
  explicit Rx(netrx::Peer p) : meter_(p) {}

  // "↓34.2MB 1.1MB/s"; 速率 = 与最近一个 ≥ 1s 前采样的差 (连接关闭致计数回落记 0)
  std::string sample(Clock::time_point now) {
    const std::uint64_t n = meter_.received();
    win_.emplace_back(now, n);
    while (win_.size() > 1 && now - win_[1].first >= std::chrono::seconds(1))
      win_.pop_front();
    const auto &[t, n0] = win_.front();
    const double dt = std::chrono::duration<double>(now - t).count();
    const double rate = dt > 0.0 && n > n0 ? static_cast<double>(n - n0) / dt : 0.0;
    return "↓" + bytes(static_cast<double>(n)) + " " + bytes(rate) + "/s";
  }

private:
  netrx::Meter meter_;
  std::deque<std::pair<Clock::time_point, std::uint64_t>> win_;
};

struct Live {
  std::string what;
  Clock::time_point t0;
  std::shared_ptr<Rx> rx; // 有对端才有
};
std::mutex mu;
std::map<std::uint64_t, Live> live; // 在飞步, 键 = 起步序
std::uint64_t seq = 0;

void on_fatal(int sig) {
  put(kRestore);
  std::signal(sig, SIG_DFL);
  std::raise(sig);
}

} // namespace

Step::Step(std::string what, std::optional<netrx::Peer> peer) {
  std::shared_ptr<Rx> rx = peer && netrx::kSupported ? std::make_shared<Rx>(*peer) : nullptr;
  std::lock_guard lk(mu);
  id_ = seq++;
  live.emplace(id_, Live{std::move(what), Clock::now(), std::move(rx)});
}

Step::~Step() {
  std::lock_guard lk(mu);
  live.erase(id_);
}

void Step::to(std::string what) {
  std::lock_guard lk(mu);
  Live &l = live.at(id_);
  l.what = std::move(what);
  l.t0 = Clock::now();
}

Bar::Bar(std::string title) : title_(std::move(title)) {
  if (terminal_rows() < 2)
    return;
  for (std::size_t i = 0; i < std::size(kFatal); ++i)
    prev_[i] = std::signal(kFatal[i], on_fatal);
  thread_ = std::thread([this] {
    std::unique_lock lk(stop_mu_);
    int rows = 0;
    do
      draw(rows);
    while (!stop_cv_.wait_for(lk, std::chrono::milliseconds(100), [this] { return stop_; }));
  });
}

Bar::~Bar() {
  if (!thread_.joinable())
    return;
  {
    std::lock_guard lk(stop_mu_);
    stop_ = true;
  }
  stop_cv_.notify_one();
  thread_.join();
  put(kRestore);
  for (std::size_t i = 0; i < std::size(kFatal); ++i)
    std::signal(kFatal[i], prev_[i]);
}

void Bar::draw(int &rows) const {
  std::string out;
  if (const int r = terminal_rows(); r != rows) { // 首画 / 终端改高: 先换行腾出底行, 滚动区收到其上
    rows = r;
    out = "\n\0337\033[1;" + std::to_string(rows - 1) + "r\0338\033[1A";
  }
  std::vector<Live> snap; // 锁内只拷, 扫 fd / 解析域名在锁外, 不挡起步收步
  {
    std::lock_guard lk(mu);
    for (const auto &[_, l] : live)
      snap.push_back(l);
  }
  // 关自动换行画底行: 超宽截断, 不折行
  const Clock::time_point now = Clock::now();
  out += "\0337\033[" + std::to_string(rows) + ";1H\033[?7l\033[2K\033[7m " + title_ + " " +
         dur(now - t0_) + " \033[0m";
  for (const Live &l : snap) {
    const Clock::duration d = now - l.t0;
    const char *color = d >= std::chrono::seconds(60)   ? "\033[31m"
                        : d >= std::chrono::seconds(10) ? "\033[33m"
                                                        : "\033[2m";
    out += "  " + l.what + " " + color + dur(d) + "\033[0m";
    if (l.rx)
      out += " \033[2m" + l.rx->sample(now) + "\033[0m";
  }
  out += "\033[?7h\0338";
  put(out);
}

} // namespace misc::tick
