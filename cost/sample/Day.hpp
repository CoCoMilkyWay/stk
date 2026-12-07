#pragma once

// 仓库的只读源: 仓库根 / A 轴 (asset_axis.json) / 逐笔日文件 (output/data/orders/YYYY/MM/YYYYMMDD.bin)
//   日文件 = [头][帧]...[FrameRef × n]: 头首三字 = magic / 头长 / 目录条数 (其后账目不读); 目录在尾部, 按 asset_id 升序
//   帧 = 一个 (资产, 当天) 的 zstd 帧, 解开即 L2::Order × count (orders/OrderFrame.hpp)

#include "orders/OrderFrame.hpp"

#include <algorithm>
#include <cassert>
#include <cctype>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <span>
#include <sstream>
#include <string>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;

// 仓库根: cwd 向上首个同时有 output/data/orders 与 cost/ 的目录
inline fs::path repo_root() {
  fs::path p = fs::current_path();
  while (!(fs::is_directory(p / "output/data/orders") && fs::is_directory(p / "cost"))) {
    assert(p != p.parent_path() && "仓库根找不到 (cwd 之上无 output/data/orders + cost/)");
    p = p.parent_path();
  }
  return p;
}

// A 轴: 下标 = asset_id (日文件目录键), 值 = 代码 "600000.SH"
inline std::vector<std::string> asset_axis(const fs::path &root) {
  std::ifstream in(root / "output/data/fundamental/asset_axis.json");
  assert(in && "asset_axis.json 打不开");
  std::stringstream ss;
  ss << in.rdbuf();
  const std::string s = ss.str();
  size_t i = s.find("\"assets\"");
  assert(i != std::string::npos && "asset_axis.json 无 assets");
  i = s.find('[', i);
  assert(i != std::string::npos);
  std::vector<std::string> codes;
  for (++i;;) {
    while (i < s.size() && (s[i] == ' ' || s[i] == '\n' || s[i] == '\r' || s[i] == '\t' || s[i] == ','))
      ++i;
    assert(i < s.size() && "asset_axis.json: assets 未闭合");
    if (s[i] == ']')
      break;
    assert(s[i] == '"' && "asset_axis.json: assets 须为字符串数组");
    const size_t j = s.find('"', i + 1);
    assert(j != std::string::npos);
    codes.emplace_back(s.substr(i + 1, j - i - 1));
    i = j + 1;
  }
  assert(!codes.empty());
  return codes;
}

// 一个 (资产, 当天) 的帧在日文件里的位置 (日文件目录项, 盘上 24 字节)
struct FrameRef {
  uint64_t offset = 0; // 帧在日文件中的字节偏移
  uint32_t asset_id = 0;
  uint32_t size = 0; // 帧字节数; 0 = 墓碑 (有结局没数据)
  L2::FrameHead head;
};
static_assert(sizeof(FrameRef) == 24, "日文件目录项必须紧凑无填充");

inline fs::path orders_day_path(const fs::path &root, int32_t ymd) {
  char b[64];
  std::snprintf(b, sizeof(b), "output/data/orders/%04d/%02d/%08d.bin", ymd / 10000, ymd / 100 % 100, ymd);
  return root / b;
}

// 盘上全部日文件的日期 (升序; .tmp 与放错位置的不认)
inline std::vector<int32_t> orders_days(const fs::path &root) {
  std::vector<int32_t> days;
  for (const auto &y : fs::directory_iterator(root / "output/data/orders")) {
    if (!y.is_directory())
      continue;
    for (const auto &m : fs::directory_iterator(y.path())) {
      if (!m.is_directory())
        continue;
      for (const auto &f : fs::directory_iterator(m.path())) {
        const std::string n = f.path().filename().string();
        if (f.is_regular_file() && n.size() == 12 && n.ends_with(".bin") && std::all_of(n.begin(), n.begin() + 8, ::isdigit)) {
          const int32_t d = std::stoi(n.substr(0, 8));
          if (orders_day_path(root, d) == f.path())
            days.push_back(d);
        }
      }
    }
  }
  std::sort(days.begin(), days.end());
  return days;
}

// 一天的日文件读端: 构造即读目录; get 凭目录项 pread 一帧再解码 (多线程共用一个 fd 并发 pread, 解码器各持一份)
class Day {
public:
  Day(const fs::path &root, int32_t ymd) : ymd_(ymd) {
    const fs::path p = orders_day_path(root, ymd);
    fd_ = ::open(p.c_str(), O_RDONLY);
    assert(fd_ >= 0 && "日文件打不开");
    struct stat st{};
    [[maybe_unused]] const int rc = ::fstat(fd_, &st);
    assert(rc == 0);
    const uint64_t size = static_cast<uint64_t>(st.st_size);
    uint32_t head[3] = {};
    assert(size >= sizeof(head));
    read_at(head, sizeof(head), 0);
    assert(head[0] == 0x544F324Cu && "不是 orders 日文件 (magic 不符)");
    const uint64_t bytes = uint64_t(head[2]) * sizeof(FrameRef);
    assert(size >= head[1] + bytes && "日文件目录越界 (截断?)");
    refs_.resize(head[2]);
    read_at(refs_.data(), bytes, size - bytes);
    for (size_t i = 0; i < refs_.size(); ++i) {
      assert((i == 0 || refs_[i - 1].asset_id < refs_[i].asset_id) && "日文件目录未按 asset_id 升序");
      assert((refs_[i].size == 0 || (refs_[i].head.count > 0 && refs_[i].offset >= head[1] && refs_[i].offset + refs_[i].size <= size - bytes)) && "日文件目录项越界");
    }
  }
  ~Day() { ::close(fd_); }
  Day(const Day &) = delete;
  Day &operator=(const Day &) = delete;

  int32_t ymd() const { return ymd_; }
  std::span<const FrameRef> refs() const { return refs_; }

  L2::FrameView get(const FrameRef &r, L2::FrameDecoder &dec) const {
    assert(r.size > 0 && "墓碑没有帧");
    char *const bytes = dec.frame_buffer(r.size);
    read_at(bytes, r.size, r.offset);
    return dec.decode({bytes, r.size, r.head});
  }

private:
  void read_at(void *dst, size_t n, uint64_t off) const {
    for (size_t got = 0; got < n;) {
      const ssize_t k = ::pread(fd_, static_cast<char *>(dst) + got, n - got, static_cast<off_t>(off + got));
      assert(k > 0 && "日文件读不全");
      got += static_cast<size_t>(k);
    }
  }

  int32_t ymd_;
  int fd_ = -1;
  std::vector<FrameRef> refs_;
};
