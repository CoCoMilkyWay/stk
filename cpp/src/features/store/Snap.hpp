#pragma once

#include "lib/base/file/TmpFile.hpp"
#include "lib/base/os/Sys.hpp"
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <span>
#include <string>
#include <vector>

namespace features::store {

// ============================================================================
// 续算点 — <库>/snapshot.bin (disk::LibSnapshot), 一库一份: 库末日收盘后全部资产 TS 核的跨天态 (core::Ts::snap)
// ============================================================================
//
//   [SnapHeader][偏移 uint64 × (A + 1)][记录 × A]
//
//   记录 a = 资产 a 的核经 base::snap::Save 写出, 偏移相对记录区首 (逐条记: 读端不必知道核布局, 长短由 Load 读尽校验).
//   头 = 可续算的全部前提: 档 / 末日 (= 库清单末日) / A + 池轴指纹 (= 库清单轴) / state (状态指纹, 见 snap_header),
//     任一不符 = 本库不可续算, 只能全量 (不判废、不删: 全量清库时随库一起没).
//   写: 管线一轮跑完 (未取消) 才落, lib/base/file/TmpFile.hpp 原子替换; 读: 续算启动时整读, 各资产 rec(a) → base::snap::Load.
//   kSnapSemver: 节点 snap 清单 / 跨天口径变而成员布局没变时 +1, 旧快照即不可续算.
// ============================================================================

inline constexpr uint64_t kSnapSemver = 2;

struct SnapHeader {
  static constexpr uint64_t kMagic = 0x31504e5354414546ULL; // 'F','E','A','T','S','N','P','1' 小端

  uint64_t magic = 0;
  uint64_t tier = 0;
  uint64_t date = 0;
  uint64_t A = 0;
  uint64_t axis_hash = 0;
  uint64_t state = 0;
  bool operator==(const SnapHeader &) const = default;
};
static_assert(sizeof(SnapHeader) == 48, "续算点头必须定宽无填充");

class Snap {
public:
  // 头; 无文件 / 头读不全 / 件长与偏移表对不上 = 全零头 (与任何期望头都不等; 在而不完整 = 坏件, 由 compute::resumable 按布局表处置)
  static SnapHeader head(const std::string &path) {
    const int fd = base::file_open_read(path.c_str());
    if (fd < 0)
      return {};
    SnapHeader h;
    uint64_t end = 0; // 记录区长 = 偏移表末项
    const bool whole = base::file_pread(fd, &h, sizeof(h), 0) == sizeof(h) && h.A > 0 &&
                       base::file_pread(fd, &end, sizeof(end), sizeof(h) + h.A * sizeof(uint64_t)) == sizeof(end) &&
                       base::file_size(fd) == sizeof(h) + (h.A + 1) * sizeof(uint64_t) + end;
    base::file_close(fd);
    return whole ? h : SnapHeader{};
  }

  static void write(const std::string &path, const SnapHeader &h, std::span<const std::vector<std::byte>> recs) {
    assert(h.magic == SnapHeader::kMagic && recs.size() == h.A && "续算点: 记录数须 = A");
    std::vector<uint64_t> off(recs.size() + 1, 0);
    for (size_t a = 0; a < recs.size(); ++a) {
      assert(!recs[a].empty() && "续算点: 资产缺记录 (末日没走到?)");
      off[a + 1] = off[a] + recs[a].size();
    }
    base::TmpFile out(path);
    out.put(h);
    out.put(off.data(), off.size() * sizeof(uint64_t));
    for (const std::vector<std::byte> &r : recs)
      out.put(r.data(), r.size());
    out.done();
  }

  // 整读; 头须 == want (调用方已以 head 判过可续算)
  Snap(const std::string &path, const SnapHeader &want) {
    const int fd = base::file_open_read(path.c_str());
    assert(fd >= 0 && "续算点不在");
    SnapHeader h;
    const size_t got = base::file_pread(fd, &h, sizeof(h), 0);
    assert(got == sizeof(h) && h == want && "续算点头与本轮不符");
    (void)got;
    off_.resize(h.A + 1);
    const size_t off_got = base::file_pread(fd, off_.data(), off_.size() * sizeof(uint64_t), sizeof(h));
    assert(off_got == off_.size() * sizeof(uint64_t) && "续算点偏移表读不全");
    (void)off_got;
    blob_.resize(off_.back());
    const size_t blob_got = base::file_pread(fd, blob_.data(), blob_.size(), sizeof(h) + off_.size() * sizeof(uint64_t));
    assert(blob_got == blob_.size() && "续算点记录区读不全");
    (void)blob_got;
    base::file_close(fd);
  }

  std::span<const std::byte> rec(size_t a) const {
    assert(a + 1 < off_.size());
    return {blob_.data() + off_[a], off_[a + 1] - off_[a]};
  }
  size_t bytes() const { return blob_.size() + off_.size() * sizeof(uint64_t); }

private:
  std::vector<uint64_t> off_;
  std::vector<std::byte> blob_;
};

} // namespace features::store
