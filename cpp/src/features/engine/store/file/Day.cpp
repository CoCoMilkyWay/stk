#include "features/engine/store/file/Day.hpp"
#include "features/engine/store/file/SparseCodec.hpp"
#include "lib/base/file/TmpFile.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/os/Sys.hpp"
#include <algorithm>
#include <cassert>

namespace features::store {

namespace {
struct DayHeader {
  static constexpr uint64_t kMagic = 0x0000325941445446; // 'F','T','D','A','Y','2' 小端

  uint64_t magic;
  uint64_t T;
  uint64_t F;
  uint64_t A;
  uint64_t axis_hash;
  uint64_t fingerprint;
};
static_assert(sizeof(DayHeader) == 48, "特征日文件头必须定宽无填充");

// 载荷不带编码标识，读写两端必须使用同一套编解码。
using Codec = SparseCodec;
} // namespace

const char *DayFile::why(Status s) {
  switch (s) {
  case Status::Ok:
    return "";
  case Status::Missing:
    return "特征库已被清除";
  case Status::Short:
    return "日文件截断 (特征库损坏)";
  case Status::Format:
    return "日文件格式版本不符 (特征库是旧格式写的)";
  case Status::AxisSize:
    return "池轴大小不符 (特征库是旧库清单写的)";
  case Status::AxisHash:
    return "池轴指纹不符 (特征库与当前库清单/asset_axis.json 列序不一致)";
  case Status::Fields:
    return "字段表指纹不符 (特征文件是旧字段表写的)";
  }
  return "?";
}

size_t DayFile::write(const std::string &path, const LevelInfo &L, const FeatureFloat *layer, size_t A,
                      std::uint64_t axis_hash, Scratch &s) {
  TRACE_N("FeatureDayWrite");
  const size_t T = L.rows, F = L.n_fields;

  base::TmpFile out(path);
  const size_t words = T * A;
  const size_t group = gather_group_(words);
  s.column.resize(group * words);
  s.dir.resize(F);
  // 列载荷攒进 s.buf 满 kRunCap 即落一次 (与读端 kRunCap 并段对仗; 单列超限的层退化为逐列).
  // 缓冲 = kRunCap + bound: flush 后游标恒 ≤ kRunCap, 列的 bound 空间一定有
  const size_t bound = Codec::bound(words);
  if (s.buf.size() < kRunCap + bound)
    s.buf.resize(kRunCap + bound);
  uint64_t end = sizeof(DayHeader) + F * sizeof(ColSpan);
  size_t stage = 0;
  const auto flush = [&] {
    if (stage > 0) {
      out.pwrite(s.buf.data(), stage, end);
      end += stage;
      stage = 0;
    }
  };
  bool delta[kGatherMaxCols];
  for (size_t f0 = 0; f0 < F; f0 += group) {
    const size_t nf = std::min(group, F - f0);
    gather_(layer, T, F, A, f0, nf, s.column.data(), delta);
    for (size_t j = 0; j < nf; ++j) {
      if (stage > 0 && stage + bound > kRunCap)
        flush();
      const size_t size = Codec::encode(s.column.data() + j * words, T, A, delta[j], s.buf.data() + stage, s.buf.size() - stage);
      assert(size <= UINT32_MAX && "单列载荷超 4GB");
      s.dir[f0 + j] = {end + stage, static_cast<uint32_t>(size), delta[j] ? 1u : 0u};
      stage += size;
    }
  }
  flush();

  const DayHeader head{DayHeader::kMagic, T, F, A, axis_hash, L.fingerprint};
  out.pwrite(&head, sizeof(head), 0);
  out.pwrite(s.dir.data(), F * sizeof(ColSpan), sizeof(head));
  out.done();
  return end;
}

DayFile::Status DayFile::read(const std::string &path, const LevelInfo &L, const size_t *cols, size_t n, FeatureFloat *dst, size_t A,
                              std::uint64_t axis_hash, Scratch &s) {
  TRACE_N("FeatureDayRead");
  const size_t T = L.rows;
  int fd = -1;
  if (const Status st = open_(path, L, A, axis_hash, s, fd); st != Status::Ok)
    return st;

  s.order.resize(n);
  for (size_t i = 0; i < n; ++i) {
    assert(cols[i] < L.n_fields && "列越界");
    s.order[i] = static_cast<uint32_t>(i);
  }
  std::sort(s.order.begin(), s.order.end(),
            [&](uint32_t a, uint32_t b) { return s.dir[cols[a]].offset < s.dir[cols[b]].offset; });

  for (size_t i = 0; i < n;) {
    const ColSpan &first = s.dir[cols[s.order[i]]];
    const uint64_t begin = first.offset;
    uint64_t end = begin + first.size;
    size_t j = i + 1;
    while (j < n && s.dir[cols[s.order[j]]].offset == end && end - begin + s.dir[cols[s.order[j]]].size <= kRunCap)
      end += s.dir[cols[s.order[j++]]].size;

    {
      TRACE_N("ReadRun");
      const size_t len = static_cast<size_t>(end - begin);
      if (s.buf.size() < len)
        s.buf.resize(len);
      if (base::file_pread(fd, s.buf.data(), len, begin) != len) { // 载荷越过文件末尾 (目录与文件不符)
        base::file_close(fd);
        return Status::Short;
      }
    }

    TRACE_N("CodecDecode");
    for (; i < j; ++i) {
      const size_t slot = s.order[i];
      const ColSpan &ref = s.dir[cols[slot]];
      Codec::decode(s.buf.data() + (ref.offset - begin), ref.size, dst + slot * T * A, T, A, ref.delta != 0);
    }
  }
  base::file_close(fd);
  return Status::Ok;
}

void DayFile::prefetch(const std::string &path, const LevelInfo &L, const size_t *cols, size_t n, size_t A, std::uint64_t axis_hash, Scratch &s) {
  int fd = -1;
  if (open_(path, L, A, axis_hash, s, fd) != Status::Ok)
    return;
  for (size_t i = 0; i < n; ++i) {
    assert(cols[i] < L.n_fields && "列越界");
    base::file_readahead(fd, s.dir[cols[i]].offset, s.dir[cols[i]].size);
  }
  base::file_close(fd);
}

DayFile::Status DayFile::whole(const std::string &path, const LevelInfo &L, size_t A, std::uint64_t axis_hash, Scratch &s) {
  int fd = -1;
  if (const Status st = open_(path, L, A, axis_hash, s, fd); st != Status::Ok)
    return st;
  const uint64_t n = base::file_size(fd);
  base::file_close(fd);
  for (size_t f = 0; f < L.n_fields; ++f)
    if (s.dir[f].offset + s.dir[f].size > n)
      return Status::Short;
  return Status::Ok;
}

DayFile::Status DayFile::probe(const std::string &path, const LevelInfo &L) {
  const int fd = base::file_open_read(path.c_str());
  if (fd < 0)
    return Status::Missing;
  DayHeader head{};
  const size_t got = base::file_pread(fd, &head, sizeof(head), 0);
  base::file_close(fd);
  return got != sizeof(head)                 ? Status::Short
         : head.magic != DayHeader::kMagic   ? Status::Format
         : head.fingerprint != L.fingerprint ? Status::Fields
                                             : Status::Ok;
}

DayFile::Status DayFile::read_layer(const std::string &path, const LevelInfo &L, FeatureFloat *layer, size_t A,
                                    std::uint64_t axis_hash, Scratch &s) {
  TRACE_N("FeatureDayReadLayer");
  const size_t T = L.rows, F = L.n_fields, words = T * A;
  const size_t group = gather_group_(words);
  s.column.resize(group * words);
  size_t cols[kGatherMaxCols];
  for (size_t f0 = 0; f0 < F; f0 += group) {
    const size_t nf = std::min(group, F - f0);
    for (size_t j = 0; j < nf; ++j)
      cols[j] = f0 + j;
    if (const Status st = read(path, L, cols, nf, s.column.data(), A, axis_hash, s); st != Status::Ok)
      return st;
    scatter_(s.column.data(), T, F, A, f0, nf, layer);
  }
  return Status::Ok;
}

DayFile::Status DayFile::open_(const std::string &path, const LevelInfo &L, size_t A, std::uint64_t axis_hash, Scratch &s, int &fd) {
  TRACE_N("ReadHeader");
  const size_t F = L.n_fields;
  fd = base::file_open_read(path.c_str());
  if (fd < 0)
    return Status::Missing;
  DayHeader head{};
  const size_t got = base::file_pread(fd, &head, sizeof(head), 0);
  Status st = got != sizeof(head)                 ? Status::Short
              : head.magic != DayHeader::kMagic   ? Status::Format
              : head.A != A                       ? Status::AxisSize
              : head.axis_hash != axis_hash       ? Status::AxisHash
              : head.fingerprint != L.fingerprint ? Status::Fields
              : head.T != L.rows || head.F != F   ? Status::Format // 落盘形状恒为满 (rows / n_fields)
                                                  : Status::Ok;
  if (st == Status::Ok) {
    s.dir.resize(F);
    if (base::file_pread(fd, s.dir.data(), F * sizeof(ColSpan), sizeof(head)) != F * sizeof(ColSpan))
      st = Status::Short;
  }
  if (st != Status::Ok) {
    base::file_close(fd);
    fd = -1;
  }
  return st;
}

size_t DayFile::gather_group_(size_t words) {
  return std::clamp<size_t>(kGatherBytes / (words * sizeof(FeatureFloat)), 1, kGatherMaxCols);
}

void DayFile::gather_(const FeatureFloat *layer, size_t T, size_t F, size_t A, size_t f0, size_t nf,
                      FeatureFloat *cols, bool *delta) {
  assert(nf >= 1 && nf <= kGatherMaxCols && f0 + nf <= F);
  const uint16_t *src = reinterpret_cast<const uint16_t *>(layer) + f0 * A;
  uint16_t *dst = reinterpret_cast<uint16_t *>(cols);
  const size_t stride = F * A, words = T * A;
  size_t nz_raw[kGatherMaxCols] = {}, nz_delta[kGatherMaxCols] = {};
  for (size_t j = 0; j < nf; ++j) {
    const uint16_t *row = src + j * A;
    uint16_t *out = dst + j * words;
    for (size_t a = 0; a < A; ++a) {
      const uint16_t v = row[a];
      out[a] = v;
      nz_raw[j] += v != 0;
    }
    nz_delta[j] = nz_raw[j];
  }
  for (size_t t = 1; t < T; ++t) {
    for (size_t j = 0; j < nf; ++j) {
      const uint16_t *row = src + t * stride + j * A;
      uint16_t *out = dst + j * words + t * A;
      const uint16_t *prev = out - A;
      size_t raw = 0, dif = 0;
      for (size_t a = 0; a < A; ++a) {
        const uint16_t v = row[a];
        out[a] = v;
        raw += v != 0;
        dif += (v ^ prev[a]) != 0;
      }
      nz_raw[j] += raw;
      nz_delta[j] += dif;
    }
  }
  for (size_t j = 0; j < nf; ++j)
    delta[j] = nz_delta[j] < nz_raw[j];
}

void DayFile::scatter_(const FeatureFloat *cols, size_t T, size_t F, size_t A, size_t f0, size_t nf,
                       FeatureFloat *layer) {
  for (size_t t = 0; t < T; ++t)
    for (size_t j = 0; j < nf; ++j)
      std::copy_n(cols + (j * T + t) * A, A, layer + (t * F + f0 + j) * A);
}

} // namespace features::store
