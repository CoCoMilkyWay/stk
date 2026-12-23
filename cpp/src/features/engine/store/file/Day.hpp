#pragma once

#include "features/engine/schema/Schema.hpp"
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace features::store {

// ============================================================================
// 特征日文件 — <库>/YYYY/MM/DD/features_<LVL>.bin (lib_day_file), 一天一层一个
// ============================================================================
//
//   [store::DayHeader][ColSpan × F][列载荷 × F]
//
//   头 + 目录定宽 (F = 该层列数, 编译期固定): 写端先空出, 逐列追加载荷,
//   收工回填头 + 目录, lib/base/file/TmpFile.hpp 原子发布 (半写文件不可能以正式名存在).
//   读端一次拿头 + 目录, 所请求的列按偏移升序, 首尾相接的并成一段 (≤ kRunCap)
//   一次 pread, 逐列解码直写进 dst [n][T][A] (列主序 = 落盘单位, 无中转).
//   列载荷 = 一列 [T][A] 经 Codec 编码; ColSpan.delta = 该列是否沿 T 轴
//   XOR 差分 (写端逐列按数据定, 见 write).
//   A / axis_hash = 池轴 (列 → 资产映射靠池轴顺序, 不在文件里; 读端从同一
//   config 推导同一池轴, O(1) 比对即确认列序一致); fingerprint = 字段表指纹.
//   magic (含格式版本) / 池轴 / 指纹 与读端期望不符 = 旧库 → Status 告知, 由库判废.
//   形状是编译期常量: 写端永远写满 (rows / n_fields), 文件头 T/F 只做校验.
//   IO worker 按层序落盘, 最后一层的日文件兼任本日 commit 标记 (store::Reader::has_date).
//
// 两端互逆, 共用一个 Scratch (稳态零分配):
//
//   store::DayFile::write     (path, L = level_info(tier, lvl), layer [T][F][A], A, hash, s) → 字节数
//   store::DayFile::read      (path, L, cols[n], dst [n][T][A], A, hash, s) → Status
//   store::DayFile::prefetch  (path, L, cols[n], A, hash, s)                 (只读头 + 目录, 所请求列的载荷交内核预读)
//   store::DayFile::read_layer(path, L, layer [T][F][A], A, hash, s) → Status   (整层读回, write 的逆; 续算尾窗日)
//
// 与 orders 日文件 (data/engine/orders/Day.hpp) 同形: 头 + 载荷 + 目录. 这里单写者顺序
// 追加且 F 已知, 目录放前部; orders 多 worker 并发追加, 目录只能放尾部.
// ============================================================================

// 一列载荷在日文件里的位置 + 编码参数
struct ColSpan {
  uint64_t offset;
  uint32_t size;
  uint32_t delta; // 1 = 沿 T 轴 XOR 差分
};
static_assert(sizeof(ColSpan) == 16, "特征日文件目录项必须紧凑无填充");

struct DayFile {
  struct Scratch {
    std::vector<ColSpan> dir;         // 日文件目录 [F]
    std::vector<uint32_t> order;      // 读: 所请求列下标, 按载荷偏移升序 (并段用)
    std::vector<uint8_t> buf;         // 写: 一列载荷; 读: 一段载荷 (≤ kRunCap, 单列超限则为该列)
    std::vector<FeatureFloat> column; // 写: 抽出的相邻一组列 [nf][T][A] (编码可就地改写)
  };

  enum class Status : uint8_t {
    Ok,
    Missing,  // 文件不在 (库被外部清除)
    Short,    // 文件截断: 短于头 / 目录 / 载荷 (损坏)
    Format,   // magic 不符 (旧格式版本)
    AxisSize, // 池轴大小不符
    AxisHash, // 池轴指纹不符
    Fields,   // 字段表指纹不符
  };

  static const char *why(Status s);

  // 一层一天: layer [T][F][A] 按相邻列组抽列 → 逐列编码 → 追加, 收工回填头 + 目录, rename 发布. 返回文件字节数.
  // 载荷与逐列抽取逐字节相同, 分组只改 layer 的读序.
  static size_t write(const std::string &path, const LevelInfo &L, const FeatureFloat *layer, size_t A,
                      std::uint64_t axis_hash, Scratch &s);

  // 一层一天: 读 cols[0..n) 到 dst [n][T][A] (第 i 槽 = 列 cols[i]). 头不符时 dst 不动; 载荷截断 (Short) 时 dst 可能已写一半, 调用方作废.
  static Status read(const std::string &path, const LevelInfo &L, const size_t *cols, size_t n, FeatureFloat *dst, size_t A,
                     std::uint64_t axis_hash, Scratch &s);

  // 一层一天: cols[0..n) 的载荷交内核预读进页缓存 (头 + 目录同步读, 载荷异步; 之后的 read 撞上在途页即等). 非 Ok 时不发, 留给 read 判
  static void prefetch(const std::string &path, const LevelInfo &L, const size_t *cols, size_t n, size_t A, std::uint64_t axis_hash, Scratch &s);

  // 一层一天完整: 头合 ∧ 目录所指的各列载荷都在文件内 (不解码); 续算前核尾窗日 (之后 read_layer 读不回只可能是被并发改写)
  static Status whole(const std::string &path, const LevelInfo &L, size_t A, std::uint64_t axis_hash, Scratch &s);

  // 一层一天只核头里与池轴无关的几项 (头完整 / magic / 字段表指纹): 不需库清单的池轴, 启动自检用
  static Status probe(const std::string &path, const LevelInfo &L);

  // 一层一天整层读回 layer [T][F][A] (write 的逆): 按 write 的同一列组, 一组 read 进 s.column 再散回 layer. 非 Ok 时 layer 可能已写一半, 调用方作废.
  static Status read_layer(const std::string &path, const LevelInfo &L, FeatureFloat *layer, size_t A,
                           std::uint64_t axis_hash, Scratch &s);

private:
  // 打开日文件, 核对头, 目录读进 s.dir; Ok → fd 开着 (调用方关), 否则已关
  static Status open_(const std::string &path, const LevelInfo &L, size_t A, std::uint64_t axis_hash, Scratch &s, int &fd);

  // 首尾相接的列载荷并成一段读, 一段最多这么大
  static constexpr size_t kRunCap = size_t(4) << 20;

  // 抽列分组: 一组相邻列的抽列缓冲上限 (组内列数 = 它 / 单列字节, 夹到 [1, kGatherMaxCols]).
  // 每行这组列首尾相接, 一行一段顺序读 (预取器吃得到); 单列 [T][A] 跨距 F·A, 逐列抽是 T 次冷跳.
  // 缓冲要留在 L2/L3 里给紧随的编码读; 单列就超限的层 (L_sec) 退化为逐列.
  static constexpr size_t kGatherBytes = size_t(2) << 20;
  static constexpr size_t kGatherMaxCols = 32;
  static size_t gather_group_(size_t words);

  // 抽相邻 nf 列 [f0, f0 + nf) → cols 第 j 段 [T][A] = 列 f0 + j, 同一遍数原值 / T 轴差分的非零字:
  // delta[j] = 差分零字更多才差分 (SparseCodec 载荷 ∝ 非零字数)
  static void gather_(const FeatureFloat *layer, size_t T, size_t F, size_t A, size_t f0, size_t nf,
                      FeatureFloat *cols, bool *delta);

  // gather_ 的逆: cols 第 j 段 [T][A] → layer 列 f0 + j
  static void scatter_(const FeatureFloat *cols, size_t T, size_t F, size_t A, size_t f0, size_t nf,
                       FeatureFloat *layer);
};

} // namespace features::store
