#include "data/engine/orders/Day.hpp"
#include "lib/base/os/Sys.hpp"
#include "lib/disk/Disk.hpp"

#include <algorithm>
#include <cassert>
#include <filesystem>

namespace data::orders {

namespace {

// 全 uint32 排列, 没有填充, 结构体整块读写. 字段顺序即盘上顺序; 账目即
// DayRec 原样.
struct DayFileHeader {
  static constexpr uint32_t kMagic = 0x544F324C; // 'L','2','O','T' 小端

  uint32_t magic;
  uint32_t header_size; // = sizeof(DayFileHeader)
  uint32_t n_entries;
  DayRec rec;
};
static_assert(sizeof(DayFileHeader) == 4 * 3 + sizeof(DayRec), "日文件头必须定宽无填充");

// 偏移首尾相接的一串帧并成一段整块读写, 一段最多这么大
constexpr size_t kRunCap = size_t(16) << 20;

} // namespace

// ============================================================================
// 路径
// ============================================================================

std::string archive_day_path(const std::string &dir, base::Ymd date) {
  const std::string d = base::dense(date);
  return dir + "/" + d.substr(0, 4) + "/" + d.substr(0, 6) + "/" + d + kArchiveExtension;
}

std::string orders_day_path(base::Ymd date) { return disk::path(disk::OrdersDay, {.date = date}).string(); }

std::vector<base::Ymd> orders_days() {
  std::vector<base::Ymd> days;
  for (const disk::Key &k : disk::list(disk::OrdersDay))
    days.push_back(k.date);
  return days;
}

// ============================================================================
// DayIndex
// ============================================================================

void DayIndex::settle(Outcome o, uint32_t check_flags, const FrameRef &ref) {
  assert((o == Outcome::Ok) == !ref.empty() && "DayIndex::settle: 只有 Ok 带帧");
  rec.tally(o, check_flags);
  if (settled(o))
    refs.push_back(ref);
}

const char *DayIndex::flaw(uint64_t data_end) const {
  size_t frames = 0;
  for (size_t i = 0; i < refs.size(); ++i) {
    const FrameRef &e = refs[i];
    if (i > 0 && refs[i - 1].asset_id >= e.asset_id)
      return "日文件目录: 未按 asset_id 严格升序 (同一资产两条?)";
    if (e.empty()) {
      if (e.offset != 0 || e.head.count != 0 || e.head.price_base != 0)
        return "日文件目录: 墓碑带了数据";
      continue;
    }
    if (e.head.count == 0)
      return "日文件目录: 帧的条数为 0";
    if (e.offset < sizeof(DayFileHeader) || e.offset + e.size > data_end)
      return "日文件目录: 帧越出数据区";
    ++frames;
  }
  if (rec.complete > 1)
    return "日文件账目: complete 非 0/1";
  if (rec.count(Outcome::Ok) != frames || rec.count(Outcome::Tombstone) != refs.size() - frames)
    return "日文件账目: Ok / Tombstone 与目录里的帧 / 墓碑条数不符";
  size_t tallied = 0;
  for (size_t o = 0; o < kOutcomeCount; ++o)
    tallied += rec.outcome[o];
  if (tallied > rec.total)
    return "日文件账目: 各结局之和超过分母";
  return nullptr;
}

const FrameRef *DayIndex::find(size_t asset_id) const {
  const auto it = std::lower_bound(refs.begin(), refs.end(), asset_id,
                                   [](const FrameRef &e, size_t id) { return e.asset_id < id; });
  return it != refs.end() && it->asset_id == asset_id ? &*it : nullptr;
}

// ============================================================================
// DayReader
// ============================================================================

DayReader::DayReader(base::Ymd date)
    : date_(date), fd_(base::file_open_read(orders_day_path(date).c_str())) {
  assert(fd_ >= 0 && "日文件打不开 (登记过却不存在: 扫描 / 增量判定之后有人在动 orders?)");
}

DayReader::~DayReader() {
  base::file_close(fd_);
}

const DayIndex &DayReader::index() {
  if (indexed_)
    return index_;

  // 坏件: 按布局表处置 (disk::OrdersDay = Cache: 删, 下轮扫描即当未编, 补编), 本 reader 当空日 (无帧无墓碑)
  indexed_ = true;
  const char *why = read_index();
  if (!why)
    return index_;
  disk::bad(disk::OrdersDay, {.date = date_}, why);
  index_ = DayIndex{};
  return index_;
}

const char *DayReader::read_index() {
  const uint64_t size = base::file_size(fd_);
  DayFileHeader head{};
  if (size < sizeof(head))
    return "日文件短于头";
  if (base::file_pread(fd_, &head, sizeof(head), 0) != sizeof(head))
    return "日文件头读不全";
  if (head.magic != DayFileHeader::kMagic)
    return "不是 orders 日文件 (magic 不符)";
  if (head.header_size != sizeof(DayFileHeader))
    return "日文件头长不符 (结局数 / 判据列数变了?)";
  const uint64_t refs_bytes = uint64_t(head.n_entries) * sizeof(FrameRef);
  if (size < sizeof(head) + refs_bytes)
    return "日文件目录越界 (截断?)";
  const uint64_t refs_offset = size - refs_bytes;
  index_.refs.resize(head.n_entries);
  if (base::file_pread(fd_, index_.refs.data(), refs_bytes, refs_offset) != refs_bytes)
    return "日文件目录读不全";
  index_.rec = head.rec;
  return index_.flaw(refs_offset);
}

FrameView DayReader::get(const FrameRef &ref, FrameDecoder &dec) {
  assert(!ref.empty() && "DayReader::get: 空格子没有帧");
  char *const bytes = dec.frame_buf(ref.size);
  const size_t got = base::file_pread(fd_, bytes, ref.size, ref.offset);
  assert(got == ref.size && "DayReader::get: 帧越过日文件末尾 (目录与文件不符)");
  (void)got;
  return dec.decode({bytes, ref.size, ref.head});
}

std::span<const uint32_t> DayReader::by_offset(std::span<const FrameRef> refs) {
  order_.clear();
  for (size_t i = 0; i < refs.size(); ++i)
    if (!refs[i].empty())
      order_.push_back(static_cast<uint32_t>(i));
  std::sort(order_.begin(), order_.end(),
            [&refs](uint32_t a, uint32_t b) { return refs[a].offset < refs[b].offset; });
  return order_;
}

// refs 在回调里可以被改 (adopt 就地改写偏移): 段的划分只读尚未回调过的项.
void DayReader::read_runs(std::span<const FrameRef> refs, const RunFn &fn) {
  const std::span<const uint32_t> order = by_offset(refs);
  for (size_t i = 0; i < order.size();) {
    const uint64_t begin = refs[order[i]].offset;
    uint64_t end = begin + refs[order[i]].size;
    size_t j = i + 1;
    while (j < order.size() && refs[order[j]].offset == end && end - begin + refs[order[j]].size <= kRunCap)
      end += refs[order[j++]].size;

    const size_t len = static_cast<size_t>(end - begin);
    if (buf_.size() < len)
      buf_.resize(len);
    const size_t got = base::file_pread(fd_, buf_.data(), len, begin);
    assert(got == len && "DayReader::read_runs: 帧越过日文件末尾 (目录与文件不符)");
    (void)got;
    fn(buf_.data(), len, begin, order.subspan(i, j - i));
    i = j;
  }
}

size_t DayReader::prefetch(std::span<const FrameRef> refs) {
  size_t bytes = 0;
  for (const uint32_t k : by_offset(refs)) {
    base::file_readahead(fd_, refs[k].offset, refs[k].size);
    bytes += refs[k].size;
  }
  return bytes;
}

// ============================================================================
// DayWriter
// ============================================================================

DayWriter::DayWriter(base::Ymd date) : out_(orders_day_path(date)), end_(sizeof(DayFileHeader)) {}

uint64_t DayWriter::append_bytes(const void *data, size_t size) {
  assert(out_ && "日文件已 commit, 不能再追加");
  const uint64_t off = end_.fetch_add(size, std::memory_order_relaxed);
  out_.pwrite(data, size, off);
  return off;
}

// 32 位的余量很宽: 最活跃的资产单日逐笔是百万量级, 一帧是几 MB.
FrameRef DayWriter::put(size_t asset_id, FrameEncoder &enc, const FrameView &view) {
  assert(asset_id <= UINT32_MAX && "日文件目录: A 轴下标溢出 32 位");
  const Frame frame = enc.encode(view);
  assert(frame.size > 0 && frame.head.count > 0 && "DayWriter::put: 空帧走墓碑");
  const uint64_t offset = append_bytes(frame.data, frame.size);
  return {offset, static_cast<uint32_t>(asset_id), frame.size, frame.head};
}

void DayWriter::adopt(DayReader &src, std::vector<FrameRef> &refs) {
  src.read_runs(refs, [&](const char *bytes, size_t len, uint64_t begin, std::span<const uint32_t> run) {
    const uint64_t base = append_bytes(bytes, len);
    for (const uint32_t k : run)
      refs[k].offset = base + (refs[k].offset - begin);
  });
}

void DayWriter::commit(DayIndex index) {
  assert(out_ && "日文件 commit 两次");
  std::vector<FrameRef> &refs = index.refs;
  std::sort(refs.begin(), refs.end(),
            [](const FrameRef &a, const FrameRef &b) { return a.asset_id < b.asset_id; });

  const uint64_t refs_offset = end_.load(std::memory_order_relaxed);
  [[maybe_unused]] const char *flaw = index.flaw(refs_offset);
  assert(!flaw && "日文件目录 / 账目不自洽 (DayIndex::flaw)");

  out_.pwrite(refs.data(), refs.size() * sizeof(FrameRef), refs_offset);

  assert(refs.size() <= UINT32_MAX && "日文件目录: 条数溢出 32 位");
  DayFileHeader head{};
  head.magic = DayFileHeader::kMagic;
  head.header_size = sizeof(DayFileHeader);
  head.n_entries = static_cast<uint32_t>(refs.size());
  head.rec = index.rec;
  out_.pwrite(&head, sizeof(head), 0);
  out_.done();
}

// ============================================================================
// orders::Catalog
// ============================================================================

Catalog::Catalog(std::vector<base::Ymd> days_, size_t width_)
    : days(std::move(days_)), recs(days.size()), width(width_), frames(days.size() * width_) {}

void Catalog::fill_day(size_t didx) {
  assert(didx < days.size() && "Catalog::fill_day: 行越界");
  DayReader reader(days[didx]);
  const DayIndex &index = reader.index();
  recs[didx] = index.rec;
  FrameRef *row = frames.data() + didx * width;
  for (const FrameRef &ref : index.refs) { // 帧与墓碑都进格子; 目录里没有的保持缺席
    assert(ref.asset_id < width && "日文件目录里的 A 轴下标超出帧目录宽度");
    row[ref.asset_id] = ref;
  }
}

size_t Catalog::day_idx(base::Ymd date) const { return base::index(days, date); }

Catalog Catalog::slice(std::span<const base::Ymd> dates_, std::span<const uint32_t> ids) const {
  assert(std::is_sorted(dates_.begin(), dates_.end()) && "Catalog::slice: 日期须升序");
  Catalog out(std::vector<base::Ymd>(dates_.begin(), dates_.end()), ids.size());
  for (size_t d = 0; d < out.days.size(); ++d) {
    const size_t src = day_idx(out.days[d]);
    if (src == days.size())
      continue;
    out.recs[d] = recs[src];
    FrameRef *row = out.frames.data() + d * out.width;
    for (size_t c = 0; c < ids.size(); ++c)
      row[c] = at(src, ids[c]);
  }
  return out;
}

} // namespace data::orders
