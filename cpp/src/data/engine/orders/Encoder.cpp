#include "data/engine/orders/Encoder.hpp"
#include "lib/base/log/Log.hpp"
#include "lib/rule/Sec.hpp"
#include <algorithm>
#include <cassert>
#include <cstring>

namespace data::orders {

// ============================================================================
// 一. 底层工具
// ============================================================================

namespace {

// 每次读取消费一列及其逗号. 行末有逗号时仍有一列 (空值), 不能用 pos == end 判缺列.
class CsvCursor {
public:
  explicit CsvCursor(std::string_view line) : pos_(line.data()), end_(pos_ + line.size()) {}

  bool has_field() const { return has_field_; }

  std::string_view text() {
    const char *start = pos_;
    while (pos_ < end_ && *pos_ != ',')
      ++pos_;
    const std::string_view field(start, static_cast<size_t>(pos_ - start));
    advance();
    return field;
  }

  void skip(size_t n = 1) {
    for (size_t i = 0; i < n; ++i)
      text();
  }

  char flag(char empty) {
    const auto field = text();
    return field.empty() ? empty : field.front();
  }

  // 日期、时刻、委托号取整列中的数字, 忽略分隔符.
  template <typename T>
  T integer() {
    T value = 0;
    while (pos_ < end_ && *pos_ != ',') {
      const char c = *pos_++;
      if (c >= '0' && c <= '9')
        value = value * 10 + static_cast<T>(c - '0');
    }
    advance();
    return value;
  }

  // 价量只取前导空白后的整数部分. 指数标记只可能在这个前缀之后.
  uint64_t numeric(bool *scientific = nullptr) {
    while (pos_ < end_ && (*pos_ == ' ' || *pos_ == '\t' || *pos_ == '\n' || *pos_ == '\r' || *pos_ == '\0'))
      ++pos_;
    uint64_t value = 0;
    while (pos_ < end_ && *pos_ >= '0' && *pos_ <= '9') {
      value = value * 10 + (*pos_ - '0');
      ++pos_;
    }
    while (pos_ < end_ && *pos_ != ',') {
      if (scientific && (*pos_ == 'e' || *pos_ == 'E'))
        *scientific = true;
      ++pos_;
    }
    advance();
    return value;
  }

  uint32_t price(bool *scientific = nullptr) {
    // 0.0001 元 → 分. 不限价哨兵可达亿元, 先在 64 位里钳住再窄化.
    return clamp_to_bound(numeric(scientific) / 100, kPriceBound);
  }

private:
  void advance() {
    has_field_ = pos_ < end_;
    if (has_field_)
      ++pos_;
  }

  const char *pos_;
  const char *const end_;
  bool has_field_ = true;
};

// 代码字段 ("000001.SZ") 的交易所: 按后缀 (lib/rule/Sec.hpp exch_named); 不成形 = kExchCount.
//
// 不成形只可能来自损坏的源数据: unrar 对成员报 CRC 失败时仍会吐出字节, 解出来的
// 行会整体错位粘连, 代码字段因此不成形. 解析边界拿它与本资产的交易所比对, 不符
// 的行挑出来计数; 资产自己的代码 (begin) 必须成形, 那里 assert.
inline rule::Exch field_exch(std::string_view code) {
  return code.size() >= 3 && code[code.size() - 3] == '.' ? rule::exch_named(code.substr(code.size() - 2)) : rule::kExchCount;
}

// 委托: 深市全是挂单; 沪市 D/d = 撤单, 其余 (A/a) = 挂单
inline data::orders::OrderType order_type_of(const CSVOrder &csv, bool szse) {
  return (!szse && (csv.order_type == 'D' || csv.order_type == 'd')) ? data::orders::kCancel : data::orders::kMaker;
}

// 成交: 深市成交代码 C = 撤单, 其余 = 主动成交
inline data::orders::OrderType order_type_of(const CSVTrade &csv, bool szse) {
  return (szse && csv.trade_code == 'C') ? data::orders::kCancel : data::orders::kTaker;
}

// 方向: false = 买 (B), true = 卖 (S)
inline data::orders::OrderDirection dir_of(char side_flag) {
  return (side_flag == 'S' || side_flag == 's') ? data::orders::kAsk : data::orders::kBid;
}

} // namespace

// ============================================================================
// 二. CSV 解析 (串 → 中间结构)
// ============================================================================

// CSV 一行切成 string_view 字段 (零拷贝, 零分配)
size_t Encoder::split_csv_line(std::string_view line, std::string_view (&fields)[kCsvFields]) {
  const char *pos = line.data();
  const char *const end = pos + line.size();
  size_t n = 0;
  for (;;) {
    const char *comma = static_cast<const char *>(std::memchr(pos, ',', static_cast<size_t>(end - pos)));
    const char *field_end = comma == nullptr ? end : comma;
    if (n < kCsvFields)
      fields[n] = std::string_view(pos, static_cast<size_t>(field_end - pos));
    ++n;
    if (comma == nullptr)
      return n;
    pos = comma + 1;
  }
}

uint32_t Encoder::parse_tick(uint32_t time_int) {
  const uint32_t ms = time_int % 1000;
  time_int /= 1000;
  const uint32_t sec = time_int % 100;
  time_int /= 100;
  const uint32_t min = time_int % 100;
  const uint32_t hour = time_int / 100;

  return make_tick(clamp_to_bound(hour, kHourBound), clamp_to_bound(min, kMinuteBound),
                   clamp_to_bound(sec, kSecondBound), clamp_to_bound(ms / 10, kMillisecondBound));
}

namespace {

// Helper: 逐行回调解析内存里的整块 CSV.
//
// encode 的 CSV 来自 unrar p 管道, 不落盘 (见 data/engine/archive/Archive.hpp), 所以这里只有
// 内存版, 没有文件版. 跳过表头行, 跳过空行.
//
// 编码: 原 CSV 是 GBK, 但中文只出现在被跳过的表头里 — 所有被解析的字段
// (代码/日期/时间/价量) 都是 ASCII, 按字节切分即可, 无需转码.
//
// 传给 parse_fn 的是 string_view, 零拷贝: 行内容直接指向输入缓冲.
template <typename ParseFn>
bool parse_csv_buf(const char *data, size_t len, ParseFn parse_fn) {
  if (data == nullptr || len == 0)
    return false;

  const char *const end = data + len;
  const char *pos = data;

  // 只探到第一个行结束符, CRLF 和裸 CR 都按 CR 分行.
  const char *first = data;
  while (first < end && *first != '\r' && *first != '\n')
    ++first;
  if (first == end)
    return false;
  const char delim = *first;

  auto next_line = [&](std::string_view &out) -> bool {
    // 跳过上一行残留的另一半分隔符 (CRLF 的 '\n') 以及空行
    while (pos < end && (*pos == '\r' || *pos == '\n'))
      ++pos;
    if (pos >= end)
      return false;
    const char *nl =
        static_cast<const char *>(std::memchr(pos, delim, static_cast<size_t>(end - pos)));
    const char *line_end = (nl == nullptr) ? end : nl;
    const char *trimmed = line_end;
    while (trimmed > pos && (trimmed[-1] == '\r' || trimmed[-1] == '\n'))
      --trimmed;
    out = std::string_view(pos, static_cast<size_t>(trimmed - pos));
    pos = (nl == nullptr) ? end : nl + 1;
    return true;
  };

  std::string_view line;
  if (!next_line(line)) // 表头
    return false;

  size_t n_lines = 0;
  while (next_line(line)) {
    parse_fn(line);
    n_lines++;
  }

  return n_lines > 0;
}

// 委托、成交的前五列相同. 盘后固定价格交易不入簿, 但截断行仍算源损坏.
bool read_prefix(CsvCursor &c, bool szse, uint32_t &time, size_t min_fields, size_t &bad_lines) {
  const auto code = c.text();
  c.skip(2);
  time = c.integer<uint32_t>();
  if (time >= kAuctionCloseTime) {
    c.skip(min_fields - 4 - 1); // 已读四列, 跳到最后一列判缺列
    if (!c.has_field())
      ++bad_lines;
    return false;
  }
  if (field_exch(code) != (szse ? rule::kExchSz : rule::kExchSh)) {
    ++bad_lines;
    return false;
  }
  c.skip();
  return true;
}

void parse_order_line(std::string_view line, bool szse, std::vector<CSVOrder> &orders,
                      size_t &bad_lines, size_t &n_sci) {
  CsvCursor c(line);
  CSVOrder order = {};
  if (!read_prefix(c, szse, order.time, 10, bad_lines))
    return;
  order.exch_order_id = c.integer<uint64_t>();
  order.order_type = c.flag(' ');
  if (order.order_type == ' ' || order.order_type == '\0')
    order.order_type = szse ? '0' : 'A';
  order.order_side = c.flag(' ');
  if (order.order_side == '\0')
    order.order_side = ' ';

  bool scientific = false;
  order.price = c.price(&scientific);
  if (!c.has_field()) {
    ++bad_lines;
    return;
  }
  order.volume = static_cast<uint32_t>(c.numeric());
  if (scientific)
    ++n_sci;
  orders.push_back(order);
}

void parse_trade_line(std::string_view line, bool szse, std::vector<CSVTrade> &trades,
                      size_t &bad_lines, size_t &n_sci) {
  CsvCursor c(line);
  CSVTrade trade = {};
  if (!read_prefix(c, szse, trade.time, 12, bad_lines))
    return;
  const char code = c.flag('0');
  trade.trade_code = szse ? code : '0';
  c.skip();
  trade.bs_flag = c.flag(' ');

  bool scientific = false;
  trade.price = c.price(&scientific);
  trade.volume = static_cast<uint32_t>(c.numeric());
  trade.ask_order_id = c.integer<uint64_t>();
  if (!c.has_field()) {
    ++bad_lines;
    return;
  }
  trade.bid_order_id = c.integer<uint64_t>();
  if (scientific)
    ++n_sci;

  // BS flag: 深市撤单的源字段为空, 按非零 id 侧补齐 —— 之后与委托的 order_side 同一解法
  if (szse && (trade.bs_flag == ' ' || trade.bs_flag == '\0'))
    trade.bs_flag = (trade.bid_order_id != 0) ? 'B' : 'S';
  trades.push_back(trade);
}

// 行情.csv 的字段布局. 只取校验用得上的.
// 快照行的最小字段数. 取得比实际读到的列 (最低价, 下标 14) 宽得多 —— 它同时
// 当作行完整性的门槛: 列数不足说明这行是截断的, 不该拿来当真值.
constexpr size_t kMarketFieldCount = 61;
constexpr size_t kMarketDate = 2;
constexpr size_t kMarketLastPrice = 4;
constexpr size_t kMarketCumVolume = 11;
constexpr size_t kMarketCumTurnover = 12;
constexpr size_t kMarketHigh = 13;
constexpr size_t kMarketLow = 14;

// kMarketTurnoverBrokenYuan 的文本形式, 只算一次 —— numeric 不认
// 负号, 判定"卡死哨兵值"只能在换算前拿原始字段文本直接比对.
const std::string kTurnoverBrokenText = std::to_string(kMarketTurnoverBrokenYuan);
} // namespace

static_assert(kMarketLow < Encoder::kCsvFields, "行情.csv 要读的列超出了定长切片");

bool Encoder::parse_market_tail(const char *data, size_t len, MarketSummary &summary) {
  summary = MarketSummary{};
  if (data == nullptr || len == 0)
    return false;

  // 从尾部往前逐行回扫. 停牌日的 行情.csv 只有表头, 回扫到表头就停 —— 表头
  // 的"自然日"列不含数字, 读出 0, 以此与数据行区分.
  //
  // 但"最后一行"不等于"收盘行": 部分板块收盘后还会再推若干行占位快照, 其当日
  // 累计量与成交额都是 0. 取到这种行, 当日累计量就成了 0, 逐笔累加与它的差恰好
  // 等于全天成交量. 所以要一直回扫到累计量非零的那一行.
  //
  // 全程没有非零行时退回末行 (have_fallback): 那是真的一天没有成交, 让它与
  // Σ逐笔成交量=0 对上, 而不是误报成 kMarketAbsent.
  bool have_fallback = false;
  const char *line_end = data + len;
  while (line_end > data) {
    while (line_end > data && (line_end[-1] == '\n' || line_end[-1] == '\r'))
      --line_end;
    if (line_end == data)
      break;

    const char *line_begin = line_end;
    while (line_begin > data && line_begin[-1] != '\n' && line_begin[-1] != '\r')
      --line_begin;

    const std::string_view line(line_begin, static_cast<size_t>(line_end - line_begin));
    std::string_view fields[kCsvFields];
    const auto field = [&](size_t i) { return CsvCursor(fields[i]); };
    if (split_csv_line(line, fields) >= kMarketFieldCount && field(kMarketDate).integer<uint32_t>() != 0) {
      const auto cum_volume = field(kMarketCumVolume).numeric();
      if (cum_volume != 0 || !have_fallback) {
        summary.valid = true;
        summary.last_price = field(kMarketLastPrice).price();
        summary.high = field(kMarketHigh).price();
        summary.low = field(kMarketLow).price();
        summary.cum_volume = cum_volume;
        // numeric 只认数字, 不认负号 —— 卡死哨兵值 (-2147483648) 会被
        // 它读成 0, 所以要在换算前拿原始字段文本单独判一次.
        summary.turnover_broken = fields[kMarketCumTurnover] == kTurnoverBrokenText;
        summary.cum_turnover = field(kMarketCumTurnover).numeric();
        summary.turnover_capped = summary.cum_turnover == kMarketTurnoverCapYuan;
        if (cum_volume != 0)
          return true;
        have_fallback = true; // 记下末行, 继续往前找真正的收盘行
      }
    }

    line_end = line_begin;
  }

  return summary.valid;
}

// ============================================================================
// 三. 转换 (CSV 结构 → 逐笔帧)
// ============================================================================

Order Encoder::csv_to_order(const CSVOrder &csv, uint32_t price_base, bool szse) {
  Order order = {};
  order.tick = parse_tick(csv.time);
  order.order_type = order_type_of(csv, szse);
  order.order_dir = dir_of(csv.order_side);
  order.price = park_price(csv.price, price_base);
  order.volume = clamp_to_bound(csv.volume, kVolumeBound);

  // 委托只有本方一侧 id
  const uint32_t id = clamp_to_bound(csv.exch_order_id, kOrderIdBound);
  order.bid_order_id = order.order_dir == data::orders::kBid ? id : 0;
  order.ask_order_id = order.order_dir == data::orders::kAsk ? id : 0;
  return order;
}

Order Encoder::csv_to_trade(const CSVTrade &csv, uint32_t price_base, bool szse) {
  Order order = {};
  order.tick = parse_tick(csv.time);
  order.order_type = order_type_of(csv, szse);
  order.order_dir = dir_of(csv.bs_flag);
  order.price = park_price(csv.price, price_base);
  order.volume = clamp_to_bound(csv.volume, kVolumeBound);

  // 成交两侧 id 都有
  order.bid_order_id = clamp_to_bound(csv.bid_order_id, kOrderIdBound);
  order.ask_order_id = clamp_to_bound(csv.ask_order_id, kOrderIdBound);
  return order;
}

// ============================================================================
// 四. 帧内排序 (时刻 → 优先级 → 源序)
// ============================================================================

// 帧序键: [tick 32bit][优先级 2bit][源序下标 30bit]. 源序 = 委托在前, 成交在后.
// tick 的整数序即时间序 (见 make_tick). 下标兜底使键两两不等, 排序结果与 std::sort
// 的实现无关 —— 同一份输入永远编出同一个帧. 优先级 maker → taker → cancel.
// 键直接从中间结构算, 与 csv_to_order / csv_to_trade 同一套 tick / 类型解法.
constexpr size_t kFrameKeyIndexBits = 30;

namespace {

template <typename CSV>
inline uint64_t frame_key(const CSV &csv, bool szse, size_t idx) {
  const OrderType type = order_type_of(csv, szse);
  const uint64_t priority = type == kMaker ? 0 : type == kTaker ? 1
                                             : type == kCancel  ? 2
                                                                : 3;
  return (uint64_t(Encoder::parse_tick(csv.time)) << 32) | (priority << kFrameKeyIndexBits) | idx;
}

} // namespace

// ============================================================================
// 五. 对外 (begin → feed … → finish)
// ============================================================================

Encoder::Encoder(size_t est_orders) {
  // 解析/合并中间结果 (每个 worker 复用一份, 见 hpp)
  csv_orders_.reserve(est_orders);
  csv_trades_.reserve(est_orders);
  keys_.reserve(est_orders * 2);
  sorted_.reserve(est_orders * 2);
}

// 复用成员缓冲: 一个 worker 顺序处理成千上万个 (资产, 日期), 每次重新分配这几个
// vector 就是几千万次 malloc. clear() 保留容量.
void Encoder::begin(const std::string &code_ex) {
  const rule::Exch exch = field_exch(code_ex);
  assert((exch == rule::kExchSz || exch == rule::kExchSh) && "begin: 资产代码必须以 .SZ / .SH 结尾");
  szse_ = exch == rule::kExchSz;

  csv_orders_.clear();
  csv_trades_.clear();
  keys_.clear();
  sorted_.clear();
  bad_line_count_ = 0;
  sci_price_count_ = 0;
  market_ = MarketSummary{};
  report_ = ValidationReport{};
}

void Encoder::feed(Member member, const char *data, size_t len) {
  if (len == 0)
    return;
  switch (member) {
  case Member::Order:
    parse_csv_buf(data, len, [this](std::string_view line) {
      parse_order_line(line, szse_, csv_orders_, bad_line_count_, sci_price_count_);
    });
    return;
  case Member::Trade:
    parse_csv_buf(data, len, [this](std::string_view line) {
      parse_trade_line(line, szse_, csv_trades_, bad_line_count_, sci_price_count_);
    });
    return;
  case Member::Market:
    parse_market_tail(data, len, market_);
    return;
  }
  assert(false && "feed: 未覆盖的 Member");
}

FrameView Encoder::orders() const {
  return {sorted_.data(), {static_cast<uint32_t>(sorted_.size()), report_.price_base}};
}

Outcome Encoder::finish(const std::string &tag) {
  // 源损坏优先于一切: 有坏行就整个 (资产, 日期) 作废, 不产出半真半假的
  // 产物 —— 部分数据会静默污染下游特征. 日志带上资产与坏行数, 人工修好源
  // 文件后, 下次增量因为既无帧也无墓碑而自动重来.
  if (bad_line_count_ > 0) {
    base::log::log("encoding", "[CORRUPT SOURCE] " + tag + " has " +
                                   std::to_string(bad_line_count_) +
                                   " malformed CSV lines — skipped, source needs repair");
    return Outcome::Corrupt;
  }

  // 只拦"全空" (停牌日的纯表头文件) — 空帧会让下游把停牌日当有数据,
  // 缺席 (墓碑) 才是正确语义. 低流动性但真实交易的资产 (如 ST 股单日几百笔)
  // 是真实市场数据, 照常编码, 要不要用是特征/因子层的策略决定, 不在存储层砍.
  //
  // 与环境错误区分开: 这是"源数据本身为空"的确定性结论, 调用方应写墓碑,
  // 增量重跑时不再对它反复解码. 必须先于校验判定 —— 停牌日的 行情.csv 同样
  // 只有表头, 走进校验只会被 kMarketAbsent 误判成待人工处理的数据问题.
  if (csv_orders_.empty() && csv_trades_.empty()) {
    base::log::log("encoding", "Empty order data: " + tag + " (suspended)");
    return Outcome::Tombstone;
  }

  // 准入校验 — 判据与经验依据见 orders/Validator.hpp.
  //
  // 用中间结构而非转换后的 Order: 中间结构是源数据原样, 而转换会把价格折进价位
  // 窗口、把其余字段钳到位宽上界, 拿加工过的值去和快照对拍等于自己骗自己.
  //
  // 也必须先于转换: 价位窗口的基准由校验算出, 转换要拿它折价.
  validator_.run(csv_orders_, csv_trades_, market_, report_);

  // 校验器拿到的价格已无原始文本, 科学计数法只能在读价时识别.
  if (sci_price_count_ > 0) {
    report_.price_scientific = sci_price_count_;
    report_.flags |= kPriceScientific;
  }

  if (report_.blocked()) {
    base::log::log("encoding", "[INVALID DATA] " + tag + " — " + report_.describe() +
                                   " — skipped, source needs check");
    return Outcome::Invalid;
  }

  // 排键 (源序: 委托在前, 成交在后) → 按键序就地转换成帧序.
  // 排 8 字节的键而不是 20 字节的 Order, 比较只是一次整数比较; 转换直接写进
  // sorted_, 不经源序的 Order 中间缓冲.
  const size_t n_orders = csv_orders_.size();
  const size_t n_trades = csv_trades_.size();
  const size_t n = n_orders + n_trades;
  assert(n < (size_t(1) << kFrameKeyIndexBits) && "finish: 单日逐笔条数装不进帧序键的下标段");
  keys_.resize(n);
  for (size_t i = 0; i < n_orders; ++i)
    keys_[i] = frame_key(csv_orders_[i], szse_, i);
  for (size_t i = 0; i < n_trades; ++i)
    keys_[n_orders + i] = frame_key(csv_trades_[i], szse_, n_orders + i);
  std::sort(keys_.begin(), keys_.end());

  constexpr uint64_t kIndexMask = (uint64_t(1) << kFrameKeyIndexBits) - 1;
  sorted_.resize(n);
  for (size_t i = 0; i < n; ++i) {
    const size_t idx = keys_[i] & kIndexMask;
    sorted_[i] = idx < n_orders ? csv_to_order(csv_orders_[idx], report_.price_base, szse_)
                                : csv_to_trade(csv_trades_[idx - n_orders], report_.price_base, szse_);
  }

  return Outcome::Ok;
}

} // namespace data::orders
