// OrderFlowService Implementation — 线程模型见头文件, 发布物形状见 gui/task_features/services/OrderFlow.hpp
#include "gui/task_features/services/OrderFlowService.hpp"

#include "features/OrderBook/LimitOrderBook.hpp"
#include "features/Storage/FeaturePlane.hpp"       // ReadPlan / RowPlane / Stream
#include "gui/task_features/services/Analysis.hpp" // threads_for
#include "gui/util/Service.hpp"
#include "misc/profiler.hpp"
#include "orders/L2DataType.hpp" // L2::LOB_DEPTH
#include "orders/OrderFrame.hpp"
#include "shared/ReadRequest.hpp"
#include "shared/SharedData.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <memory>
#include <optional>

namespace GUI::Features {

namespace {

// ============================================================================
// 三路同一请求: 读取范围 (A 轴: Min / Sec = {资产}, Pick = 主库轴; 日轴 = 库集并集) + 代 + 读计划 (固定列 [0, k0) + overlay [k0, n))
// ============================================================================
struct RowSpec {
  uint32_t gen = 0;
  misc::Ymd date = 0; // Sec / Pick: 锚点日; Min: 0 (整条日轴流式)
  ReadPlan plan;
  size_t k0 = 0;         // overlay 起点 (= 固定列数)
  uint32_t ts_price = 0; // 第 i 位 = overlay 线 i 是其层 ts_valid (展示幅值 = micro price)
};
using RowReq = reader::Request<RowSpec>;

// overlay 各线的列 = 读计划 [k0, n)
std::vector<ColRef> lines_of(const RowSpec &sp) { return std::vector<ColRef>(sp.plan.cols.begin() + static_cast<long>(sp.k0), sp.plan.cols.end()); }

// ============================================================================
// 路表 (三路一行一路; 固定列 = 读计划首部 [0, k0), 尾挂列 = overlay 末尾 (已选中则不重复); 与 overlay 同一条读路径;
// 列下标按字段表 code 查, 字段表里没有 = assert). 读计划不许空 (read_plan 断言) → 每路至少一列固定列
//          网格     承接   固定列 [0, k0)                                              overlay 尾挂
//   Min:   L_1min  否     all  L_1day: open_day high_day low_day close_day ts_valid   —
//   Sec:   L_sec   是     main L_1min: ts_valid                                       main L_1min vwap (只 Lob 档)
//   Pick:  L_1min  是     all  L_1day: st_level list_age delist_age ind_l1            —
//   (Min 底图一日一根, 分钟 K 等要看就选成 overlay; Pick = Fund 节点日频收盘行, 不看当日有无分钟)
// ============================================================================
struct LaneDef {
  size_t grid; // 网格层 (行末对齐到此层的行)
  bool carry;  // 粗层开盘承接前日末行
  std::vector<ColRef> (*fixed)(const Feature &, LibId main);
  std::vector<ColRef> (*extra)(const Feature &, LibId main);
};

enum MinCol : size_t { MIN_OPEN = OrderFlow::Min::kOpen,
                       MIN_HIGH = OrderFlow::Min::kHigh,
                       MIN_LOW = OrderFlow::Min::kLow,
                       MIN_CLOSE = OrderFlow::Min::kClose,
                       MIN_TS,
                       MIN_COUNT };
enum SecCol : size_t { SEC_TS = 0,
                       SEC_COUNT };
enum PickCol : size_t { PICK_RISK_WARN = 0,
                        PICK_LIST_AGE,
                        PICK_DELIST_AGE,
                        PICK_INDUSTRY,
                        PICK_COUNT };

std::vector<ColRef> refs(const Feature &f, LibId lib, size_t level, std::initializer_list<const char *> codes) {
  std::vector<ColRef> out;
  for (const char *code : codes)
    out.push_back(f.ref(lib, level, code));
  return out;
}
std::vector<ColRef> min_cols(const Feature &f, LibId) {
  return refs(f, kAllBar, L_1day, {"open_day", "high_day", "low_day", "close_day", "ts_valid"});
}
std::vector<ColRef> sec_cols(const Feature &f, LibId main) {
  return refs(f, main, L_1min, {"ts_valid"});
}
std::vector<ColRef> pick_cols(const Feature &f, LibId) {
  return refs(f, kAllBar, L_1day, {"st_level", "list_age", "delist_age", "ind_l1"});
}
std::vector<ColRef> no_cols(const Feature &, LibId) {
  return {};
}
std::vector<ColRef> sec_extra(const Feature &f, LibId main) {
  return lib_tier(main) == TierId::Lob ? refs(f, main, L_1min, {"vwap"}) : std::vector<ColRef>{};
}

//                    网格     承接   固定列     尾挂
const LaneDef kMinDef{L_1min, false, min_cols, no_cols};
const LaneDef kSecDef{L_sec, true, sec_cols, sec_extra};
const LaneDef kPickDef{L_1min, true, pick_cols, no_cols};

// 第 i 位 = overlay 线 i 是其层 ts_valid (展示幅值 = micro price)
uint32_t ts_price_of(const Feature &feature, const std::vector<ColRef> &lines) {
  uint32_t m = 0;
  for (size_t i = 0; i < lines.size(); ++i)
    if (std::strcmp(feature.meta(lines[i]).code, "ts_valid") == 0)
      m |= 1u << i;
  return m;
}

// 路表 + 主库 + 选中列 + A 轴 → 请求: 固定列在前, overlay (选中 + 尾挂) 在后; 尾部行 (各列按自己的层, 网格定行末对齐与开盘承接); 日轴 = 库集并集.
// 库集未建 → false (不提交); 主库未建 → 退回 all 并丢 overlay (主库本就是 all 则不退)
bool make(const Feature &f, RowReq &req, const LaneDef &def, LibId main, const std::vector<ColRef> &feats, std::vector<uint32_t> assets) {
  assert(feats.size() <= OrderFlowConst::MAX_FEATURES);
  const auto attempt = [&](LibId m, std::vector<ColRef> lines) {
    for (const ColRef &c : def.extra(f, m))
      if (std::ranges::find(lines, c) == lines.end())
        lines.push_back(c);
    assert(lines.size() <= OrderFlowConst::MAX_LINES);
    std::vector<ColRef> cols = def.fixed(f, m);
    req.spec.k0 = cols.size();
    req.spec.ts_price = ts_price_of(f, lines);
    cols.insert(cols.end(), lines.begin(), lines.end());
    return reader::read_request(f,
                                {.main = m,
                                 .days = reader::DayAxis::Union,
                                 .level = def.grid,
                                 .rows = reader::Rows::Tail,
                                 .carry = def.carry,
                                 .cols = std::move(cols),
                                 .assets = assets},
                                req.scope, req.spec.plan);
  };
  return attempt(main, feats) || (main != kAllBar && attempt(kAllBar, {}));
}

// ts_valid 格有数据 (哨兵 = 门控不过 / 无源, 不算)
inline bool has_data(feature_storage_t g) { return fmeta::finite(g) && fmeta::data_valid(static_cast<float>(g)); }
// 格有源 (门控过; 值为 NaN 也算: 只排除 kInvalidBits)
inline bool present(feature_storage_t g) { return std::bit_cast<uint16_t>(g) != fmeta::kInvalidBits; }

// ============================================================================
// worker 私有常驻读端: 库集 reader (清单没变复用) + 双缓冲尾部行平面预读 (稳态零分配)
//   Min = run (分批流式, 与 Distribution / Transform / Correlation 同一骨架), Sec / Pick = now (单日)
// ============================================================================
struct RowRead {
  LibReaders libs;
  Readers rd; // ids 指向 scope.to: scope 须活过本代 (lane 存在 cur_ 里)
  Stream<RowPlane> stream;

  // 换代: 按范围开库 (新请求 = 重读库; 判废拉起 abort), 按计划 × 批段数备容量
  void reset(const reader::ReadScope &scope, const ReadPlan &plan, size_t segs, std::atomic<bool> *abort) {
    libs.open(scope.libs, abort);
    rd = scope.readers(libs.ptr);
    stream.prepare(analysis::threads_for(segs), plan, scope.sizes(), SIZE_MAX);
    for (RowPlane &p : stream.buf)
      p.prepare(scope.axis.size(), plan, segs);
  }
  // 段 [s0, s0 + bs) 的 IO (Stream 跑; 只写传入的平面)
  auto load(const ReadPlan &plan, const SegPlan &sp, const std::atomic<bool> &cancel) {
    return [this, &plan, &sp, &cancel](size_t s0, size_t bs) {
      return [this, &plan, &sp, &cancel, s0, bs](RowPlane &pl, misc::exec::ForkJoin &io, std::vector<IoSlot> &slots) {
        pl.load_batch(io, slots, rd, plan, sp, s0, bs, cancel);
      };
    };
  }
  // 单日 (sp = plan_day) 读进 front; false = 被打断 / 库判废 (abort 即 cancel)
  bool now(const ReadPlan &plan, const SegPlan &sp, const std::atomic<bool> &cancel) {
    assert(sp.size() == 1);
    stream.now(load(plan, sp, cancel)(0, 1));
    return !cancel.load(std::memory_order_relaxed);
  }
};

// 单资产范围: 资产在库集任一库轴内
bool any_lib(const reader::ReadScope &scope) {
  return std::ranges::any_of(lib_ids(), [&](LibId l) { return scope.has(l) && (scope.to[l].empty() || scope.to[l][0] != kAbsent); });
}

// overlay 线: 平面列 [k0, n) → 线 i = c − k0 (资产槽 0, 批内段 j). X = x0 + 网格行 Source::at[r] (尾部对齐; 网格 = plan.level);
// 开盘承接值先落在 x0 (粗层开盘时的已知值; 不承接 = 哨兵). 哨兵 (门控不过 / 无源 / NaN) 跳过
void emit_rows(const ReadPlan &plan, const RowPlane &p, size_t j, size_t k0, double x0, uint32_t ts_price, OrderFlow::Overlay &ov) {
  for (const Source &s : plan.srcs) {
    for (const uint32_t c : s.slot) {
      if (c < k0)
        continue;
      const size_t i = c - k0;
      const bool price = ts_price >> i & 1u;
      const auto put = [&](double x, feature_storage_t raw) {
        if (fmeta::nan(raw))
          return;
        const float v = static_cast<float>(raw);
        ov.put(i, x, price ? fmeta::price(v) : v);
      };
      put(x0, p.carry(c, 0, j));
      const feature_storage_t *v = p.series(c, 0, j);
      for (size_t r = 0; r < s.at.size(); ++r)
        put(x0 + static_cast<double>(s.at[r]), v[r]);
    }
  }
}

// ============================================================================
// Sec 构建 (worker 私有常驻暂存): begin → 重放中逐快照 put (秒内覆盖写) + 逐有效秒 commit (调用方填好 cur) → end
//   热力图价位下标 = 价位键 − base, 稠密 O(1)
// ============================================================================
constexpr float PRICE_SCALE = 100.0f;   // 价 → 价位键 (分)
constexpr int32_t AMOUNT_ROUND = 1000;  // 热力图额取整 (元)
constexpr double Y_MARGIN_RATIO = 0.20; // 初始 Y 视野余量 (占极值跨度)
constexpr float AUTO_INK_RATIO = 0.60f; // 自动阈值目标: 着色价位秒 / 有量价位秒 (越大越密)

int price_key(float price) { return static_cast<int>(price * PRICE_SCALE + 0.5f); }
int32_t round_amount(float amount) { return static_cast<int32_t>(std::round(amount / static_cast<float>(AMOUNT_ROUND))) * AMOUNT_ROUND; }

struct SecBuild {
  using Sec = OrderFlow::Sec;
  using Heat = Sec::Heat;
  static constexpr uint32_t kNoLevel = UINT32_MAX;
  uint32_t base = 0;                              // 当日价位基准 (key = base + 价位下标)
  std::vector<uint32_t> level_of;                 // [PRICE_RANGE_SIZE] 价位下标 → levels 下标 (只在重放期有效)
  std::vector<std::pair<int, int32_t>> prev, cur; // 上一提交秒 / 本秒全簿: (价位键升序, SIGNED 元, 非 0)
  size_t t_prev = 0;                              // 上一提交秒

  void begin(Sec &s, uint32_t base_) {
    constexpr size_t T = OrderFlowConst::SEC_CAPACITY;
    for (std::vector<double> *v : {&s.x, &s.mid, &s.best[OrderFlow::Bid], &s.best[OrderFlow::Ask], &s.ref, &s.matched, &s.imbalance})
      v->reserve(T);
    base = base_;
    level_of.assign(PRICE_RANGE_SIZE, kNoLevel);
    prev.clear();
    cur.clear();
    t_prev = 0;
  }

  // 秒内覆盖写: 终值 = 秒末盘口 (分钟语义, 粒度换成秒)
  static void put(Sec &s, size_t t, float bid1, float ask1, float ref_price, float matched_amount, float imbalance_amount) {
    assert(t < OrderFlowConst::SEC_CAPACITY && "秒下标越出日内");
    const double td = static_cast<double>(t);
    if (s.x.empty() || s.x.back() != td) {
      assert((s.x.empty() || td > s.x.back()) && "秒须升序");
      for (std::vector<double> *v : {&s.mid, &s.best[OrderFlow::Bid], &s.best[OrderFlow::Ask], &s.ref, &s.matched, &s.imbalance})
        v->push_back(0.0);
      s.x.push_back(td);
    }
    const size_t r = s.size() - 1;
    // 竞价交叉秒: bid/ask/spread 无意义 → NaN 断线不画, mid = 预撮合参考价 (图1 mid 线在竞价段即预撮合曲线)
    constexpr double NAN_D = std::numeric_limits<double>::quiet_NaN();
    const bool crossed = ref_price > 0.0f;
    s.mid[r] = crossed ? static_cast<double>(ref_price) : 0.5 * (static_cast<double>(bid1) + static_cast<double>(ask1));
    s.best[OrderFlow::Bid][r] = crossed ? NAN_D : static_cast<double>(bid1);
    s.best[OrderFlow::Ask][r] = crossed ? NAN_D : static_cast<double>(ask1);
    s.ref[r] = static_cast<double>(ref_price);
    s.matched[r] = static_cast<double>(matched_amount);
    s.imbalance[r] = static_cast<double>(imbalance_amount);
  }

  // 一秒的全簿 (cur, key 升序) 并入合并矩形: 与上一提交秒 (prev) 归并 —— 同额延长 / 变额断开 / 消失闭合 / 新现开矩形.
  // 挂单在两提交秒之间 (无快照的秒) 不变, 故延长 / 闭合都盖到 t.
  void commit(Sec &s, size_t t) {
    const uint32_t t32 = static_cast<uint32_t>(t);
    const auto rects_of = [&](int key) -> std::vector<Heat::Rect> & {
      const size_t i = static_cast<size_t>(key) - base;
      assert(i < level_of.size() && level_of[i] != kNoLevel);
      return s.heat.levels[level_of[i]].rects;
    };
    const auto open = [&](int key, int32_t amount) {
      const size_t i = static_cast<size_t>(key) - base;
      assert(i < level_of.size() && "价位下标越出订单簿下标空间");
      uint32_t &li = level_of[i];
      if (li == kNoLevel) {
        li = static_cast<uint32_t>(s.heat.levels.size());
        s.heat.levels.push_back({static_cast<float>(key) / PRICE_SCALE, 0, {}});
      }
      s.heat.levels[li].rects.push_back({t32, t32 + 1, amount});
    };
    const auto close = [&](std::vector<Heat::Rect> &rs) { // 挂单持续到本秒前; 零宽 (边界处新开的段首) 弃
      rs.back().t1 = t32;
      if (rs.back().t0 == rs.back().t1)
        rs.pop_back();
    };

    // 时段边界 b ∈ (上一提交秒, t]: 在场价位于 b 断开重开 (段首零宽, 下面归并延长或弃) —— 矩形不跨段, 各段各自色系
    for (const size_t b : OrderFlowConst::SEG_BOUNDS) {
      if (!(t_prev < b && b <= t))
        continue;
      const uint32_t b32 = static_cast<uint32_t>(b);
      for (const auto &[key, amount] : prev) {
        std::vector<Heat::Rect> &rs = rects_of(key);
        rs.back().t1 = b32;
        rs.push_back({b32, b32, amount});
      }
    }

    const auto &P = prev, &C = cur;
    size_t i = 0, j = 0;
    while (i < P.size() || j < C.size()) {
      if (j == C.size() || (i < P.size() && P[i].first < C[j].first)) {
        close(rects_of(P[i].first)); // 消失
        ++i;
      } else if (i == P.size() || C[j].first < P[i].first) {
        open(C[j].first, C[j].second); // 新现
        ++j;
      } else {
        std::vector<Heat::Rect> &rs = rects_of(C[j].first);
        assert(rs.back().amount == P[i].second);
        if (P[i].second == C[j].second) {
          rs.back().t1 = t32 + 1; // 未动: 延长
        } else {
          close(rs); // 变额: 断开
          open(C[j].first, C[j].second);
        }
        ++i;
        ++j;
      }
    }
    std::swap(prev, cur);
    t_prev = t;
  }

  // 收尾: 热力图价升序 (level_of 随即作废) + 拼接下标 → 初始 Y 视野 → 自动阈值
  static void end(Sec &s) {
    std::sort(s.heat.levels.begin(), s.heat.levels.end(), [](const Heat::Level &a, const Heat::Level &b) { return a.price < b.price; });
    size_t off = 0;
    for (Heat::Level &l : s.heat.levels) {
      l.off = off;
      off += l.rects.size();
    }
    s.heat.rect_count = off;
    if (s.x.empty())
      return;
    fit_view(s);
    s.auto_log_threshold = auto_threshold(s);
  }

  // 初始 Y 视野: bid/ask 极值 (bid <= mid <= ask, 不切掉 spread 边缘, 与图1 双击 fit 口径一致); 只统计连续竞价秒 ——
  // 竞价预撮合价可能摸涨跌停, 不应撑大初始视野 (当日只有竞价段快照才退回全时段)
  static void fit_view(Sec &s) {
    constexpr double MAX = (std::numeric_limits<double>::max)(), LOW = std::numeric_limits<double>::lowest();
    double lo_cont = MAX, hi_cont = LOW, lo_all = MAX, hi_all = LOW;
    for (size_t i = 0; i < s.size(); ++i) {
      const bool crossed = s.ref[i] > 0.0;
      const double lo = crossed ? s.mid[i] : s.best[OrderFlow::Bid][i];
      const double hi = crossed ? s.mid[i] : s.best[OrderFlow::Ask][i];
      lo_all = std::min(lo_all, lo);
      hi_all = std::max(hi_all, hi);
      if (s.x[i] >= static_cast<double>(OrderFlowConst::SEG_PREOPEN_END) && s.x[i] < static_cast<double>(OrderFlowConst::SEG_AUCTION_CLOSE_BEGIN)) {
        lo_cont = std::min(lo_cont, lo);
        hi_cont = std::max(hi_cont, hi);
      }
    }
    const bool cont = lo_cont <= hi_cont;
    const double lo = cont ? lo_cont : lo_all, hi = cont ? hi_cont : hi_all;
    const double margin = std::max((hi - lo) * Y_MARGIN_RATIO, 0.1);
    s.y_lo = lo - margin;
    s.y_hi = hi + margin;
  }

  // 自动阈值 = 「价位·秒」权重下 log10(净额) 的上分位数:
  //   权重 w = 矩形持续秒数 (价位高恒 1 tick → w ∝ 该价位在图上的着色面积),
  //   自高额 bin 向低累计到总权重的 AUTO_INK_RATIO 即停 → 着色面积 / 有量面积
  //   恒定, 故不同日/资产的色块浓度观感一致. 只计初始视野内的价位 (双击复位即此视野). 单趟 O(rect_count), 无分配.
  static float auto_threshold(const Sec &s) {
    constexpr float THR_MIN = OrderFlowConst::HEATMAP_LOG_THR_MIN, STEP = OrderFlowConst::HEATMAP_LOG_THR_STEP;
    constexpr size_t NBIN = static_cast<size_t>((OrderFlowConst::HEATMAP_LOG_THR_MAX - THR_MIN) / STEP + 0.5f);
    const float min_amount = std::pow(10.0f, THR_MIN); // 低于滑条下限的价位永远不显示, 不计入总量
    std::array<double, NBIN> hist{};
    double total = 0.0;
    const auto [l0, l1] = s.heat.span(s.y_lo, s.y_hi);
    for (size_t l = l0; l < l1; ++l) {
      for (const Heat::Rect &r : s.heat.levels[l].rects) {
        const float a = std::abs(static_cast<float>(r.amount));
        if (a < min_amount)
          continue;
        const size_t b = std::min(NBIN - 1, static_cast<size_t>((std::log10(a) - THR_MIN) / STEP));
        const double w = static_cast<double>(r.t1 - r.t0);
        hist[b] += w;
        total += w;
      }
    }
    if (total <= 0.0)
      return OrderFlowConst::HEATMAP_LOG_THR_DEFAULT;
    const double target = total * AUTO_INK_RATIO;
    double cum = 0.0;
    size_t bin = 0; // 累计不到目标 (ratio >= 1) 才落在下限
    for (size_t i = NBIN; i-- > 0;) {
      cum += hist[i];
      if (cum >= target) {
        bin = i;
        break;
      }
    }
    return THR_MIN + static_cast<float>(bin) * STEP; // 该 bin 下沿
  }
};

} // namespace

// ============================================================================
// 三个 worker (gui/util/Service.hpp): board = target 里各自的发布面
// ============================================================================

class OrderFlowService::MinLane : public Service<MinLane, RowReq> {
  friend Service<MinLane, RowReq>;

public:
  static constexpr const char *kName = "OF_MinLane";
  MinLane(SharedData &data, OrderFlow &of) : data_(data), of_(of) { Start(); }
  ~MinLane() { Stop(); }

private:
  static constexpr Phase kStart = Phase::Running;
  static constexpr size_t kDaysPerBatch = 16;     // 一批天数 = 发布粒度
  static constexpr double kCandleHalfWidth = 0.5; // K 线半宽 (占一根所跨 X 的比例)
  Progress &board() { return of_.min; }
  bool run(RowReq &req);
  void emit(const RowPlane &p, size_t b0, size_t bd); // 批 [b0, b0 + bd) → 追加 OHLC + overlay
  void publish(size_t b0, size_t bd);                 // overlay 计数 / 值域 → pub word

  SharedData &data_;
  OrderFlow &of_;
  RowRead read_;
  RowReq cur_{};
  SegPlan days_;              // 日轴 (库集变了随之重扫)
  LibMask libs_ = 0;          // days_ 的库集
  std::vector<double> bar_x_; // [OHLC 层每日有效行] 一根 K 线的日内 X (所跨分钟的中点)
};

class OrderFlowService::SecLane : public Service<SecLane, RowReq> {
  friend Service<SecLane, RowReq>;

public:
  static constexpr const char *kName = "OF_SecLane";
  SecLane(SharedData &data, OrderFlow &of) : data_(data), of_(of) { Start(); }
  ~SecLane() { Stop(); }

private:
  struct Res {
    L2::FrameDecoder decoder; // 对仗 Lob 管线 Runner 的 decoder (日文件 reader 按请求现开)
    LimitOrderBook lob;       // 奢侈容量, 常驻复用 (对仗 Lob 管线 Runner 的工作区)
    TickData tick_data;       // 无特征侧绑定的盘口写出口
    SecBuild build;
    Res() : lob(L2::LOB_ORDER_CAPACITY) {}
  };
  static constexpr Phase kStart = Phase::Running;
  Progress &board() { return of_.sec; }
  bool run(RowReq &req);                                              // 重放 + overlay → 整件发布
  void replay(OrderFlow::Sec &out, size_t asset_idx, misc::Ymd date); // 日文件逐笔重放 → 秒序列 + 热力图

  SharedData &data_;
  OrderFlow &of_;
  std::optional<Res> res_; // 首个请求时在 worker 线程建
  RowRead read_;
  RowReq cur_{};
};

class OrderFlowService::PickLane : public Service<PickLane, RowReq> {
  friend Service<PickLane, RowReq>;

public:
  static constexpr const char *kName = "OF_PickLane";
  PickLane(SharedData &data, OrderFlow &of) : data_(data), of_(of) { Start(); }
  ~PickLane() { Stop(); }

private:
  static constexpr Phase kStart = Phase::Running;
  Progress &board() { return of_.pick; }
  bool run(RowReq &req); // 承接日状态列 → 全资产状态 → 整件发布

  SharedData &data_;
  OrderFlow &of_;
  RowRead read_; // A 轴 = 主库轴 (候选范围); 状态列读 all Bar 库 (全轴)
  RowReq cur_{};
};

// ============================================================================
// Lifecycle
// ============================================================================

OrderFlowService::OrderFlowService() = default;

OrderFlowService::~OrderFlowService() {
  Stop();
}

void OrderFlowService::Start(SharedData &data) {
  if (min_)
    return;
  min_ = std::make_unique<MinLane>(data, target);
  sec_ = std::make_unique<SecLane>(data, target);
  pick_ = std::make_unique<PickLane>(data, target);
}

void OrderFlowService::Stop() { // worker 析构即 Stop (join)
  min_.reset();
  sec_.reset();
  pick_.reset();
}

// ============================================================================
// Requests (GUI 线程; 最新覆盖旧的). A 轴: Min / Sec = 选中资产, Pick = 主库轴
// ============================================================================

void OrderFlowService::Request(const SharedData &data, uint32_t gen, const OrderFlow::MinKey &key) {
  assert(min_ && "Request 先于 Start");
  assert(std::ranges::all_of(key.feats, [](const ColRef &c) { return c.level >= L_1min; }) && "Min 网格 = L_1min, 细层列不进");
  RowReq req{.spec = {.gen = gen}};
  if (make(data.feature, req, kMinDef, kAllBar, key.feats, {static_cast<uint32_t>(key.asset)}))
    min_->Request(std::move(req));
}

void OrderFlowService::Request(const SharedData &data, uint32_t gen, const OrderFlow::SecKey &key) {
  assert(sec_ && "Request 先于 Start");
  RowReq req{.spec = {.gen = gen, .date = key.date}};
  if (make(data.feature, req, kSecDef, key.main, key.feats, {static_cast<uint32_t>(key.asset)}))
    sec_->Request(std::move(req));
}

void OrderFlowService::Request(const SharedData &data, uint32_t gen, const OrderFlow::PickKey &key) {
  assert(pick_ && "Request 先于 Start");
  RowReq req{.spec = {.gen = gen, .date = key.date}};
  if (make(data.feature, req, kPickDef, key.main, {}, {}))
    pick_->Request(std::move(req));
}

// ============================================================================
// Min: 换代 + 分批流式 (Stream::run) → 前缀发布
// ============================================================================

bool OrderFlowService::MinLane::run(RowReq &req) {
  TraceN("OF_MinBegin");
  OrderFlow::Min &out = of_.min;
  cur_ = std::move(req);
  const RowSpec &sp = cur_.spec;
  assert(sp.date == 0 && sp.k0 == MIN_COUNT);

  // 此刻 GUI 请求代 == sp.gen, 发布代 == 旧代 → GUI 不读 min, dates / 数组可安全重建.
  // 日轴随库集: 库集变了 (或首次) 才重扫 (GUI 同一判据置 rescan, 期间不读 dates)
  if (days_.dates.empty() || libs_ != cur_.scope.days) {
    out.begin(Phase::Scanning);
    days_ = reader::plan_segs(cur_.scope, L_1min, reader::DayOrder::Sequential, 0);
    libs_ = cur_.scope.days;
    out.dates = days_.dates;
  }
  read_.reset(cur_.scope, sp.plan, kDaysPerBatch, &cancel_);

  // OHLC 层: 行 m 跨网格行 [上一行末 + 1, 行末] → 画在中点; 半宽按每根跨的分钟数折
  const size_t bar_lvl = sp.plan.cols[MIN_TS].level, R = level_valid_rows(bar_lvl), G = level_valid_rows(L_1min);
  bar_x_.resize(R);
  for (size_t m = 0, lo = 0; m < R; ++m) {
    const size_t hi = level_row_of_sec(L_1min, level_end_sec(bar_lvl, m) - 1);
    bar_x_[m] = 0.5 * static_cast<double>(lo + hi);
    lo = hi + 1;
  }

  // 换代: 先清数组 / 定 overlay 列 / 满容量预留 (之后只 push_back → data() 恒稳定, 前缀读安全), 后置 gen —— GUI 见到新 gen 时一切已就位
  const size_t D = out.dates.size();
  out.feat.begin(lines_of(sp));
  for (size_t i = 0; i < out.feat.size(); ++i) {
    out.feat.line[i].x.reserve(D * G);
    out.feat.line[i].y.reserve(D * G);
  }
  for (std::vector<double> *v : {&out.x, &out.ohlc[0], &out.ohlc[1], &out.ohlc[2], &out.ohlc[3]}) {
    v->clear();
    v->reserve(D * R);
  }
  out.half_width = kCandleHalfWidth * static_cast<double>(G) / static_cast<double>(R);
  out.store(sp.gen, 0, 0);

  // 请求侧 asset 是全局轴下标. 不在库集任一库轴内 (初始默认选中 / 换库后的残留选中,
  // 候选就绪后 GUI 会自动换代) → 无列可读, 直接发布"完整但空"的一代
  if (!any_lib(cur_.scope)) {
    out.store(sp.gen, D, 0);
    return true;
  }

  // 批与批之间可被新代打断; 特征库被判废删除 (字段表改了) 经 abort 同样拉起 cancel_: 停流, 别把空转的陈旧列喂进 K 线;
  // 重算收尾即进程内重启, 自愈
  out.begin(Phase::Running, days_.size());
  return read_.stream.run(
      days_.size(), kDaysPerBatch, cancel_, read_.load(sp.plan, days_, cancel_),
      [&](const RowPlane &p, size_t b0, size_t bd) { emit(p, b0, bd); },
      [&](size_t b0, size_t bd) { publish(b0, bd); });
}

void OrderFlowService::MinLane::emit(const RowPlane &p, size_t b0, size_t bd) {
  TraceN("OF_MinBatch");
  OrderFlow::Min &out = of_.min;
  const RowSpec &sp = cur_.spec;
  for (size_t j = 0; j < bd; ++j) {
    const double x0 = OrderFlow::Min::day_x(b0 + j);

    // OHLC: all Bar 库日 K (缺这天 = 门控哨兵, 无 K 线); 列 [MIN_OPEN, MIN_CLOSE] 与 out.ohlc 同序
    const feature_storage_t *ts = p.series(MIN_TS, 0, j);
    for (size_t m = 0; m < bar_x_.size(); ++m) {
      if (!has_data(ts[m]))
        continue;
      out.x.push_back(x0 + bar_x_[m]);
      for (size_t c = 0; c < out.ohlc.size(); ++c)
        out.ohlc[c].push_back(static_cast<double>(p.series(MIN_OPEN + c, 0, j)[m]));
    }

    // 特征 overlay: X = 日起点 + 行末秒所在分钟 (尾部对齐; 不承接 → 开盘承接值是哨兵, 不落点)
    emit_rows(sp.plan, p, j, sp.k0, x0, sp.ts_price, out.feat);
  }
}

// 发布: 先 overlay 计数 / 值域 (release), 后 pub word (release) — GUI acquire 读 pub 即见全量
void OrderFlowService::MinLane::publish(size_t b0, size_t bd) {
  OrderFlow::Min &out = of_.min;
  out.feat.publish();
  out.store(cur_.spec.gen, b0 + bd, out.x.size());
  out.publish(bd);
}

// ============================================================================
// Sec: 日文件逐笔重放 → 秒序列 + 热力图; 特征列 → overlay; 整件发布
// ============================================================================

bool OrderFlowService::SecLane::run(RowReq &req) {
  TraceN("OF_SecBuild");
  if (!res_)
    res_.emplace();
  cur_ = std::move(req);
  const RowSpec &sp = cur_.spec;
  const reader::ReadScope &scope = cur_.scope;
  assert(sp.date != 0 && scope.axis.size() == 1 && sp.k0 == SEC_COUNT);
  read_.reset(scope, sp.plan, 1, &cancel_);

  auto out = std::make_shared<OrderFlow::Sec>();
  out->gen = sp.gen;
  out->date = sp.date;
  replay(*out, scope.axis.global(0), sp.date);

  // 特征列 (overlay 含尾挂 VWAP, 与盘口独立: 一次读计划, 与图2 同源; 盘口重放走日文件, 不受库轴约束, 上面照常构建)
  // 承接日 = 日轴上的前一日 (plan_day; 各源库当日已落盘才承接): 粗层开盘时的已知值 = 前日末行
  {
    TraceN("OF_SecFeats");
    if (!read_.now(sp.plan, reader::plan_day(scope, sp.date), cancel_))
      return false;
  }
  // overlay: X = 行末秒 − 1 (尾部对齐); 开盘承接值落在 X = 0
  out->feat.begin(lines_of(sp));
  emit_rows(sp.plan, read_.stream.front(), 0, sp.k0, 0.0, sp.ts_price, out->feat);
  out->feat.publish();

  of_.sec.post(std::move(out));
  return true;
}

// 当天日文件里这个资产的帧 (无帧 = 停牌/未编码/早于逐笔, 留空). 帧目录快照定位 (与 TS worker 同一条路); 快照与重扫描并发安全, 本请求期间持有.
void OrderFlowService::SecLane::replay(OrderFlow::Sec &out, size_t asset_idx, misc::Ymd date) {
  Res &res = *res_;
  const AssetItem &asset = data_.asset.items[asset_idx];
  const std::shared_ptr<const OrdersCatalog> orders = data_.asset.catalog();
  const FrameRef &ref = orders->at(orders->day_idx(date), asset_idx);
  if (ref.empty())
    return;
  L2::FrameView view;
  {
    TraceN("OF_Decode");
    view = DayReader(date).get(ref, res.decoder); // 解出来的在 decoder 缓冲里, fd 随即关掉
  }
  if (view.head.count == 0)
    return;
  out.order_count = view.head.count;

  LimitOrderBook &lob = res.lob;
  lob.bind(&res.tick_data, asset_idx, asset.exchange_type); // 无特征侧绑定
  lob.begin_frame(view);

  constexpr size_t N = L2::LOB_DEPTH;
  const LOB_Feature &lf = res.tick_data.lob;
  SecBuild &b = res.build;
  b.begin(out, lf.price_base); // begin_frame 已按当日文件头定 price_base

  // 秒末全簿快照 → 热力图 (只提交出过有效盘口快照的秒; 全价位, 不限近端 30 个价位)
  const auto commit = [&](size_t t) {
    if (out.x.empty() || out.x.back() != static_cast<double>(t))
      return;
    b.cur.clear();
    lob.for_each_visible_level([&](float price, int32_t net_qty) {
      const int32_t amount = round_amount(static_cast<float>(net_qty) * price); // 股 × 元, SIGNED
      if (amount != 0)
        b.cur.emplace_back(price_key(price), amount); // 位图升序 → key 升序
    });
    b.commit(out, t);
  };

  {
    TraceN("OF_Replay");
    size_t cur_sec = SIZE_MAX;
    for (size_t i = 0; i < view.head.count; ++i) {
      const L2::Order &order = view.orders[i];
      const size_t t = Clock_to_L_sec(L2::tick_hour(order.tick), L2::tick_minute(order.tick), L2::tick_second(order.tick)); // 钳在 [0, 15300)
      if (t != cur_sec) {
        if (cur_sec != SIZE_MAX)
          commit(cur_sec); // 上一秒结束: 秒末终值全簿入热力图
        cur_sec = t;
      }
      lob.process(order);
      if (!lf.depth_updated)
        continue;

      // 盘口顶无真实价位 (纯哨兵): 本秒不出快照
      const Level *bid1 = lf.depth_buffer[N], *ask1 = lf.depth_buffer[N - 1];
      if (!LOB_Feature::is_real(bid1) || !LOB_Feature::is_real(ask1))
        continue;

      // 竞价预撮合 (订单簿竞价分支产出; ref > 0 = 竞价且簿交叉, 其余恒 0)
      const float ref_price = lf.auction_ref_price;
      SecBuild::put(out, t, lf.price_of(bid1), lf.price_of(ask1), ref_price, ref_price * static_cast<float>(lf.auction_matched_qty),
                    ref_price * static_cast<float>(lf.auction_imbalance));
    }
    if (cur_sec != SIZE_MAX)
      commit(cur_sec); // 收尾: 最后一秒
  }
  lob.unbind(); // 归还干净簿 (下次 bind 断言)
  SecBuild::end(out);
}

// ============================================================================
// Pick: 承接日 L_1day 状态列 → 全资产 PIT 状态 → 整件发布
//   Fund L_1day 列是盘后列 (行 D = 次日盘前态): 锚点日状态 = 开盘 as-of = 承接日 (日轴前一日) 的 L_1day 行 (RowPlane::carry; 轴首无承接 = 哨兵);
//   承接格无源 (轴首 / 资产不在 all Bar 库轴 / all 缺承接日) = 状态不可判读 → has_data=false; 当日有无分钟不论
// ============================================================================

bool OrderFlowService::PickLane::run(RowReq &req) {
  TraceN("OF_PickBuild");
  cur_ = std::move(req);
  const RowSpec &sp = cur_.spec;
  assert(sp.date != 0 && sp.k0 == PICK_COUNT && sp.plan.n() == PICK_COUNT);
  read_.reset(cur_.scope, sp.plan, 1, &cancel_);
  if (!read_.now(sp.plan, reader::plan_day(cur_.scope, sp.date), cancel_))
    return false;

  auto out = std::make_shared<OrderFlow::Pick>();
  out->gen = sp.gen;
  out->date = sp.date;
  // meta 槽位 = 全局轴下标; 只填主库轴内的资产, 轴外恒 has_data = false (自然被候选过滤掉)
  out->meta.assign(data_.asset.items.size(), OrderFlow::Pick::Meta{});

  const RowPlane &p = read_.stream.front();
  const PoolAxis &axis = cur_.scope.axis;
  for (size_t a = 0; a < axis.size(); ++a) {
    if (!present(p.carry(PICK_LIST_AGE, a, 0)))
      continue;
    OrderFlow::Pick::Meta &meta = out->meta[axis.global(a)];
    meta.has_data = true;

    const float rw = static_cast<float>(p.carry(PICK_RISK_WARN, a, 0));
    meta.risk_warn = (rw >= 0.0f && rw <= 3.0f) ? static_cast<uint8_t>(rw + 0.5f) : 0;

    const float ind = static_cast<float>(p.carry(PICK_INDUSTRY, a, 0));
    meta.industry_l1 = (ind >= 0.0f && ind < static_cast<float>(fund::SW2021_L1_COUNT)) ? static_cast<uint8_t>(ind + 0.5f) : 0;

    // list_age/delist_age: 非 NaN = 已上市/已退市 (>= 0 日历日), NaN = 未发生
    const bool listed = !std::isnan(static_cast<float>(p.carry(PICK_LIST_AGE, a, 0)));
    const bool delisted = !std::isnan(static_cast<float>(p.carry(PICK_DELIST_AGE, a, 0)));
    meta.listing = delisted ? 1 : (listed ? 0 : -1);
  }

  of_.pick.post(std::move(out));
  return true;
}

} // namespace GUI::Features
