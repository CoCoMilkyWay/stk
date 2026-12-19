#pragma once

#include "base/Profiler.hpp"
#include "features/MetaCol.hpp"    // metacol::data_valid
#include "features/cs/Method.hpp"  // cs::<Tf> / cs::<Method> + NeutralRank::Ctx + NEUTRAL_RANK_* 源列
#include "features/pool/Panel.hpp" // pool::Panel (cs_valid 当日成员位)
#include "features/store/Lib.hpp"
#include "features/store/Plane.hpp" // 上游读: Source / load_source (与读端同一份)
#include "features/store/Store.hpp"
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

namespace features::core {

// ============================================================================
// core::Cs<T>: 截面计算 (CS worker), 档 T 有 L_sec → L_sec 每秒一拍; 无 L_sec (Bar) → L_1min 每分钟一拍;
//   每拍按收行判据 (for_each_close) 级联本拍末秒收行的各层 (节拍层 → L_1min → 分钟箱层 → L_1day, 细 → 粗); 档有该层才算
//   与 core::Ts 对仗: begin_day / compute_and_store (节拍层 kBeatLevel, for_each_close 同一级联) / end_day, 逐层 run<LVL>
//   字段表 CS(ns, src_lvl, src, Tf, Method) 行由 CsLevel<T, LVL>::run 编译期展开 (与 store::RowWriter<T, LVL> 同构),
//   每行 = run_one<...>: gather(valid 子集 dense) → Tf::apply → Method::apply → scatter (子集外资产输出 0)
//   元列分工 (与 core::Ts::close_row 对仗): cs_valid = 当日成员位, 整层常量 → begin_day 一次写满本档全部层全部行
//   (ts_valid 是本资产行语义, 随行写, 归 core::Ts); 截面每拍仍逐行读它 —— CS 在 t 的输入只许来自张量第 t 行 (行自足).
//   源层任意: 源行 = level_asof(源列, 本列, t) (同刻先写的读同刻行, 后写的 (粗层 / 盘后列) 读已收的上一行; −1 = 前一交易日末行,
//   与读端同一投影; 本列盘后 = FieldInfo::settle, 同层 CS 继承源列, 故 L_1day 盘后截面读同行).
//   跨日 (−1): 本档读日环 d−1 槽位 (store::Store::cs_prev; IO(d−1) 等本日 cs_close 才放行), 只许 TS / 元列 —— d−1 的截面可能还在写;
//   区间首日无前日 → 该行 NaN.
//   节点契约见 features/Input.hpp; 方法在 cs/Method.hpp (实现 precise TU). NeutralRank 的上下文 (log 市值 + 行业,
//   源列 (层, code) 由 cs/Method.hpp 声明, as-of 投影到本层) 每拍按需准备一次, 全部 NeutralRank 行复用; L_sec 用 NeutralRank = 编译错误.
//
//   旁读 (TIER_SIDES, 两档共有的任意层): 源档 ns ≠ 本档的行 + 本档没有的 NeutralRank 上下文列 = 按源层的旁读列集 (CsSide<T, 源层>, 编译期去重).
//   begin_day 从同池旁读档的库读入各源层这些列的当日 (+ 源列晚于读它的本档行时承接日) 整日张量 (上游读 = 读端同一个 Source;
//   取用时按 level_asof 投影; 旁读张量按旁读库轴, 本库轴 ⊆ 它, 格经 Readers::ids 映射); 当日缺库 / 头不符 → 断言 (旁读库须先算完覆盖本库日期轴, 不等它, 不替它算).
//   旁读列是上游档落盘的张量行, 与本档张量行同属"CS 只看张量行"的输入契约.
//
//   一致性锚 (回测 = 实盘): CS 只通过秒网格张量行 (cs_col + cs_valid) 看世界,
//   看不到 tick / 订单簿 / 事件到达顺序. TS 行是资产局部纯函数 (见 lob/Core.hpp),
//   所以 CS 在 t 的输入对重放调度不变 —— 一致性由这个输入契约保证, 与"CS 是流式
//   伴随还是整日后扫"无关. 回测按日流控 (cs_try_open 等全部 TS 写完, 见 store/Store.hpp),
//   实盘由 feed 层按墙钟逐秒驱动 —— 两种调度下每行的输入相同, 输出逐值相同.
//
//   无回环: 特征层是单向 DAG (逐笔 → TS → 张量 → CS 列 = 终端输出, TS 不回读 CS).
//   任何"用截面结果再加工"的表达放因子层 (离线读落盘特征拼接, 跨资产/跨时间/嵌套
//   均可), 不得进特征层 —— 这是两层的分界, 也是重放可重排的前提.
//
//   实盘固有 gap 在 feed 层: 秒 t 的实盘截面实际打在墙钟 t+ε (推流延迟, 两所不同步),
//   回测张量行是 ε=0 的理想值. 此 gap 与本层的调度/实现形态无关.
// ============================================================================

// ============================================================================
// CsLevel<T, LVL>: 档 T 该层字段表里每个 CS(...) 行 → run: core.run_one<...>(t) / kRefs: 源列引用; 其他来源的行展开为空
// (档缺的层无特化, run<LVL> 编译期跳过)
// ============================================================================
#define CS_RUN_CS(code, ns, src_lvl, s, tf, m) core.template run_one<kLevel, ns::Tier, src_lvl, ns::src_lvl##_Field::s, FO::code, cs::tf, cs::m>(t);
#define CS_RUN_TS(code, ...)
#define CS_RUN_LB(code, port)
#define CS_RUN_META(code, port)
#define CS_RUN_ONE(code, c1, c2, en, cn, desc, formula, src) SRC_DISPATCH(CS_RUN, code, src)

// CS 行的源列引用 (旁读列集按它推导)
struct CsRef {
  TierId tier;
  size_t lvl;
  size_t field;
  bool neutral; // 方法要 NeutralRank 上下文
  bool settle;  // 本行 (目标列) 盘后 (定源列 as-of 是否落前一交易日)
};
#define CS_REF_CS(code, ns, src_lvl, s, tf, m) CsRef{ns::Tier::kId, src_lvl, ns::src_lvl##_Field::s, cs::m::kNeutral, kInfo[FO::code].settle},
#define CS_REF_TS(code, ...)
#define CS_REF_LB(code, port)
#define CS_REF_META(code, port)
#define CS_REF_ONE(code, c1, c2, en, cn, desc, formula, src) SRC_DISPATCH(CS_REF, code, src)

template <class T, size_t LVL>
struct CsLevel;
#define CS_LEVEL_TRAITS(T, ns, LVL)                                                                                   \
  template <>                                                                                                         \
  struct CsLevel<ns::Tier, LVL> {                                                                                     \
    static constexpr size_t kLevel = LVL;                                                                             \
    static constexpr bool kEmpty = count_of_kind(ns::LVL##_FIELD_INFO, FeatureDataType::CS) == 0;                     \
    /* 首项哨兵 (档号越界, 不匹配任何档): 层内无 CS 行时数组也非空 */                                                 \
    static constexpr auto kRefs = [] {                                                                                \
      namespace FO = ns::LVL##_Field;                                                                                 \
      [[maybe_unused]] constexpr const auto &kInfo = ns::LVL##_FIELD_INFO;                                            \
      return std::array{CsRef{static_cast<TierId>(kTierCount), 0, 0, false, false}, TIER_FIELDS(T, LVL)(CS_REF_ONE)}; \
    }();                                                                                                              \
    template <class Core>                                                                                             \
    [[gnu::always_inline]] static inline void run([[maybe_unused]] Core &core, [[maybe_unused]] size_t t) {           \
      namespace FO = ns::LVL##_Field;                                                                                 \
      TIER_FIELDS(T, LVL)(CS_RUN_ONE)                                                                                 \
    }                                                                                                                 \
  };
TIER_LEVELS(CS_LEVEL_TRAITS)
#undef CS_LEVEL_TRAITS
#undef CS_RUN_TS
#undef CS_RUN_CS
#undef CS_RUN_LB
#undef CS_RUN_META
#undef CS_RUN_ONE
#undef CS_REF_TS
#undef CS_REF_CS
#undef CS_REF_LB
#undef CS_REF_META
#undef CS_REF_ONE

#define CS_STR_(x) #x
#define CS_STR(x) CS_STR_(x)

// 档 T 有没有 NeutralRank 上下文列 (cs/Method.hpp 声明的 (层, code)); 没有 → 从旁读档取
template <class T>
constexpr bool owns_neutral_ctx() {
  constexpr size_t kMcapLvl = NEUTRAL_RANK_MCAP_LEVEL, kIndLvl = NEUTRAL_RANK_INDUSTRY_LEVEL;
  return T::has(kMcapLvl) && T::has(kIndLvl) && field_of<T>(kMcapLvl, CS_STR(NEUTRAL_RANK_MCAP)) < T::kLevels[kMcapLvl].field_count &&
         field_of<T>(kIndLvl, CS_STR(NEUTRAL_RANK_INDUSTRY)) < T::kLevels[kIndLvl].field_count;
}
// 档 T 的 G 层截面读旁读档 S 源层 SL 的列 → m; 读到且源列晚于读它的行 (as-of 可落到前一交易日) → prev
template <class T, class S, size_t SL, size_t G, size_t F>
constexpr void side_scan(std::array<bool, F> &m, bool &prev) {
  if constexpr (T::has(G)) {
    const auto see = [&](size_t f, bool dst_settle) {
      m[f] = true;
      prev |= level_later(SL, S::kLevels[SL].fields[f].settle, G, dst_settle);
    };
    for (const CsRef &r : CsLevel<T, G>::kRefs) {
      if (r.tier == S::kId && r.lvl == SL)
        see(r.field, r.settle);
      if (r.neutral && !owns_neutral_ctx<T>()) {
        if (SL == NEUTRAL_RANK_MCAP_LEVEL)
          see(field_of<S>(SL, CS_STR(NEUTRAL_RANK_MCAP)), r.settle);
        if (SL == NEUTRAL_RANK_INDUSTRY_LEVEL)
          see(field_of<S>(SL, CS_STR(NEUTRAL_RANK_INDUSTRY)), r.settle);
      }
    }
  }
}

// 旁读列集: 档 T 截面 (任一层) 要读的旁读档 S (= TierSide<T>) 源层 SL 的列下标 (升序去重). 无旁读档 / 该源层无旁读列 → 空
//   kPrev = 要读承接日 (有旁读列晚于读它的本档行: 本档层比 SL 细, 或盘后列)
template <class T, size_t SL, class S = typename TierSide<T>::type>
struct CsSide {
  static constexpr size_t N = 0;
  static constexpr bool kPrev = false;
  static constexpr std::array<size_t, 0> kFields{};
};
template <class T, size_t SL, class S>
  requires(!std::is_void_v<S>)
struct CsSide<T, SL, S> {
  static constexpr size_t F = S::kLevels[SL].field_count; // 旁读档缺该层 = 0 (还要旁读 → 下标越界, 编译错误)
  static constexpr std::pair<std::array<bool, F>, bool> kScan = [] {
    std::array<bool, F> m{};
    bool prev = false;
    [&]<size_t... G>(std::index_sequence<G...>) { (side_scan<T, S, SL, G>(m, prev), ...); }(std::make_index_sequence<kLevelCount>{});
    return std::pair{m, prev};
  }();
  static constexpr std::array<bool, F> kMask = kScan.first;
  static constexpr bool kPrev = kScan.second;
  static constexpr size_t N = [] {
    size_t n = 0;
    for (const bool b : kMask)
      n += b;
    return n;
  }();
  static constexpr std::array<size_t, N> kFields = [] {
    std::array<size_t, N> f{};
    for (size_t i = 0, n = 0; i < F; ++i)
      if (kMask[i])
        f[n++] = i;
    return f;
  }();
  static constexpr size_t index_of(size_t field) {
    for (size_t i = 0; i < N; ++i)
      if (kFields[i] == field)
        return i;
    return N;
  }
};

template <class T>
class Cs {
public:
  using Day = store::Handle<T>;
  template <size_t SL>
  using Side = CsSide<T, SL>;
  // 节拍层: 有 L_sec 的档逐秒 (实盘 feed 按墙钟逐秒驱动), 无 L_sec 的档 (Bar, 分钟 K 源) 逐分钟
  static constexpr size_t kBeatLevel = T::kFirstLevel;
  // 任一层有旁读列
  static constexpr bool kSides = []<size_t... L>(std::index_sequence<L...>) { return ((Side<L>::N > 0) || ...); }(std::make_index_sequence<kLevelCount>{});

  // A = 本库 A 轴长 (张量列数); libs[T::kId] = 本库 (轴 sub → global); libs[旁读档] = 同池旁读档的库 (无旁读列时不读); members = 本库逐日成员 (cs_valid)
  Cs(size_t A, const pool::Panel &members, [[maybe_unused]] const PerTier<store::Lib> &libs)
      : members_(members), A_(A), member_row_(A_), input_fp32_(A_), logmc_dense_(A_), industry_dense_(A_) {
    valid_indices_.reserve(A_);
    if constexpr (kSides) {
      side_idx_.reserve(A_);
      using S = typename TierSide<T>::type;
      const store::Lib &side = libs[S::kId], &self = libs[T::kId];
      assert(side.tier() == S::kId && self.axis.size() == A_);
      assert(data::fundamental::axis_within(self.axis, side.axis) && "本库轴须 ⊆ 旁读库轴 (见 features/pool/Panel.hpp)");
      side_rd_.emplace(side);
      side_readers_.rd[side.id] = &*side_rd_;
      if (side.axis.hash != self.axis.hash) {
        side_ids_.resize(A_);
        for (size_t a = 0; a < A_; ++a)
          side_ids_[a] = static_cast<uint32_t>(side.axis.sub_of(self.axis.global(a)));
        side_readers_.ids[side.id] = side_ids_.data();
      }
      [&]<size_t... L>(std::index_sequence<L...>) { (init_side_<L>(side.id, side.axis.size()), ...); }(std::make_index_sequence<kLevelCount>{});
    }
    for (size_t l = 0; l < kLevelCount; ++l)
      if (T::has(l))
        col_cycles_[l].assign(T::kLevels[l].field_count, 0);
  }

  // 截面列用时 (特征面板 Node Time): [层][列] = 该列 run_one 累计 TSC 周期, 每列每拍都计 (一次 run_one 是整列 O(A) 运算, 两次 rdtsc 可略)
  const std::array<std::vector<uint64_t>, kLevelCount> &col_cycles() const { return col_cycles_; }

  // day = 本日读写句柄 (store.cs_try_open, 已按日流控: 各层张量整体就绪); prev = 日期轴前一日句柄 (store.cs_prev, 只读 TS 列;
  // 区间首日为空); prev_date = 前一日日期 (旁读承接日; 区间首日 0). end_day 交还.
  // 先写 cs_valid (盘前整层写满, 与 core::Ts::close_row 写 ts_valid 对仗), 再读旁读张量
  void begin_day(const Day &day, const Day &prev, base::Ymd date, base::Ymd prev_date) {
    assert(day && !day_ && "begin_day / end_day 须成对");
    assert(bool(prev) == (prev_date != 0));
    day_ = day;
    prev_ = prev;
    write_cs_valid_(date);
    [&]<size_t... L>(std::index_sequence<L...>) { (load_side_<L>(date, prev_date), ...); }(std::make_index_sequence<kLevelCount>{});
  }
  void end_day() {
    assert(day_ && "begin_day / end_day 须成对");
    day_ = {};
    prev_ = {};
  }

  // 每节拍一调 (事件驱动; t = 节拍层 kBeatLevel 的行): 实盘由 feed 层按墙钟逐秒 (无 L_sec 的档逐分钟) 调用,
  // 回测按日流控后逐拍重放同一个调用.
  // 不要改成"整日一次批量扫" —— 那样回测和实盘就成了两条代码路径, 逐值一致无从保证.
  void compute_and_store(size_t t) noexcept {
    TRACE_N("CS");
    TRACE_COLOR(base::kTraceMagenta);
    assert(day_ && "compute_and_store: 本日未 begin_day");
    // 节拍行 t 末秒收行的各层逐层截面 (细 → 粗, 与 core::Ts::close_minute 同一 for_each_close). 读层 LVL 行 r 的前提 = 全部资产已收该行:
    // 回测由按日流控保证; 实盘须先对全部资产 core::Ts::advance(m + 1) (L_1min 及以上在分钟 m 末收行, L_1day 随末分钟收)
    for_each_close<kBeatLevel>(t, [&]<size_t LVL>(size_t r) { run<LVL>(r); });
  }

  // 一行 CS 字段 (CsLevel<LVL>::run 展开调用): 源档 S 源层 SRC_LVL 的列 SRC (as-of 投影到本层行 t) → Tf → Method → 本层列 DST
  template <size_t LVL, class S, size_t SRC_LVL, size_t SRC, size_t DST, class Tf, class Method>
  [[gnu::always_inline]] inline void run_one(size_t t) {
    static_assert(!Method::kNeutral || LVL != L_sec, "NeutralRank needs L_1min / bin / L_1day context (mcap / industry)");
    constexpr bool kSettle = T::kLevels[LVL].fields[DST].settle;

    const uint64_t t0 = __builtin_ia32_rdtsc();
    const size_t n = valid_indices_.size();
    float *y = input_fp32_.data();
    gather_(src_col_<S, SRC_LVL, SRC, LVL, kSettle>(t), src_idx_<S>(), n, y);
    Tf::apply(y, n);
    if constexpr (Method::kNeutral) {
      if (const cs::NeutralRank::Ctx *c = neutral_<LVL, kSettle>(t))
        Method::apply(y, n, *c);
      else // 上下文落到前一交易日而无前日 (区间首日): 该行无效
        std::fill_n(y, n, std::numeric_limits<float>::quiet_NaN());
    } else {
      Method::apply(y, n);
    }
    scatter_<LVL>(t, DST, y);
    col_cycles_[LVL][DST] += __builtin_ia32_rdtsc() - t0;
  }

private:
  template <size_t LVL>
  void run(size_t t) {
    if constexpr (!T::has(LVL)) { // 档缺该层: 无特化
      return;
    } else if constexpr (CsLevel<T, LVL>::kEmpty) { // 层内暂无 CS 行 (L_sec 目前如此, 预留层): 节拍照走, 有效集也不必扫
      return;
    } else {
      TRACE_N(level_name(LVL));
      // 截面只看 cs_valid (= 当日在池, 整日常量, 不与 ts_valid 相与, 见 Meta.hpp); 池外资产的 TS 列照常算, 只是不进任何截面.
      // 虽是整日常量仍逐行读第 t 行: CS 在 t 的输入只许来自张量第 t 行 (行自足), 实盘逐秒推进时也成立 —— 别挪成每日向量
      constexpr size_t kValid = MetaOf<T, LVL>::cs_valid;
      static_assert(kValid < T::kLevels[LVL].field_count, "有 CS 行的层必须有 cs_valid 列");
      const _Float16 *valid_flags = store::cs_col<LVL>(day_, t, kValid);
      valid_indices_.clear();
      for (size_t a = 0; a < A_; ++a)
        if (metacol::data_valid(static_cast<float>(valid_flags[a])))
          valid_indices_.push_back(a);
      if (valid_indices_.empty())
        return;
      if (!side_ids_.empty()) { // 旁读轴 ≠ 本轴: 有效子集预映射到旁读轴, gather 与本档同一级寻址
        side_idx_.clear();
        for (const size_t a : valid_indices_)
          side_idx_.push_back(side_ids_[a]);
      }
      neutral_at_ = -1;
      CsLevel<T, LVL>::run(*this, t);
    }
  }

  // cs_valid: 当日成员位, 整层常量 → begin_day 一次写满本档全部层全部行 (与 core::Ts 写 ts_valid 对仗; 截面不写则 slot 清零即 0)
  void write_cs_valid_(base::Ymd date) {
    for (size_t a = 0; a < A_; ++a)
      member_row_[a] = static_cast<feature_storage_t>(members_.in_pool(a, date) ? 1.0f : 0.0f);
    [&]<size_t... L>(std::index_sequence<L...>) { (write_cs_valid_<L>(), ...); }(std::make_index_sequence<kLevelCount>{});
  }
  template <size_t LVL>
  void write_cs_valid_() {
    if constexpr (T::has(LVL)) {
      constexpr size_t F = MetaOf<T, LVL>::cs_valid;
      static_assert(F < T::kLevels[LVL].field_count, "档的每层都必须有 cs_valid 列");
      for (size_t t = 0; t < T::kLevels[LVL].rows; ++t)
        std::copy_n(member_row_.data(), A_, store::cs_col<LVL>(day_, t, F));
    }
  }

  // 源列截面子集的下标集: 本档 = 本库有效子集; 旁读档 = 预映射的旁读轴下标 (gather 同构, 见 run)
  template <class S>
  const size_t *src_idx_() const {
    if constexpr (std::is_same_v<S, T>) {
      return valid_indices_.data();
    } else {
      return side_ids_.empty() ? valid_indices_.data() : side_idx_.data();
    }
  }

  // 源档 S 源层 SRC_LVL 的列 SRC 在本层 LVL 行 t (目标列盘后 SETTLE) 的 as-of 行:
  //   v = 源库轴上全部资产连续 (nullptr = 落到前一交易日而无前日); 本档 → 当日张量 / 日环 d−1 槽位; 旁读档 → 旁读张量 (旁读库轴)
  template <class S, size_t SRC_LVL, size_t SRC, size_t LVL, bool SETTLE>
  const feature_storage_t *src_col_(size_t t) {
    constexpr FieldInfo kSrc = S::kLevels[SRC_LVL].fields[SRC];
    const ptrdiff_t x = level_asof(SRC_LVL, kSrc.settle, LVL, SETTLE, t);
    if constexpr (std::is_same_v<S, T>) {
      static_assert(!level_later(SRC_LVL, kSrc.settle, LVL, SETTLE) || kSrc.kind == FeatureDataType::TS || kSrc.kind == FeatureDataType::META,
                    "本档源列晚于本行, as-of 会落到前一交易日, 那天的截面 / 标签可能还在写: 跨日只读 TS / 元列");
      if (x >= 0)
        return store::cs_col<SRC_LVL>(day_, static_cast<size_t>(x), SRC);
      return prev_ ? store::cs_col<SRC_LVL>(prev_, level_valid_rows(SRC_LVL) - 1, SRC) : nullptr;
    } else {
      static_assert(std::is_same_v<S, typename TierSide<T>::type>, "CS 源档须为本档或 TIER_SIDES 登记的旁读档");
      constexpr size_t i = Side<SRC_LVL>::index_of(SRC);
      static_assert(i < Side<SRC_LVL>::N);
      const store::IoSlot::Buf &b = side_buf_[SRC_LVL];
      assert(b.has_cur && (x >= 0 || Side<SRC_LVL>::kPrev) && "旁读源本日未读");
      if (x < 0 && !b.has_prev)
        return nullptr;
      const store::Reader::DayColumns &dc = x >= 0 ? b.cur : b.prev;
      const size_t r = x >= 0 ? static_cast<size_t>(x) : level_valid_rows(SRC_LVL) - 1;
      return dc.col(i) + r * dc.A;
    }
  }
  // NeutralRank 上下文 (cs/Method.hpp 声明的 (层, code), as-of 投影到本层行 t, 目标列盘后 SETTLE): 首个同盘后性的 NeutralRank 行触发, 本拍内复用.
  // 源列按名定址: 本档有就用本档, 否则旁读档. nullptr = 某上下文列落到前一交易日而无前日 (区间首日)
  template <size_t LVL, bool SETTLE>
  const cs::NeutralRank::Ctx *neutral_(size_t t) {
    using NS = std::conditional_t<owns_neutral_ctx<T>(), T, typename TierSide<T>::type>;
    static_assert(!std::is_void_v<NS>, "用 NeutralRank 须有 NEUTRAL_RANK_MCAP / NEUTRAL_RANK_INDUSTRY 源列 (本档或旁读档)");
    constexpr size_t kMcapLvl = NEUTRAL_RANK_MCAP_LEVEL, kIndLvl = NEUTRAL_RANK_INDUSTRY_LEVEL;
    constexpr size_t kMcap = field_of<NS>(kMcapLvl, CS_STR(NEUTRAL_RANK_MCAP));
    constexpr size_t kIndustry = field_of<NS>(kIndLvl, CS_STR(NEUTRAL_RANK_INDUSTRY));
    static_assert(kMcap < NS::kLevels[kMcapLvl].field_count && kIndustry < NS::kLevels[kIndLvl].field_count,
                  "NeutralRank 上下文档须有 NEUTRAL_RANK_MCAP / NEUTRAL_RANK_INDUSTRY 源列 (各在其声明层)");
    if (neutral_at_ != int{SETTLE}) {
      const feature_storage_t *mc = src_col_<NS, kMcapLvl, kMcap, LVL, SETTLE>(t), *ind = src_col_<NS, kIndLvl, kIndustry, LVL, SETTLE>(t);
      neutral_ok_ = mc && ind;
      if (neutral_ok_) {
        const size_t *idx = src_idx_<NS>();
        const size_t n = valid_indices_.size();
        gather_(mc, idx, n, logmc_dense_.data());
        cs::NeutralRank::prepare_logmc(logmc_dense_.data(), n);
        gather_(ind, idx, n, industry_dense_.data());
      }
      neutral_at_ = int{SETTLE};
    }
    return neutral_ok_ ? &neutral_ctx_ : nullptr;
  }

  // 旁读档源层 SL 的源 (读端同一个 Source): 值列 = CsSide 列集, 不门控; 读当日 (+ kPrev 承接日) 整日张量, 行在取用时按 level_asof 投影
  template <size_t SL>
  void init_side_([[maybe_unused]] LibId lib, [[maybe_unused]] size_t As) {
    if constexpr (Side<SL>::N > 0) {
      store::Source &s = side_src_[SL];
      s.lib = lib;
      s.level = SL;
      s.cs.io.assign(Side<SL>::kFields.begin(), Side<SL>::kFields.end());
      s.cs.vts.assign(Side<SL>::N, data::orders::kValidAll);
      s.cur = true;
      s.carry = Side<SL>::kPrev;
      side_buf_[SL].cur.preallocate(As, SL, Side<SL>::N);
      if constexpr (Side<SL>::kPrev)
        side_buf_[SL].prev.preallocate(As, SL, Side<SL>::N);
    }
  }
  // 本日 (+ 承接日) 源层 SL 旁读列 (整日张量). 无旁读列 → 不读; 当日缺库 / 头不符 → reader 判废 → 断言; 承接日缺 (区间首日) → 落到前日的行 NaN
  template <size_t SL>
  void load_side_([[maybe_unused]] base::Ymd date, [[maybe_unused]] base::Ymd prev_date) {
    if constexpr (Side<SL>::N > 0) {
      const store::Source &s = side_src_[SL];
      const LibMask bit = lib_bit(s.lib);
      const store::Day d{.date = date,
                         .prev = prev_date,
                         .has = side_rd_->has_date(date) ? bit : LibMask{0},
                         .has_prev = prev_date != 0 && side_rd_->has_date(prev_date) ? bit : LibMask{0}};
      store::load_source(side_readers_, s, d, s.cs.io, side_buf_[SL]);
      assert(side_buf_[SL].has_cur && !side_rd_->stale() && "旁读库缺这天 / 头不符 (轴 / 字段表变了): 先算 / 重算旁读库");
    }
  }

  // 源列截面子集 idx → dense fp32; 无前日 → NaN. 旁读轴映射已在 run<LVL> 预映射进 idx, 这里只有一级寻址
  void gather_(const feature_storage_t *v, const size_t *idx, size_t n, float *dst) const {
    if (!v)
      std::fill_n(dst, n, std::numeric_limits<float>::quiet_NaN());
    else
      for (size_t i = 0; i < n; ++i)
        dst[i] = static_cast<float>(v[idx[i]]);
  }

  // dense fp32 → 目标列就地写 (清零后只写有效子集 valid_indices_): 无中转缓冲, 全 A 只扫一遍
  template <size_t LVL>
  void scatter_(size_t t, size_t dst, const float *y) {
    feature_storage_t *col = store::cs_col<LVL>(day_, t, dst);
    std::memset(col, 0, A_ * sizeof(feature_storage_t)); // fp16 的 0 是全零位
    for (size_t i = 0; i < valid_indices_.size(); ++i)
      col[valid_indices_[i]] = static_cast<feature_storage_t>(y[i]);
  }

  const pool::Panel &members_; // 本库逐日成员 (cs_valid; 只读共享)
  Day day_{};                  // 本日读写句柄, begin_day 换入 / end_day 交还
  Day prev_{};                 // 日期轴前一日句柄 (只读 TS 列; 区间首日空)
  size_t A_;

  std::optional<store::Reader> side_rd_;                   // 旁读库 reader (无旁读列不建)
  store::Readers side_readers_;                            // rd[旁读档] = side_rd_, ids[旁读档] = side_ids_ (同轴空)
  std::vector<uint32_t> side_ids_;                         // 本库 a → 旁读库轴下标 (同轴空)
  std::vector<size_t> side_idx_;                           // 有效子集的旁读轴下标 (同轴不用)
  std::array<store::Source, kLevelCount> side_src_{};      // [源层] 旁读源 (无旁读列的层空)
  std::array<store::IoSlot::Buf, kLevelCount> side_buf_{}; // [源层] 本日 (+ 承接日) 旁读张量 (旁读库轴)

  std::vector<feature_storage_t> member_row_; // 当日成员位行 (cs_valid 整层写; fp16 0/1)
  std::vector<size_t> valid_indices_;         // 本 t 有效资产 (dense 下标 → asset id)
  std::vector<float> input_fp32_;
  std::vector<float> logmc_dense_;                                                      // 中性化输入 (本拍本层)
  std::vector<float> industry_dense_;                                                   // 中性化输入 (本拍本层)
  int neutral_at_ = -1;                                                                 // 本拍已备上下文的目标盘后性 (-1 = 未备)
  bool neutral_ok_ = false;                                                             // 本拍上下文齐 (无前日 → false)
  const cs::NeutralRank::Ctx neutral_ctx_{logmc_dense_.data(), industry_dense_.data()}; // 向量在 ctor 定长, 指针稳定
  std::array<std::vector<uint64_t>, kLevelCount> col_cycles_;                           // [层][列] 截面列用时 (档缺的层空)
};

#undef CS_STR
#undef CS_STR_

} // namespace features::core
