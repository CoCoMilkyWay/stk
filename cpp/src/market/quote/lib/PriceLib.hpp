// PriceLib — 行情的历史价格库 (MarketHub 持有, 自带 worker): 两类 (个股 = 资产轴全部, 行 = 全局 id / 篮子 = 篮子表全部, 行 = 篮子下标)
//   × 两种根 (日根 / 分钟根), 一趟合成落盘, 之后只补新日; 派生两类 (账户 = 账本回放 ⇄ 外盘 = 原始根合本轴的日) 整条重算 (不落盘).
// 日脊 = 历史日 [D] (各类同一条; 首日只定成员, 无根). 个股类的源:
//   库段 [0, L) = all.bar 落盘日, 源 = LibDay (基准 = D−1 行前收, 日根 + L_1min 分钟根); 一趟 lib_pass, 按批:
//     批首先并行读本批各日 (及前一日) 的日根行; 整块 (库段新日起于块界且够 kBlock 日) = 日根行先定行表与各行的格, 全块的文件映像在内存里建,
//     各日并行合成、日根 / 分钟根当场进格, 块末逐行过链, 映像分片并发直写 (绕过页缓存) 成块 (不经单日段, 无封块重写);
//     其余 (块界前 / 不足一块) 走单日段.
//     篮子类跟得上时同趟: 各日在同一件里用内存中的个股件合成篮子 (BuildDay), 不回读个股段; 整块的篮子件块末按日序过链直写成块.
//     整块按批: 一批 G 块 (核多于一块的日数时多块同批, 两批的块件至多占可用内存的一半), 各日并行合成;
//     上一批的收尾件 (各块按序过链 + 头片 / 篮子块 / 分钟根各片) 同趟并发 (两批件轮用), 批间不空等, 落完换上、落头;
//     另一件排头把下一批各日要读的列交内核预读 (读盘与合成重叠); 分钟根各片匀插在各日之间 (核少 / 盘慢时等盘的件不扎堆)
//   补段 [L, D) = 库末日之后的交易日; 源分两截, 一日只取其一:
//     基本面段 [L, L + F) = 至 asset::Info::quote_end, 源 = FundDay (bar1d 行 + bar1m 分钟根);
//     新浪段 [L + F, D) = 其后接连有新浪归档 (StockRoute.hpp) 的日, 源 = SinaDay (末快照 + 分钟根); 基本面盖住的归档随即删
//     补段逐日认 (日, 截): 库段没长时, 打头 (日, 截) 都不变的日盘上留着 (只重放链), 其后重算
//   补段的源稠密在资产轴上 ⇒ 库轴外的个股 (新股等) 也有补段的根.
// 篮子类 = 个股类的根 (落盘的 SegDay / 同趟的 BuildDay) × 成员 → Lane (一日一件), 跟着个股类的日脊补到末日:
//   成员: 库段 = 交易日 D 的选股表 (members), 补段 = 库末日之后冻结, 逐日过 drift (漂移比 = 个股类的 收 / 前收)
//   一趟 basket_pass (补到末日 fold / 换表重排 refold 同一条; 件序同 lib_pass): 按批 (接连数段, 日数够分给全部线程), 一批的件同趟并发 =
//     本批各日成员的个股行交内核预读 + 下一批各日的成员 (补段的按日序接续出) + 上一批各段的落盘 + 本批各日的合成 (一日见 Fold::day);
//     趟后换上上一批的段, 本批按日序过链
//   篮子类只依个股类 + 篮子表, 一个篮子的全史只依其身份 (BasketTable::key) ⇒ 篮子表一变只重合身份变了的篮子 (refold, 见落盘)
//   末了留交接 (BasketHandoff): 末个历史日之后那个交易日的成员表 + 各篮子末日点位, A 股一路的篮子当日合成接着它
// 交接两份对仗 (构造时给的 Binds; 一变即交给当日一路, 在发布之前 ⇒ 读端拿到新库时当日已换上新交接):
//   篮子 BasketHandoff → A 股一路 (StockRoute::bind) ⇄ 外盘 ForeignHandoff (各品种全史覆盖到的末日 + 末日收) → 外盘一路 (ForeignRoute::bind)
// 有效价 = 存价 × 因子; 只存有日根的行日 (无根的日不过链: 前收与参考价逐日相消, 跳过不改因子):
//   个股: 存价 = 原价, 因子 = 后复权 (自首个有根日 1 起, 逢前收 ≠ 参考价乘 参考价 / 前收)
//   篮子: 存价 = Lane 的比 (前日 = 1), 因子 = 前日点位 (自 kBase 起, 逐日 × 前日比收)
//   分钟根 = 紧凑形 (Bars.hpp Packed; 个股 f16 口径 ⇒ 库段 f16 原价逐位还原, 篮子 = 振幅等分), 价基 / 步长随日根
//   日根带当日资金流摘要 (DayFlow; 个股 = 本只分钟涨跌法, 篮子 = 成员之和): 大范围按日读, 不碰分钟根
// 落盘 run/features/<池>/<档>/cache/price/ (单元: 头与段互相才读得懂, 坏一件整个重建; 稀疏段, 段内行主序 ⇒ 一行全史 = 每段一段连续读; 库全量重算连目录一起删; 段 = 只读映射, 与读出的全史共持):
//   head.bin = Head + 资产轴前缀指纹 + 篮子表指纹 + 篮子类各行的身份 + 日脊 + L + F + 篮子类日数 + 两类封块数
//     + 两类的链 (末日因子 / 参考价; 行数 = 链长). 链: 个股 = 库段末的; 篮子 = 篮子类库段末的 (篮子类未及库末 = 其末日的)
//   hand.bin = 篮子交接 (成员表 + 各篮子末日点位) + 所对的戳: 库与补段都没变 (重开程序) 且戳对得上 → 直接交, 不读选股表 (all.bar 日层全史)
//   <类>/b<首日>.bin = 封好的块 (库段 kBlock 日), <类>/d<日>.bin = 其后的单日段 (库段尾 + 补段); 库段的单日段每满 kBlock 日即并成一块
//   段 = 段头 (篮子类记所依的篮子表指纹) + 行表 (键升序; 日 / 分钟位图) + 日根 + 分钟根 (与日根同位, 缺分钟根的占一格空根);
//     写一律 tmp + rename, 头后于段落盘 ⇒ 头外的段开库即删
//   头对得上、资产轴以其为前缀、个股段齐且库段是库日轴的前缀 (pool::extends) → 补段截到留着的日, 只合成库段新日再续算补段;
//   否则清目录从头. 篮子段不齐 → 只清篮子类. 段齐 = 头所述的段都在且完整 (头 + 长度对得上; 掉电截断的当作缺). 每批落一次头 (取消不丢已合成的)
//   篮子表换了 → 篮子类截到库段之内, 逐段按新表重排 (refold): 身份对得上的篮子搬旧行 (根与链照旧), 其余各日合成 (只收这些篮子的成员);
//     逐段换上, 末了落头. 段头指纹 = 新表的段已换过 (中断后接着换: 链照它重放); 混进第三张表的 (换到一半表又变) → 只清篮子类
// 读: series = 一行全史 (日根 + 复权倍数; minute = 分钟紧凑根的视图: 指进段的映射, 不解码不拷)
// 派生两类 (两类同形 Derived: 输入一变整条重算; 账户依日脊, 换戳也重放 ⇄ 外盘不依日脊, 跨戳沿用):
//   账户 = 资金流水账本 × 个股连分钟的全史回放 (Account.hpp account_history, 与当日同一核; 不落盘) ⇄ 外盘 = 原始根逐交易日合各品种本轴的日 (Foreign.hpp foreign_history, 与当日同一核;
//   不再变的日落盘 ForeignStore (output/run/market/foreign/, 段与个股 / 篮子两类同一套), 重开即读映射, 只合近日; 逐品种同值即沿用上一份) → 外盘交接
// 服务 (base/thread/Service.hpp, 随对象): 请求 = 要的全史 (标的 × 连不连分钟) + 基本面段末日 + 行情日 + 派生两类的输入 AccountIn ⇄ ForeignIn (MarketHub 每帧并成; 变了即补);
//   每趟: 补库 (请求只在流程就绪后发, 与写库不同代; 只析构中断, 新请求不打断; 篮子交接) → 库变了重建日脊 / 篮子全表 (+ 交接的普查) / 两类日脊末段 (日根 + 分钟根视图)
//   → 派生两类有要重算的即先发一份 (篮子 / 个股不等它们; 本戳未算的那类 = 空带) → 账户 → 外盘 (+ 外盘交接) → 读要的 (按 (标的, 戳) 沿用; 新请求打断)
//   → 发布 PriceView (与上份同则不发). 进度: Loading = 合成天 (库段 + 补段 + 篮子类重排 / 合成, 一趟一次 begin), Running = 读要的全史 (只);
//   此刻在做哪一步 = doing (GUI 状态行)
// 线程: 库只 worker 读写, 外面只经 PriceView 读; 合成线程池随对象 (全部核, 按可用内存封顶; 两类按日并行合成, 篮子全表按篮子并行读)
#pragma once

#include "base/Date.hpp"
#include "base/container/Lru.hpp"
#include "base/thread/Exec.hpp"
#include "base/thread/Progress.hpp"
#include "base/thread/Service.hpp"
#include "disk/Disk.hpp"
#include "market/quote/Quote.hpp"           // Kind / PerMarket / Series / Tape / PriceView / Derived
#include "market/quote/derived/Account.hpp" // AccountIn / Equity
#include "market/quote/derived/Foreign.hpp" // ForeignIn / ForeignClocks / ForeignStore
#include "rule/Members.hpp"

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <vector>

namespace features::store {
struct Lib;
}
namespace data::fundamental {
class Catalog;
}
namespace features::pool {
struct Picks;
}

namespace market::quote {

// 要一个标的的全史 (篮子不连分钟的恒在, 不必要)
struct Want {
  Ref ref;
  bool minute = false;
  bool operator==(const Want &) const = default;
};
// 一次请求 (MarketHub 每帧并成)
struct PriceRequest {
  std::vector<Want> wants;          // (类, 键) 升序, 一个标的一项 (连分钟的盖过不连的)
  base::Ymd mark = 0;               // 基本面段末日 (asset::Info::quote_end)
  base::Ymd live = 0;               // 新浪行情日 (换日 = 可能多一份归档)
  Derives<AccountIn, ForeignIn> in; // 派生两类的输入 (Feed::in)
  bool operator==(const PriceRequest &) const = default;
};

// 当日合成的交接 (历史末日 → 当日一路接着合所需; 两份对仗):
//   篮子 = 末个历史日之后那个交易日的成员表 (全局 id) + 各篮子末日点位 ⇄ 外盘 = 各品种全史覆盖到的末日 (当日 = 其后那个交易日) + 末日收 (当日的前收)
struct BasketHandoff {
  rule::Members mem;
  std::vector<double> level; // [篮子]
};
struct ForeignHandoff {
  std::array<base::Ymd, kForeigns> done{}; // [品种] = ForeignIn::done
  std::array<float, kForeigns> close{};    // [品种] 0 = 无全史
  bool operator==(const ForeignHandoff &) const = default;
};
// 交接的去处 (worker 线程调)
struct Binds {
  std::function<void(const BasketHandoff &)> basket;   // → StockRoute::bind
  std::function<void(const ForeignHandoff &)> foreign; // → ForeignRoute::bind
};

struct PriceStore; // 两类的段 (映射)
struct DayBuild;   // 一类一日的件 (内存)
struct BasketSeg;  // 篮子类一趟要落的一段

class PriceLib : public base::Service<PriceLib, PriceRequest>, public base::Latest<PriceView> {
  friend base::Service<PriceLib, PriceRequest>;

public:
  static constexpr const char *kName = "PriceLib";
  static constexpr size_t kKeep = 32; // 留在内存的全史数 (两类同一份; 请求的上限)
  static constexpr size_t kBlock = 64;
  static constexpr size_t kThreadBytes = size_t{128} << 20; // 每个合成线程的工作区 (分钟读 + 一日的件 (同趟连分钟根的还原) + 篮子合成件)
  static constexpr double kBase = 1000;
  // 一行的因子链: 末日因子 (0 = 尚无根) / 参考价 (末个收盘, 按前收滚动; 0 = 尚无)
  struct Link {
    double f = 0;
    float ref = 0;
  };

  PriceLib(std::shared_ptr<const Calendar> cal, Binds binds);
  ~PriceLib();

  // worker 此刻在做 (GUI 免锁读, 状态行): 一步一行 kStepDefs = 状态行的话 + 计数单位 (计数 = 进度面 done / total; 无单位 = 不计数)
  enum class Step : uint8_t { Idle,    // 闲: 发布即最新请求的
                              Check,   // 核对库 / 补段要不要补
                              Sync,    // 补库 (合成天)
                              Wait,    // all.bar 库在落新日: 等下一请求再补
                              Rebuild, // 库变了: 日脊 / 篮子全表 / 两类日脊末段
                              Replay,  // 账户回放
                              Project, // 合外盘
                              Read };  // 读要的全史 (只)
  struct StepDef {
    const char *what, *unit;
  };
  static constexpr StepDef kStepDefs[] = {
      {"价格库空闲", ""},
      {"价格库核对…", ""},
      {"价格库续算", "天"},
      {"价格库等 all.bar 落完新日 (算完自动接上)", ""},
      {"价格库重建日脊 / 篮子全表…", ""},
      {"价格库回放账户…", ""},
      {"价格库合外盘", "天"},
      {"价格库读全史", "条"},
  };
  static_assert(std::size(kStepDefs) == static_cast<size_t>(Step::Read) + 1, "kStepDefs 与 Step 一一对应");
  std::atomic<Step> doing{Step::Idle};

private:
  static constexpr base::Phase kStart = base::Phase::Loading;
  struct Head {
    uint64_t magic = 0, lib = 0; // 库轴指纹
    base::Ymd first = 0;         // 库首个落盘日
    bool operator==(const Head &) const = default;
  };

  Progress &board() { return *this; }
  bool run(PriceRequest &req);
  // 发布 = 本戳留着的全部 (不只本次要的: 切页不闪), 键升序; 派生一类本戳未算 = 空带 (Frame::covers 假: 尚无结论); 与上份同则不发
  void offer();
  template <class Ar>
  void snap(Ar &ar);
  void save_head();
  template <class Ar>
  void hand(Ar &ar); // hand.bin 的体: 交接 (成员表 + 末日点位)
  PriceStamp stamp() const;
  size_t rows(Kind s) const { return link_[s].size(); }                      // 个股 = 资产轴前缀长, 篮子 = 篮子表长
  size_t days(Kind s) const { return s == kStock ? dates_.size() : bdays_; } // 一类落盘的日 (日脊前缀)
  // 头 / 个股段对不上 → 两类清空从头 (只留库首日); 篮子表 / 篮子段对不上 → 只清篮子类; 资产轴长了 → 个股行跟上
  void reopen(const features::store::Lib &lib, const std::vector<base::Ymd> &dates);
  void wipe(const std::vector<base::Ymd> &dates);
  void wipe_baskets();
  void cut_baskets(size_t B); // 篮子类截到前 B 日 (删其后的单日段; 不切进封好的块)
  bool open_kind(Kind s);     // 头所述的该类段全在 → 映射 (头外的删); 缺 → false
  // 个股: 库段补到 dates, 补段补到基本面段末日 mark 及其后接连的新浪归档; 篮子类跟上, 再定交接; false = 中断 / 判废
  bool sync(const features::store::Lib &lib, const std::vector<base::Ymd> &dates, base::Ymd mark);
  // 个股库段补到 dates (见文件头); pk 非空 = 篮子类同趟合成 (须与个股类同日数); false = 中断 / 判废
  bool lib_pass(const features::store::Lib &lib, const std::vector<base::Ymd> &dates, const features::pool::Picks *pk);
  // 个股补段 tail (前 F 日基本面段, 其余新浪段): 前 keep 日盘上留着, 其后合成落盘; false = 中断
  bool fill(const data::fundamental::Catalog &cat, const std::vector<base::Ymd> &tail, size_t F, size_t keep);
  // 篮子表换了 (篮子类已截到库段之内): 逐段按新表重排 (见文件头); false = 中断
  bool refold(const features::pool::Picks &pk);
  // 篮子类补到日脊末日 (源 = 个股类的段, 成员见文件头) → 交接; false = 中断
  bool fold(const features::pool::Picks &pk);
  // 篮子类一趟 (fold / refold 同一条, 见文件头): 段 outs (日序接连) 各日合成落段; only = 要合成的篮子 (空 = 全部), 其余搬旧段的 from 行;
  //   tm = 补段日的冻结成员 (逐日过 drift; 无补段日 → nullptr); chain(i, b) = 日 i 按日序过链 (b = 合成的件, nullptr = 留着的段); false = 中断
  bool basket_pass(const features::pool::Picks &pk, std::span<const uint8_t> only, std::span<const uint32_t> from, rule::Members *tm, const std::vector<BasketSeg> &outs,
                   const std::function<void(size_t, DayBuild *)> &chain);
  // 一类日 d 的件 b 过链 z (就地推进, 填因子) → 落成单日段, 该类 + d
  template <Kind S>
  void commit(base::Ymd d, DayBuild &b, std::vector<Link> &z);
  template <Kind S>
  void seal();        // 该类库段满 kBlock 日的单日段并成块
  void cut(size_t D); // 日脊截到 D 日 (删两类其后的单日段)
  // 一行自第 from 日起的全史 (minute = 连分钟根); 无根 → false
  bool series(Ref ref, bool minute, Series &s, size_t from = 0) const;
  // 一类的日脊末段: 自末段往前, 各行取够 kTailDays 个有根日 (日根 + 分钟根视图, 指进段的映射)
  template <Kind S>
  std::shared_ptr<const Tails> tails_of() const;
  void rebuild(); // 库变了: 日脊 / 篮子全表 (+ 普查) / 两类日脊末段

  const std::shared_ptr<const Calendar> cal_;
  const Binds binds_;
  std::atomic<bool> quit_{false}; // 补库只认它 (析构)
  disk::Key lib_;                 // 所在特征库
  Head head_;
  uint64_t prefix_ = 0;               // 资产轴前 rows(kStock) 条的指纹
  uint64_t table_ = 0;                // 篮子类所依的篮子表指纹 (BasketTable::hash)
  std::vector<uint64_t> bkeys_;       // [篮子] 篮子类各行的身份 (BasketTable::key)
  std::vector<base::Ymd> dates_;      // 日脊 = 个股类的日
  size_t lib_days_ = 0;               // 库段日数 L
  size_t fund_days_ = 0;              // 基本面段日数 F
  size_t bdays_ = 0;                  // 篮子类的日数 (≤ 日脊)
  PerMarket<size_t> sealed_{};        // [类] 封好的块数 (库段 [0, sealed × kBlock))
  PerMarket<std::vector<Link>> link_; // [类][行] 链 (见文件头 head.bin)
  std::unique_ptr<PriceStore> store_;
  PriceStamp at_;             // 交接所对的戳 (空 = 未定 / 补到一半)
  rule::Members mem_;         // 篮子交接: 成员表
  std::vector<double> level_; // 篮子交接: [篮子] 末日点位
  static int threads();       // 合成线程数: 全部核, 至多此刻可用内存的一半 / kThreadBytes
  base::exec::ForkJoin pool_{threads()};
  // worker 私有: 本戳 (built_) 的日脊 / 篮子全表 / 两类日脊末段 / 普查 / 派生两类 + 沿用的读
  PriceStamp built_;
  std::shared_ptr<const std::vector<base::Ymd>> spine_;
  std::shared_ptr<const Tape> baskets_;
  PerMarket<std::shared_ptr<const Tails>> tails_;
  std::shared_ptr<const Census> census_;
  Derives<Derived<AccountIn, Equity>, Derived<ForeignIn, ForeignClocks>> derived_; // 账本的回放 (tape 空 = 本戳未算) ⇄ 原始根合的本轴的日 (tape 空 = 未算; 跨戳沿用)
  ForeignStore fstore_;                                                            // 外盘不再变的日 (盘上件; 跨戳沿用)
  base::Lru<Ref, Series> kept_;                                                    // 本戳读出的全史 (两类; 一标的一份, 要连分钟时就地升级; 留 kKeep 个; 换戳即清)
};

} // namespace market::quote
