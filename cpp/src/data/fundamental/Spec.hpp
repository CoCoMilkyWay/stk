// fundamental — 日频基本面数据集: 一张表 = kSpecs 一行, 三个数据源 (BigQuant / Tushare / 巨潮) 同一类型
//
//   Spec   元描述 (本文件): 落盘形态 Shape × 快照 Snap × 数据源 src, 写读两侧共用
//          因果安全 (vd / drop) 在 Spec 层; 传输细节 (表名 / 键列 / 参数 / 列型) 在 src 层
//   Task   一次抓取 (本文件): 表 × 分片键 at × 窗口 × 写法 —— Remote::fetch 与 Store::put 的共同输入
//   Store  本地: 清单 Catalog + 轮视图 Round + 分片槽 slots / frozen + 唯一读点 read / 唯一写点 put (Store.hpp)
//   Remote 远端: Clients + fetch(clients, task) → Table, 各源同骨架 (Remote.hpp)
//   sync   写侧: plan(s, r) → Task 列表, 逐个 put(fetch) (Sync.hpp)
//   Lane   道 (本文件): 数据源 × 形类, 同步开关 / 进度 / Sync 页分节的同一单位
//   audit  核侧: plan(s, r, keep) → Unit 列表, run(clients, unit) → Sheet, repair → Task 列表, Book (Audit.hpp)
//   Scan   读侧: split → fold → merge; Month / Meta / 最新日 / Daily 同一 Rows 视图 (Scan.hpp)
//
// 依赖单向: fundamental → api/{bigquant, tushare, cninfo}::Client (纯传输, 不知 Spec)
#pragma once

#include "base/Date.hpp"

#include <cstddef>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>
#include <vector>

namespace data::fundamental {

using base::Ym;
using base::Ymd;

// 同步参数 (sync::plan / Store 分片槽共用)
//   kSyncStart: 同步起点 (A 股财报电子化从 2015 起逐渐完整). 与 Config::start_date (回测日历起点)
//     语义不同, 不合并 —— 基本面历史为特征表全周期服务, 不随回测日历收窄
//   kLookbackDays: 月末仍在该窗口内的月视为开放月 (兜服务端回填修订)
//   kDedupSeconds: parquet mtime 距今 < 该值则本轮跳过 (连跑零网络)
inline constexpr Ymd kSyncStart = 20150101;
inline constexpr int kLookbackDays = 7;
inline constexpr int kDedupSeconds = 60 * 60;

// 落盘形态 (分片键 Ymd at 与 disk::Key::date 同构: 0 = Meta, YYYYMM00 = Month, YYYYMMDD = Daily)
//   Month: output/data/fundamental/YYYY-MM/<name>.parquet, 行按 vd 归月 (0 行月也落文件 = 拉过)
//   Meta : output/data/fundamental/_meta/<name>.parquet 单文件整刷
//   Daily: output/data/fundamental/YYYY-MM/<name>/YYYY-MM-DD.parquet, 一交易日一文件 (vd 为分钟时间戳, 单日即大表)
enum class Shape { Month,
                   Meta,
                   Daily };

// 每个分片窗口内取哪些行 (以 vd 为准)
//   All: 全部
//   Day: 只留一天 —— Month 取最早 (MIN, 月初快照), Meta 取最晚 (MAX, 最新交易日快照); 方向由 Shape 定
//
// kSpecs 静态初始化期逐行断言:
//   vd 空 ⇒ Meta·All;  Bq{Partition} ⇒ vd == "date" (服务端分区列)
//   Tu{Range|Day} ⇒ Month·All;  Tu{Concept} ⇒ Meta·Day
//   Cn ⇒ Month·All·avail_hour=24 (公告当日发到夜里, 只拉到昨天才保证整日完整)
//   Daily ⇒ Bq{Partition}·All·avail_hour=24 (日文件落盘即整日, 只拉到昨天才保证整日完整)
enum class Snap { All,
                  Day };

// BigQuant 窗口谓词的裁剪方式
//   Where    : 纯 SQL WHERE
//   Partition: vd 是分区列 → 另附 filters 服务端裁剪
enum class Prune { Where,
                   Partition };

// Tushare 接口抓取模式
//   Range  : 区间接口, 窗口 1 次调用 {start_date, end_date}
//   Day    : 逐日接口, 窗口内逐日各 1 次 {param: YYYYMMDD}
//   Concept: 东财概念板块快照 (dc_index 名单 × dc_member 并发拉取成分)
enum class TuMode { Range,
                    Day,
                    Concept };

// BigQuant DAI. 远端表名 (FROM 子句) = table, 空 = Spec::name
struct Bq {
  static constexpr std::string_view key = "instrument"; // 资产键列
  Prune prune;
  std::string table = {};
};

// Tushare HTTP
//   num → 声明为 double 的列, 其余一律 string (全 null 列无从推断, 不声明会跨月漂移)
struct Tu {
  static constexpr std::string_view key = "ts_code"; // 资产键列
  TuMode mode = TuMode::Range;
  std::string api = {};
  std::string param = {};
  std::vector<std::string> num = {};
};

// 巨潮资讯公告检索 (data/api): 一张表 = tabs 各栏之并 (同一接口同一字段, 编号不相交, 栏由类型码自明); 窗口内逐日各栏全市场
//   列 / 列型由协议定 (cninfo::kFields), 行 = 一篇公告; 挂的 secCode 可为多码 / 只挂债券码 ⇒ 键列是公司 orgId
struct Cn {
  static constexpr std::string_view key = "orgId"; // 公司键列
  std::vector<std::string> tabs = {};
};

struct Spec {
  std::string name; // 本地表名 = parquet 文件名 (Daily: 目录名)
  std::string vd;   // 因果安全可见日列; 空 = 无日期维度 (仅 Meta·All)
  Shape shape;
  Snap snap;
  int avail_hour; // day X 数据于 X 日该小时后完整:
                  //   0 = 排程提前入库; 9/10 = 真盘前; 20 = 盘后批; 24 = 全天涓流, 次日才完整
  std::variant<Bq, Tu, Cn> src;
  std::string desc;                   // 表内容一句话 (GUI Database → Sync)
  std::vector<std::string> drop = {}; // 不落盘的列: vd 之后才回填的未来信息 (各源同一步剥离)
};

// 键列: Bq / Tu = 资产 ("000001.SZ" 形), Cn = 公司 (orgId)
inline std::string_view key_col(const Spec &s) {
  return std::visit([](const auto &src) { return src.key; }, s.src);
}

template <class Src>
bool from(const Spec &s) { return std::holds_alternative<Src>(s.src); }

// 参与远端指纹核对的表: BigQuant 的 Month / Daily (SQL GROUP BY 逐列指纹) + 巨潮 (每栏篇数)
inline bool audited(const Spec &s) { return (from<Bq>(s) && s.shape != Shape::Meta) || from<Cn>(s); }

// 轨 = 数据源 (轨号 = Spec::src 的下标): 对端 / 客户端类型 / 是否计周配额 (BigQuant 轨) 的单位
// 道 = 数据源 × 形类 (Daily 与否): 并行 / 同步开关 / 进度 / Sync 页分节的单位 —— Sync 与 Audit 各道并行, 道内 sync_ways / audit_ways 路 (一路一份客户端)
enum Track : std::size_t { kTrackBq,
                           kTrackTu,
                           kTrackCn,
                           kTracks };
static_assert(std::is_same_v<decltype(Spec::src), std::variant<Bq, Tu, Cn>>, "轨号与 Spec::src 下标一一对应");
inline Track track_of(const Spec &s) { return Track(s.src.index()); }
enum Lane : std::size_t { kLaneBq,
                          kLaneBar1m,
                          kLaneTu,
                          kLaneCn,
                          kLanes };
struct LaneDef {
  const char *tag;  // 日志 tag / 配置键 / Sync 页道名
  const char *name; // Settings 开关名 / Sync 页分节标题
  const char *desc; // 一句话说明
  Track track;
  bool daily;     // 该道的表是否 Shape::Daily
  int sync_ways;  // 同步的道内并发路数 (一路 = 一份客户端, 逐件 fetch(i+1) ∥ put(i), 驻留 ≤ 2 路数 张表)
  int audit_ways; // 核对的道内并发路数 (一路 = 一份客户端, 逐单元 远端指纹 ∥ 本地满核读盘); 0 = 不参与核对
};
// 路数的实测依据 (远端一件的用时 → 多路之后的均摊):
//   bigquant       同步: 一月 * 查询 ~0.2s, 往返为主: 8 条 1 路 2.1s / 2 路 1.2s / 4 路 0.8s / 8 路 1.2s
//                  核对: 一年 GROUP BY 指纹 ~0.3s: 8 条 1 路 2.2s / 2 路 1.6s / 4 路 1.2s / 8 路 1.1s
//   bigquant.bar1m 同步: 一日 ~100MB, 带宽为主 (~18-20 MB/s, 与路数几乎无关), 多路只多驻留
//                  核对: 一年指纹 ~14s 服务端算, 回包极小: 均摊 1 路 14.4s / 2 路 8.4s / 4 路 5.9s; 本地一年读盘 + 指纹 (满核) 数秒同量级 → 2 路两侧持平, 再多只叠满核读盘与驻留
//   tushare        并发在 tushare::Client::batch 内 (kWidth); 不参与核对
//   cninfo         按 IP 限突发, 节拍全进程共用 (api/Cninfo.hpp): 多路只为叠住往返 (~0.12s), 总速率与路数无关
inline constexpr LaneDef kLaneDefs[kLanes] = {
    {"bigquant", "BigQuant 日频", "日频表 / 静态表 / 交易日历, 一表一月一条查询 (1 cell)", kTrackBq, false, 4, 4},
    {"bigquant.bar1m", "BigQuant 分钟线", "全市场 1 分钟线 bar1m, 一交易日一文件一条查询 (1 cell / ~100MB)", kTrackBq, true, 1, 2},
    {"tushare", "Tushare", "事件表 + 东财题材概念快照 (不参与 Audit)", kTrackTu, false, 1, 0},
    {"cninfo", "巨潮资讯", "上市公司公告 (全文 + 投资者关系), 一日一栏全市场翻页; Audit 核每栏篇数", kTrackCn, false, 4, 4},
};

// 表所属的道 (kSpecs 每行恰属一道)
Lane lane_of(const Spec &s);

// 一次抓取的 vd 闭区间 [lo, hi]; {0, 0} = 无日期维度 (vd 空)
struct Window {
  Ymd lo = 0, hi = 0;
};

// 组键 = 分片键同构的 Ymd (分片 / 槽 / 指纹组 / 核对差异 / 账本同一个键):
//   Month YYYYMM00 ⊃ Day YYYYMMDD —— 上级 = group_of(Month, 子键)
//   远端 SQL 表达式 = Remote::group_expr, 本地 = group_of, 两侧逐值同形
enum class Grain { Month,
                   Day };

constexpr Ymd month_at(Ym m) { return m * 100; }
constexpr Ymd group_of(Grain g, Ymd d) { return g == Grain::Month ? month_at(base::ym_of(d)) : d; }
constexpr Grain grain_of(Ymd k) { return k % 100 ? Grain::Day : Grain::Month; }
// 两组键一方含另一方 (同键 / 月键含其各日)
constexpr bool overlap(Ymd a, Ymd b) { return a == b || group_of(Grain::Month, a) == b || a == group_of(Grain::Month, b); }

// 落盘方式 (单文件 tmp+rename 原子; Month 0 行也落文件 = 拉过)
//   Replace: 覆盖整个分片 (Meta·Day 增量探测 0 行时保留现存快照并刷新 mtime)
//   Append : 追加在末尾 (Month·All 开放月水位增量; 0 行时刷新 mtime)
enum class Write { Replace,
                   Append };

// 一次抓取 = 表 × 分片键 × 窗口 × 写法; 落盘 = put(t, fetch(clients, t))
//   at: 0 = _meta, m * 100 = Month (YYYYMM00), d = Daily (YYYYMMDD)
//   Append: 仅 Month·All 开放月, w.lo = 水位 + 1
//   Daily : 一日一任务, at = d, w = [d, d], 恒 Replace
struct Task {
  const Spec *spec = nullptr;
  Ymd at = 0;
  Window w;
  Write how = Write::Replace;
};

extern const std::vector<Spec> kSpecs;

// 按表名查; 不在 kSpecs → assert
const Spec &spec(std::string_view name);

} // namespace data::fundamental
