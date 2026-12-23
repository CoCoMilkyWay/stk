#pragma once

#include "data/engine/fund/Remote.hpp"
#include "data/engine/fund/Store.hpp"

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

// ============================================================================
// audit — 核侧 (与 sync 逐项对仗: Unit ↔ Task, plan ↔ plan, run ↔ put(fetch), label ↔ label, Book ↔ Store)
//   plan(frozen, keep)      : 冻结槽按年成单元 → Unit 列表
//   run(client, unit)       : 远端指纹 ↔ 本地指纹 → Sheet (单元内各月清点 + 差异行); 远端故障 (巨潮) → 空, 该单元不记账
//   repair(frozen, sheet)   : 差异行的组键 → 命中冻结槽的 Replace 任务 (直交 sync)
//
// 远端 vs 本地已冻结分片的一致性核对 (只读, 不改盘):
//   抓关月冻结之后服务端的晚到回填与静默改历史.
//
// 指纹 = 每组一行, 每格一个整数 (求和一律落整数, 与行序无关, 逐位确定), 两源同一张格表:
//   格 = n (行数) + 每列两格 nn / s:
//   BigQuant: 服务端 SQL GROUP BY 与本地 arrow 逐行累加同口径, 远端格转十进制字符串回传:
//     n             COUNT(*)
//     列 c 的 nn    COUNT(c)
//     列 c 的 s     double/float: Σ round(c·1e6) (仅有限值)
//                   整数 / bool:  Σ c
//                   timestamp:    Σ epoch_ms(c)
//                   string:       Σ strlen(c)
//                   全 null 列:   无 s 格
//     列清单 / 类型取远端 LIMIT 0 schema (同表各年共用 Columns, 每表查一次); 本地分片缺列 = 全 null.
//     配额 1 cell / 查询 (见 Remote.hpp), 与组数 / 格数无关.
//   巨潮: 无服务端聚合, 只有每栏篇数 —— 栏 = 列 (Cn::tabs), 每栏只 nn = 该栏篇数, n = 各栏之和;
//     远端一组一栏一次 count (月级 = 整月区间, 日级 = 单日), 本地按 cninfo::tab_of(类型码) 分栏计数.
//     测得出补录 / 删除 (篇数变了), 测不出篇数不变的改动 (标题 / 附件 / 类型码); 不计配额.
//
// 定位 = 月级 → 日级两层对偶 (Grain: Month → Day):
//   本地一单元的全部槽一次并行读盘 → 逐日基格; 月级 / 日级指纹与清点都由它线性导出, 零再读
//   月级: 全部格, 远端一单元一次查询, 与本地读盘重叠
//   不一致的月 (两侧皆非空): 只就差异列查该月的日级指纹 (远端一次查询);
//     部分日不一致 → 定位到这些日; 全月各日皆差 → 保留月.
// ============================================================================
namespace data::fund::audit {

// 一表的冻结槽与月版本: 规划 / 记账 / 修复共用同一份, 槽按 at 升序。
struct Frozen {
  Frozen(const Spec &s, const Round &r);

  const Spec &spec;
  std::vector<Slot> slots;
  std::map<Ymd, std::uint64_t> versions;
};

struct Columns;

// 一单元 = 一表 × 一年。借用该表的冻结视图, 同表各年共用列格。
struct Unit {
  const Frozen *table = nullptr;
  std::shared_ptr<Columns> columns;
  int year = 0;
  std::vector<const Slot *> slots;

  Window window() const { return {slots.front()->w.lo, slots.back()->w.hi}; }
};

// 一月的核对结论: 本地清点 (覆盖率分母) + 核对时刻 + 版本 (该月冻结槽各 mtime 之和: 分片重写即作废)
struct Month {
  std::int64_t rows = 0;
  std::int64_t days = 0; // 出现过的 vd 天数
  std::string at;        // 核对时刻 "YYYY-MM-DD HH:MM"
  std::uint64_t ver = 0;
};

// 一处不一致 = 组 × 一格; col 空 = 无列格差 (只差行数 / 一侧为空)
struct Row {
  Ymd key = 0; // 组键 (YYYYMM00 / YYYYMMDD)
  std::int64_t local_n = 0;
  std::int64_t remote_n = 0;
  std::string col;
  bool sum = false; // false = nn, true = s
  std::string local, remote;
};

// 一张表的核对状态: 已核月 (月键 YYYYMM00) + 差异行 (按组键升序). run 产出单元的一份 (at / ver 由 Book::put 盖)
struct Sheet {
  std::map<Ymd, Month> months;
  std::vector<Row> rows;
};

std::vector<Unit> plan(const Frozen &f, const std::function<bool(Ymd month)> &keep);

std::optional<Sheet> run(Client &c, const Unit &u);

// "cn_stock_dividend 2019"
std::string label(const Unit &u);

// 差异行的组键 → 命中冻结槽的整槽 Replace 任务 (Month 一差异月一条; Daily 一差异日一条)
std::vector<Task> repair(const Frozen &f, const Sheet &t);

// ============================================================================
// Book — 核侧的本地账本 (与 Store 对仗: Store 存数据分片, Book 存核对结论)
//   output/data/fund/_audit/<表>.json = Sheet: 每月只留最近一次核对结论; put 后原子整写
//   sheet(f) 只交仍有效的月 (记下的版本 = 当前该月冻结槽的版本) 与其差异行
//   clear(s) 清空该表 (全量核对开核即清, 逐单元 put 写回 → 中断后增量核对接着核)
// ============================================================================
class Book {
public:
  Book();

  void put(const Unit &u, Sheet part, const std::string &at);

  void clear(const Spec &s);

  Sheet sheet(const Frozen &f) const;

private:
  std::map<std::string, Sheet, std::less<>> sheets_;
};

} // namespace data::fund::audit
