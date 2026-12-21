#pragma once

#include "base/Date.hpp"

#include <cstdint>
#include <filesystem>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

// ============================================================================
// 落盘 — 仓库下 output/ 的唯一布局 + 唯一路径入口
//
// 两张表: 段表 DISK_SEGS (一行一种段) × 布局表 DISK_LAYOUT (一行一节点); 盘上只许出现表里的节点.
//   节点名 = 前缀 + 段 + 后缀. 段 = 键 Key 的一个字段 × 写法 × 值域; 键沿父链累积, 子节点可依赖祖先已定的字段.
//   类 Kind: Dir 目录 (子节点逐个在表里) / File 文件 / Bundle 目录 (内部由写者自理, 不展开)
//   一个节点名两向互逆: name (键 → 名) ⇄ parse (名 → 键), 判据 = 写法 ∧ 值域;
//   拼路径 path (断言) / 列举 list (过滤) / 整理 tidy (disk/Tidy.hpp, 判定) 同一判据.
//
// output/ = 顶层一体系一目录 (与左栏任务对仗); config/ 人定的输入 ⇄ 各体系产物 ⇄ run/ 运行产物 (整删无损), 三面同名:
//   config/    人定的输入 (settings / beta / alpha / market / agent / live); 本机件由 output/.gitignore 逐项列出
//   data/      ① 数据: 外部源原样 + 编码                  run/data/      编码日志 / 归档修复
//   features/  ② 特征库 ← data (<池>/<档>)                 run/features/  计算日志 / 节点用时
//   alpha/     ③ 因子: 成本模型 + 因子基 (<层>, 全局) × 权重 (<池>/<层>) + 组合
//                                                         run/alpha/     算子表 / 成本样本 / Search 日志 (同权重的 <池>/<层>)
//   agent/     ③ 旁路: 与 alpha/ 同形的候选 → 入库         run/agent/     接口地址 / 工具样例 / Search 日志 (同会话作用域)
//                                                         run/market/    外盘全史 (价格库的外盘一侧)
//   live/      ⑤ 账户: 券商原样                            run/live/      事务 / 交互日志 / 实盘特征对拍 / 客户端适配 (<客户端>/: 注入件构建 / 录制)
//                                                         run/shell/     进程级: TSan 报告 / 崩溃栈
//
// 读写: 小文件 (清单 / 配置 / 因子 / 记录行) 走 read / write / append; write = <正式名>.tmp → rename 原子替换.
//   大块数据 (逐笔日文件 / 特征日文件 / 快照 / parquet / CTA 库 / 日志流 / Bundle 内部) 只从 path 取路径, 读写自理,
//   临时文件同样只许 <正式名>.tmp. 删走 remove: 目录先 rename 成墓碑 <名>.trash.<序> 再删 (多方并发删同一目录安全).
//   .tmp / 墓碑是唯一许可的残留 (崩溃留下), tidy 直接清.
// ============================================================================
namespace disk {

enum class Kind : std::uint8_t { Dir,
                                 File,
                                 Bundle };

// 键: 一个节点实例的全部段值; 只填路上用到的字段 (designated initializer 按声明序)
struct Key {
  std::string pool, tier, lvl, level, hold;
  bool test = false;
  base::Ymd date = 0; // 日期段逐级细化: YYYY0000 → YYYYMM00 → YYYYMMDD
  std::string stamp, name;
  bool operator==(const Key &) const = default;
};

// 写法: Lit 字面 (前缀即全名) / Flag Key::test ⇄ main / test / Date 模式串, Y M D 位载 Key::date 的年 / 月 / 日, 其余字面
//       / Shape 模式串, # 位为数字 / Word [A-Za-z0-9_]+ / Dotted 以 "." / "+" 连的 Word 或 "-"
//   日期段只细化不改写: 段载的分量须与键里已定的相符, 月须有年, 日须有月
// clang-format off
#define DISK_SEGS(X)                                                                                     \
  /* 段          写法     模式                 字段           值域 */                                     \
  X(Lit,        Lit,     "",                  nullptr)       /* -                                   */  \
  X(Mode,       Flag,    "",                  nullptr)       /* Agent 正式 / 自检                    */  \
  X(Year,       Date,    "YYYY",              nullptr)       /* -                                   */  \
  X(Month,      Date,    "MM",                nullptr)       /* -                                   */  \
  X(Day,        Date,    "DD",                nullptr)       /* -                                   */  \
  X(Ymd,        Date,    "YYYYMMDD",          nullptr)       /* -                                   */  \
  X(Date,       Date,    "YYYY-MM-DD",        nullptr)       /* -                                   */  \
  X(Ym,         Date,    "YYYY-MM",           nullptr)       /* -                                   */  \
  X(Stamp,      Shape,   "########-######",   &Key::stamp)   /* 本地时刻 stamp_now                   */  \
  X(Pool,       Dotted,  "",                  &Key::pool)    /* 池表 feature_pools                   */  \
  X(Tier,       Word,    "",                  &Key::tier)    /* 档 kTierIds                          */  \
  X(Lvl,        Word,    "",                  &Key::lvl)     /* 特征层 (该档有的层)                   */  \
  X(Level,      Word,    "",                  &Key::level)   /* 因子层 kFactorLevels                 */  \
  X(Hold,       Word,    "",                  &Key::hold)    /* 持有期 hold_token                    */  \
  X(Table,      Word,    "",                  &Key::name)    /* 基本面表 kSpecs (形态合所在目录)       */  \
  X(Factor,     Word,    "",                  &Key::name)    /* 因子名 valid_factor_name               */  \
  X(Portfolio,  Word,    "",                  &Key::name)    /* 组合名 valid_factor_name               */  \
  X(Note,       Word,    "",                  &Key::name)    /* Agent 记录类 kNoteKinds              */  \
  X(Log,        Word,    "",                  &Key::name)    /* -                                   */  \
  X(List,       Word,    "",                  &Key::name)    /* -                                   */  \
  X(Ledger,     Word,    "",                  &Key::name)    /* 账线缓存: basket / 条目指纹 (十六进制) */  \
  X(FgnLvl,     Word,    "",                  &Key::level)   /* 外盘 K 的级 kLevelName                 */  \
  X(FgnCode,    Word,    "",                  &Key::name)    /* 外盘品种码 kForeignDefs              */
// clang-format on

enum class Seg : std::uint8_t {
#define DISK_SEG_ID(id, form, pat, field) id,
  DISK_SEGS(DISK_SEG_ID)
#undef DISK_SEG_ID
};

// clang-format off
#define DISK_LAYOUT(X)                                                                                   \
  /* 节点               父                 类      段         前缀 / 字面          后缀        基石 */        \
  X(Root,              Root,              Dir,    Lit,       "",                  "",         false)       \
  /* ======== output/ ======== */                                                                        \
  X(Output,            Root,              Dir,    Lit,       "output",            "",         false)       \
  X(OutputIgnore,      Output,            File,   Lit,       ".gitignore",        "",         false)       \
  /* 配置 (一任务一目录) */                                                                                \
  X(Config,            Output,            Dir,    Lit,       "config",            "",         false)       \
  X(ConfigSettings,    Config,            Dir,    Lit,       "settings",          "",         false)       \
  X(SettingsFile,      ConfigSettings,    File,   Lit,       "settings.json",     "",         true)        \
  X(ConfigBeta,        Config,            Dir,    Lit,       "beta",              "",         false)       \
  X(PoolsFile,         ConfigBeta,        File,   Lit,       "pools.json",        "",         false)       \
  X(ConfigAlpha,       Config,            Dir,    Lit,       "alpha",             "",         false)       \
  X(AlphaUiFile,       ConfigAlpha,       File,   Lit,       "ui.json",           "",         true)        \
  X(ConfigMarket,      Config,            Dir,    Lit,       "market",            "",         false)       \
  X(WatchFile,         ConfigMarket,      File,   Lit,       "watch.json",        "",         true)        \
  X(ForeignWatchFile,  ConfigMarket,      File,   Lit,       "foreign_watch.json", "",        true)        \
  X(MarketUiFile,      ConfigMarket,      File,   Lit,       "ui.json",           "",         true)        \
  X(ConfigAgent,       Config,            Dir,    Lit,       "agent",             "",         false)       \
  X(AgentKeyFile,      ConfigAgent,       File,   Lit,       "keys.json",         "",         true)        \
  X(AgentUiFile,       ConfigAgent,       File,   Lit,       "ui.json",           "",         true)        \
  X(ConfigLive,        Config,            Dir,    Lit,       "live",              "",         false)       \
  X(LiveLists,         ConfigLive,        Dir,    Lit,       "lists",             "",         true)        \
  X(LiveListFile,      LiveLists,         File,   List,      "",                  ".csv",     false)       \
  X(LiveUiFile,        ConfigLive,        File,   Lit,       "ui.json",           "",         true)        \
  X(LiveSudoFile,      ConfigLive,        File,   Lit,       ".sudo_pass",        "",         true)        \
  /* ① 数据 */                                                                                            \
  X(Data,              Output,            Dir,    Lit,       "data",              "",         false)       \
  X(Orders,            Data,              Dir,    Lit,       "orders",            "",         true)        \
  X(OrdersYear,        Orders,            Dir,    Year,      "",                  "",         false)       \
  X(OrdersMonth,       OrdersYear,        Dir,    Month,     "",                  "",         false)       \
  X(OrdersDay,         OrdersMonth,       File,   Ymd,       "",                  ".bin",     false)       \
  X(Fundamental,       Data,              Dir,    Lit,       "fundamental",       "",         true)        \
  X(FundMonth,         Fundamental,       Dir,    Ym,        "",                  "",         false)       \
  X(FundShard,         FundMonth,         File,   Table,     "",                  ".parquet", false)       \
  X(FundDaily,         FundMonth,         Dir,    Table,     "",                  "",         false)       \
  X(FundDay,           FundDaily,         File,   Date,      "",                  ".parquet", false)       \
  X(FundMeta,          Fundamental,       Dir,    Lit,       "_meta",             "",         false)       \
  X(FundMetaShard,     FundMeta,          File,   Table,     "",                  ".parquet", false)       \
  X(FundAudit,         Fundamental,       Dir,    Lit,       "_audit",            "",         false)       \
  X(FundAuditSheet,    FundAudit,         File,   Table,     "",                  ".json",    false)       \
  X(AssetAxisFile,     Fundamental,       File,   Lit,       "asset_axis.json",   "",         false)       \
  X(Quote,             Data,              Dir,    Lit,       "quote",             "",         false)       \
  X(QuoteLive,         Quote,             File,   Lit,       "live.bin",          "",         false)       \
  X(QuoteDay,          Quote,             File,   Ymd,       "",                  ".bin",     false)       \
  X(QuoteIpPool,       Quote,             File,   Lit,       "ip_pool.json",      "",         false)       \
  X(Foreign,           Data,              Dir,    Lit,       "foreign",           "",         true)        \
  X(ForeignLvl,        Foreign,           Dir,    FgnLvl,    "",                  "",         false)       \
  X(ForeignK,          ForeignLvl,        File,   FgnCode,   "",                  ".bin",     false)       \
  X(ForeignSeen,       Foreign,           File,   Lit,       "seen.bin",          "",         false)       \
  X(Doc,               Data,              Bundle, Lit,       "doc",               "",         false)       \
  /* ② 特征 */                                                                                            \
  X(Features,          Output,            Dir,    Lit,       "features",          "",         false)       \
  X(LibPool,           Features,          Dir,    Pool,      "",                  "",         false)       \
  X(Lib,               LibPool,           Dir,    Tier,      "",                  "",         false)       \
  X(LibManifest,       Lib,               File,   Lit,       "lib.json",          "",         false)       \
  X(LibSnapshot,       Lib,               File,   Lit,       "snapshot.bin",      "",         false)       \
  X(LibYear,           Lib,               Dir,    Year,      "",                  "",         false)       \
  X(LibMonth,          LibYear,           Dir,    Month,     "",                  "",         false)       \
  X(LibDay,            LibMonth,          Dir,    Day,       "",                  "",         false)       \
  X(LibDayFile,        LibDay,            File,   Lvl,       "features_",         ".bin",     false)       \
  X(LibCache,          Lib,               Dir,    Lit,       "cache",             "",         false)       \
  X(LibPreview,        LibCache,          File,   Lit,       "features.json",     "",         false)       \
  X(LibPrice,          LibCache,          Dir,    Lit,       "price",             "",         false)       \
  X(LibPriceHead,      LibPrice,          File,   Lit,       "head.bin",          "",         false)       \
  X(LibPriceHand,      LibPrice,          File,   Lit,       "hand.bin",          "",         false)       \
  X(LibPriceStock,     LibPrice,          Dir,    Lit,       "stock",             "",         false)       \
  X(LibPriceStockBlock, LibPriceStock,    File,   Ymd,       "b",                 ".bin",     false)       \
  X(LibPriceStockDay,  LibPriceStock,     File,   Ymd,       "d",                 ".bin",     false)       \
  X(LibPriceBasket,    LibPrice,          Dir,    Lit,       "basket",            "",         false)       \
  X(LibPriceBasketBlock, LibPriceBasket,  File,   Ymd,       "b",                 ".bin",     false)       \
  X(LibPriceBasketDay, LibPriceBasket,    File,   Ymd,       "d",                 ".bin",     false)       \
  X(LibLedger,         LibCache,          Dir,    Lit,       "ledger",            "",         false)       \
  X(LibLedgerFile,     LibLedger,         File,   Ledger,    "",                  ".bin",     false)       \
  /* ③ 因子 = 成本模型 + 全局因子基 (按基频分层) × 各池权重 + 组合 */                                               \
  X(Alpha,             Output,            Dir,    Lit,       "alpha",             "",         false)       \
  X(CostModel,         Alpha,             File,   Lit,       "cost.json",         "",         false)       \
  X(Factors,           Alpha,             Dir,    Lit,       "factors",           "",         false)       \
  X(FactorLevel,       Factors,           Dir,    Level,     "",                  "",         false)       \
  X(FactorFile,        FactorLevel,       File,   Factor,    "",                  ".json",    false)       \
  X(Weights,           Alpha,             Dir,    Lit,       "weights",           "",         false)       \
  X(WeightPool,        Weights,           Dir,    Pool,      "",                  "",         false)       \
  X(WeightLevel,       WeightPool,        Dir,    Level,     "",                  "",         false)       \
  X(WeightFile,        WeightLevel,       File,   Factor,    "",                  ".json",    false)       \
  X(Portfolios,        Alpha,             Dir,    Lit,       "portfolios",        "",         false)       \
  X(PortfolioFile,     Portfolios,        File,   Portfolio, "",                  ".json",    false)       \
  /* ③ 旁路: Agent 候选 */                                                                                 \
  X(Agent,             Output,            Dir,    Lit,       "agent",             "",         false)       \
  X(AgentMode,         Agent,             Dir,    Mode,      "",                  "",         false)       \
  X(AgentSessions,     AgentMode,         Dir,    Lit,       "sessions",          "",         false)       \
  X(AgentPool,         AgentSessions,     Dir,    Pool,      "",                  "",         false)       \
  X(AgentLevel,        AgentPool,         Dir,    Level,     "",                  "",         false)       \
  X(AgentScope,        AgentLevel,        Dir,    Hold,      "",                  "",         false)       \
  X(AgentFactors,      AgentScope,        Dir,    Lit,       "factors",           "",         false)       \
  X(AgentFactorFile,   AgentFactors,      File,   Factor,    "",                  ".json",    false)       \
  X(AgentWeights,      AgentScope,        Dir,    Lit,       "weights",           "",         false)       \
  X(AgentWeightFile,   AgentWeights,      File,   Factor,    "",                  ".json",    false)       \
  X(AgentChats,        AgentScope,        Dir,    Lit,       "chat",              "",         false)       \
  X(AgentChat,         AgentChats,        Dir,    Stamp,     "",                  "",         false)       \
  X(AgentChatSystem,   AgentChat,         File,   Lit,       "system.md",         "",         false)       \
  X(AgentChatSession,  AgentChat,         File,   Lit,       "session.json",      "",         false)       \
  X(AgentChatBrief,    AgentChat,         File,   Lit,       "brief.json",        "",         false)       \
  X(AgentChatLog,      AgentChat,         File,   Lit,       "log.md",            "",         false)       \
  X(AgentChatReport,   AgentChat,         File,   Lit,       "report.md",         "",         false)       \
  X(AgentNotes,        AgentMode,         Dir,    Lit,       "notes",             "",         false)       \
  X(AgentNoteFile,     AgentNotes,        File,   Note,      "",                  ".jsonl",   false)       \
  /* ⑤ 账户 */                                                                                            \
  X(Live,              Output,            Dir,    Lit,       "live",              "",         false)       \
  X(LiveTermsFile,     Live,              File,   Lit,       "terms.csv",         "",         false)       \
  X(LiveFlowsFile,     Live,              File,   Lit,       "flows.csv",         "",         false)       \
  X(LiveDealsFile,     Live,              File,   Lit,       "deals.csv",         "",         false)       \
  X(LiveAttribFile,    Live,              File,   Lit,       "attrib.json",       "",         true)        \
  /* 运行产物 (子目录与上面同名) */                                                                         \
  X(Run,               Output,            Dir,    Lit,       "run",               "",         false)       \
  X(RunData,           Run,               Dir,    Lit,       "data",              "",         false)       \
  X(RunOrders,         RunData,           Dir,    Lit,       "orders",            "",         false)       \
  X(RunOrdersLog,      RunOrders,         Dir,    Lit,       "log",               "",         false)       \
  X(RunOrdersLogFile,  RunOrdersLog,      File,   Log,       "",                  ".log",     false)       \
  X(RunRepair,         RunData,           Bundle, Lit,       "repair",            "",         false)       \
  X(RunFeatures,       Run,               Dir,    Lit,       "features",          "",         false)       \
  X(RunLibPool,        RunFeatures,       Dir,    Pool,      "",                  "",         false)       \
  X(RunLib,            RunLibPool,        Dir,    Tier,      "",                  "",         false)       \
  X(RunLibLog,         RunLib,            Dir,    Lit,       "log",               "",         false)       \
  X(RunLibLogFile,     RunLibLog,         File,   Log,       "",                  ".log",     false)       \
  X(RunLibNodeTime,    RunLib,            File,   Lit,       "node_time.json",    "",         false)       \
  X(RunAlpha,          Run,               Dir,    Lit,       "alpha",             "",         false)       \
  X(RunOperators,      RunAlpha,          File,   Lit,       "operators.json",    "",         false)       \
  X(RunCost,           RunAlpha,          Dir,    Lit,       "cost",              "",         false)       \
  X(RunCostSample,     RunCost,           File,   Ymd,       "",                  ".bin",     false)       \
  X(RunWeights,        RunAlpha,          Dir,    Lit,       "weights",           "",         false)       \
  X(RunWeightPool,     RunWeights,        Dir,    Pool,      "",                  "",         false)       \
  X(RunWeightLevel,    RunWeightPool,     Dir,    Level,     "",                  "",         false)       \
  X(RunSearch,         RunWeightLevel,    Dir,    Lit,       "search",            "",         false)       \
  X(RunSearchLog,      RunSearch,         File,   Factor,    "",                  ".log",     false)       \
  X(RunAgent,          Run,               Dir,    Lit,       "agent",             "",         false)       \
  X(RunAgentRemote,    RunAgent,          File,   Lit,       "remote.json",       "",         false)       \
  X(RunAgentTools,     RunAgent,          Bundle, Lit,       "tools",             "",         false)       \
  X(RunAgentMode,      RunAgent,          Dir,    Mode,      "",                  "",         false)       \
  X(RunAgentSessions,  RunAgentMode,      Dir,    Lit,       "sessions",          "",         false)       \
  X(RunAgentPool,      RunAgentSessions,  Dir,    Pool,      "",                  "",         false)       \
  X(RunAgentLevel,     RunAgentPool,      Dir,    Level,     "",                  "",         false)       \
  X(RunAgentScope,     RunAgentLevel,     Dir,    Hold,      "",                  "",         false)       \
  X(RunAgentSearch,    RunAgentScope,     Dir,    Lit,       "search",            "",         false)       \
  X(RunAgentSearchLog, RunAgentSearch,    File,   Factor,    "",                  ".log",     false)       \
  X(RunMarket,         Run,               Dir,    Lit,       "market",            "",         false)       \
  X(RunForeign,        RunMarket,         Dir,    Lit,       "foreign",           "",         false)       \
  X(RunForeignHead,    RunForeign,        File,   Lit,       "head.bin",          "",         false)       \
  X(RunForeignBlock,   RunForeign,        File,   Ymd,       "b",                 ".bin",     false)       \
  X(RunForeignDay,     RunForeign,        File,   Ymd,       "d",                 ".bin",     false)       \
  X(RunLive,           Run,               Dir,    Lit,       "live",              "",         false)       \
  X(RunLiveTask,       RunLive,           Dir,    Lit,       "task",              "",         false)       \
  X(RunLiveTaskLog,    RunLiveTask,       File,   Stamp,     "",                  ".jsonl",   false)       \
  X(RunLiveTrace,      RunLive,           Dir,    Lit,       "trace",             "",         false)       \
  X(RunLiveTraceLog,   RunLiveTrace,      File,   Stamp,     "",                  ".jsonl",   false)       \
  X(RunLiveCheck,      RunLive,           Dir,    Lit,       "check",             "",         false)       \
  X(RunLiveCheckFile,  RunLiveCheck,      File,   Ymd,       "",                  ".md",      false)       \
  X(RunLiveTdx,        RunLive,           Dir,    Lit,       "tdx",               "",         false)       \
  X(RunLiveTdxShim,    RunLiveTdx,        Bundle, Lit,       "shim",              "",         false)       \
  X(RunLiveTdxRec,     RunLiveTdx,        Dir,    Lit,       "rec",               "",         false)       \
  X(RunLiveTdxRecLog,  RunLiveTdxRec,     File,   Stamp,     "",                  ".jsonl",   false)       \
  X(RunShell,          Run,               Dir,    Lit,       "shell",             "",         false)       \
  X(RunShellTsan,      RunShell,          File,   Lit,       "tsan_report.log",   "",         false)       \
  X(RunShellCrash,     RunShell,          File,   Lit,       "crash_stacks.txt",  "",         false)
// clang-format on

enum Node : std::uint16_t {
#define DISK_NODE_ID(id, parent, kind, seg, prefix, suffix, core) id,
  DISK_LAYOUT(DISK_NODE_ID)
#undef DISK_NODE_ID
      kNodeCount
};

struct Def {
  const char *id;
  Node parent;
  Kind kind;
  Seg seg;
  const char *prefix, *suffix;
  bool core; // 基石 (外部重拉不回 / 重做代价大 / 人手填的): 同名文件 / 目录出现在布局外 → tidy 整个搬到布局位置
};
inline constexpr Def kDefs[kNodeCount] = {
#define DISK_NODE_DEF(id, parent, kind, seg, prefix, suffix, core) {#id, parent, Kind::kind, Seg::seg, prefix, suffix, core},
    DISK_LAYOUT(DISK_NODE_DEF)
#undef DISK_NODE_DEF
};
inline constexpr const Def &def(Node n) { return kDefs[n]; }
inline constexpr bool is_dir(Node n) { return def(n).kind != Kind::File; } // 盘上是目录 (Dir / Bundle)

std::filesystem::path root(); // 仓库根 (cwd 向上第一个含 .git 的目录)

// 一节: 键 → 名 (段须由 k 定得出, 写法 ∧ 值域不合 → assert) ⇄ 名 → 键 (写法 ∧ 值域; 是则段值记进 k, 否则 k 不动)
std::string name(Node n, const Key &k);
bool parse(Node n, std::string_view name, Key &k);
// 全路径: 键 → 路径 (路上每一节都按 name) ⇄ 盘 → 键 (n 的全部实例, k 已定的段照用, 未定的逐级展开; 按路径序)
// 段值域: 某节点的段值是否在其所属模块的真相表里; disk 在底层不认上层, 由进程入口接上 (src/main.cpp)
using Known = bool (*)(Node, const Key &);
void bind_known(Known k);

std::filesystem::path path(Node n, const Key &k = {});
std::vector<Key> list(Node n, const Key &k = {});
// 当前本地时刻 (Seg::Stamp 的写法)
std::string stamp_now();

bool exists(Node n, const Key &k = {});
std::string read(Node n, const Key &k = {});               // 须存在
void write(Node n, const Key &k, std::string_view bytes);  // 原子替换, 父目录按需建
void append(Node n, const Key &k, std::string_view line);  // 追加一行 (末尾补 '\n'), 父目录按需建
void extend(Node n, const Key &k, std::string_view bytes); // 追加字节 (原样); 须存在
void remove(Node n, const Key &k = {});                    // 文件 / 目录树; 不在则无事
void rename(Node n, const Key &from, const Key &to);       // 同一节点的两个实例; from 须在, to 须不在
std::filesystem::path ensure(Node n, const Key &k = {});   // 目录节点: 建出来并返回路径
// 程序记的件的唯一读入口 (因子基 = 人写逐键报 BROKEN / 资产注册表 = 坏了即全库地基坏, 断言停下, 两者不走这里):
//   件在 ∧ apply(全文) 读得回 → Ok; 无件 → None; 读不回 (apply 返回 false 或抛: 坏 JSON / 缺键 / 类型 / 布局清单 / 形状或值域不合) → 删件 + stderr 一行 → Bad.
//   不终止: 字段改名 / 换型后旧件读不回是常态, 不该让进程起不来; 调用方把 Bad 当无件 (走无件分支). apply 须读完再提交, 不合时不留半份状态
enum class Got : std::uint8_t { Ok,
                                None,
                                Bad };
Got load(Node n, const Key &k, const std::function<bool(const std::string &)> &apply);
// 有默认值的件 = config/ 下 (人定的输入) ∨ 基石文件 (不可再生的状态): 无件 / 读不回 → 落默认新件 (disk/Json.hpp load_json);
//   其余是派生件: 读不回只删, 由程序照无件重算重建
bool seeded(Node n);

} // namespace disk
