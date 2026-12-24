#pragma once

#include "lib/disk/Key.hpp"

#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

// ============================================================================
// 落盘 — 仓库下 output/ 的唯一布局 + 唯一路径入口
//
// 两张表: 段表 DISK_SEGS (一行一种段) × 布局表 DISK_LAYOUT (一行一节点); 盘上只许出现表里的节点.
//   节点名 = 前缀 + 段 + 后缀. 段 = 键 Key 的一个字段 × 写法 × 值域; 键沿父链累积, 子节点可依赖祖先已定的字段.
//   类 Kind: Dir 目录 (子节点逐个在表里) / Unit 单元目录 (同 Dir; 内部各件互相才读得懂, 坏一件整个重建; 只装 Cache / Nil) / File 文件 / Bundle 目录 (内部由写者自理, 不展开)
//   一个节点名两向互逆: name (键 → 名) ⇄ parse (名 → 键), 判据 = 写法 ∧ 值域;
//   拼路径 path (断言) / 列举 list (过滤) / 整理 tidy (lib/disk/Tidy.hpp, 判定) 同一判据.
//
// output/ = 顶层一体系一目录 (与左栏任务对仗); config/ 人定的输入 ⇄ 各体系产物 ⇄ run/ 运行产物 (整删无损: 只装 Cache / Nil), 三面同名:
//   config/    人定的输入 (settings / beta / alpha / market / agent / live); 本机件由 output/.gitignore 逐项列出
//   data/      ① 数据: 外部源原样 + 编码                  run/data/      编码日志 / 归档修复 / 公告索引
//   features/  ② 特征库 ← data (<池>/<档>)                 run/features/  计算日志 / 节点用时 / 库的缓存 (价格库 / 账线 / 预览, 同库的 <池>/<档>)
//   beta/      风控模型 (公告风控各池的标定)               run/beta/      公告风控的实验报告 (随训练) + 当日警示表
//   alpha/     ③ 因子: 成本模型 + 因子基 (<层>, 全局) × 权重 (<池>/<层>) + 组合
//                                                         run/alpha/     算子表 / 成本样本 / Search 日志 (同权重的 <池>/<层>)
//   agent/     ③ 旁路: 与 alpha/ 同形的候选 → 入库         run/agent/     接口地址 / 工具样例 / Search 日志 (同会话作用域)
//                                                         run/market/    外盘全史 (价格库的外盘一侧)
//   live/      ⑤ 账户: 券商原样                            run/live/      事务 / 交互日志 / 实盘特征对拍 / 客户端适配 (<客户端>/: 注入件构建 / 录制)
//                                                         run/shell/     进程级: TSan 报告 / 崩溃栈
//
// 读写: 程序记的小件 (清单 / 配置 / 记录 / 缓存头) 一律经 load 读, write 写 = <正式名>.tmp → rename 原子替换;
//   二进制快照件经 load_snap ⇄ save_snap (lib/disk/Snap.hpp); 人写的件经 hand 读; 纯文本原样走 read.
//   大块数据 (逐笔日文件 / 特征日文件 / 续算点 / 价格库段 / parquet / 映射缓存 / 日志流 / Bundle 内部) 只从 path 取路径,
//   读写自理, 临时文件同样只许 <正式名>.tmp. 删走 remove: 目录先 rename 成墓碑 <名>.trash.<序> 再删 (多方并发删同一目录安全).
//   .tmp / 墓碑是唯一许可的残留 (崩溃留下), tidy 直接清.
// 读不回: 每个文件节点在布局表定一个属 (Cls) + 是否缺省落默认; 处置由属推出 (bad), 只此一处, 不另写.
//   读的三种不成: 无件 / 过期 (件本身读得懂, 与上游对不上: current 判; 不删不落, 等重写覆盖) / 坏 (need 判, 按属处置);
//   经 load / load_snap 的件由它们判, 读写自理的件自校验, 坏即调 bad, 过期当无.
// ============================================================================
namespace disk {

enum class Kind : std::uint8_t { Dir,
                                 Unit,
                                 File,
                                 Bundle };

// 属: 文件节点丢了由谁补, 定坏件 (load 的 apply 返回 false 或抛 Unreadable / 读写自理的件自校验不合) 的处置:
//   Cache  程序补得回 (派生 / 缓存 / 可重拉 / 可重算 / 界面态): 删, 同无件 —— 件在单元里 (有 Unit 祖先) 删整个单元, 否则删件
//   State  补不回, 盘上别处按它解释 (资产注册表: 逐笔按其下标存资产 / 池表: 各池目录的值域): 停下, 由人修好或删掉 (= 无件) 再起; 开机即读 (Main.cpp), 不留到运行中途
//   Hand   人写的 (因子基 / 设置 / 密钥 / 调仓名单): 只报不动, 读者照无件走 (因子基逐键报 BROKEN)
//   Nil    无读不回之说: 目录 / 只写不读 / 纯文本原样
// 缺省: 无件 (含 Cache 删后) 即落默认新件, 默认值由读者给 (load 的 seed); 坏件件仍在 (Hand) 则不落
enum class Cls : std::uint8_t { Nil,
                                Cache,
                                State,
                                Hand };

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
  X(Ledger,     Word,    "",                  &Key::name)    /* 因子账条目指纹                       */  \
  X(Patch,      Word,    "",                  &Key::name)    /* 覆盖包号 / 行表指纹                   */  \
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
  /* 节点               父                 类      段         前缀 / 字面          后缀        基石   属     缺省 */ \
  X(Root,              Root,              Dir,    Lit,       "",                  "",         false, Nil,   false) \
  /* ======== output/ ======== */                                                                        \
  X(Output,            Root,              Dir,    Lit,       "output",            "",         false, Nil,   false) \
  X(OutputIgnore,      Output,            File,   Lit,       ".gitignore",        "",         false, Nil,   false) \
  /* 配置 (一任务一目录) */                                                                                \
  X(Config,            Output,            Dir,    Lit,       "config",            "",         false, Nil,   false) \
  X(ConfigSettings,    Config,            Dir,    Lit,       "settings",          "",         false, Nil,   false) \
  X(SettingsFile,      ConfigSettings,    File,   Lit,       "settings.json",     "",         true,  Hand,  true)  \
  X(ConfigBeta,        Config,            Dir,    Lit,       "beta",              "",         false, Nil,   false) \
  X(PoolsFile,         ConfigBeta,        File,   Lit,       "pools.json",        "",         false, State, true)  \
  X(ConfigAlpha,       Config,            Dir,    Lit,       "alpha",             "",         false, Nil,   false) \
  X(AlphaUiFile,       ConfigAlpha,       File,   Lit,       "ui.json",           "",         true,  Cache, true)  \
  X(ConfigMarket,      Config,            Dir,    Lit,       "market",            "",         false, Nil,   false) \
  X(WatchFile,         ConfigMarket,      File,   Lit,       "watch.json",        "",         true,  Cache, true)  \
  X(ForeignWatchFile,  ConfigMarket,      File,   Lit,       "foreign_watch.json", "",        true,  Cache, true)  \
  X(MarketUiFile,      ConfigMarket,      File,   Lit,       "ui.json",           "",         true,  Cache, true)  \
  X(ConfigAgent,       Config,            Dir,    Lit,       "agent",             "",         false, Nil,   false) \
  X(AgentKeyFile,      ConfigAgent,       File,   Lit,       "keys.json",         "",         true,  Hand,  true)  \
  X(AgentUiFile,       ConfigAgent,       File,   Lit,       "ui.json",           "",         true,  Cache, true)  \
  X(ConfigLive,        Config,            Dir,    Lit,       "live",              "",         false, Nil,   false) \
  X(LiveLists,         ConfigLive,        Dir,    Lit,       "lists",             "",         true,  Nil,  false)  \
  X(LiveListFile,      LiveLists,         File,   List,      "",                  ".csv",     false, Hand,  false) \
  X(LiveUiFile,        ConfigLive,        File,   Lit,       "ui.json",           "",         true,  Cache, true)  \
  X(LiveSudoFile,      ConfigLive,        File,   Lit,       ".sudo_pass",        "",         true,  Hand,  false) \
  /* ① 数据 */                                                                                            \
  X(Data,              Output,            Dir,    Lit,       "data",              "",         false, Nil,   false) \
  X(Orders,            Data,              Dir,    Lit,       "orders",            "",         true,  Nil,  false)  \
  X(OrdersYear,        Orders,            Dir,    Year,      "",                  "",         false, Nil,   false) \
  X(OrdersMonth,       OrdersYear,        Dir,    Month,     "",                  "",         false, Nil,   false) \
  X(OrdersDay,         OrdersMonth,       File,   Ymd,       "",                  ".bin",     false, Cache, false) \
  X(Fund,              Data,              Dir,    Lit,       "fund",              "",         true,  Nil,  false)  \
  X(FundMonth,         Fund,              Dir,    Ym,        "",                  "",         false, Nil,   false) \
  X(FundShard,         FundMonth,         File,   Table,     "",                  ".parquet", false, Cache, false) \
  X(FundDaily,         FundMonth,         Dir,    Table,     "",                  "",         false, Nil,   false) \
  X(FundDay,           FundDaily,         File,   Date,      "",                  ".parquet", false, Cache, false) \
  X(FundMeta,          Fund,              Dir,    Lit,       "_meta",             "",         false, Nil,   false) \
  X(FundMetaShard,     FundMeta,          File,   Table,     "",                  ".parquet", false, Cache, false) \
  X(FundAudit,         Fund,              Dir,    Lit,       "_audit",            "",         false, Nil,   false) \
  X(FundAuditSheet,    FundAudit,         File,   Table,     "",                  ".json",    false, Cache, false) \
  X(AssetAxisFile,     Fund,              File,   Lit,       "asset_axis.json",   "",         false, State, false) \
  X(Quote,             Data,              Dir,    Lit,       "quote",             "",         false, Nil,   false) \
  X(QuoteLive,         Quote,             File,   Lit,       "live.bin",          "",         false, Cache, false) \
  X(QuoteDay,          Quote,             File,   Ymd,       "",                  ".bin",     false, Cache, false) \
  X(QuoteIpPool,       Quote,             File,   Lit,       "ip_pool.json",      "",         false, Cache, false) \
  X(Foreign,           Data,              Dir,    Lit,       "foreign",           "",         true,  Nil,  false)  \
  X(ForeignLvl,        Foreign,           Dir,    FgnLvl,    "",                  "",         false, Nil,   false) \
  X(ForeignK,          ForeignLvl,        File,   FgnCode,   "",                  ".bin",     false, Cache, false) \
  X(ForeignSeen,       Foreign,           File,   Lit,       "seen.bin",          "",         false, Cache, false) \
  X(Doc,               Data,              Bundle, Lit,       "doc",               "",         false, Nil,   false) \
  /* ② 特征 */                                                                                            \
  X(Features,          Output,            Dir,    Lit,       "features",          "",         false, Nil,   false) \
  X(LibPool,           Features,          Dir,    Pool,      "",                  "",         false, Nil,   false) \
  X(Lib,               LibPool,           Unit,   Tier,      "",                  "",         false, Nil,   false) \
  X(LibManifest,       Lib,               File,   Lit,       "lib.json",          "",         false, Cache, false) \
  X(LibSnapshot,       Lib,               File,   Lit,       "snapshot.bin",      "",         false, Cache, false) \
  X(LibYear,           Lib,               Dir,    Year,      "",                  "",         false, Nil,   false) \
  X(LibMonth,          LibYear,           Dir,    Month,     "",                  "",         false, Nil,   false) \
  X(LibDay,            LibMonth,          Dir,    Day,       "",                  "",         false, Nil,   false) \
  X(LibDayFile,        LibDay,            File,   Lvl,       "features_",         ".bin",     false, Cache, false) \
  /* 风控模型 */                                                                                           \
  X(Beta,              Output,            Dir,    Lit,       "beta",              "",         false, Nil,   false) \
  X(RiskModel,         Beta,              File,   Lit,       "risk.json",         "",         false, Cache, false) \
  /* ③ 因子 = 成本模型 + 全局因子基 (按基频分层) × 各池权重 + 组合 */                                               \
  X(Alpha,             Output,            Dir,    Lit,       "alpha",             "",         false, Nil,   false) \
  X(CostModel,         Alpha,             File,   Lit,       "cost.json",         "",         false, Cache, false) \
  X(Factors,           Alpha,             Dir,    Lit,       "factors",           "",         false, Nil,   false) \
  X(FactorLevel,       Factors,           Dir,    Level,     "",                  "",         false, Nil,   false) \
  X(FactorFile,        FactorLevel,       File,   Factor,    "",                  ".json",    false, Hand,  false) \
  X(Weights,           Alpha,             Dir,    Lit,       "weights",           "",         false, Nil,   false) \
  X(WeightPool,        Weights,           Dir,    Pool,      "",                  "",         false, Nil,   false) \
  X(WeightLevel,       WeightPool,        Dir,    Level,     "",                  "",         false, Nil,   false) \
  X(WeightFile,        WeightLevel,       File,   Factor,    "",                  ".json",    false, Cache, false) \
  X(Portfolios,        Alpha,             Dir,    Lit,       "portfolios",        "",         false, Nil,   false) \
  X(PortfolioFile,     Portfolios,        File,   Portfolio, "",                  ".json",    false, Cache, false) \
  /* ③ 旁路: Agent 候选 */                                                                                 \
  X(Agent,             Output,            Dir,    Lit,       "agent",             "",         false, Nil,   false) \
  X(AgentMode,         Agent,             Dir,    Mode,      "",                  "",         false, Nil,   false) \
  X(AgentSessions,     AgentMode,         Dir,    Lit,       "sessions",          "",         false, Nil,   false) \
  X(AgentPool,         AgentSessions,     Dir,    Pool,      "",                  "",         false, Nil,   false) \
  X(AgentLevel,        AgentPool,         Dir,    Level,     "",                  "",         false, Nil,   false) \
  X(AgentScope,        AgentLevel,        Dir,    Hold,      "",                  "",         false, Nil,   false) \
  X(AgentFactors,      AgentScope,        Dir,    Lit,       "factors",           "",         false, Nil,   false) \
  X(AgentFactorFile,   AgentFactors,      File,   Factor,    "",                  ".json",    false, Hand,  false) \
  X(AgentWeights,      AgentScope,        Dir,    Lit,       "weights",           "",         false, Nil,   false) \
  X(AgentWeightFile,   AgentWeights,      File,   Factor,    "",                  ".json",    false, Cache, false) \
  X(AgentChats,        AgentScope,        Dir,    Lit,       "chats",             "",         false, Nil,   false) \
  X(AgentChat,         AgentChats,        Unit,   Stamp,     "",                  "",         false, Nil,   false) \
  X(AgentChatSystem,   AgentChat,         File,   Lit,       "system.md",         "",         false, Cache, false) \
  X(AgentChatSession,  AgentChat,         File,   Lit,       "session.json",      "",         false, Cache, false) \
  X(AgentChatBrief,    AgentChat,         File,   Lit,       "brief.json",        "",         false, Cache, false) \
  X(AgentChatLog,      AgentChat,         File,   Lit,       "log.md",            "",         false, Nil,   false) \
  X(AgentChatReport,   AgentChat,         File,   Lit,       "report.md",         "",         false, Nil,   false) \
  X(AgentNotes,        AgentMode,         Dir,    Lit,       "notes",             "",         false, Nil,   false) \
  X(AgentNoteFile,     AgentNotes,        File,   Note,      "",                  ".jsonl",   false, Cache, false) \
  /* ⑤ 账户 */                                                                                            \
  X(Live,              Output,            Dir,    Lit,       "live",              "",         false, Nil,   false) \
  X(LiveTermsFile,     Live,              File,   Lit,       "terms.csv",         "",         false, Cache, false) \
  X(LiveLedger,        Live,              Unit,   Lit,       "ledger",            "",         false, Nil,   false) \
  X(LiveFlowsFile,     LiveLedger,        File,   Lit,       "flows.csv",         "",         false, Cache, false) \
  X(LiveDealsFile,     LiveLedger,        File,   Lit,       "deals.csv",         "",         false, Cache, false) \
  X(LiveAttribFile,    Live,              File,   Lit,       "attrib.json",       "",         true,  Cache, true)  \
  /* 运行产物 (子目录与上面同名) */                                                                         \
  X(Run,               Output,            Dir,    Lit,       "run",               "",         false, Nil,   false) \
  X(RunData,           Run,               Dir,    Lit,       "data",              "",         false, Nil,   false) \
  X(RunOrders,         RunData,           Dir,    Lit,       "orders",            "",         false, Nil,   false) \
  X(RunOrdersLog,      RunOrders,         Dir,    Lit,       "log",               "",         false, Nil,   false) \
  X(RunOrdersLogFile,  RunOrdersLog,      File,   Log,       "",                  ".log",     false, Nil,   false) \
  X(RunRepair,         RunData,           Bundle, Lit,       "repair",            "",         false, Nil,   false) \
  X(RunNotice,         RunData,           Dir,    Lit,       "notice",            "",         false, Nil,   false) \
  X(RunNoticeMonth,    RunNotice,         File,   Ym,        "",                  ".bin",     false, Cache, false) \
  X(RunFeatures,       Run,               Dir,    Lit,       "features",          "",         false, Nil,   false) \
  X(RunLibPool,        RunFeatures,       Dir,    Pool,      "",                  "",         false, Nil,   false) \
  X(RunLib,            RunLibPool,        Dir,    Tier,      "",                  "",         false, Nil,   false) \
  X(RunLibLog,         RunLib,            Dir,    Lit,       "log",               "",         false, Nil,   false) \
  X(RunLibLogFile,     RunLibLog,         File,   Log,       "",                  ".log",     false, Nil,   false) \
  X(RunLibNodeTime,    RunLib,            File,   Lit,       "node_time.json",    "",         false, Cache, false) \
  X(RunLibCache,       RunLib,            Dir,    Lit,       "cache",             "",         false, Nil,   false) \
  X(RunLibPreview,     RunLibCache,       File,   Lit,       "features.json",     "",         false, Nil,   false) \
  X(RunLibPrice,       RunLibCache,       Unit,   Lit,       "price",             "",         false, Nil,   false) \
  X(RunLibPriceHead,   RunLibPrice,       File,   Lit,       "head.bin",          "",         false, Cache, false) \
  X(RunLibPriceHand,   RunLibPrice,       File,   Lit,       "hand.bin",          "",         false, Cache, false) \
  X(RunLibPriceStock,  RunLibPrice,       Dir,    Lit,       "stock",             "",         false, Nil,   false) \
  X(RunLibPriceStockBlock, RunLibPriceStock, File,   Ymd,       "b",                 ".bin",     false, Cache, false) \
  X(RunLibPriceStockDay, RunLibPriceStock, File,   Ymd,       "d",                 ".bin",     false, Cache, false) \
  X(RunLibPriceBasket, RunLibPrice,       Unit,   Lit,       "basket",            "",         false, Nil,   false) \
  X(RunLibPriceBasketBlock, RunLibPriceBasket, File,   Ymd,       "b",                 ".bin",     false, Cache, false) \
  X(RunLibPriceBasketDay, RunLibPriceBasket, File,   Ymd,       "d",                 ".bin",     false, Cache, false) \
  X(PriceMap,          RunLibPriceBasket, File,   Patch,     "m",                 ".bin",     false, Cache, false) \
  X(PricePatch,        RunLibPriceBasket, File,   Patch,     "p",                 ".bin",     false, Cache, false) \
  X(RunLibLedger,      RunLibCache,       Dir,    Lit,       "ledger",            "",         false, Nil,   false) \
  X(RunLibLedgerFile,  RunLibLedger,      File,   Ledger,    "",                  ".bin",     false, Cache, false) \
  X(StockBook,         RunLibLedger,      Unit,   Lit,       "stock",             "",         false, Nil,   false) \
  X(StockBookHead,     StockBook,         File,   Lit,       "head.bin",          "",         false, Cache, false) \
  X(StockBookBlock,    StockBook,         File,   Ymd,       "b",                 ".bin",     false, Cache, false) \
  X(StockBookDay,      StockBook,         File,   Ymd,       "d",                 ".bin",     false, Cache, false) \
  X(StockBookTail,     StockBook,         File,   Ymd,       "t",                 ".bin",     false, Cache, false) \
  X(BasketBook,        RunLibLedger,      Unit,   Lit,       "basket",            "",         false, Nil,   false) \
  X(BasketBookHead,    BasketBook,        File,   Lit,       "head.bin",          "",         false, Cache, false) \
  X(BasketBookBlock,   BasketBook,        File,   Ymd,       "b",                 ".bin",     false, Cache, false) \
  X(BasketBookDay,     BasketBook,        File,   Ymd,       "d",                 ".bin",     false, Cache, false) \
  X(BasketBookTail,    BasketBook,        File,   Ymd,       "t",                 ".bin",     false, Cache, false) \
  X(BookPatch,         BasketBook,        File,   Patch,     "p",                 ".bin",     false, Cache, false) \
  X(RunBeta,           Run,               Dir,    Lit,       "beta",              "",         false, Nil,   false) \
  X(RunRisk,           RunBeta,           Dir,    Lit,       "risk",              "",         false, Nil,   false) \
  X(RunRiskReport,     RunRisk,           File,   Lit,       "report.md",         "",         false, Nil,   false) \
  X(RunRiskMarks,      RunRisk,           File,   Lit,       "marks.json",        "",         false, Cache, false) \
  X(RunAlpha,          Run,               Dir,    Lit,       "alpha",             "",         false, Nil,   false) \
  X(RunOperators,      RunAlpha,          File,   Lit,       "operators.json",    "",         false, Cache, false) \
  X(RunCost,           RunAlpha,          Dir,    Lit,       "cost",              "",         false, Nil,   false) \
  X(RunCostSample,     RunCost,           File,   Ymd,       "",                  ".bin",     false, Cache, false) \
  X(RunWeights,        RunAlpha,          Dir,    Lit,       "weights",           "",         false, Nil,   false) \
  X(RunWeightPool,     RunWeights,        Dir,    Pool,      "",                  "",         false, Nil,   false) \
  X(RunWeightLevel,    RunWeightPool,     Dir,    Level,     "",                  "",         false, Nil,   false) \
  X(RunSearch,         RunWeightLevel,    Dir,    Lit,       "search",            "",         false, Nil,   false) \
  X(RunSearchLog,      RunSearch,         File,   Factor,    "",                  ".log",     false, Nil,   false) \
  X(RunAgent,          Run,               Dir,    Lit,       "agent",             "",         false, Nil,   false) \
  X(RunAgentRemote,    RunAgent,          File,   Lit,       "remote.json",       "",         false, Nil,   false) \
  X(RunAgentTools,     RunAgent,          Bundle, Lit,       "tools",             "",         false, Nil,   false) \
  X(RunAgentMode,      RunAgent,          Dir,    Mode,      "",                  "",         false, Nil,   false) \
  X(RunAgentSessions,  RunAgentMode,      Dir,    Lit,       "sessions",          "",         false, Nil,   false) \
  X(RunAgentPool,      RunAgentSessions,  Dir,    Pool,      "",                  "",         false, Nil,   false) \
  X(RunAgentLevel,     RunAgentPool,      Dir,    Level,     "",                  "",         false, Nil,   false) \
  X(RunAgentScope,     RunAgentLevel,     Dir,    Hold,      "",                  "",         false, Nil,   false) \
  X(RunAgentSearch,    RunAgentScope,     Dir,    Lit,       "search",            "",         false, Nil,   false) \
  X(RunAgentSearchLog, RunAgentSearch,    File,   Factor,    "",                  ".log",     false, Nil,   false) \
  X(RunMarket,         Run,               Dir,    Lit,       "market",            "",         false, Nil,   false) \
  X(RunForeign,        RunMarket,         Unit,   Lit,       "foreign",           "",         false, Nil,   false) \
  X(RunForeignHead,    RunForeign,        File,   Lit,       "head.bin",          "",         false, Cache, false) \
  X(RunForeignBlock,   RunForeign,        File,   Ymd,       "b",                 ".bin",     false, Cache, false) \
  X(RunForeignDay,     RunForeign,        File,   Ymd,       "d",                 ".bin",     false, Cache, false) \
  X(RunLive,           Run,               Dir,    Lit,       "live",              "",         false, Nil,   false) \
  X(RunLiveTask,       RunLive,           Dir,    Lit,       "task",              "",         false, Nil,   false) \
  X(RunLiveTaskLog,    RunLiveTask,       File,   Stamp,     "",                  ".jsonl",   false, Nil,   false) \
  X(RunLiveTrace,      RunLive,           Dir,    Lit,       "trace",             "",         false, Nil,   false) \
  X(RunLiveTraceLog,   RunLiveTrace,      File,   Stamp,     "",                  ".jsonl",   false, Nil,   false) \
  X(RunLiveCheck,      RunLive,           Dir,    Lit,       "check",             "",         false, Nil,   false) \
  X(RunLiveCheckFile,  RunLiveCheck,      File,   Ymd,       "",                  ".md",      false, Nil,   false) \
  X(RunLiveTdx,        RunLive,           Dir,    Lit,       "tdx",               "",         false, Nil,   false) \
  X(RunLiveTdxShim,    RunLiveTdx,        Bundle, Lit,       "shim",              "",         false, Nil,   false) \
  X(RunLiveTdxRec,     RunLiveTdx,        Dir,    Lit,       "rec",               "",         false, Nil,   false) \
  X(RunLiveTdxRecLog,  RunLiveTdxRec,     File,   Stamp,     "",                  ".jsonl",   false, Nil,   false) \
  X(RunShell,          Run,               Dir,    Lit,       "shell",             "",         false, Nil,   false) \
  X(RunShellTsan,      RunShell,          File,   Lit,       "tsan_report.log",   "",         false, Nil,   false) \
  X(RunShellCrash,     RunShell,          File,   Lit,       "crash_stacks.txt",  "",         false, Nil,   false)
// clang-format on

enum Node : std::uint16_t {
#define DISK_NODE_ID(id, parent, kind, seg, prefix, suffix, core, cls, seed) id,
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
  Cls cls;   // 属: 读不回时的处置 (见 Cls)
  bool seed; // 缺省: 无件即落默认新件 (见 Cls)
};
inline constexpr Def kDefs[kNodeCount] = {
#define DISK_NODE_DEF(id, parent, kind, seg, prefix, suffix, core, cls, seed) {#id, parent, Kind::kind, Seg::seg, prefix, suffix, core, Cls::cls, seed},
    DISK_LAYOUT(DISK_NODE_DEF)
#undef DISK_NODE_DEF
};
inline constexpr const Def &def(Node n) { return kDefs[n]; }
inline constexpr bool is_dir(Node n) { return def(n).kind != Kind::File; }                              // 盘上是目录 (Dir / Unit / Bundle)
inline constexpr bool is_tree(Node n) { return def(n).kind == Kind::Dir || def(n).kind == Kind::Unit; } // 子节点逐个在表里 (Dir / Unit)
// 所属单元: 最近的 Unit 祖先 (无 → Root)
inline constexpr Node unit_of(Node n) {
  while (n != Root && def(n).kind != Kind::Unit)
    n = def(n).parent;
  return n;
}

// a 是 n 自身或祖先
inline constexpr bool under(Node n, Node a) {
  for (; n != Root; n = def(n).parent)
    if (n == a)
      return true;
  return a == Root;
}
// 坏件删的范围: 所属单元, 无则件自身
inline constexpr Node gone_of(Node n) { return unit_of(n) == Root ? n : unit_of(n); }

// 目录节点无属 / 缺省; 缺省须有读不回之说, 且不在单元里 (单元整删, 落不回一件);
// 单元里 / run/ 下只许 Cache 与 Nil (单元整删 / run/ 整删都不误删补不回的件)
static_assert([] {
  for (int i = 0; i < kNodeCount; ++i) {
    const Node n = static_cast<Node>(i);
    const Def &d = kDefs[i];
    const bool loose = d.cls == Cls::Cache || d.cls == Cls::Nil;
    if ((d.kind != Kind::File && (d.cls != Cls::Nil || d.seed)) || (d.seed && (d.cls == Cls::Nil || unit_of(n) != Root)) ||
        (!loose && (unit_of(n) != Root || under(n, Run))))
      return false;
  }
  return true;
}());

std::filesystem::path root(); // 仓库根 (cwd 向上第一个含 .git 的目录)

// 一节: 键 → 名 (段须由 k 定得出, 写法 ∧ 值域不合 → assert) ⇄ 名 → 键 (写法 ∧ 值域; 是则段值记进 k, 否则 k 不动)
std::string name(Node n, const Key &k);
bool parse(Node n, std::string_view name, Key &k);
// 全路径: 键 → 路径 (路上每一节都按 name) ⇄ 盘 → 键 (n 的全部实例, k 已定的段照用, 未定的逐级展开; 按路径序)
// 段值域: 某节点的段值是否在其所属模块的真相表里; disk 在底层不认上层, 由进程入口接上 (Main.cpp)
using Known = bool (*)(Node, const Key &);
void bind_known(Known k);

std::filesystem::path path(Node n, const Key &k = {});
std::vector<Key> list(Node n, const Key &k = {});
// 当前本地时刻 (Seg::Stamp 的写法)
std::string stamp_now();

bool exists(Node n, const Key &k = {});
std::string read(Node n, const Key &k = {});                // 纯文本原样; 须存在
std::optional<std::string> hand(Node n, const Key &k = {}); // 人写的件 (Hand) 的读入口: 全文; 无件 → 无 (人随时改删, 不断言; 内容由读者逐项报)
void write(Node n, const Key &k, std::string_view bytes);   // 原子替换, 父目录按需建
void append(Node n, const Key &k, std::string_view line);   // 追加一行 (末尾补 '\n'), 父目录按需建
void extend(Node n, const Key &k, std::string_view bytes);  // 追加字节 (原样); 须存在
void remove(Node n, const Key &k = {});                     // 文件 / 目录树; 不在则无事
void rename(Node n, const Key &from, const Key &to);        // 同一节点的两个实例; from 须在, to 须不在
std::filesystem::path ensure(Node n, const Key &k = {});    // 目录节点: 建出来并返回路径
// 程序记的小件的唯一读入口 (属 ≠ Nil): 件在 ∧ apply(全文) 读得回 → true; 否则 false (调用方同无件):
//   无件; 过期 (apply 抛 Outdated) → 不删不落; 坏 (apply 返回 false 或抛别的: 坏 JSON / 缺键 / 类型 / 布局清单 / 形状或值域不合) → bad.
//   apply 须读完再提交, 不合时不留半份状态; 读回之后才用到的值也须在 apply 里核完 (之后的断言不兜)
//   seed = 默认新件的全文: 缺省节点必给, 处置后仍无件即落盘; 其余节点不给
bool load(Node n, const Key &k, const std::function<bool(const std::string &)> &apply, const std::function<std::string()> &seed = {});
// apply 里的两种判据, 由 load 兜住: need 坏 (件本身读不懂, 按属处置) ⇄ current 过期 (件读得懂, 与上游对不上: 当无, 等重写覆盖)
struct Unreadable : std::runtime_error {
  using std::runtime_error::runtime_error;
};
struct Outdated : std::runtime_error {
  using std::runtime_error::runtime_error;
};
inline void need(bool c, const char *what) {
  if (!c)
    throw Unreadable(what);
}
inline void current(bool c, const char *what) {
  if (!c)
    throw Outdated(what);
}
// 坏件的唯一处置 (load / load_snap 内部即走它; 读写自理的件自校验不合时由读者直接调): stderr 一行 + 按属
//   Cache 删 (范围 gone_of: 所属单元或件自身) / State 停下 / Hand 只报. 不终止 (State 除外): 字段改名 / 换型后旧件读不回是常态
void bad(Node n, const Key &k, std::string_view why);

} // namespace disk
