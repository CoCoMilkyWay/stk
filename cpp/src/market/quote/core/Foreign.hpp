// 行情的外盘一类 (market::quote::kForeign; 与账户一类 Account.hpp 逐件对仗): 品种表 + 原始 1 分钟根 + 输入 + 一日的核 (本轴交易日; 历史 / 当日同一核)
//   + 类专属件 (全史 = 各品种 24h 收盘序列 ForeignClocks ⇄ 当日 = 原始根 ForeignView; 都逐品种共享) + 全史 foreign_history (价格库 worker) ⇄ 当日 foreign_today (外盘一路的发布线程)
//
// 各级 K: 一品种一级一条 (1 / 5 / 15 / 30 / 60 分钟 K + 日 K; 新浪各给最近约 1023 根, 指数只给当日分时 + 日 K) = 盘上件 (ForeignRoute; 一品种一级一文件, 只并不删: 历史越跑越长);
//   快照的暂根 (此刻所在分钟) 不进 K, 另随发布 (ForeignView::tick), 合成时盖同刻的 1 分钟根.
// 合成分钟 (一个口径, 本轴的日 / 24h 都只读它): 一品种一北京时间自然日 kMinutes = 1440 槽, 槽 i = 标号 i + 1 分; 各值已换成显示口径 (foreign_conv, 见 Conv);
//   锚点 = 各级由细到粗合并: 粗根只在较细的级于其前后一个跨度内都无点时才用 (分钟数据覆盖处日 K 不掺进来); 在途的根 (标号在此刻之后) 钉在此刻;
//   现货市场 (foreign_fin) 的日 K 收 = 收盘竞价终值, 收盘时刻已过即钉在该刻 (同原根; 该刻有 1 分钟原根则只换其收);
//   各槽: 1 分钟原根 (或快照的暂根) = 原样 (exact), 否则前后两锚点之间按墙钟线性插值; 首锚点之前 / 末锚点 (此刻) 之后无值.
// 本轴的日 (外盘与 A 股各类同一个 (日根 + 分钟根) 形, 只差所挂的轴; 行情各处照常读; 墙钟显示另读原始根):
//   品种挂的轴 (ForeignDef::axis) 的交易日 D = 其窗 [首槽起点, 末槽标号] 内的合成分钟: 槽 s = 标号处那一分的合成根 (无值 = 无根),
//     段首之前那一分不在轴上 (竞价) 的原根并入段首槽;
//     日根: 开 = 首个有根槽的开, 收 = 末个的收, 高 / 低 = 各根之极, 前收 = 上一个有根交易日的收; 额 0 (外盘不进资金流).
//   全史 = 窗已过完的日 (至 ForeignIn::done); 当日 = 交接的末日 (ForeignHandoff::done, 未交接 = 此刻已过完的末日) 之后已开窗的那日, 合成到此刻.
#pragma once

#include "data/api/SinaFut.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/base/time/Date.hpp"
#include "market/quote/core/Axis.hpp"
#include "market/quote/core/Quote.hpp"
#include "market/quote/core/Session.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <bitset>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace market::quote {

// ---- 品种表 (各所的本地钟 Tz 见 Axis.hpp, 时段表见 Session.hpp) ----
// 收录: 新浪须能回取日 K 与分钟 K (本地常 purge, 只有快照的不收: 罗素 2000 与 Nifty 50 现货 / 斯托克 50 因此不在);
//   股指 / 利率 / 汇率一标的一行, 新浪有期货主连即取之, 无则依次取指数 → 现货 → ETF (行尾注 "期货新浪无");
//   商品收中美成交靠前的 (新浪外盘期货全表 + 国内五所主力), 同类不同所各留一行 (内外 / 各所间价差大), 同所 (同城) 只取主力品级
//   (豆一 / 20 号胶 / 国际铜 / 迷你合约 / 同价的 ICE 低硫柴油与燃料油不收; 原木 / 瓶片成交小不收)
// 内外比价: 国内以人民币 / 吨 (或克), 外盘以美元 / 盎司 / 磅 / 蒲式耳计, 看价差须按中.汇率 (USD/CNH) 与单位换算 (未做)
// 显示口径 (落盘恒为新浪原值; 合成分钟时经 foreign_conv 换算, 其下各处 (本轴的日 / 24h / 全史 / 当日) 只见换算后的值): 换算后一律是价格, 同类涨跌同向 —
//   汇率 = 1 美元的本币价 (涨 = 美元强, 同美元指数; 新浪报欧元兑美元的取倒数) / 利率 = 债价 (涨 = 收益率跌, 同国债期货 / 美债 ETF; 收益率折零息债价 100 / (1 + y%)^年)
enum class ConvKind : uint8_t { Raw,  // 原样
                                Inv,  // 取倒数
                                Yield // 收益率 [%] → 零息债价 (years 年期)
};
struct Conv {
  ConvKind kind = ConvKind::Raw;
  int years = 0;
};
inline constexpr Conv kRaw{}, kInv{ConvKind::Inv};
constexpr Conv yield_of(int years) { return {ConvKind::Yield, years}; }
struct ForeignDef {
  const char *code;         // 新浪码 (不带前缀)
  const char *cn;           // 简称 = 国家.品种: 国家 = 标的所属地一字 (股指 = 成分股的市场, 利率 / 汇率 = 该国; 印尼 = 尼); 品种:
                            //   股指 = 二字名 + 成分数 (纳指100 / 德指40), 成分不定数的 = 综指, 恒指 / 金龙照惯称; 利率 = X债 + 期限 (美债 ETF 取所跟期限段最近的一档);
                            //   汇率 = "汇率" (该国货币对美元; 美.汇率 = 美元指数); 数字币不加国家 = 币名 (BTC / ETH); 商品不加国家 = 所地一字 + 物 (同簇同字数: 沪金 / 伦金 / 纽金):
                            //   沪 = 上期所 / 上能所, 广 = 广期所, 连 = 大商所, 郑 = 郑商所, 新 = SGX, 马 = BMD, 日 = OSE, 伦 = LME / LBMA / ICE EU, 荷 = ICE Endex, 纽 = COMEX / NYMEX / ICE US, 芝 = CBOT / CME
  const char *full;         // 全名 (悬停)
  const char *exch;         // 交易所 (英文简称; 指数商 / 场外照此写)
  const char *house;        // 所名 (中文简称)
  const char *top;          // 类型一级: 股指 / 利率 / 汇率 / 商品 / 加密 (NAV 外盘的两级标签)
  const char *sub;          // 类型二级: 股指 = 宽基 / 行业 / 中概 / 波动率, 利率 = 国债, 汇率 = 指数 / 货币,
                            //   商品 = 贵金属 / 有色 / 黑色 / 能源 / 碳排 / 化工 / 新能源 / 农产品 / 航运, 加密 = 数字币
  const char *form;         // 形 (价格怎么来):
                            //   主连 = 主力连续, 取主力合约拼接, 换月跳一个近远月价差 (VIX 远月升水大, 跳得最狠; 未复权: 多年收益须按换月日 + 新旧合约同日收复权, 未做;
                            //     新浪不给合约码, 各月合约日 K 可取 (nf_ CU2601 / hf_ GC2702) 与主连逐日对价反推换月日; 拼接偶有坏点, 如纽铜 2019-04-19 开 338.6 前后 ~292, 未滤)
                            //   恒连 = 恒定期限 (LME 3 个月), 每天滚一天, 天然连续 (伦镍 2022-03-08 含 LME 事后取消的成交, 收 82136, 03-09 ~ 03-15 停盘无根; 未剔)
                            //   现货 = 外汇 / 伦敦金银 场外 T+2, 连续近 24h
                            //   指数 = 交易所 / 指数商计算, 不可直接交易, 只在成分交易时段有值; ETF / 个股 = 只在上市地交易时段有价
                            //   收益率 = 国债场外报价的到期收益率 [%] (恒定期限, 天然连续; 显示折成零息债价, 见 Conv)
  const char *adj;          // 复权 (新浪给的价调到哪一步; 我们不再调): 未复权 = 原价 (主连换月跳空未抹; ETF / 个股拆股派息未调, 如 NVDA 2024-06-10 1 拆 10, 美债 ETF 月月派息, 未做) /
                            //   无需复权 = 恒连 / 含权无息 = 价格指数 (成分股本变动已调, 不含派息) / 含权含息 = 全收益指数 (德指40 / 巴综指) / - = 现货 / 汇率指数 / 收益率
  Conv conv;                // 显示口径 (原值 → 价格, 见 Conv)
  data::api::sina::Fut api; // 新浪的哪族接口 (data/api/SinaFut.hpp kFuts: 前缀 / 快照字段位 / 有的级 / host)
  Tz tz;                    // 日 K 收盘的钟 (= 交易所的本地钟; 收盘随别国夏令调的所挂被跟的钟: 巴交所 = 纽约)
  AxisId axis;              // 时段轴 (Axis.hpp: 落盘 / 显示的槽)
  SessionId session;        // 交易时段 (Session.hpp: 段的类型; 时段条 / 休市灰)
  int close;                // 日 K 收盘的本地时刻 [分, 自交易日 0 点起; 可过 24 时]
};
// 表序 = 外盘组的行序 (固定, 不可调): 类型 (按 sub 的列序) → 簇 (同一标的 / 同一链条相邻) → 簇内由近及远
//   由近及远 = A 股视角, 也是北京时间一天里各盘的先后 (美盘收在最后, 正接次日 A 股开盘):
//     内地 (上期所 → 上能所 → 广期所 → 大商所 → 郑商所 → 中金所) → 港 → 台 → 韩 → 日 → 新 → 马 → 澳 → 印 → 尼 → 中东 → 欧 → 英 → 美 → 加 → 巴
//   簇序: 股指.宽基 = A 股 (50 → 300 → 500 → 1000; 50 一簇含离岸两只 A50) → 港 → 亚太 → 欧 → 美 (标普 → 纳指 → 道指 → 罗素) → 巴;
//     股指.行业 = 港科技 → 半导体 (台积电 → 费城半导体); 股指.中概 = 指数 → ETF; 利率 = 逐国由近及远, 各自短 → 长 (美国 = 收益率三档在前, 同期段的 ETF 在后); 汇率.货币 = 中 → 韩 → 日 → 欧;
//     贵金属 = 金 → 银 → 铂 → 钯; 有色 = 铜 → 铝 (氧化铝在前) → 锌 → 镍 → 锡 → 铅; 黑色 = 炉料 (铁矿 → 焦煤 → 焦炭 → 硅铁 → 锰硅) → 钢材 (螺纹 → 热卷 → 不锈);
//     能源 = 原油 → 成品油 (柴油 → 汽油 → 燃油 → 低硫 → 沥青) → 气 (天然气 → 液化气);
//     化工 = 聚酯 (PX → PTA → 乙二醇 → 短纤) → 烯烃 (塑料 → PP → 苯乙烯 → 合成胶) → 煤化工 (甲醇 → 尿素) → 氯碱 (PVC → 烧碱) → 纯碱 → 玻璃;
//     新能源 = 工业硅 → 多晶硅 → 碳酸锂; 农产品 = 油脂油料 (大豆 → 豆粕 → 豆油 → 棕油 → 菜粕 → 菜油 → 花生) → 谷物 (玉米 → 淀粉 → 小麦) →
//       软商品 (棉花 → 糖 → 橡胶 → 纸浆 → 可可 → 咖啡 → 橙汁) → 果品 (苹果 → 红枣) → 畜禽 (生猪 → 活牛 → 肥牛 → 鸡蛋)
//   行尾注 = 用处 (内外价差 = 与同簇异所一行对看; 国内独有 = 外盘无对应)
inline constexpr int hm_min(int h, int m = 0) { return h * 60 + m; }
inline constexpr ForeignDef kForeignDefs[] = {
    // ---- 股指.宽基 ----
    {"IH0", "中.上证50", "上证 50", "CFFEX", "中金所", "股指", "宽基", "主连", "未复权", kRaw, data::api::sina::Fut::Inner, Tz::Beijing, AxisId::A, SessionId::CffexIdx, hm_min(15)}, // 升贴水 (不算外盘)
    {"MCA", "中.明晟50", "MSCI 中国 A50 互联互通", "HKFE", "港期所", "股指", "宽基", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Beijing, AxisId::FullBj, SessionId::Hkfe, hm_min(16, 30)},
    {"CHA50CFD", "中.富时50", "富时中国 A50", "SGX", "新交所", "股指", "宽基", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Beijing, AxisId::FullBj, SessionId::SgxA50, hm_min(16, 35)},
    {"IF0", "中.沪深300", "沪深 300", "CFFEX", "中金所", "股指", "宽基", "主连", "未复权", kRaw, data::api::sina::Fut::Inner, Tz::Beijing, AxisId::A, SessionId::CffexIdx, hm_min(15)},   // 升贴水 (不算外盘)
    {"IC0", "中.中证500", "中证 500", "CFFEX", "中金所", "股指", "宽基", "主连", "未复权", kRaw, data::api::sina::Fut::Inner, Tz::Beijing, AxisId::A, SessionId::CffexIdx, hm_min(15)},   // 升贴水 (不算外盘)
    {"IM0", "中.中证1000", "中证 1000", "CFFEX", "中金所", "股指", "宽基", "主连", "未复权", kRaw, data::api::sina::Fut::Inner, Tz::Beijing, AxisId::A, SessionId::CffexIdx, hm_min(15)}, // 升贴水 (不算外盘)
    {"HSI", "港.恒指", "恒生指数", "HKFE", "港期所", "股指", "宽基", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Beijing, AxisId::FullBj, SessionId::Hkfe, hm_min(16, 30)},
    {"HSCEI", "港.国企50", "恒生中国企业指数", "HKEX", "港交所", "股指", "宽基", "指数", "含权无息", kRaw, data::api::sina::Fut::Hk, Tz::Beijing, AxisId::Hk, SessionId::Hk, hm_min(16, 10)}, // 盘中与 A 股同步; 期货新浪无
    {"TWJQ", "台.综指", "台湾加权指数", "TWSE", "台证所", "股指", "宽基", "指数", "含权无息", kRaw, data::api::sina::Fut::Index, Tz::Beijing, AxisId::Tw, SessionId::Tw, hm_min(13, 30)},     // 半导体链, 与科创最紧; 期货新浪无
    {"KOSPI", "韩.综指", "KOSPI 综合指数", "KRX", "韩交所", "股指", "宽基", "指数", "含权无息", kRaw, data::api::sina::Fut::Index, Tz::Tokyo, AxisId::Kr, SessionId::Kr, hm_min(15, 30)},
    {"NK", "日.日经225", "日经 225", "SGX", "新交所", "股指", "宽基", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Beijing, AxisId::FullBj, SessionId::SgxNk, hm_min(14, 30)},
    {"AS51", "澳.澳指200", "S&P/ASX 200", "ASX", "澳交所", "股指", "宽基", "指数", "含权无息", kRaw, data::api::sina::Fut::Index, Tz::Sydney, AxisId::Au, SessionId::Au, hm_min(16, 10)},  // 资源国; 期货新浪无
    {"SENSEX", "印.孟买30", "孟买 SENSEX", "BSE", "孟交所", "股指", "宽基", "指数", "含权无息", kRaw, data::api::sina::Fut::Index, Tz::Mumbai, AxisId::In, SessionId::In, hm_min(15, 30)}, // 期货新浪无
    {"JCI", "尼.综指", "雅加达综合指数", "IDX", "印尼所", "股指", "宽基", "指数", "含权无息", kRaw, data::api::sina::Fut::Index, Tz::Jakarta, AxisId::Id, SessionId::Id, hm_min(16)},      // 期货新浪无
    {"DAX", "德.德指40", "DAX 40", "Xetra", "德交所", "股指", "宽基", "指数", "含权含息", kRaw, data::api::sina::Fut::Index, Tz::Frankfurt, AxisId::Eu, SessionId::Eu, hm_min(17, 30)},    // 收盘后风险偏好; 期货新浪无
    {"CAC", "法.法指40", "CAC 40", "Euronext", "泛欧所", "股指", "宽基", "指数", "含权无息", kRaw, data::api::sina::Fut::Index, Tz::Frankfurt, AxisId::Eu, SessionId::Eu, hm_min(17, 30)}, // 收盘后风险偏好; 期货新浪无
    {"UKX", "英.富时100", "富时 100", "LSE", "伦交所", "股指", "宽基", "指数", "含权无息", kRaw, data::api::sina::Fut::Index, Tz::London, AxisId::Eu, SessionId::Ld, hm_min(16, 30)},      // 收盘后风险偏好; 期货新浪无
    {"ES", "美.标普500", "标普 500", "CME", "芝商所", "股指", "宽基", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},
    {"NQ", "美.纳指100", "纳斯达克 100", "CME", "芝商所", "股指", "宽基", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},
    {"YM", "美.道指30", "道琼斯工业平均", "CBOT", "芝期所", "股指", "宽基", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},      // 美股三大指数齐
    {"iwm", "美.罗素2000", "iShares 罗素 2000 ETF", "NYSE Arca", "纽交所", "股指", "宽基", "ETF", "未复权", kRaw, data::api::sina::Fut::Us, Tz::NewYork, AxisId::Us, SessionId::Us, hm_min(16)}, // 小盘风格; 期货 / 现货新浪皆无
    {"IBOV", "巴.综指", "圣保罗 IBOVESPA", "B3", "巴交所", "股指", "宽基", "指数", "含权含息", kRaw, data::api::sina::Fut::Index, Tz::NewYork, AxisId::Br, SessionId::Br, hm_min(16)},           // 期货新浪无
    // ---- 股指.行业 / 中概 / 波动率 ----
    {"HSTECH", "港.恒科30", "恒生科技指数", "HKEX", "港交所", "股指", "行业", "指数", "含权无息", kRaw, data::api::sina::Fut::Hk, Tz::Beijing, AxisId::Hk, SessionId::Hk, hm_min(16, 10)},     // 盘中与 A 股同步; 期货新浪无
    {"tsm", "美.台积电", "台积电 ADR", "NYSE", "纽交所", "股指", "行业", "个股", "未复权", kRaw, data::api::sina::Fut::Us, Tz::NewYork, AxisId::Us, SessionId::Us, hm_min(16)},                // 半导体链
    {"sox", "美.半导体30", "费城半导体", "Nasdaq", "纳斯达克", "股指", "行业", "指数", "含权无息", kRaw, data::api::sina::Fut::UsIndex, Tz::NewYork, AxisId::Us, SessionId::Us, hm_min(16)},   // 科创 / 半导体映射; 期货新浪无
    {"hxc", "美.金龙", "纳斯达克中国金龙", "Nasdaq", "纳斯达克", "股指", "中概", "指数", "含权无息", kRaw, data::api::sina::Fut::UsIndex, Tz::NewYork, AxisId::Us, SessionId::Us, hm_min(16)}, // 夜间中概情绪 → 次日港股 / A 股
    {"kweb", "美.中概ETF", "KraneShares 中概互联网", "NYSE Arca", "纽交所", "股指", "中概", "ETF", "未复权", kRaw, data::api::sina::Fut::Us, Tz::NewYork, AxisId::Us, SessionId::Us, hm_min(16)},
    {"fxi", "美.大盘ETF", "iShares 富时中国 50", "NYSE Arca", "纽交所", "股指", "中概", "ETF", "未复权", kRaw, data::api::sina::Fut::Us, Tz::NewYork, AxisId::Us, SessionId::Us, hm_min(16)},
    {"VX", "美.VIX", "VIX 波动率指数", "CFE", "芝权期", "股指", "波动率", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(16)},
    // ---- 利率.国债 ----
    {"TS0", "中.中债2年", "2 年期国债", "CFFEX", "中金所", "利率", "国债", "主连", "未复权", kRaw, data::api::sina::Fut::Inner, Tz::Beijing, AxisId::Bond, SessionId::CffexBond, hm_min(15, 15)},   // 中债四档成一条收益率曲线
    {"TF0", "中.中债5年", "5 年期国债", "CFFEX", "中金所", "利率", "国债", "主连", "未复权", kRaw, data::api::sina::Fut::Inner, Tz::Beijing, AxisId::Bond, SessionId::CffexBond, hm_min(15, 15)},   // 中债四档成一条收益率曲线
    {"T0", "中.中债10年", "10 年期国债", "CFFEX", "中金所", "利率", "国债", "主连", "未复权", kRaw, data::api::sina::Fut::Inner, Tz::Beijing, AxisId::Bond, SessionId::CffexBond, hm_min(15, 15)},  // 中债四档成一条收益率曲线
    {"TL0", "中.中债30年", "30 年期国债", "CFFEX", "中金所", "利率", "国债", "主连", "未复权", kRaw, data::api::sina::Fut::Inner, Tz::Beijing, AxisId::Bond, SessionId::CffexBond, hm_min(15, 15)}, // 中债四档成一条收益率曲线
    {"kr10yt", "韩.韩债10年", "韩国 10 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(10), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)},
    {"jp10yt", "日.日债10年", "日本 10 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(10), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)}, // 央行收紧 → 套息平仓
    {"au10yt", "澳.澳债10年", "澳大利亚 10 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(10), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)},
    {"in10yt", "印.印债10年", "印度 10 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(10), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)},
    {"de10yt", "德.德债10年", "德国 10 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(10), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)},   // 欧元区无风险锚
    {"fr10yt", "法.法债10年", "法国 10 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(10), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)},   // 对德利差 = 欧元区财政风险
    {"it10yt", "意.意债10年", "意大利 10 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(10), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)}, // 对德利差 = 欧元区财政风险
    {"gb10yt", "英.英债10年", "英国 10 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(10), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)},
    {"us2yt", "美.美债2年", "美国 2 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(2), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)},     // 跟联储政策利率
    {"us10yt", "美.美债10年", "美国 10 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(10), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)}, // 成长估值之锚
    {"us30yt", "美.美债30年", "美国 30 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(30), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)},
    {"shy", "美.美债2年ETF", "iShares 1-3 年美债", "Nasdaq", "纳斯达克", "利率", "国债", "ETF", "未复权", kRaw, data::api::sina::Fut::Us, Tz::NewYork, AxisId::Us, SessionId::Us, hm_min(16)},     // 派息; 价与收益率反向
    {"ief", "美.美债10年ETF", "iShares 7-10 年美债", "Nasdaq", "纳斯达克", "利率", "国债", "ETF", "未复权", kRaw, data::api::sina::Fut::Us, Tz::NewYork, AxisId::Us, SessionId::Us, hm_min(16)},   // 派息; 价与收益率反向
    {"tlt", "美.美债30年ETF", "iShares 20 年以上美债", "Nasdaq", "纳斯达克", "利率", "国债", "ETF", "未复权", kRaw, data::api::sina::Fut::Us, Tz::NewYork, AxisId::Us, SessionId::Us, hm_min(16)}, // 派息; 价与收益率反向
    {"ca10yt", "加.加债10年", "加拿大 10 年期国债 (收益率折零息债价)", "场外", "场外", "利率", "国债", "收益率", "-", yield_of(10), data::api::sina::Fut::Bond, Tz::NewYork, AxisId::FullNy, SessionId::Rates, hm_min(17)},
    // ---- 汇率 ----
    {"DINIW", "美.汇率", "ICE 美元指数", "ICE US", "洲际所", "汇率", "指数", "指数", "-", kRaw, data::api::sina::Fut::Dollar, Tz::NewYork, AxisId::FullNy, SessionId::Fx, hm_min(17)},      // 期货新浪无
    {"susdcnh", "中.汇率", "离岸人民币 (USD/CNH)", "场外", "场外", "汇率", "货币", "现货", "-", kRaw, data::api::sina::Fut::Forex, Tz::NewYork, AxisId::FullNy, SessionId::Fx, hm_min(17)}, // 外资流向, 最要紧; 期货新浪无
    {"susdkrw", "韩.汇率", "美元兑韩元", "场外", "场外", "汇率", "货币", "现货", "-", kRaw, data::api::sina::Fut::Forex, Tz::NewYork, AxisId::FullNy, SessionId::Fx, hm_min(17)},
    {"susdjpy", "日.汇率", "美元兑日元", "场外", "场外", "汇率", "货币", "现货", "-", kRaw, data::api::sina::Fut::Forex, Tz::NewYork, AxisId::FullNy, SessionId::Fx, hm_min(17)}, // 套息交易
    {"seurusd", "欧.汇率", "美元兑欧元 (新浪报欧元兑美元, 取倒数)", "场外", "场外", "汇率", "货币", "现货", "-", kInv, data::api::sina::Fut::Forex, Tz::NewYork, AxisId::FullNy, SessionId::Fx, hm_min(17)},
    // ---- 商品.贵金属 ----
    {"AU0", "沪金", "上期所黄金", "SHFE", "上期所", "商品", "贵金属", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner230, hm_min(15)}, // 内外价差
    {"XAU", "伦金", "伦敦金现货", "LBMA", "金银协", "商品", "贵金属", "现货", "-", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Fx, hm_min(17)},
    {"GC", "纽金", "COMEX 黄金", "COMEX", "纽金所", "商品", "贵金属", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},
    {"AG0", "沪银", "上期所白银", "SHFE", "上期所", "商品", "贵金属", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner230, hm_min(15)}, // 内外价差
    {"XAG", "伦银", "伦敦银现货", "LBMA", "金银协", "商品", "贵金属", "现货", "-", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Fx, hm_min(17)},
    {"SI", "纽银", "COMEX 白银", "COMEX", "纽金所", "商品", "贵金属", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},
    {"PT0", "广铂", "广期所铂", "GFEX", "广期所", "商品", "贵金属", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)}, // 内外价差
    {"XPT", "纽铂", "NYMEX 铂金", "NYMEX", "纽商所", "商品", "贵金属", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},
    {"PD0", "广钯", "广期所钯", "GFEX", "广期所", "商品", "贵金属", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)}, // 内外价差
    {"XPD", "纽钯", "NYMEX 钯金", "NYMEX", "纽商所", "商品", "贵金属", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},
    // ---- 商品.有色 ----
    {"CU0", "沪铜", "上期所铜", "SHFE", "上期所", "商品", "有色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner100, hm_min(15)}, // 内外价差
    {"CAD", "伦铜", "LME 铜", "LME", "伦金所", "商品", "有色", "恒连", "无需复权", kRaw, data::api::sina::Fut::Global, Tz::London, AxisId::FullLd, SessionId::Lme, hm_min(19)},       // 比纽铜更贴国内
    {"HG", "纽铜", "COMEX 铜", "COMEX", "纽金所", "商品", "有色", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},
    {"AO0", "沪氧化铝", "上期所氧化铝", "SHFE", "上期所", "商品", "有色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner100, hm_min(15)}, // 国内独有; 铝的上游
    {"AL0", "沪铝", "上期所铝", "SHFE", "上期所", "商品", "有色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner100, hm_min(15)},         // 内外价差
    {"AHD", "伦铝", "LME 铝", "LME", "伦金所", "商品", "有色", "恒连", "无需复权", kRaw, data::api::sina::Fut::Global, Tz::London, AxisId::FullLd, SessionId::Lme, hm_min(19)},
    {"ZN0", "沪锌", "上期所锌", "SHFE", "上期所", "商品", "有色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner100, hm_min(15)}, // 内外价差
    {"ZSD", "伦锌", "LME 锌", "LME", "伦金所", "商品", "有色", "恒连", "无需复权", kRaw, data::api::sina::Fut::Global, Tz::London, AxisId::FullLd, SessionId::Lme, hm_min(19)},
    {"NI0", "沪镍", "上期所镍", "SHFE", "上期所", "商品", "有色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner100, hm_min(15)}, // 内外价差
    {"NID", "伦镍", "LME 镍", "LME", "伦金所", "商品", "有色", "恒连", "无需复权", kRaw, data::api::sina::Fut::Global, Tz::London, AxisId::FullLd, SessionId::Lme, hm_min(19)},
    {"SN0", "沪锡", "上期所锡", "SHFE", "上期所", "商品", "有色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner100, hm_min(15)}, // 内外价差
    {"SND", "伦锡", "LME 锡", "LME", "伦金所", "商品", "有色", "恒连", "无需复权", kRaw, data::api::sina::Fut::Global, Tz::London, AxisId::FullLd, SessionId::Lme, hm_min(19)},
    {"PB0", "沪铅", "上期所铅", "SHFE", "上期所", "商品", "有色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner100, hm_min(15)}, // 内外价差
    {"PBD", "伦铅", "LME 铅", "LME", "伦金所", "商品", "有色", "恒连", "无需复权", kRaw, data::api::sina::Fut::Global, Tz::London, AxisId::FullLd, SessionId::Lme, hm_min(19)},
    // ---- 商品.黑色 ----
    {"I0", "连矿", "大商所铁矿石", "DCE", "大商所", "商品", "黑色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},       // 内外价差
    {"FEF", "新矿", "SGX 铁矿石", "SGX", "新交所", "商品", "黑色", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Beijing, AxisId::FullBj, SessionId::SgxFe, hm_min(20)},         // 钢铁 / 基建链
    {"JM0", "连焦煤", "大商所焦煤", "DCE", "大商所", "商品", "黑色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},      // 国内独有
    {"J0", "连焦炭", "大商所焦炭", "DCE", "大商所", "商品", "黑色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},       // 国内独有
    {"SF0", "郑硅铁", "郑商所硅铁", "ZCE", "郑商所", "商品", "黑色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)},     // 国内独有
    {"SM0", "郑锰硅", "郑商所锰硅", "ZCE", "郑商所", "商品", "黑色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)},     // 国内独有
    {"RB0", "沪螺纹", "上期所螺纹钢", "SHFE", "上期所", "商品", "黑色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},   // 国内独有; 地产 / 基建
    {"HC0", "沪热卷", "上期所热轧卷板", "SHFE", "上期所", "商品", "黑色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 国内独有; 制造业
    {"SS0", "沪不锈", "上期所不锈钢", "SHFE", "上期所", "商品", "黑色", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner100, hm_min(15)},  // 国内独有
    // ---- 商品.能源 ----
    {"SC0", "沪原油", "上海原油 (中质含硫)", "INE", "上能所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner230, hm_min(15)}, // 内外价差
    {"DBI", "伦迪油", "迪拜原油", "ICE EU", "洲际所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::London, AxisId::FullLd, SessionId::IceEu, hm_min(23)},            // 中东中质含硫, 亚洲买家基准
    {"OIL", "伦布油", "布伦特原油", "ICE EU", "洲际所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::London, AxisId::FullLd, SessionId::IceEu, hm_min(23)},          // 比纽原油更贴国内
    {"CL", "纽原油", "WTI 原油", "NYMEX", "纽商所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},
    {"GAS", "伦柴油", "ICE 柴油", "ICE EU", "洲际所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::London, AxisId::FullLd, SessionId::IceEu, hm_min(23)},
    {"HO", "纽柴油", "NYMEX 超低硫柴油", "NYMEX", "纽商所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},
    {"GASO", "纽汽油", "NYMEX RBOB 汽油", "NYMEX", "纽商所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},
    {"FU0", "沪燃油", "上期所燃料油", "SHFE", "上期所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},    // 国内独有
    {"LU0", "沪低硫", "上能所低硫燃料油", "INE", "上能所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 国内独有
    {"BU0", "沪沥青", "上期所沥青", "SHFE", "上期所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},      // 国内独有
    {"DTTF", "荷燃气", "荷兰 TTF 天然气", "ICE Endex", "洲际所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Frankfurt, AxisId::FullLd, SessionId::Endex, hm_min(18)},
    {"NG", "纽燃气", "Henry Hub 天然气", "NYMEX", "纽商所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cme, hm_min(17)},
    {"PG0", "连液化气", "大商所液化石油气", "DCE", "大商所", "商品", "能源", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 国内独有
    // ---- 商品.碳排 ----
    {"EUA", "伦欧碳", "欧盟碳排放配额", "ICE EU", "洲际所", "商品", "碳排", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::London, AxisId::FullLd, SessionId::Carbon, hm_min(17)},
    {"UKA", "伦英碳", "英国碳排放配额", "ICE EU", "洲际所", "商品", "碳排", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::London, AxisId::FullLd, SessionId::Carbon, hm_min(17)},
    // ---- 商品.化工 ----
    {"PX0", "郑PX", "郑商所对二甲苯", "ZCE", "郑商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},        // 国内独有
    {"TA0", "郑PTA", "郑商所精对苯二甲酸", "ZCE", "郑商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},   // 国内独有
    {"EG0", "连乙二醇", "大商所乙二醇", "DCE", "大商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},      // 国内独有
    {"PF0", "郑短纤", "郑商所涤纶短纤", "ZCE", "郑商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},      // 国内独有
    {"L0", "连塑料", "大商所聚乙烯", "DCE", "大商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},         // 国内独有
    {"PP0", "连PP", "大商所聚丙烯", "DCE", "大商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},          // 国内独有
    {"EB0", "连苯乙烯", "大商所苯乙烯", "DCE", "大商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},      // 国内独有
    {"BR0", "沪合成胶", "上期所丁二烯橡胶", "SHFE", "上期所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 国内独有
    {"MA0", "郑甲醇", "郑商所甲醇", "ZCE", "郑商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},          // 国内独有
    {"UR0", "郑尿素", "郑商所尿素", "ZCE", "郑商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)},         // 国内独有
    {"V0", "连PVC", "大商所聚氯乙烯", "DCE", "大商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},        // 国内独有
    {"SH0", "郑烧碱", "郑商所烧碱", "ZCE", "郑商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},          // 国内独有
    {"SA0", "郑纯碱", "郑商所纯碱", "ZCE", "郑商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},          // 国内独有; 玻璃的上游
    {"FG0", "郑玻璃", "郑商所玻璃", "ZCE", "郑商所", "商品", "化工", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},          // 国内独有; 地产竣工
    // ---- 商品.新能源 ----
    {"SI0", "广工业硅", "广期所工业硅", "GFEX", "广期所", "商品", "新能源", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)}, // 国内独有; 光伏链
    {"PS0", "广多晶硅", "广期所多晶硅", "GFEX", "广期所", "商品", "新能源", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)}, // 国内独有; 光伏链
    {"LC0", "广碳酸锂", "广期所碳酸锂", "GFEX", "广期所", "商品", "新能源", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)}, // 国内独有; 锂电链
    // ---- 商品.农产品 ----
    {"B0", "连豆", "大商所豆二 (进口大豆)", "DCE", "大商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 内外价差
    {"S", "芝豆", "CBOT 大豆", "CBOT", "芝期所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Chicago, AxisId::FullNy, SessionId::Grain, hm_min(13, 20)},
    {"M0", "连粕", "大商所豆粕", "DCE", "大商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 内外价差
    {"SM", "芝粕", "CBOT 豆粕", "CBOT", "芝期所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Chicago, AxisId::FullNy, SessionId::Grain, hm_min(13, 20)},
    {"Y0", "连豆油", "大商所豆油", "DCE", "大商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 内外价差
    {"BO", "芝豆油", "CBOT 豆油", "CBOT", "芝期所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Chicago, AxisId::FullNy, SessionId::Grain, hm_min(13, 20)},
    {"P0", "连棕", "大商所棕榈油", "DCE", "大商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 内外价差
    {"FCPO", "马棕", "马来西亚棕榈油", "BMD", "马衍所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Beijing, AxisId::FullBj, SessionId::Bmd, hm_min(18)},
    {"RM0", "郑菜粕", "郑商所菜粕", "ZCE", "郑商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},   // 国内独有
    {"OI0", "郑菜油", "郑商所菜籽油", "ZCE", "郑商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 国内独有
    {"PK0", "郑花生", "郑商所花生", "ZCE", "郑商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)},  // 国内独有
    {"C0", "连玉米", "大商所玉米", "DCE", "大商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)},    // 内外价差
    {"C", "芝玉米", "CBOT 玉米", "CBOT", "芝期所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Chicago, AxisId::FullNy, SessionId::Grain, hm_min(13, 20)},
    {"CS0", "连淀粉", "大商所玉米淀粉", "DCE", "大商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 国内独有
    {"W", "芝小麦", "CBOT 小麦", "CBOT", "芝期所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Chicago, AxisId::FullNy, SessionId::Grain, hm_min(13, 20)},
    {"CF0", "郑棉", "郑商所棉花", "ZCE", "郑商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 内外价差
    {"CT", "纽棉", "ICE 棉花", "ICE US", "洲际所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cotton, hm_min(14, 20)},
    {"SR0", "郑糖", "郑商所白糖", "ZCE", "郑商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 内外价差 (白糖 ⇄ 纽糖原糖)
    {"RS", "纽糖", "ICE 原糖", "ICE US", "洲际所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Sugar, hm_min(13)},
    {"RU0", "沪胶", "上期所天然橡胶", "SHFE", "上期所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 内外价差
    {"RSS3", "日胶", "大阪烟片胶 RSS3", "OSE", "大阪所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Tokyo, AxisId::FullBj, SessionId::Ose, hm_min(15, 45)},
    {"SP0", "沪纸浆", "上期所纸浆", "SHFE", "上期所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::Inner23, hm_min(15)}, // 国内独有
    {"CC", "纽可可", "ICE 可可", "ICE US", "洲际所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Cocoa, hm_min(13, 30)},
    {"KC", "纽咖啡", "ICE 咖啡", "ICE US", "洲际所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Coffee, hm_min(13, 30)},
    {"OJ", "纽橙汁", "ICE 橙汁", "ICE US", "洲际所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Oj, hm_min(14)},
    {"AP0", "郑苹果", "郑商所苹果", "ZCE", "郑商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)}, // 国内独有
    {"CJ0", "郑红枣", "郑商所红枣", "ZCE", "郑商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)}, // 国内独有
    {"LH0", "连猪", "大商所生猪", "DCE", "大商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)},   // 内外价差
    {"LHC", "芝猪", "CME 瘦肉猪", "CME", "芝商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Chicago, AxisId::FullNy, SessionId::Livestock, hm_min(13, 5)},
    {"LE", "芝活牛", "CME 活牛", "CME", "芝商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Chicago, AxisId::FullNy, SessionId::Livestock, hm_min(13, 5)},
    {"GF", "芝肥牛", "CME 育肥牛", "CME", "芝商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::Chicago, AxisId::FullNy, SessionId::Livestock, hm_min(13, 5)},
    {"JD0", "连鸡蛋", "大商所鸡蛋", "DCE", "大商所", "商品", "农产品", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)}, // 国内独有
    // ---- 商品.航运 ----
    {"EC0", "沪集运", "集运指数 (欧线)", "INE", "上能所", "商品", "航运", "主连", "未复权", kRaw, data::api::sina::Fut::Commod, Tz::Beijing, AxisId::Inner, SessionId::InnerDay, hm_min(15)}, // 国内独有; 外贸 / 运价
    // ---- 加密.数字币 ----
    {"BTC", "BTC", "CME 比特币", "CME", "芝商所", "加密", "数字币", "主连", "未复权", kRaw, data::api::sina::Fut::Global, Tz::NewYork, AxisId::FullNy, SessionId::Coin, hm_min(17)},
    {"btcethusd", "ETH", "以太坊美元 (Investing 综合报价)", "Investing", "英为财情", "加密", "数字币", "指数", "-", kRaw, data::api::sina::Fut::Coin, Tz::Beijing, AxisId::FullUtc, SessionId::Coin, hm_min(32)},
};
inline constexpr size_t kForeigns = std::size(kForeignDefs);
// 时段表与轴对得上: 时段有夜盘段 ⇒ 轴有夜盘段 (同一套归日); 非全天轴的窗盖住品种的连续交易段 (钟换算按标准时, 两钟须同夏令规则)
static_assert([] {
  for (const ForeignDef &f : kForeignDefs) {
    const AxisDef &x = axis_def(f.axis);
    const SessionDef &s = session_def(f.session);
    if (session_night(f.session) && !axis_night(f.axis))
      return false;
    if (x.slots == kMaxSlots)
      continue;
    if (tz_def(s.tz).rule != tz_def(x.tz).rule)
      return false;
    int lo = x.seg[0].a, hi = x.seg[0].b;
    for (const AxisSeg &g : x.seg)
      if (g.a != g.b)
        hi = g.b;
    const int d = tz_def(s.tz).shift - tz_def(x.tz).shift; // 时段钟 → 轴钟 [分]
    for (const SessionSeg &g : s.seg)
      if (g.a != g.b && g.kind == SessionKind::Trade && (g.a + d < lo || g.b + d > hi))
        return false;
  }
  return true;
}(),
              "品种表: 时段表的连续交易段须落在所挂轴的窗内, 夜盘段与轴一致");
// 品种 k 是现货市场 (形 = 指数 / ETF / 个股): 日 K 收 = 官方收盘 (收盘竞价终值, 新浪分钟里未必有; 期货的日 K 收是结算价, 不算)
constexpr bool foreign_fin(size_t k) {
  const std::string_view f = kForeignDefs[k].form;
  return f == "指数" || f == "ETF" || f == "个股";
}
std::string foreign_sym(size_t k);       // 新浪码 (族前缀 + 码)
size_t foreign_of(std::string_view sym); // 新浪码 → 品种表下标; 表外 → kForeigns

// ---- 原始根 ----
inline constexpr int kMinutes = 24 * 60;
inline constexpr int kWindow = 5;                           // 近日窗的自然日数
inline constexpr int kCloseMin = rule::aclock::kClose / 60; // A 股收盘: 原始根 [0, kCloseMin) 槽止于 15:00
inline constexpr int kStaleDays = 10;                       // 往前找末价至多几个自然日 (长假)
inline constexpr int kIdleGap = 180;                        // 开市段内两锚点隔得超过此 [分] 也算休市 (假日 / 停牌: 时段表不知)

// 一个墙钟分钟 (北京时间自然日 + 槽): 原始根的时间坐标; 序 = 时间序
struct Wall {
  base::Ymd date = 0;
  int i = 0; // 槽 [0, kMinutes)
  auto operator<=>(const Wall &) const = default;
};
Wall wall_at(std::time_t t); // 本机时刻 t 所在槽
Wall wall_now();             // 此刻所在槽
double wall_live();          // 此刻的墙钟绝对分 (带秒的小数; 线末持平到此刻用)
Wall wall_next(Wall w);
long wall_minutes(Wall a, Wall b); // b − a [分]

struct RawBar {
  float open = 0, high = 0, low = 0, close = 0;
};
// 一品种一自然日 date 的合成分钟 (稠密)
struct Strip {
  base::Ymd date = 0;
  std::bitset<kMinutes> has, exact, idle; // 有值 (原根或插值) / 原根 / 插值处休市 (不在时段表的开市段, 或两锚点隔得超过 kIdleGap: 此时不交易, 灰画)
  std::array<RawBar, kMinutes> bar;
};
// 一自然日 [品种] (不可变; 未变的品种与前后几份共享); nullptr = 该日该品种无值
struct RawDay {
  base::Ymd date = 0;
  std::array<std::shared_ptr<const Strip>, kForeigns> s;
};

// ---- 各级 K ----
enum Lvl : int { kL1m,
                 kL5m,
                 kL15m,
                 kL30m,
                 kL60m,
                 kL1d,
                 kLvls };
inline constexpr int kLevelMin[kLvls] = {1, 5, 15, 30, 60, kMinutes}; // 一根的跨度 [分]
inline constexpr const char *kLevelName[kLvls] = {"1m", "5m", "15m", "30m", "60m", "1d"};
static_assert(kLvls == kRouteCols, "外盘各级 = 状态表的列");
// 品种 k 有级 l (日 K 恒有, 分钟 K 看其接口族)
constexpr bool foreign_has(size_t k, Lvl l) { return l == kL1d || data::api::sina::fut_has(kForeignDefs[k].api, kLevelMin[l]); }
// 一根: t = 结束时刻的墙钟绝对分 (分钟 K = 标号; 日 K = 交易日 + ForeignDef::close 换北京时间)
struct LevelBar {
  uint32_t t = 0;
  float open = 0, high = 0, low = 0, close = 0;
};
// 逐位相同 (判"变了没": NaN / ±0 也分得清)
inline bool bit_eq(const LevelBar &a, const LevelBar &b) {
  using Bits = std::array<uint32_t, sizeof(LevelBar) / sizeof(uint32_t)>;
  return std::bit_cast<Bits>(a) == std::bit_cast<Bits>(b);
}
// 一级的全部根 = 不可变块的链 (块内 t 升序不重, 块间首尾不交, 每块至多 kBlock 根; 只并不删 ⇒ 全史越跑越长):
//   并入只换碰到的块 (多在末块), 其余块与前后几份发布共享 ⇒ 发布一份的开销不随全史变长
struct KLine {
  static constexpr size_t kBlock = 1024;
  using Block = std::vector<LevelBar>;
  std::vector<std::shared_ptr<const Block>> blocks;
  static KLine of(std::span<const LevelBar> bs); // t 升序不重的一段根 → 切块
  bool empty() const { return blocks.empty(); }
  uint32_t first() const { return blocks.front()->front().t; } // 首根的 t (须非空)
  uint32_t last() const { return blocks.back()->back().t; }    // 末根的 t (须非空)
  const LevelBar *find(uint32_t t) const;                      // t 的根; 无 → nullptr
  // t ∈ [lo, hi] 的根依次 f(根) (根的地址随所在块活)
  template <class F>
  void each(uint32_t lo, uint32_t hi, F &&f) const {
    for (auto b = std::ranges::lower_bound(blocks, lo, {}, [](const std::shared_ptr<const Block> &x) { return x->back().t; }); b != blocks.end() && (*b)->front().t <= hi; ++b)
      for (auto it = std::ranges::lower_bound(**b, lo, {}, &LevelBar::t); it != (*b)->end() && it->t <= hi; ++it)
        f(*it);
  }
};
// 品种 k 的原值 → 显示口径 (ForeignDef::conv; 原值须 > 0, 收益率 > −100): 一个值 / 一根 (减函数的换算交换高低)
double foreign_conv(size_t k, double v);
LevelBar foreign_conv(size_t k, const LevelBar &b);
// got (t 升序; 同 t 后者盖前者) 并入 (同 t 新的盖旧的; 碰到的块换成新块, 超 kBlock 的切开); 返回变了的根 (got 序; 空 = 没变)
std::vector<LevelBar> kline_merge(KLine &into, std::span<const LevelBar> got);

// 外盘的原始根 (ForeignRoute 每次有变即发, 随外盘一路的当日 = 当日专属件 Today::extra.foreign; ⇄ AccountView; 不可变, 只拷指针; 各级 K / 各日各品种的合成分钟未变的与上一份共享)
struct ForeignView {
  std::array<std::array<std::shared_ptr<const KLine>, kLvls>, kForeigns> k; // [品种][级] (nullptr = 无)
  std::array<LevelBar, kForeigns> tick{};                                   // [品种] 快照的暂根 (此刻所在分钟; t 0 = 无): 合成时盖同刻的 1 分钟根
  std::vector<RawDay> days;                                                 // 近日窗的合成分钟 (日升序, kWindow 个自然日, 末日 = 今天)
  uint64_t past = 0;                                                        // 今天之前的值变的次数 (价格库的全史随它)
  uint64_t old = 0;                                                         // 近日窗之前的值变的次数 (价格库的跨趟缓存随它清)
  std::array<float, kForeigns> ref{};                                       // [品种] 末快照的昨收 (0 = 未到): 当日的前收无值时的退路
  const RawDay *day(base::Ymd d) const;                                     // 不在窗内 → nullptr
  const Strip *strip(size_t k, base::Ymd d) const;
  const std::shared_ptr<const Strip> &now(size_t k) const { return days.back().s[k]; } // 品种 k 今天的合成分钟 (Source::now.foreign)
};
// 品种 k 自然日 d 的合成分钟 (见文件头; 无值 = nullptr)
std::shared_ptr<const Strip> foreign_compose(const ForeignView &v, size_t k, base::Ymd d);

// ---- 输入 (价格库请求的外盘类; ⇄ AccountIn) ----
// 原始根 = 外盘一路的末份 (恒非空) + 各品种窗已过完的末个交易日 done; 价格库只认今天之前的根 (今天的随当日) ⇒
//   往日根变的次数 past / 今天 / done 都相同即同一输入 (done 一日各轴换一次: 那时全史收进刚过完的日; 换日: 24h 收盘序列收进昨天)
struct ForeignIn {
  std::shared_ptr<const ForeignView> raw;
  std::array<base::Ymd, kForeigns> done{};
  bool operator==(const ForeignIn &o) const { return raw->past == o.raw->past && raw->days.back().date == o.raw->days.back().date && done == o.done; }
};
// 品种 k 窗在墙钟 now (绝对分) 及之前过完的末个交易日 (本轴的交易日 axis_trades; 假日也算一日, 其窗内无根)
base::Ymd foreign_done(size_t k, double now);
// 原始根 raw (外盘一路的末份) 在此刻的输入 (MarketHub 每帧; ⇄ AccountFeed::in)
ForeignIn foreign_in(std::shared_ptr<const ForeignView> raw);

// ---- 一日: 本轴的日 (历史 / 当日同一核; ⇄ day_of; 见文件头) ----
// 自然日 → 原始根 (nullptr = 无)
using RawOf = std::function<const RawDay *(base::Ymd)>;
// 品种 k 本轴交易日 D 的日 → out (挂本轴; candle.date 0 = 窗内无根); 槽止于标号不晚于 to (墙钟绝对分; 历史 = 不限); ref = 前收 (0 = 未知)
void foreign_day(size_t k, base::Ymd D, const RawOf &raw, double to, float ref, Day &out);

// ---- 24h 收盘序列 (类专属件, PriceView::extra.foreign; ⇄ Equity) + 24h 显示 (NAV 主图 / 日内栏 / 走势列同一开关, 线一个形 Line24): 数据仍在 A 股钟上, ImPlot 横轴按墙钟变换 ----
// 墙钟的绝对分 (自 1970-01-01 00:00 本地): d 日 m 分
inline double wall_abs(base::Ymd d, double m) { return static_cast<double>(base::to_days(d).time_since_epoch().count()) * kMinutes + m; }
// 一品种的 24h 收盘序列 (价格库随全史一并出, 只含今天之前的自然日; 今天的取当日的合成分钟 ForeignView::now): 各有根槽的 (墙钟绝对分 = bar 结束时刻, 收), 升序
struct ForeignClock {
  std::vector<uint32_t> t;
  std::vector<float> c;
  std::vector<uint8_t> idle; // [点] 该点前一段跨休市 (Strip::idle)
  bool operator==(const ForeignClock &) const = default;
};
// 各品种的 24h 收盘序列 (不可变; 同值的品种与上一份共享)
struct ForeignClocks {
  std::array<std::shared_ptr<const ForeignClock>, kForeigns> s; // [品种] (nullptr = 无)
};
// A 股钟 x (日轴第 k 日 · kSlots + 槽) ⇄ 墙钟绝对分 (分段线性, 两向严格升序): 日 k 占 x ∈ [k · kSlots − 0.5, (k + 1) · kSlots − 0.5):
//   [−0.5, 0] = 前一交易日 15:00 (+ 半分) → 本日 09:31 (隔夜 / 周末 / 长假), 槽 s = 其标号时刻 (午休 11:30 → 13:01 线性);
//   日轴之后再接下一交易日的 [−0.5, 0] 段 (收盘后的外盘落在这里); 首日之前 = 前一交易日 15:00; 两端之外按 1 格 = 1 分外推
//   日轴 days (升序, 非空) 的前一 / 下一交易日取交易日历 cal (日历首日之前 = 前一自然日)
struct Clock24 {
  std::vector<double> x, w; // A 股钟 ↔ 墙钟 的结点
  std::vector<double> u, e; // 显示轴 ↔ 墙钟 的结点: 日轴各日一个 24h 天 (前一交易日 15:00, 当日 15:00] 等宽 kSlots, 天内按墙钟线性
  // 显示轴折叠 (各日只铺该套各时段 (Session.hpp) 之并: 含竞价 / 盘前盘后, 休不算, 隔不过 30 分的连成一片; 其余时刻压成 0 宽):
  //   无 (24h) / A 股 / 内商 (夜盘至 02:30 那组) / 亚股 (港 / 台 / 韩 / 澳 / 印 / 尼) / 欧股 (德法 / 伦) / 美股 (美 / 巴)
  enum class Fold : uint8_t { None,
                              A,
                              Inner,
                              Asia,
                              Eu,
                              Us };
  // days 升序 (A 股折叠 = 交易日, 其余 = 自然日; 首日之前 / 末日之后取自然日的前后一日)
  Clock24(std::span<const base::Ymd> days, Fold fold = Fold::None);
  double wall(double v) const;   // x → 墙钟
  double axis(double v) const;   // 墙钟 → x
  double disp(double v) const;   // 墙钟 → 显示轴
  double undisp(double v) const; // 显示轴 → 墙钟
  // ImPlot SetupAxisScale: 数据 x (A 股钟) ↔ 显示轴
  static double fwd(double v, void *p) { return static_cast<const Clock24 *>(p)->disp(static_cast<const Clock24 *>(p)->wall(v)); }
  static double inv(double v, void *p) { return static_cast<const Clock24 *>(p)->axis(static_cast<const Clock24 *>(p)->undisp(v)); }
};
inline constexpr int kLerpStep = 15;   // 24h 收盘序列里插值段的点距 [分] (< kHoldGap: 点间不补持平, 连成斜线)
inline constexpr double kHoldGap = 30; // 相邻两点墙钟隔得超过此 [分] (休市 / 隔夜 / 午休): 前一点持平到后一点前一分
// 24h 轴上的一条线 (叠加图 / NAV 主图 / 走势格同一形; 点仍记 A 股钟, 横轴由 Clock24 变换): 两个来处 —
//   hold24 = A 股钟上的点列补休市持平 (A 股各类 / 无行情键的线) ⇄ raw24 = 外盘原始根 (墙钟上本有的点, 再补持平); 灰段只经 gray24 出
//   点 j: x (A 股钟, 升序) / y; gray[j] = 其前一段该标的不交易 (0 = 交易, 否则灰画: kGrayIdle / kGrayHold); src[j] = 输入点下标 (补的持平点 = 其前一点)
inline constexpr uint8_t kGrayIdle = 1; // 合成分钟的插值跨休市 (连着的同在一条直线上)
inline constexpr uint8_t kGrayHold = 2; // 补的休市持平 (各自一段)
struct Line24 {
  std::vector<double> x, y;
  std::vector<uint8_t> gray;
  std::vector<size_t> src;
  size_t size() const { return x.size(); }
};
// 点列 (x 升序; g = 各点自带的灰, 可空; at = 各点在源里的序, 可空 = 逐点相连) → 24h: 源里相邻的两点墙钟隔得超过 kHoldGap
//   (y 的 NaN 断点不补) → 前一点持平到后一点前一分 (kGrayHold); 抽稀过的点列只在源里相邻处补 (列宽本就跨小时 / 日)
//   now (墙钟绝对分, 非 NaN) 晚于末点 → 末点再持平到此刻 (kGrayHold: 该标的此刻未交易, 灰线随此刻伸长)
Line24 hold24(const Clock24 &ck, std::span<const double> x, std::span<const double> y, std::span<const uint8_t> g = {}, std::span<const size_t> at = {}, double now = kNaN);
// 外盘源 src (Source::past.foreign 历史 + Source::now.foreign 今天; 均可空) 墙钟 w0 起的原始根: 首点 = w0 处 (其前末点的价, 至多往前 kStaleDays 日; 无则自首个晚于 w0 的点起),
//   y = 价, 插值跨休市 = kGrayIdle; 再补持平 (同 hold24). 无点 → 空
Line24 raw24(const Clock24 &ck, const Source &src, double w0, double now = kNaN);
// 两者出的点列 x 恒不降 (断开处 = 前一点的 x, y = NaN): 横向二分 / 选线 (near_path) 照用
// 点列 (x 升序) 的灰段里 x 落在 [x0, x1] 的 → (gx, gy) 追加: 连着的 kGrayIdle 并成一段只留两端, kGrayHold 各自一段; 段间断开
void gray24(std::span<const double> x, std::span<const double> y, std::span<const uint8_t> gray, double x0, double x1, std::vector<double> &gx, std::vector<double> &gy);
// 点列的交易段 → (cx, cy) (gray[j] = 0 的段 (j − 1, j), 不连的段间断开; gray 空 = 全收): 灰段只由 gray24 淡画, 彩线不压在其下
void live24(std::span<const double> x, std::span<const double> y, std::span<const uint8_t> gray, std::vector<double> &cx, std::vector<double> &cy);

// ---- 全史 (价格库 worker; ⇄ account_history) ----
// 全史的盘上件 (价格库持有; 段与个股 / 篮子两类同一套 market/quote/core/Segment.hpp): output/run/market/foreign/ = head.bin + 段 (b<首日>.bin 封好的块 / d<日>.bin 单日段)
//   段日 = 北京自然日, 自 origin (首根 K 所在日的前一日) 起逐日接连; 段的行 = 品种 (键 = 品种表下标), 一格 = 本轴交易日 D 的日根 + 分钟根 (挂本轴, 槽数随品种);
//   段尾附件 = 各品种各该自然日的 24h 收盘序列. 只存不再变的日 (窗全早于近日窗: D + 2 < 近日窗首日), 其后的日每趟现合;
//   接续: 新过完的日逐日接一段单日段, 满 kMaxDays 日封块 (块界起且够一块的直写成块)
//   头 (lib/base/file/Snap.hpp 文件档: 原子 + 尾标) = 品种表指纹 + origin + 日数 + 封块数 + 所据的近日窗首日 fixed + 各品种 fixed 之前原始根 (各级 K) 的指纹
//     + 各品种末日收 (续合的前收); 写序 = 段先于头 (头外的段开即删), 一趟内每落一块即落头 (中断不丢已合成的)
//   核对 (首趟 / 原始根近日窗之前的值变过 = ForeignView::old 变了): 品种表 / origin / 各品种指纹 (此刻原始根在头所记 fixed 之前的) 有一处对不上,
//     或头所述的段有缺 → 清空从头
class ForeignStore {
public:
  struct Impl;
  ForeignStore();
  ~ForeignStore();
  ForeignStore(const ForeignStore &) = delete;
  ForeignStore &operator=(const ForeignStore &) = delete;
  Impl &impl() { return *p_; }

private:
  std::unique_ptr<Impl> p_;
};
// 合成分钟 (in.raw: 近日窗现成, 更早现合) → 外盘全史 (各品种自首根 K 起至 in.done 逐交易日合本轴的日; 无根的日不收;
//   恒带分钟, 复权 1, 覆盖到 in.done; 键 = 品种表下标, 无根的品种无全史) + 24h 收盘序列 (至今天之前; 原根全收, 插值的每 kLerpStep 分一点);
//   不再变的日读盘上件 store (分钟根 = 段映射的视图), 新过完的接上落盘, 其余现合; 逐品种与上一份 was 同值即沿用其指针 (全史 / 24h 收盘序列各自)
Derived<ForeignIn, ForeignClocks> foreign_history(const ForeignIn &in, const Derived<ForeignIn, ForeignClocks> &was, ForeignStore &store, base::Progress &pg); // pg = 价格库的进度面 (逐日推进)

// ---- 当日 (外盘一路的发布线程; ⇄ account_today) ----
// 品种 k 的当日: 末日 done (本轴已过完的末个交易日) 之后那个交易日, 已开窗才有, 合到此刻 to (墙钟绝对分) → out (prev = done; 未开窗 / 窗内无根 = candle.date 0);
//   前收 = close (全史的末日收), 无 (0) = 窗前近日窗里的末价, 再没有 = 末快照的昨收 (ForeignView::ref)
void foreign_today(size_t k, base::Ymd done, float close, const ForeignView &v, double to, Day &out);

// 当日合成的交接 (外盘一侧; ⇄ 篮子 BasketHandoff, Fold.hpp): 各品种全史覆盖到的末日 (当日 = 其后那个交易日) + 末日收 (当日的前收)
//   PriceLib 定下即交 ForeignRoute::bind, foreign_today 接着合
struct ForeignHandoff {
  std::array<base::Ymd, kForeigns> done{}; // [品种] = ForeignIn::done
  std::array<float, kForeigns> close{};    // [品种] 0 = 无全史
  bool operator==(const ForeignHandoff &) const = default;
};

} // namespace market::quote
