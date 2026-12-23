// Notice — 个股公告: 巨潮 announcement 表 (data/engine/fund/Spec.hpp) 的按股索引 + 标题分类
//   分类: 投资者关系栏恒归调研; 其余按标题关键词规则表 (Notice.cpp kRules, 匹配 lib/base/text/Keys.hpp) 先命中先得, 都不中 = 其他 (巨潮类型码偶有错标, 不用)
//   挂股: secCode 里首个 A 股 6 位码 → 轴码 (lib/rule/Sec.hpp); 无 A 股码的行 (只挂债券 / B 股) 不收
//   索引: output/run/data/notice/YYYY-MM.bin, 一月一件 = 该月 announcement 分片按轴码分组 (组内发布时刻降序);
//         件头记源分片 (字节数 / mtime) 与规则指纹 —— 对不上即该月重建, 规则一改全部重建
//   构建方 = asset::Info::build (每轮同步之后): refresh_notices 对齐各月, 顺带交出全市场风险类 (图2 事件 Alert); 读方 = GUI (market/gui/widget/Notice.hpp: 资产页公告页 / 行情面板公告小栏) load_notices
//     ⇄ 公告风控 (beta/engine/risk/Event.hpp) 整月读 month_notices
#pragma once

#include "lib/base/container/Csr.hpp"
#include "lib/base/time/Date.hpp"

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace data::fund {
class Catalog;
}
namespace data::asset {

// 类表 X(枚举, 名, 字, 说明); 枚举序 = 显示序 = 要紧程度 (图上标记同簇取最前者的字)
#define NOTICE_CATS(X)                                                                           \
  X(Risk, "风险", "险", "风险警示 / 退市 / 立案 / 处罚 / 破产重整 / 冻结 / 失信 / 非标审计意见") \
  X(Watch, "监管", "监", "问询 / 关注 / 监管 / 警示函, 监管措施, 诉讼仲裁")                      \
  X(Perf, "业绩", "绩", "定期报告 / 业绩预告快报 / 经营数据")                                    \
  X(Div, "分红", "分", "利润分配 / 权益分派 / 送转")                                             \
  X(Equity, "股本", "股", "增减持 / 回购 / 解禁 / 质押 / 激励 / 增发 / 可转债 / 权益变动")       \
  X(Deal, "重组", "组", "重组 / 收购出售 / 投资 / 合同 / 交易")                                  \
  X(Gov, "治理", "治", "股东会 / 董监高变动 / 变更")                                             \
  X(Rel, "调研", "调", "投资者关系活动 / 调研接待")                                              \
  X(Other, "其他", "他", "债券 / 异动 / 未命中规则")                                             \
  X(Routine, "程序", "程", "决议 / 意见书 / 中介报告 / 制度 / 授信担保理财等例行事项")

enum class NoticeCat : std::uint8_t {
#define X(e, name, glyph, desc) e,
  NOTICE_CATS(X)
#undef X
};
struct NoticeCatDef {
  const char *name;
  const char *glyph; // 单个汉字 (UTF-8)
  const char *desc;
};
inline constexpr NoticeCatDef kNoticeCatDefs[] = {
#define X(e, name, glyph, desc) {name, glyph, desc},
    NOTICE_CATS(X)
#undef X
};
inline constexpr std::size_t kNoticeCats = std::size(kNoticeCatDefs);
constexpr const NoticeCatDef &notice_def(NoticeCat c) { return kNoticeCatDefs[static_cast<std::size_t>(c)]; }

// 标题 (+ 类型码, 判栏) → 类
NoticeCat notice_cat(std::string_view title, std::string_view type);

struct Notice {
  base::Ymd d = 0;      // 发布日 (北京时间)
  int minute = 0;       // 发布时刻 hh·60 + mm (历史多为 0 点)
  std::uint32_t kb = 0; // 附件大小 [KB]
  NoticeCat cat{};
  std::string title;
  std::string url; // 附件完整地址
};

// 反应日 (公告风控的基准行 ⇄ 价图的公告标记同一份): 交易日轴 days (升序) 上首个能对公告作出反应的交易日的下标 (没有 = days.size()):
//   发布时刻 ≥ kAfterClose (收盘后) → 发布日之后的首个; 否则 (盘前 / 盘中 / 只有日期的 0 点: 巨潮把当晚披露的记在次一交易日的 0 点) → 不早于发布日的首个
inline constexpr int kAfterClose = 15 * 60;
inline std::size_t react_at(std::span<const base::Ymd> days, base::Ymd d, int minute) { return minute >= kAfterClose ? base::upper(days, d) : base::lower(days, d); }

// 一只 (轴码 "688511.SH") 的全部公告, 发布时刻降序; 读不回的月件跳过 (下轮同步重建)
std::vector<Notice> load_notices(std::string_view code);

// 风险类公告 (asset::Info 事件 Alert 的源)
struct RiskNotice {
  std::string code; // 轴码
  base::Ymd d = 0;
  std::string title;
};

// 盘上索引对齐 cat 里 announcement 的各月分片 (缺 / 过期的月并行重建, 无源分片的月件删掉); 返回全市场风险类公告
std::vector<RiskNotice> refresh_notices(const data::fund::Catalog &cat);

// 全市场整月读 (公告风控 beta/engine/risk/Event.hpp): 盘上各月件的月 (升序) / 指纹 (各月件头: 规则 + 源分片; 件变即变) / 一月的全部公告 (读不回 = 空)
struct MonthNotices {
  std::vector<std::string> codes; // [组] 轴码 (升序)
  base::Csr<Notice> of;           // [组] → 公告 (发布时刻降序)
};
std::vector<base::Ymd> notice_months();
std::uint64_t notices_fp();
MonthNotices month_notices(base::Ymd month);

} // namespace data::asset
