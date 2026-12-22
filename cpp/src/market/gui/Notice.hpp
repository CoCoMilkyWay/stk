// 公告的界面件 (资产页公告页 / 个股行情面板五档下的小栏同一套; 数据 = data/asset/Notice.hpp 月件):
//   类色 notice_col · 上一项的悬停卡 + 双击开附件 notice_hover · 选中标的的公告 Notices (键 = 轴码 + asset::Info 构建代: 每轮同步后月件可能重建)
//   小栏 notice_strip = 占满当前区域余下的高: 新 → 旧, 一行 "月-日 · 类色点 · 标题" (超宽截掉), 风险类标红, 不列程序类
//   图上标记 (个股日内 / K 线, chart/Stock.cpp) 只标 kNoticeMarks 的类
#pragma once

#include "data/asset/Notice.hpp"
#include "lib/base/thread/Stage.hpp"

#include "imgui.h"

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace market::gui {

struct NoticeKey {
  std::string code; // 轴码
  uint64_t seq = 0; // asset::Info::events.seq
  bool operator==(const NoticeKey &) const = default;
};
struct Notices : base::Stage<NoticeKey, std::vector<data::asset::Notice>> {}; // 发布时刻降序
// 键变才重读月件
void notices_of(Notices &n, std::string_view code, uint64_t seq);

constexpr unsigned notice_bit(data::asset::NoticeCat c) { return 1u << static_cast<unsigned>(c); }
inline constexpr unsigned kNoticeMarks = notice_bit(data::asset::NoticeCat::Risk) | notice_bit(data::asset::NoticeCat::Watch) |
                                         notice_bit(data::asset::NoticeCat::Perf) | notice_bit(data::asset::NoticeCat::Div); // 图上标记的类

const ImVec4 &notice_col(data::asset::NoticeCat c);
// 上一项悬停 → 卡 (全标题 / 发布 / 类 / 附件); 其间双击 → 浏览器开附件
void notice_hover(const data::asset::Notice &n);
// 当前区域余下的高不足几行 / 无公告 → 不画
void notice_strip(const std::vector<data::asset::Notice> &all);

} // namespace market::gui
