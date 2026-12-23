// 公告的界面件 (资产页公告页 / 个股行情面板五档下的小栏同一套; 数据 = data/engine/asset/Notice.hpp 月件):
//   类色 notice_col · 上一项的悬停卡 + 双击开附件 notice_hover · 选中标的的公告 Notices (键 = 轴码 + asset::Info 构建代: 每轮同步后月件可能重建)
//   小栏 notice_strip = 占满当前区域余下的高: 首行类按钮 (一类一字, 开着的类 = 小栏列出 ∧ 个股日内 / K 线上标记 (chart/Stock.cpp), 默认 kNoticeMarks),
//     其下新 → 旧, 一行 "月-日 · 类色点 · 标题" (超宽截掉), 风险类标红; 点中的一条 (NoticeSel) 小栏行与图上标记同亮
#pragma once

#include "data/engine/asset/Notice.hpp"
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
inline constexpr unsigned kNoticeMarks = notice_bit(data::asset::NoticeCat::Risk) | notice_bit(data::asset::NoticeCat::Watch); // 小栏 / 图上标记默认开的类

// 行情面板的公告态: 开着的类 (小栏类按钮改它) + 点中的一条 (小栏行 / 图上标记单击; 按 发布日 + 标题 认, 重读月件不丢)
struct NoticeSel {
  unsigned cats = kNoticeMarks;
  base::Ymd d = 0;
  std::string title;
  bool reveal = false;  // 小栏下一帧把点中的一行滚到可见 (图上标记点中时置, 小栏滚完即清)
  bool claimed = false; // 本帧的单击点中了一条 (面板帧首清; 帧末有单击而没点中 = 点在别处 → 取消点中)
  bool picked(const data::asset::Notice &n) const { return n.d == d && n.title == title; }
  void pick(const data::asset::Notice &n, bool scroll = false) { d = n.d, title = n.title, reveal = scroll, claimed = true; }
  void clear() { d = 0, title.clear(), reveal = false; }
};

const ImVec4 &notice_col(data::asset::NoticeCat c);
// 上一项悬停 → 卡 (全标题 / 发布 / 类 / 附件); 其间双击 → 浏览器开附件
void notice_hover(const data::asset::Notice &n);
// 只列 sel.cats 的类; 单击一行 = 点中 (标亮), 双击 = 开附件; 当前区域余下的高不足几行 / 无公告 → 不画
void notice_strip(const std::vector<data::asset::Notice> &all, NoticeSel &sel);

} // namespace market::gui
