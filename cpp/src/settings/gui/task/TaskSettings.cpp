// Settings 页: settings.json (shared/app/Config.hpp) 的编辑面
//   版式: 四节 (数据 / L2 归档 / 交易成本 / 只读), 节内一行一项: 左列项名 (悬浮看说明), 右列控件; 尺寸按字宽 (em)
//   生效: 改完 (失焦) 即记脏, 静置 200ms 落盘, 落了盘即进程内重启 (Config::auto_sync); 任务行 syncing = 待落盘
#include "settings/gui/task/TaskSettings.hpp"
#include "data/engine/api/Bigquant.hpp"
#include "data/engine/api/Cninfo.hpp"
#include "data/engine/api/Kdl.hpp"
#include "data/engine/api/Tushare.hpp"
#include "data/engine/fund/Spec.hpp"
#include "imgui.h"
#include "lib/base/text/Format.hpp"
#include "lib/disk/Disk.hpp"
#include "market/engine/quote/route/IpPool.hpp"
#include "shared/app/SharedData.hpp"
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/task/Task.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <cstdio>
#include <initializer_list>
#include <string>
#include <unordered_map>
#include <vector>

namespace settings::gui {
namespace {

constexpr float kLabelW = 6.0f, kTextW = 28.0f, kNumW = 6.0f, kDateW = 7.0f; // 字宽: 左列 / 文本框 / 数框 / 日期框

using kit::em;

// 行首项名 (悬浮看 hint); 光标移到右列
void row(const char *name, const char *hint) {
  ImGui::AlignTextToFramePadding();
  ImGui::TextUnformatted(name);
  if (ImGui::IsItemHovered())
    kit::tip("%s", hint);
  ImGui::SameLine(em(kLabelW));
}

// 只读值 (次要色)
void value(const std::string &s) { ImGui::TextColored(kit::theme::kSub, "%s", s.c_str()); }

// 文本项: 编辑中只改草稿, 失焦才交给 v (后台服务读着 cfg, 不让半截串进去); 返回 = 交了改动
bool text_field(const char *id, std::string &v, float w) {
  static std::unordered_map<ImGuiID, std::string> drafts;
  std::string &d = drafts.try_emplace(ImGui::GetID(id), v).first->second;
  ImGui::SetNextItemWidth(em(w));
  kit::input_text(id, d);
  if (ImGui::IsItemDeactivatedAfterEdit() && d != v) {
    v = d;
    return true;
  }
  if (!ImGui::IsItemActive())
    d = v;
  return false;
}

// 日期项: YYYY-MM-DD 框 (失焦校验, 不合法回原值) + 日历 (周一起, « ‹ 翻年 / 翻月 › »); 返回 = 改了
bool date_field(const char *id, base::Ymd &d) {
  ImGui::PushID(id);
  bool changed = false;
  std::string s = base::dash(d);
  if (text_field("##ymd", s, kDateW))
    if (const base::Ymd v = base::parse_ymd(s))
      d = v, changed = true;
  ImGui::SameLine();
  static base::Ym shown = 0;           // 日历翻到的月
  if (ImGui::Button("\xef\x81\xb3")) { // Nerd Font 日历
    shown = base::ym_of(d);
    ImGui::OpenPopup("cal");
  }
  if (ImGui::BeginPopup("cal")) {
    const auto nav = [](const char *label, int months) {
      if (ImGui::SmallButton(label)) {
        const int k = shown / 100 * 12 + shown % 100 - 1 + months;
        shown = k / 12 * 100 + k % 12 + 1;
      }
    };
    nav("«", -12);
    ImGui::SameLine();
    nav("‹", -1);
    ImGui::SameLine();
    ImGui::TextUnformatted(base::dash_ym(shown).c_str());
    ImGui::SameLine();
    nav("›", 1);
    ImGui::SameLine();
    nav("»", 12);
    if (ImGui::BeginTable("grid", 7, ImGuiTableFlags_SizingFixedSame)) {
      for (const char *w : {"一", "二", "三", "四", "五", "六", "日"}) {
        ImGui::TableNextColumn();
        ImGui::TextDisabled("%s", w);
      }
      const base::Ymd first = base::first_day(shown);
      for (int k = base::weekday_of(first); k > 0; --k)
        ImGui::TableNextColumn();
      for (base::Ymd x = first; x <= base::last_day(shown); ++x) {
        ImGui::TableNextColumn();
        char day[4];
        std::snprintf(day, sizeof(day), "%2d", x % 100);
        if (ImGui::Selectable(day, x == d) && x != d)
          d = x, changed = true;
      }
      ImGui::EndTable();
    }
    ImGui::EndPopup();
  }
  ImGui::PopID();
  return changed;
}

// 费率行: 项名 | 数框 (比率按万输入, 夹进值域) | 口径; 返回 = 改完 (失焦)
bool rate_row(const char *name, const char *hint, const char *id, double &ratio, rule::RateRange r, const char *side) {
  row(name, hint);
  double wan = ratio * 1e4;
  ImGui::SetNextItemWidth(em(kNumW));
  if (ImGui::InputDouble(id, &wan, 0.0, 0.0, "%.2f"))
    ratio = r.clamp(wan / 1e4);
  const bool done = ImGui::IsItemDeactivatedAfterEdit();
  ImGui::SameLine();
  ImGui::TextDisabled("%s", side);
  return done;
}

// 数据源表: 一源一行 (源 | 端点 | 凭据名 | 凭据值), 端点 / 凭据名悬浮看说明
struct Cred {
  const char *name, *value, *hint;
};
struct Source {
  const char *name;
  std::string endpoint, hint;
  std::vector<Cred> creds;
};

// 快代理的余量 (提取开关后): 进页查一次 + 刷新 (查余量不耗 IP); 口径随订单 (今日还能提 / 整张订单还剩)
void kdl_left() {
  market::quote::IpPool &pool = market::quote::ip_pool();
  static bool asked = false;
  if (!asked)
    asked = true, pool.query();
  const market::quote::IpStatus s = pool.status();
  if (s.left < 0)
    ImGui::TextDisabled("%s", s.asking ? "查询中…" : base::kNa);
  else
    value(std::string(s.daily ? "今日余 " : "订单余 ") + std::to_string(s.left) + " 个 IP");
  if (ImGui::IsItemHovered())
    kit::tip("%s", s.why.empty() ? "快代理 getipbalance (不耗 IP); 今日已提 / 判坏见行情状态行" : s.why.c_str());
  ImGui::SameLine();
  ImGui::BeginDisabled(s.asking);
  if (ImGui::SmallButton("刷新##kdl_left"))
    pool.query();
  ImGui::EndDisabled();
}
const std::vector<Source> &srcs() {
  static const std::vector<Source> s = {
      {"BigQuant",
       "grpc+tcp://" + std::string(data::api::bigquant::kHost) + ":" + std::to_string(data::api::bigquant::kPort),
       "Arrow Flight: 明文 gRPC + Arrow IPC RecordBatch, 零拷贝\n• gRPC metadata 上限 " + std::to_string(data::api::bigquant::kGrpcMaxMetadataSize >> 20) + " MB (SDK 默认 8 KB 会被 JWT 撑爆)",
       {{"AK", data::api::bigquant::kAk, "Flight Basic Token 用户名"},
        {"SK", data::api::bigquant::kSk, "Flight Basic Token 密码 (永不回传)"}}},
      {"Tushare",
       "http://" + std::string(data::api::tushare::kHost) + ":" + std::to_string(data::api::tushare::kPort),
       "明文 JSON POST: 事件表 + 题材概念快照\n• 走 80, 省掉 SSL 依赖",
       {{"Token", data::api::tushare::kToken, "pro token (*_vip 接口需 5000+ 积分)"}}},
      {"巨潮资讯",
       "http://" + std::string(data::api::cninfo::kHost) + ":" + std::to_string(data::api::cninfo::kPort),
       "表单 POST hisAnnouncement: 公告全文 + 投资者关系, 逐日全市场\n• 无凭据; 单连接, 相邻请求至少隔 " + std::to_string(data::api::cninfo::kGapMs) +
           " ms (实测单 IP ~13 req/s 即 403, 不到 1 分钟解封)",
       {}},
      {"快代理",
       "https://" + std::string(data::api::kdl::kHost),
       "私密代理 API: 新浪盘口快照的代理 IP 池由此提取\n• 运行态 output/data/quote/ip_pool.json",
       {{"SecretId", data::api::kdl::kSecretId, "订单 API 密钥 (提 IP)"},
        {"SecretKey", data::api::kdl::kSecretKey, "订单开着密钥明文验证: 即签名 (永不回传)"},
        {"User", data::api::kdl::kUser, "代理鉴权用户名 (经代理的请求带 Proxy-Authorization)"},
        {"Pass", data::api::kdl::kPass, "代理鉴权密码"}}},
  };
  return s;
}
void srcs_table() {
  if (!ImGui::BeginTable("##sources", 4, kit::kSheetFlags | ImGuiTableFlags_NoHostExtendX))
    return;
  const ImGuiStyle &st = ImGui::GetStyle();
  ImGui::TableSetupColumn("数据源", ImGuiTableColumnFlags_WidthFixed, em(kLabelW) - st.WindowPadding.x - 2.0f * st.CellPadding.x); // 次列对齐表单右列
  ImGui::TableSetupColumn("端点");
  ImGui::TableSetupColumn("凭据");
  ImGui::TableSetupColumn("");
  kit::head_row();
  for (const Source &s : srcs()) {
    ImGui::TableNextRow();
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(s.name);
    ImGui::TableNextColumn();
    value(s.endpoint);
    if (ImGui::IsItemHovered())
      kit::tip("%s", s.hint.c_str());
    ImGui::TableNextColumn();
    for (const Cred &c : s.creds) {
      ImGui::TextUnformatted(c.name);
      if (ImGui::IsItemHovered())
        kit::tip("%s", c.hint);
    }
    ImGui::TableNextColumn();
    for (const Cred &c : s.creds)
      value(c.value);
  }
  ImGui::EndTable();
}

void draw(state::Config &c) {
  static const std::string repo = disk::root().string();
  bool changed = false;

  ImGui::TextDisabled("%s  ·  改完 (失焦) 即落盘, 随即进程内重启生效", c.filepath.c_str());

  kit::section("数据", "回测日历与联网同步");
  row("回测起点", "回测日历的首日 (L2 编码 / Lob 库从它起)\n"
                  "• 末日由数据定: 编码到末个 L2 日, Lob 库到首个待编码日之前, all 库到分钟线与基本面都齐的末日");
  changed |= date_field("##start", c.start_date);
  row("联网同步", "启动 / 更新时联网拉哪几道\n"
                  "• 关 = 不拉这一道, 本地 parquet 照常消费\n"
                  "• 全关 = 只本地构建 asset::Info (零网络), 核对不可用");
  for (std::size_t l = 0; l < data::fund::kLanes; ++l) {
    const data::fund::LaneDef &d = data::fund::kLaneDefs[l];
    if (l)
      ImGui::SameLine(0.0f, em(1.5f));
    changed |= ImGui::Checkbox(d.name, &c.sync[l]);
    if (ImGui::IsItemHovered())
      kit::tip("%s", d.desc);
  }
  row("提取代理", "盘口快照 (A 股 / 外盘 / 实盘取价) 直连被新浪封时, 向快代理提 IP 出网\n"
                  "• 开 = 直连判坏即提 IP (耗余量)\n"
                  "• 关 = 不碰快代理 API, 只直连 (判坏后隔 10s 再试); 盘上未到期的 IP 照用");
  changed |= ImGui::Checkbox("##proxy", &c.proxy);
  ImGui::SameLine(0.0f, em(1.5f));
  kdl_left();

  kit::section("L2 归档", "仓库外的原始逐笔, encode 的输入");
  row("目录", "归档根: <目录>/YYYY/YYYYMM/YYYYMMDD.rar");
  changed |= text_field("##archive_dir", c.archive_dir, kTextW);
  row("快照", "包内 3 秒快照 (tick) 的文件名");
  changed |= text_field("##csv_market_data", c.csv_market_data, kTextW);
  row("逐笔成交", "包内逐笔成交 (trade) 的文件名");
  changed |= text_field("##csv_market_trade", c.csv_market_trade, kTextW);
  row("逐笔委托", "包内逐笔委托 (order) 的文件名");
  changed |= text_field("##csv_market_order", c.csv_market_order, kTextW);

  kit::section("交易成本", "单位 万 (万 1 = 0.01%); 标签是毛收益, 消费端事后扣");
  changed |= rate_row("佣金", "买卖各扣一次", "##commission", c.fee.commission, rule::kFeeRange, "双边");
  changed |= rate_row("印花税", "只扣卖出 (现行万 5); 不分日期, 统一按现行标准", "##stamp", c.fee.stamp, rule::kFeeRange, "卖出");
  changed |= rate_row("过户费", "买卖各扣一次 (现行万 0.1)", "##transfer", c.fee.transfer, rule::kFeeRange, "双边");
  changed |= rate_row("冲击封顶",
                      "成本模型的买 / 卖冲击进账时逐格按此封顶\n"
                      "• 深度吃穿 / 涨跌停附近的格可达百分之几, 原值会把净线整体砸穿\n"
                      "• 两侧同封; 封跌停卖不出的量按它扣",
                      "##cost_top", c.cost.top, rule::kTopRange, "两侧");
  row("金额段", "每笔吃单金额: 冲击 = 成本模型 (Alpha → Cost) 在价点吃这么多的两侧冲击\n"
                "• 各层取行末分钟, 撮合价取最近的连续竞价分钟, 日层 = 尾盘\n"
                "• Run / Inspect / 组合 / 篮子 / Agent 同一段");
  ImGui::SetNextItemWidth(em(kNumW));
  if (ImGui::BeginCombo("##cost_amt", amount_name(c.cost.amount).c_str())) {
    for (int a = 0; a < rule::kAmtCount; ++a) {
      const rule::AmountId x = static_cast<rule::AmountId>(a);
      if (ImGui::Selectable(amount_name(x).c_str(), x == c.cost.amount) && x != c.cost.amount)
        c.cost.amount = x, changed = true;
    }
    ImGui::EndCombo();
  }
  ImGui::SameLine();
  ImGui::TextDisabled("每笔");

  kit::section("只读", "编译期常量与运行环境, 不进 settings.json");
  row("仓库", "仓库根: 其下 output/ 的布局固定 (lib/disk/Disk.hpp), 换盘用符号链接\n"
              "• 海量小文件: 宜 GPT 分区 + XFS");
  value(repo);
  row("同步口径", "联网同步的起点与节流 (data/engine/fund/Spec.hpp)\n"
                  "• 起点: 基本面历史为特征表全周期服务, 不随回测起点收窄\n"
                  "• 回看: 月末仍在窗口内的月视为开放月 (兜服务端回填修订)\n"
                  "• 去重: parquet mtime 距今小于它则本轮跳过 (连跑零网络)");
  value("起点 " + base::dash(data::fund::kSyncStart) + "  ·  回看 " + std::to_string(data::fund::kLookbackDays) + " 天  ·  去重 " +
        std::to_string(data::fund::kDedupSecs / 60) + " 分钟");
  ImGui::Spacing();
  srcs_table();

  if (changed)
    c.mark_dirty();
}

} // namespace

kit::TaskHandle create_settings_task() {
  kit::TaskHandle handle{.name = "Settings"};
  // 先于其他任务 init (Tasks.cpp 的 push 序): settings.json 落到内存, Data 等在第一帧前拿到真实配置
  handle.init = [](state::SharedData &data) { data.cfg.init(); };
  // 每帧 (无论选中): 落了盘即请求进程内重启
  handle.update = [](state::SharedData &data) {
    if (data.cfg.auto_sync())
      data.reinit.requested = true;
  };
  handle.status = [](const state::SharedData &data, int) {
    return data.cfg.dirty ? state::TaskStatus{state::TaskStatus::Kind::Busy, "syncing"} : state::TaskStatus{state::TaskStatus::Kind::Ready, "done"};
  };
  handle.draw = [](state::SharedData &data, int) { draw(data.cfg); };
  return handle;
}

} // namespace settings::gui
