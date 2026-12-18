// Settings 页: settings.json (shared/Config.hpp) 的编辑面
//   版式: 四节 (数据 / L2 归档 / 交易成本 / 只读), 节内一行一项: 左列项名 (悬浮看说明), 右列控件; 尺寸按字宽 (em)
//   生效: 改完 (失焦) 即记脏, 静置 200ms 落盘, 落了盘即进程内重启 (Config::AutoSync); 任务行 syncing = 待落盘
#include "gui/task_settings/TaskSettings.hpp"
#include "api/bigquant/client.hpp"
#include "api/cninfo/client.hpp"
#include "api/kdl/client.hpp"
#include "api/tushare/client.hpp"
#include "disk/Disk.hpp"
#include "fundamental/Spec.hpp"
#include "gui/Tasks.hpp"
#include "gui/util/Kit.hpp"
#include "imgui.h"
#include "shared/SharedData.hpp"

#include <cstdio>
#include <initializer_list>
#include <string>
#include <unordered_map>
#include <vector>

namespace GUI::Tasks {
namespace {

constexpr float kLabelW = 6.0f, kTextW = 28.0f, kNumW = 6.0f, kDateW = 7.0f; // 字宽: 左列 / 文本框 / 数框 / 日期框

float em(float n) { return ImGui::GetFontSize() * n; }

// 行首项名 (悬浮看 hint); 光标移到右列
void row(const char *name, const char *hint) {
  ImGui::AlignTextToFramePadding();
  ImGui::TextUnformatted(name);
  if (ImGui::IsItemHovered())
    GUI::tip("%s", hint);
  ImGui::SameLine(em(kLabelW));
}

// 只读值 (次要色)
void value(const std::string &s) { ImGui::TextColored(theme::kSub, "%s", s.c_str()); }

// 文本项: 编辑中只改草稿, 失焦才交给 v (后台服务读着 cfg, 不让半截串进去); 返回 = 交了改动
bool text_field(const char *id, std::string &v, float w) {
  static std::unordered_map<ImGuiID, std::string> drafts;
  std::string &d = drafts.try_emplace(ImGui::GetID(id), v).first->second;
  ImGui::SetNextItemWidth(em(w));
  GUI::input_text(id, d);
  if (ImGui::IsItemDeactivatedAfterEdit() && d != v) {
    v = d;
    return true;
  }
  if (!ImGui::IsItemActive())
    d = v;
  return false;
}

// 日期项: YYYY-MM-DD 框 (失焦校验, 不合法回原值) + 日历 (周一起, « ‹ 翻年 / 翻月 › »); 返回 = 改了
bool date_field(const char *id, misc::Ymd &d) {
  ImGui::PushID(id);
  bool changed = false;
  std::string s = misc::dash(d);
  if (text_field("##ymd", s, kDateW))
    if (const misc::Ymd v = misc::parse_ymd(s))
      d = v, changed = true;
  ImGui::SameLine();
  static misc::Ym shown = 0;           // 日历翻到的月
  if (ImGui::Button("\xef\x81\xb3")) { // Nerd Font 日历
    shown = misc::ym_of(d);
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
    ImGui::TextUnformatted(misc::dash_ym(shown).c_str());
    ImGui::SameLine();
    nav("›", 1);
    ImGui::SameLine();
    nav("»", 12);
    if (ImGui::BeginTable("grid", 7, ImGuiTableFlags_SizingFixedSame)) {
      for (const char *w : {"一", "二", "三", "四", "五", "六", "日"}) {
        ImGui::TableNextColumn();
        ImGui::TextDisabled("%s", w);
      }
      const misc::Ymd first = misc::first_day(shown);
      for (int k = misc::weekday_of(first); k > 0; --k)
        ImGui::TableNextColumn();
      for (misc::Ymd x = first; x <= misc::last_day(shown); ++x) {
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
bool rate_row(const char *name, const char *hint, const char *id, double &ratio, RateRange r, const char *side) {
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
const std::vector<Source> &sources() {
  static const std::vector<Source> s = {
      {"BigQuant",
       "grpc+tcp://" + std::string(bigquant::kHost) + ":" + std::to_string(bigquant::kPort),
       "Arrow Flight: 明文 gRPC + Arrow IPC RecordBatch, 零拷贝\n• gRPC metadata 上限 " + std::to_string(bigquant::kGrpcMaxMetadataSize >> 20) + " MB (SDK 默认 8 KB 会被 JWT 撑爆)",
       {{"AK", bigquant::kAk, "Flight Basic Token 用户名"},
        {"SK", bigquant::kSk, "Flight Basic Token 密码 (永不回传)"}}},
      {"Tushare",
       "http://" + std::string(tushare::kHost) + ":" + std::to_string(tushare::kPort),
       "明文 JSON POST: 事件表 + 题材概念快照\n• 走 80, 省掉 SSL 依赖",
       {{"Token", tushare::kToken, "pro token (*_vip 接口需 5000+ 积分)"}}},
      {"巨潮资讯",
       "http://" + std::string(cninfo::kHost) + ":" + std::to_string(cninfo::kPort),
       "表单 POST hisAnnouncement: 公告全文 + 投资者关系, 逐日全市场\n• 无凭据; 单连接, 相邻请求至少隔 " + std::to_string(cninfo::kGapMs) +
           " ms (实测单 IP ~13 req/s 即 403, 不到 1 分钟解封)",
       {}},
      {"快代理",
       "https://" + std::string(kdl::kHost),
       "私密代理 API: 新浪盘口快照的代理 IP 池由此提取\n• 运行态 output/data/quote/ip_pool.json",
       {{"SecretId", kdl::kSecretId, "订单 API 密钥 (提 IP)"},
        {"SecretKey", kdl::kSecretKey, "订单开着密钥明文验证: 即签名 (永不回传)"},
        {"User", kdl::kUser, "代理鉴权用户名 (经代理的请求带 Proxy-Authorization)"},
        {"Pass", kdl::kPass, "代理鉴权密码"}}},
  };
  return s;
}
void sources_table() {
  if (!ImGui::BeginTable("##sources", 4, GUI::kSheetFlags | ImGuiTableFlags_NoHostExtendX))
    return;
  const ImGuiStyle &st = ImGui::GetStyle();
  ImGui::TableSetupColumn("数据源", ImGuiTableColumnFlags_WidthFixed, em(kLabelW) - st.WindowPadding.x - 2.0f * st.CellPadding.x); // 次列对齐表单右列
  ImGui::TableSetupColumn("端点");
  ImGui::TableSetupColumn("凭据");
  ImGui::TableSetupColumn("");
  GUI::head_row();
  for (const Source &s : sources()) {
    ImGui::TableNextRow();
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(s.name);
    ImGui::TableNextColumn();
    value(s.endpoint);
    if (ImGui::IsItemHovered())
      GUI::tip("%s", s.hint.c_str());
    ImGui::TableNextColumn();
    for (const Cred &c : s.creds) {
      ImGui::TextUnformatted(c.name);
      if (ImGui::IsItemHovered())
        GUI::tip("%s", c.hint);
    }
    ImGui::TableNextColumn();
    for (const Cred &c : s.creds)
      value(c.value);
  }
  ImGui::EndTable();
}

void draw(Config &c) {
  static const std::string repo = disk::root().string();
  bool changed = false;

  ImGui::TextDisabled("%s  ·  改完 (失焦) 即落盘, 随即进程内重启生效", c.filepath.c_str());

  GUI::section("数据", "回测日历与联网同步");
  row("回测起点", "回测日历的首日 (L2 编码 / Lob 库从它起)\n"
                  "• 末日由数据定: 编码到末个 L2 日, Lob 库到首个待编码日之前, all 库到分钟线与基本面都齐的末日");
  changed |= date_field("##start", c.start_date);
  row("联网同步", "启动 / Update 时联网拉哪几道\n"
                  "• 关 = 不拉这一道, 本地 parquet 照常消费\n"
                  "• 全关 = 只本地构建 AssetInfo (零网络), Audit 不可用");
  for (std::size_t l = 0; l < fundamental::kLanes; ++l) {
    const fundamental::LaneDef &d = fundamental::kLaneDef[l];
    if (l)
      ImGui::SameLine(0.0f, em(1.5f));
    changed |= ImGui::Checkbox(d.name, &c.sync[l]);
    if (ImGui::IsItemHovered())
      GUI::tip("%s", d.desc);
  }

  GUI::section("L2 归档", "仓库外的原始逐笔, encode 的输入");
  row("目录", "归档根: <目录>/YYYY/YYYYMM/YYYYMMDD.rar");
  changed |= text_field("##archive_dir", c.archive_dir, kTextW);
  row("快照", "包内 3 秒快照 (tick) 的文件名");
  changed |= text_field("##csv_market_data", c.csv_market_data, kTextW);
  row("逐笔成交", "包内逐笔成交 (trade) 的文件名");
  changed |= text_field("##csv_market_trade", c.csv_market_trade, kTextW);
  row("逐笔委托", "包内逐笔委托 (order) 的文件名");
  changed |= text_field("##csv_market_order", c.csv_market_order, kTextW);

  GUI::section("交易成本", "单位 万 (万 1 = 0.01%); 标签是毛收益, 消费端事后扣");
  changed |= rate_row("佣金", "买卖各扣一次", "##commission", c.fee.commission, kFeeRange, "双边");
  changed |= rate_row("印花税", "只扣卖出 (现行万 5); 不分日期, 统一按现行标准", "##stamp", c.fee.stamp, kFeeRange, "卖出");
  changed |= rate_row("过户费", "买卖各扣一次 (现行万 0.1)", "##transfer", c.fee.transfer, kFeeRange, "双边");
  changed |= rate_row("冲击封顶",
                      "成本模型的买 / 卖冲击进账时逐格按此封顶\n"
                      "• 深度吃穿 / 涨跌停附近的格可达百分之几, 原值会把净线整体砸穿\n"
                      "• 两侧同封; 封跌停卖不出的量按它扣",
                      "##cost_top", c.cost.top, kTopRange, "两侧");
  row("金额段", "每笔吃单金额: 冲击 = 成本模型 (Alpha → Cost) 在价点吃这么多的两侧冲击\n"
                "• 各层取行末分钟, 撮合价取最近的连续竞价分钟, 日层 = 尾盘\n"
                "• Run / Inspect / 组合 / 篮子 / Agent 同一段");
  ImGui::SetNextItemWidth(em(kNumW));
  if (ImGui::BeginCombo("##cost_amt", amt_name(c.cost.amt).c_str())) {
    for (int a = 0; a < kAmtCount; ++a) {
      const AmtId x = static_cast<AmtId>(a);
      if (ImGui::Selectable(amt_name(x).c_str(), x == c.cost.amt) && x != c.cost.amt)
        c.cost.amt = x, changed = true;
    }
    ImGui::EndCombo();
  }
  ImGui::SameLine();
  ImGui::TextDisabled("每笔");

  GUI::section("只读", "编译期常量与运行环境, 不进 settings.json");
  row("仓库", "仓库根: 其下 output/ 的布局固定 (disk/Disk.hpp), 换盘用符号链接\n"
              "• 海量小文件: 宜 GPT 分区 + XFS");
  value(repo);
  row("同步口径", "联网同步的起点与节流 (fundamental/Spec.hpp)\n"
                  "• 起点: 基本面历史为特征表全周期服务, 不随回测起点收窄\n"
                  "• 回看: 月末仍在窗口内的月视为开放月 (兜服务端回填修订)\n"
                  "• 去重: parquet mtime 距今小于它则本轮跳过 (连跑零网络)");
  value("起点 " + misc::dash(fundamental::kSyncStart) + "  ·  回看 " + std::to_string(fundamental::kLookbackDays) + " 天  ·  去重 " +
        std::to_string(fundamental::kDedupSeconds / 60) + " 分钟");
  ImGui::Spacing();
  sources_table();

  if (changed)
    c.MarkDirty();
}

} // namespace

TaskHandle CreateSettingsTask() {
  TaskHandle h;
  h.name = "Settings";
  // 先于其他任务 Init (Tasks.cpp 的 push 序): settings.json 落到内存, Database 等在第一帧前拿到真实配置
  h.Init = [](SharedData &data) { data.config.Initialize(); };
  // 每帧 (无论选中): 落了盘即请求进程内重启
  h.Update = [](SharedData &data) {
    if (data.config.AutoSync())
      data.reinit.requested = true;
  };
  h.Status = [](const SharedData &data, int) {
    return data.config.dirty ? TaskStatus{TaskStatus::Kind::Busy, "syncing"} : TaskStatus{TaskStatus::Kind::Ready, "done"};
  };
  h.Draw = [](SharedData &data, int) { draw(data.config); };
  return h;
}

} // namespace GUI::Tasks
