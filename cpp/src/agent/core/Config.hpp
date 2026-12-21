// agent 配置 (自成一体, 不进 lib/state/Config.hpp)
//   内置大脑三后端 (agent/app/mind/Llm.hpp), 端点 / key / 默认连接见后端表 kBackends; key 不进仓库, 放本机 output/config/agent/keys.json:
//     智谱    HTTPS 443 对话补全 chat/completions; key = 开放平台 API Keys
//     Cursor  HTTPS 443 Cloud Agents API; key = Dashboard → API Keys 的 user API key (一段对话一个无仓库 agent, 首次起 VM 分钟级)
//     Devin   本机 devin acp 子进程 (Agent Client Protocol, stdio JSON-RPC); key = app.devin.ai Settings → Devin API → PATs 的 cog_ token
//   模型不写死: 各后端的模型表由嗅探得来 (llm::models: HTTPS 后端 GET models, Devin 读 session/new 的模型项), Config 页从中选
//   读超时 = 流里两次增量之间的最长静默 (思考期也有思考增量 / 心跳); 重试 = 网络瞬抖 + 智谱限流 (429 1302 / 1305), 不限次数 (Devin 子进程自理)
//   退出: 任务 Destroy 置取消旗, 全部请求 / 重试等待 1 秒内收手 (Devin 子进程即杀; 只剩 Cursor 远端取消, 限时 kCancelTimeoutSecs)
#pragma once

#include "lib/base/os/Sys.hpp" // file_text
#include "lib/disk/Disk.hpp"
#include "lib/factor/stat/Roll.hpp" // kTargetName: Search 目标 (文案)

#include <filesystem>
#include <string>
#include <string_view>

namespace agent::app {

// ---- LLM ----
// 后端表 (唯一真相, 下标 = llm::Backend)
//   fake: 假 key, 格式同真 key (智谱 {id}.{secret}, Cursor crsr_ + 64 位 hex, Devin cog_ 前缀), 全 0; 读到等同未填
//   连接均默认直连 (Config 页逐后端可改): Cursor / Devin 的部分模型按出口地区限售, 需要时开 HTTP 代理 (HTTPS 后端 CONNECT, 子进程经 HTTPS_PROXY 等环境变量)
struct BackendDef {
  const char *name;   // 显示名 (Config 页 / 会话日志)
  const char *id;     // keys.json 里的字段 = 会话存档 / ui.json 里的写法
  const char *fake;   // 假 key; 读到等同未填
  const char *host;   // HTTPS 443; nullptr = 非 HTTPS
  const char *models; // GET 模型表 (HTTPS 后端)
};
inline constexpr BackendDef kBackends[] = {
    {"Zhipu", "zhipu", "00000000000000000000000000000000.0000000000000000", "open.bigmodel.cn", "/api/paas/v4/models"},
    {"Cursor", "cursor", "crsr_0000000000000000000000000000000000000000000000000000000000000000", "api.cursor.com", "/v1/models"},
    {"Devin", "devin", "cog_00000000000000000000000000000000", nullptr, nullptr},
};
inline constexpr const char *kZhipuChat = "/api/paas/v4/chat/completions";
inline constexpr const char *kZhipuEffort = "high"; // reasoning_effort
inline constexpr const char *kDevinExe = "devin";   // 按 PATH 找; 工作区 = 系统临时目录下的 stock-devin (仓库外: 只经研究工具见到系统, 不读仓库)

inline constexpr const char *kProxyHost = "127.0.0.1";
inline constexpr int kProxyPort = 10808;

inline constexpr int kReadTimeoutSecs = 600;
inline constexpr int kRetryIntervalSecs = 30; // 不限次数, 直到成功或取消
inline constexpr int kCancelTimeoutSecs = 5;  // 取消后通知远端停 run (Cursor) 的每步限时: 取消 / 退出时唯一不看取消旗的请求; 也是 Devin 收尾 (删会话 / 等子进程退) 的限时

// ---- 挖掘 ----
inline constexpr int kListTop = 80;     // find.tried / find.library 一次至多列几个 (只列可见的: 同评估期; 按该持有期 score 降序)
inline constexpr int kNotesTop = 40;    // find.notes 每类一次至多列几条 (新到旧)
inline constexpr int kOutChars = 20000; // 一个调用的结果交给 agent 的字数上限 (超了截断并说明; 提示词 {{out_chars}})
inline constexpr int kStockDays = 60;   // view_stock 多日一次至多看几日
inline constexpr int kStockRows = 40;   // view_stock 一天的逐行时段一次至多几行 (逐行表要装进 kOutChars)
inline constexpr int kBookMins = 30;    // view_book 一次重放的窗口至多几分钟 (交易时段内)
inline constexpr int kMaxRetries = 5;   // 连续这么多步不合协议即停下, 等研究员 (多半是模型或提示词出了问题; 提示词 {{max_retries}})
// 上下文折叠 (agent/app/session/Prompt.hpp turns_of): 原样留着的近处超 kCtxChars 字, 即把更早的结果整块折成结论; 折叠点按 kFoldSteps 步一跳 (其间前缀不变, 命中平台缓存)
inline constexpr int kCtxChars = 60000;
inline constexpr int kFoldSteps = 10;

// 入库门槛 (默认值 Config 页可改, 下次开会话生效): agent 提交的候选至少一个权重两条同时满足才拷进正式因子库:
//   全期 mono (20 组整期均值的分层单调; Search 的目标是它的滚动窗版) ≥ kGateMin, 且年换手 (倍, 两端单边均) < kGateTurn
inline constexpr const char *kGateName = "全期 mono";
inline constexpr double kGateMin = 0.9;
inline constexpr double kGateTurn = 100.0;

// ---- 外部 agent 接口 (agent/app/session/Remote.hpp): 本机 MCP (Streamable HTTP), 程序一开即监听; 外部 agent 经它当会话的大脑 ----
inline constexpr const char *kRemoteHost = "127.0.0.1";
inline constexpr int kRemotePort = 47821; // 避开常见调试端口 (8000 / 8080 / 8765 …)
inline constexpr const char *kRemotePath = "/mcp";
inline constexpr int kRemoteWait = 300; // run 执行中至多等多少秒 (未完先交回进度, 调无参 run 续等)

// 常量占位 {{键}} (提示词模板 / 研究工具说明 / 接口工具说明同一张表; 模板另有随作用域的键, 见 agent/app/session/Prompt.hpp)
struct ConstDef {
  const char *key;
  int value = 0;
  const char *text = nullptr; // 非空 = 文字常量 (不取 value)
  std::string str() const { return text ? std::string(text) : std::to_string(value); }
};
inline constexpr ConstDef kConsts[] = {{"out_chars", kOutChars}, {"stock_days", kStockDays}, {"stock_rows", kStockRows}, {"book_mins", kBookMins}, {"max_retries", kMaxRetries}, {"remote_wait", kRemoteWait}, {"target", 0, factor::stat::kTargetName}, {"gate_name", 0, kGateName}};
inline const ConstDef *const_of(std::string_view key) {
  for (const ConstDef &c : kConsts)
    if (key == c.key)
      return &c;
  return nullptr;
}

// ---- 落盘 (disk::, 布局见 lib/disk/Disk.hpp; <模式> = main | test, test = 自检会话) ----
//   output/agent/<模式>/sessions/<池>/<层>/<持有期>/
//     factors/ × weights/               候选因子基 × 本作用域的权重 (与正式的基 / 权重同格式; 入库 = 基进 output/alpha/factors/<层>/, 权重进 output/alpha/weights/<池>/<层>/)
//     chat/<时间>/                      一段会话的存档与可读日志 (session.json / brief.json / system.md / log.md / report.md)
//   output/agent/<模式>/notes/<类>.jsonl 全局记录, 一类一个文件 (发现 / 反馈 / 特征申请; agent/app/rig/Notes.hpp)
//   output/run/agent/
//     remote.json                       外部 agent 的 MCP 地址 {"url": …} (程序一开即写; py/agent/cli.py 读它)
//     <模式>/sessions/<池>/<层>/<持有期>/search/ 候选的 Search 日志
//   output/data/doc/resources-{tag,proc}/ 研报库: 标注 + tag_stat.md / 全文 (agent/app/tools/doc/Corpus.hpp, 只读)
//   output/config/agent/
//     keys.json                         {<BackendDef::id>: key}; 无文件则按后端表填假 key 生成 (本机, 不进仓库)
//     ui.json                           Mine / Config 页的选项: 改了即写, 首次 Draw 读回; 无文件 = 用上面的默认值 (本机)
// ---- 原文 (随代码, cpp/src/agent/app/ 下; 定位 text_path ⇄ 读 load_text, 提示词模板的改存见 agent/app/session/Prompt.hpp) ----
//   session/prompt/<名>.md              提示词模板 ({{键}} 占位)
//   session/prompt/families.md          特征族卡: 每族一节 "# <族> <族名>" + 卡文 (族 = 节点文件, 见 Leaf::family; 系统提示的特征表按族排)
//   session/remote/agent_{mcp,cli}.md    外部 agent 两种接法的入口 (Remote initialize 的 instructions / py/agent/cli.py 不带参数打印的)
//   tools/<工具>/README.md              工具说明 (agent/app/rig/Tools.hpp Box)
inline std::filesystem::path text_path(std::string_view rel) { return disk::root() / "cpp/src/agent/app" / rel; } // cpp/src/agent/app/<rel>
inline std::string load_text(std::string_view rel) { return base::file_text(text_path(rel).c_str()); }            // 须存在

} // namespace agent::app
