// File — 因子 (一因子一基 + 每池一份权重) 的读写: 扫描 ScanFactorFile → 行 FactorRow; 构建器 Add / Update / Delete / SetFactorType;
// 两个落盘动作对仗: Search 落一档 WriteFactorSearch ⇄ Run 落一文件全部档的统计 WriteFactorRun; 裁档 PruneFactorHolds; 目录维护 PruneFactorDir.
// 计算核 (SearchFactor / RunFactor) 不碰盘, 由服务 / Agent 经这里落.
//
// 因子基 (FactorDir::file, 各池共享; 人写, 格式破碎也**绝不删**: 表里标 BROKEN + 原因, 人手动处理):
//   { "type":   "excess",                                     // 必有: 收益口径 (人定, 表里按钮切): excess 超额 | absolute 绝对 (Stat 契约【收益 Ret】)
//     "name_cn": "三十分钟动量",                                // 必有: 中文名, 汉字 / ASCII 字母数字 / # 共 1..10 字 (如 A101#001; 英文名 = 文件名主干 name_en)
//     "expr":   "CsRank(TsMeanRoll(TsLog(amt), d))",         // 必有: **模板**, 裸键名 d / k / k2 / w = 待搜参数 (Expr.hpp 自由参数), 数字 = 固定; 不带方向 (前导 '-' 只在权重里)
//     "note":   "…" }                                         // 可选, 人 / agent 写的一句话
// 本池权重 (FactorDir::weight, 与基同名; 程序写的派生数据): 对不上基 (无基 / tmpl ≠ 基模板规范串 / type ≠ 基收益口径 / 不是对象) 即孤儿, 扫描时强删:
//   { "tmpl":  "CsRank(TsMeanRoll(TsLog(amt), d))",          // 所对的基模板 (规范串)
//     "type":  "excess",                                      // 所对的基收益口径
//     "run":   { "stat_ver", "pool", "start_date", "end_date", "years", "days", "cost_top" }, // Run 写: 全部档 stat 共用的作用域 (StatJson scope_json)
//     "holds": {                                              // 一档 (可搜持有期 kSearchHolds) 一项, 一项一块, 档序
//       "30m": { "start_date", "end_date", "days",            //   Search 写: 搜时的评估期 (所用库落盘日交集的最近 N 年)
//                "expr": "-CsRank(TsMeanRoll(TsLog(amt), d=35))", // Search 写: 中位窗目标最高的参数点 = 模板的实例; 前导 '-' = 取反才是好因子 (Stat 契约【方向 Dir】); 缺 = 搜过无权重
//                "stat": { "valid_pct", "rank_pct", "eval_ms", //  Run 写 (StatJson eval_json; 只落读文件行的地方用得到的, 不多不少): 因子表 覆盖 / time 列
//                          "holds": [[HoldStat]…],             //     全部持有期 (毛收益口径): 因子表 Stat 列 / 悬停表 / 分层小图 (grp) / 期限结构
//                          "turn": [[整组两端流水]…],          //     每持有期整组换手流水 (各金额段冲击齐备; 年换手 / 成本 / 期限结构净线)
//                          "buf": [[各档缓冲收益 + 流水]…],      //     每持有期调仓缓冲 (因子表 buf~ / Inspect 缓冲曲线)
//                          "ic_pdf": [{lo, hi, y}…], "alpha_pdf": {lo, hi, y}, // 每持有期逐行 rIC 分布 / alpha 分布 (MiniPdf; 因子表小图)
//                          "years": [[[年, 窗数, rIC, 中位窗 mono, 年换手]…]…], // 每持有期分年 (agent 结果; Stat/Roll.hpp)
//                          "roll": [[窗数, 中位窗目标]…] } }, … } } // 每持有期滚动窗 (中位窗目标 = 父行代表权重 / agent score)
//   Search 换一档 = 该档整项换掉 (其 stat 随之没了, 随后 Run); Run 一文件一次评完 = run + 全部档的 stat 整份换
//   换模板 / 换 type = 换评估口径: 各池权重一并删掉, 按新口径重新 Search + Run (UpdateFactorFile / SetFactorType); 删基 / 改名同样波及各池权重
//   有效 = type 合法 且 name_cn 合法 且 expr 是字串且 parse 过 (算子 / 元数 / 参数值域 / 特征存在且可作输入) 且不带方向
//   且根是归一算子 (Expr.hpp root_frame → 口径 CS / TS, 决定 Stat 怎么算; Stat/Contract.hpp【口径 Frame】).
//   表里一行 = 一档的权重 (FactorRow::hold_src); 无权重 (没搜过 / 搜过无权重) → 一行文件级 (不评). 模板具体 (无自由参数) 同样经 Search: 只评模板本身定方向.
// 出错策略: 因子基 / 表达式不合法是正常输入 → 行 error; 权重是派生数据: 不在本层可搜档的项 / 不合的 stat 略去 (下次 Search / Run 覆盖).
#pragma once

#include "factor/Stat/Roll.hpp" // Roll (因子表 score 与 Search 同一份目标)
#include "gui/engine/Table.hpp" // FeatureTable / EvalStat / RowState

#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace GUI::Engine {

// 一档的 Search 结局 (文件 holds 一项的头): 搜时的评估期
struct SearchMark {
  HoldId hold = kHoldT1;
  misc::Ymd start_date = 0, end_date = 0; // 评估期首末
  int days = 0;
};

// 行身份 (选中 / 锚点 / dup_of): "<file>#<档 token>" (文件级行 "<file>#-")
inline std::string row_key(std::string_view file, int hold) { return std::string(file) + "#" + std::string(hold < 0 ? "-" : hold_token(static_cast<HoldId>(hold))); }
// 一行 = 一个因子文件的一档权重 (holds[hold_src]); 文件级问题 (BROKEN / 未搜索 / 无权重) 的文件只出一行 hold_src = −1, 无可评估表达式.
// 文件级字段 (file / name_* / expr_raw / tmpl / note / ret / searched) 同文件各行相同
struct FactorRow : EvalStat {
  std::string file;                                    // 文件名 (不含目录) = 因子 (父) 身份 (edit_file / Search / 删除)
  int hold_src = -1;                                   // 本行权重的档 (HoldId, 搜它时的持有期); −1 = 文件级行
  std::string key;                                     // row_key(file, hold_src)
  std::string name_en;                                 // = 文件名主干 (去 .json)
  std::string name_cn;                                 // 文件 name_cn 键 (BROKEN 行可能为空)
  factor::stat::Ret ret = factor::stat::Ret::Excess;   // 文件 type (收益口径)
  factor::stat::Frame frame = factor::stat::Frame::CS; // 有效行的口径 (root_frame, 模板与权重同根)
  std::string expr_raw;                                // 文件 expr 原串 (可能不规范 / 不合法)
  std::string tmpl;                                    // 文件 expr 规范串 (模板, 自由参数打裸键名); 空 = 解析失败
  std::string expr;                                    // 该权重的具体规范串 (评估对象, 含方向); 空 = 无 (文件级行)
  std::string note;
  std::vector<SearchMark> searched; // 文件 holds 各档的 Search 结局 (档序; 不合的项略去)
  std::string error;                // 非空 = BROKEN (文件格式 / 表达式 / 该权重 / 组 id 数据), 文件原样留着
  std::string lack;                 // 非空 = 本池缺所用的特征库 (FactorsService MarkLack): 不评不搜
  std::string dup_of;               // 非空 = 与该行 (key) 同 hold 同一具体规范串
  int n_ops = 0, n_feats = 0, n_slots = 0;
  RowState status = RowState::Pending; // Done = 本轮算过 (evaluate) 或本轮不算 (只扫描)
  bool has_stat = false;               // EvalStat 有内容 (本轮算的或文件载入的)
  bool stat_from_file = false;         // stat 来自文件 (非本进程算的); EvalStat::eval_ms = time 列
};
// 有效权重行 = 可 Inspect (有具体串且解析通过, 本池库齐; 文件级"未搜索"行不算)
inline bool inspectable(const FactorRow &r) { return r.error.empty() && r.lack.empty() && !r.expr.empty(); }
// 可 Search 行 = 模板解析过且本池库齐 (有自由参数的搜参数; 无自由参数的只评模板本身定方向)
inline bool searchable(const FactorRow &r) { return r.error.empty() && r.lack.empty() && !r.tmpl.empty(); }
// 有效权重行 → 评估对象 (Inspect / 视图键)
inline FactorRef factor_ref(const FactorRow &r) { return {r.expr, r.frame, r.ret}; }

// 因子表的目标 (Stat/Roll.hpp, 与 Search 打分同一份 score_of): 该行 stat 在持有期 hold 下的滚动窗统计 (中位窗目标 = score).
// 无 stat / stat 无该持有期 / 无窗 → nullptr
const factor::stat::Roll *RowRoll(const FactorRow &r, HoldId hold);

// 一个因子基 + 本池权重 → 行 (每档权重一行; 文件级问题一行 hold_src −1) 追加进 out; 基解析 / 校验失败 → error (基不动), 权重对不上基 → 强删. 跨行查重 (dup_of) 不在这里.
// ScanFactors 逐文件调; Portfolio 按 (文件, 具体规范串) 找回条目的权重也走它
void ScanFactorFile(const FactorDir &dir, std::string_view file, const FeatureTable &ft, std::vector<FactorRow> &out);

// 英文名 = 文件名主干: 非空, ≤64, 仅 [A-Za-z0-9_]
bool ValidFactorName(std::string_view name);
// 中文名 (文件 name_cn 键): 合法 UTF-8, 每字为汉字 (CJK 统一表意文字 U+4E00..U+9FFF) 或 [A-Za-z0-9#], 1..10 字
bool ValidFactorNameCn(std::string_view name);

// 新因子基: 两个名字合法 (调用方保证, 断言) 且模板合法 (parse 过 + 不带方向 + root_frame 过) →
// <基目录>/<name>.json = {"type": "excess", "name_cn": …, "expr": canon, "note"?}.
// 返回文件名; 表达式不合法 / 同名已存在 → 空串 + err. GUI 线程调 (随后 Request(evaluate=false) 重扫)
std::string AddFactorFile(const FactorDir &dir, const FeatureTable &feats, std::string_view name, std::string_view name_cn,
                          std::string_view expr_src, std::string_view note, std::string &err);

// 编辑已有基 (file = 表格里的文件名, 含 .json): expr 换成 canon (模板规范串变了 → 删各池权重: 都是旧模板的实例), name_cn / note 覆盖
// (note 空 = 删键), 其他键保留 (BROKEN 非对象文件从空重建, type 不合 → excess); new_name ≠ 主干 → 改名 (各池权重随之改名). 返回新文件名; 表达式不合法 / 改名目标已存在 → "" + err.
// 删除: 删基 + 各池权重. 换 type: 写新 type, 删各池权重 (旧口径的结果). 三者只在服务空闲时调 (evaluate 会写回文件)
std::string UpdateFactorFile(const FactorDir &dir, const FeatureTable &feats, std::string_view file, std::string_view new_name,
                             std::string_view name_cn, std::string_view expr_src, std::string_view note, std::string &err);
void DeleteFactorFile(const FactorDir &dir, std::string_view file);
void SetFactorType(const FactorDir &dir, std::string_view file, factor::stat::Ret ret);

// 目录维护 (扫目录前调): 本池没有对应基的权重 / Search 日志全部删掉
void PruneFactorDir(const FactorDir &dir);
// 裁档 (Search all / Agent 候选: 只剩本轮要搜的档): 本池权重里不在 keep 的档整项删掉; 权重文件不在 → 不动. row = 该基任一行
void PruneFactorHolds(const FactorDir &dir, const FactorRow &row, Holds keep);

// Search 落一档 (row = 该基的模板行): 本池权重的 holds[mk.hold] 整项换成 {mk, expr} (expr 空 = 搜过无权重; 该档 stat 随之没了), 别的档原样; 权重文件不在 → 新建
void WriteFactorSearch(const FactorDir &dir, const FactorRow &row, const SearchMark &mk, const std::string &expr);
// Run 落一文件 (rows = 该文件扫出的全部行, RunFactor 评过): 各档权重行本轮算出的 stat 写进 holds[档].stat, 没算出的档删 stat; run = 本轮作用域.
// 一行也没算出 → 不动
void WriteFactorRun(const FactorDir &dir, std::span<const FactorRow> rows);

} // namespace GUI::Engine