// File — 因子 (一因子一基 + 每池一份权重) 的读写: 扫描 ScanFactorFile → 行 FactorRow; 构建器 Add / Update / Delete; Search 落权重与结局 WriteFactorSearch;
// Run 回写 WriteFactorStats; 目录维护 PruneFactorDir. 计算服务 (Run / Search / Inspect / Portfolio) 只经这里碰文件.
//
// 因子基 (FactorDir::file, 各池共享; 人写, 格式破碎也**绝不删**: 表里标 BROKEN + 原因, 人手动处理):
//   { "type":   "excess",                                     // 必有: 收益口径 (人定, 表里按钮切): excess 超额 | absolute 绝对 (Stat 契约【收益 Ret】)
//     "name_cn": "三十分钟动量",                                // 必有: 中文名, 汉字 / ASCII 字母数字 / # 共 1..10 字 (如 A101#001; 英文名 = 文件名主干 name_en)
//     "expr":   "CsRank(TsMeanRoll(TsLog(amt), d))",         // 必有: **模板**, 裸键名 d / k / k2 / w = 待搜参数 (Expr.hpp 自由参数), 数字 = 固定; 不带方向 (前导 '-' 只在权重里)
//     "note":   "…" }                                         // 可选, 人 / agent 写的一句话
// 本池权重 (FactorDir::weight, 与基同名; 程序写的派生数据): 对不上基 (无基 / tmpl ≠ 基模板规范串 / type ≠ 基收益口径 / 不是对象) 即孤儿, 扫描时强删:
//   { "tmpl":   "CsRank(TsMeanRoll(TsLog(amt), d))",         // 所对的基模板 (规范串)
//     "type":   "excess",                                     // 所对的基收益口径
//     "weights": [                                            // 可选: 参数搜索 (SearchFactor) 写的全部权重, 每项一个具体表达式, 一行一个
//       { "hold": "30m",                                      //   搜索时的持有期 token (null = 手填)
//         "expr": "-CsRank(TsMeanRoll(TsLog(amt), d=35))" }, … ], //   模板的一个实例 (结构同模板, 固定参数相同, 自由参数落值); 前导 '-' = 取反才是好因子 (Stat 契约【方向 Dir】)
//     "search": [                                             // 可选: Search 的结局, 每持有期至多一项, 一行一个 (换模板即丢)
//       { "hold": "30m", "start_date", "end_date", "days" }, … ], // 评估期 (所用库落盘日交集的最近 N 年)
//     —— 以下 Run 写 (评估派生, 换掉 / 清空 weights 时一起删; StatJson scope_json / eval_json; 只落读文件行的地方用得到的, 不多不少) ——
//     "run": { "stat_ver", "pool", "start_date", "end_date", "years", "days", "frame", "ret", "cost_top" }, // 全部 stats 共用的口径; 回写时变了 → 别的权重 stat 清成 null
//     "hold_cols": [...], "turn_cols": [...], "buf_cols": [...], // holds / turn / buf 数组的列名 (StatJson), 与代码不符 → 全部 stats 忽略
//     "stats": [                                              // 与 weights 同长同序 (没评的位置 null), 一行一个, 数值表密排
//       { "valid_pct", "rank_pct", "eval_ms",                 //   因子表 覆盖 / time 列
//         "holds": [[HoldStat]…],                             //   全部持有期 (毛收益口径): 因子表 Stat 列 / 悬停表 / 分层小图 (grp) / 期限结构
//         "turn": [[整组两端流水]…],                          //   每持有期整组换手流水 (各金额段冲击齐备; 年换手 / 成本 / 期限结构净线)
//         "buf": [[各档缓冲收益 + 流水]…],                      //   每持有期调仓缓冲 (因子表 buf~ / Inspect 缓冲曲线)
//         "ic_pdf": [{lo, hi, y}…], "alpha_pdf": {lo, hi, y},  //   每持有期逐行 rIC 分布 / alpha 分布 (MiniPdf; 因子表小图)
//         "years": [[[年, 窗数, rIC, 中位窗 mono, 年换手]…]…],      //   每持有期分年 (agent 结果; Stat/Roll.hpp)
//         "roll": [[窗数, 中位窗目标]…] }, … ] }                //   每持有期滚动窗 (中位窗目标 = 父行代表权重 / agent score)
//   换模板 / 换 type = 换评估口径: 各池权重一并删掉, 按新口径重新 Search + Run (UpdateFactorFile / SetFactorType); 删基 / 改名同样波及各池权重
//   有效 = type 合法 且 name_cn 合法 且 expr 是字串且 parse 过 (算子 / 元数 / 参数值域 / 特征存在且可作输入) 且不带方向
//   且根是归一算子 (Expr.hpp root_frame → 口径 CS / TS, 决定 Stat 怎么算; Stat/Contract.hpp【口径 Frame】).
//   表里一行 = 一个权重 (FactorRow::widx); 模板含自由参数而无 weights → 一行 "未搜索" (不评); 模板本身具体而无 weights → 没搜过则视作唯一权重
//   (hold null), 搜过 (有 search) 则同 "搜过无权重" 一行 (不评).
// 出错策略: 因子基 / 表达式不合法是正常输入 → 行 error; 回写的文件扫描时已解析过 → 不合即 assert.
#pragma once

#include "factor/Stat/Roll.hpp" // Roll (因子表 score 与 Search 同一份目标)
#include "gui/engine/Table.hpp" // FeatureTable / EvalStat / RowState

#include <string>
#include <string_view>
#include <vector>

namespace GUI::Engine {

// 一趟 Search 的结局 (文件 search[] 一项): 搜时的评估期
struct SearchMark {
  HoldId hold = kHoldT1;
  misc::Ymd start_date = 0, end_date = 0; // 评估期首末
  int days = 0;
};

// 行身份 (选中 / 锚点 / dup_of): "<file>#<widx>"
inline std::string row_key(std::string_view file, int widx) { return std::string(file) + "#" + std::to_string(widx); }
// 一行 = 一个因子文件的一个权重 (weights[widx]); 文件级问题 (BROKEN / 未搜索 / 无权重) 的文件只出一行 widx = −1, 无可评估表达式.
// 文件级字段 (file / name_* / expr_raw / tmpl / note / ret) 同文件各行相同
struct FactorRow : EvalStat {
  std::string file;                                    // 文件名 (不含目录) = 因子 (父) 身份 (edit_file / Search / 删除)
  int widx = -1;                                       // weights 下标; −1 = 文件级行
  int hold_src = -1;                                   // 该权重搜索时的持有期 (HoldId; −1 = 手填: 文件 expr 本身具体、无 weights 且没搜过, 视作唯一权重)
  std::string key;                                     // row_key(file, widx)
  std::string name_en;                                 // = 文件名主干 (去 .json)
  std::string name_cn;                                 // 文件 name_cn 键 (BROKEN 行可能为空)
  factor::stat::Ret ret = factor::stat::Ret::Excess;   // 文件 type (收益口径)
  factor::stat::Frame frame = factor::stat::Frame::CS; // 有效行的口径 (root_frame, 模板与权重同根)
  std::string expr_raw;                                // 文件 expr 原串 (可能不规范 / 不合法)
  std::string tmpl;                                    // 文件 expr 规范串 (模板, 自由参数打裸键名); 空 = 解析失败
  std::string expr;                                    // 该权重的具体规范串 (评估对象, 含方向); 空 = 无 (文件级行)
  std::string note;
  std::vector<SearchMark> searched; // 文件 search[] (不合的项略去)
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

// 一个因子基 + 本池权重 → 行 (每权重一行; 文件级问题一行 widx −1) 追加进 out; 基解析 / 校验失败 → error (基不动), 权重对不上基 → 强删. 跨行查重 (dup_of) 不在这里.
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

// 参数搜索落盘 (SearchFactor 调, 持 Lease; row = 该基的模板行): 本池权重里持有期 = mk.hold 的项换成 ws (每项 {hold, expr}, 无 stat; 可空 = 清掉该 h),
// search 里该 h 的项换成 mk; 不可搜档 (search_hold 假) 的项与同式 (不论方向) 的手填权重一并丢掉, 别的项原样留; fresh → 原有 weights / search 全丢, 只剩本趟的;
// weights 为空 → 删 weights 键. 全部 stat 清掉 (调用方随后 Run 重算, 因子表 score / util 等全部由 stat 来). 权重文件不在 → 新建
struct SearchWeight {
  HoldId hold = kHoldT1;
  std::string expr; // 具体规范串 (模板实例, 含 Search 定的方向)
};
void WriteFactorSearch(const FactorDir &dir, const FactorRow &row, bool fresh, const SearchMark &mk, const std::vector<SearchWeight> &ws);

// Run 回写本池权重 (一个文件一次): rs = 该文件本轮评完的权重行 (同一 run 口径), 只动 stats[widx] + 顶层 run / 表头, 其他键原样保留.
// stats 与 weights 同长同序 (没评的位置 null); run / 表头与已有的不同 (换了区间 / 池 / 后端…) → 别的权重的 stat 不再对应 run,
// 一并清成 null (下次 Run 重算). 手填权重 (无 weights, hold_src = 0) 首次回写时补出 weights = [{hold 0, expr}]
void WriteFactorStats(const FactorDir &dir, const std::vector<const FactorRow *> &rs); // rs 同一文件

} // namespace GUI::Engine