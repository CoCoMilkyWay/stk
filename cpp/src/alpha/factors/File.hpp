// File — 因子 (一因子一基 + 每池一份权重) 的读写: 盘 ⇄ 内存一一对应 Factor (基 × 本池权重各档 FactorHold), 唯一的读 load_factor ⇄ 唯一的写 save_factor;
// 表的行 rows_of (Factor → FactorRow, 每档权重一行); 构建器 Add / Update / Delete / set_factor_type; 目录维护 prune_factor_dir.
// 计算核 (Search ⇄ Run) 不碰盘: 结局直写 Factor, 由作业 run_jobs 经 save_factor 落.
//
// 因子基 (FactorDir::file, 各池共享; 人写, 格式破碎也**绝不删**: 表里标 BROKEN + 原因, 人手动处理):
//   { "type":   "excess",                                     // 必有: 收益口径 (人定, 表里按钮切): excess 超额 | absolute 绝对 (Stat 契约【收益 Ret】)
//     "name_cn": "三十分钟动量",                                // 必有: 中文名, 汉字 / ASCII 字母数字 / # 共 1..10 字 (如 A101#001; 英文名 = 文件名主干 name_en)
//     "expr":   "CsRank(TsMeanRoll(TsLog(amt), d))",         // 必有: **模板**, 裸键名 d / k / k2 / w = 待搜参数 (Expr.hpp 自由参数), 数字 = 固定; 不带方向 (前导 '-' 只在权重里)
//     "note":   "…" }                                         // 可选, 人 / agent 写的一句话
// 本池权重 (FactorDir::weight, 与基同名; 程序写的派生数据): 对不上基 (无基 / tmpl ≠ 基模板规范串 / type ≠ 基收益口径 / 不是对象) 即孤儿, 读时强删:
//   { "tmpl":  "CsRank(TsMeanRoll(TsLog(amt), d))",          // 所对的基模板 (规范串)
//     "type":  "excess",                                      // 所对的基收益口径
//     "run":   { "stat_ver", "pool", "start_date", "end_date", "years", "days", "cost_top" }, // 全部档 stat 共用的作用域 (StatJson io(StatScope))
//     "holds": {                                              // 一档 (本层标签档) 一项, 一项一块, 档序
//       "30m": { "start_date", "end_date", "days",            //   Search 定: 搜时的评估期 (所用库落盘日交集的最近 N 年)
//                "expr": "-CsRank(TsMeanRoll(TsLog(amt), d=35))", // Search 定: 中位窗目标最高的参数点 = 模板的实例; 前导 '-' = 取反才是好因子 (Stat 契约【方向 Dir】); 缺 = 搜过无权重
//                "stat": { "valid_pct", "rank_pct", "eval_ms", //  Run 定 (StatJson io(EvalStat); 只落读文件行的地方用得到的, 不多不少): 因子表 覆盖 / time 列
//                          "holds": [[HoldStat]…],             //     全部持有期 (毛收益口径): 因子表 Stat 列 / 悬停表 / 分层小图 (group) / 期限结构
//                          "turn": [[整组两端流水]…],          //     每持有期整组换手流水 (各金额段冲击齐备; 年换手 / 成本 / 期限结构净线)
//                          "buf": [[各档缓冲收益 + 流水]…],      //     每持有期调仓缓冲 (因子表 buf~ / Inspect 缓冲曲线)
//                          "ic_pdf": [{lo, hi, y}…], "alpha_pdf": {lo, hi, y}, // 每持有期逐行 rIC 分布 / alpha 分布 (MiniPdf; 因子表小图)
//                          "tod": [[点…]…],                   //     每持有期日内逐时刻 rIC (全部开仓行; 因子表小图)
//                          "years": [[[年, 窗数, rIC, 中位窗 mono, 年换手]…]…], // 每持有期分年 (agent 结果; stat/Roll.hpp)
//                          "roll": [[窗数, 中位窗目标]…] },  //     每持有期滚动窗 (中位窗目标 = 父行代表权重 / agent score)
//                "peak": { 同 stat } }, … } }                //   Run 定, 只择时口径 (Table.hpp timed: CS × 日内层): 各持有期只在 stat 的日内 rIC 最高的时刻调仓 (holds 各项带调仓时刻);
//                                                            //     因子表 / Inspect 读它, Search / Agent 判优 / 组合 / 实盘读 stat
//   Search 换一档 = 该档整项换掉 (其 stat / peak 随之没了, 随后 Run); Run 一次评完 = 全部有效权重档的 stat / peak 整份换
//   换模板 / 换 type = 换评估口径: 各池权重一并删掉, 按新口径重新 Search + Run (update_factor_file / set_factor_type); 删基 / 改名同样波及各池权重
//   有效 = type 合法 且 name_cn 合法 且 expr 是字串且 parse 过 (算子 / 元数 / 参数值域 / 特征存在且可作输入) 且不带方向
//   且根是归一算子 (Expr.hpp root_frame → 口径 CS / TS, 决定 Stat 怎么算; stat/Contract.hpp【口径 Frame】).
//   表里一行 = 一档的权重 (FactorRow::hold_src); 无权重 (没搜过 / 搜过无权重) → 一行文件级 (不评). 模板具体 (无自由参数) 同样经 Search: 只评模板本身定方向.
// 出错策略: 因子基 / 表达式不合法是正常输入 → error; 权重是派生数据 (程序原子写): 不在本层标签档的项 / stat_ver 不符的 stat 略去 (下次 Search / Run 覆盖), 其余只断言.
#pragma once

#include "alpha/factors/Table.hpp"  // FeatureTable / EvalStat
#include "lib/factor/stat/Roll.hpp" // Roll (因子表 score 与 Search 同一份目标)

#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace alpha::factors {

// 一档的 Search 结局 (文件 holds 一项的头): 搜时的评估期
struct SearchMark {
  rule::HoldId hold = rule::kHoldT1;
  base::Ymd start_date = 0, end_date = 0; // 评估期首末
  int days = 0;
};

// 本池权重的一档 (权重文件 holds 一项): Search 定 mark + expr ⇄ Run 定 stat / fail
struct FactorHold {
  SearchMark mark;              // 档 = mark.hold
  std::string expr;             // 该档权重的具体规范串 (含方向); 空 = 搜过无权重
  std::string error;            // 非空 = expr 不合 (解析不过 / 不是模板的实例): 不是权重
  std::optional<EvalStat> stat; // Run 的统计 (每行一批; 作用域版本不符的略去)
  std::optional<EvalStat> peak; // Run 的择时版 (只择时口径; 各持有期在 stat 的日内 rIC 最高的时刻调仓; tod 同 stat)
  std::string fail;             // 非空 = 本轮 Run 算不出 (stat / peak 空; 不落盘)
  bool weighted() const { return !expr.empty() && error.empty(); }
};
// 一个因子 = 基 (人写, 各池共享) × 本池权重 (程序写, 同名); 文件级字段之外全在 holds
struct Factor {
  FactorLevelId lv = 0;                                // 因子层 (基所在层; live 档的行各按其层提频)
  std::string file;                                    // 文件名 (不含目录) = 因子身份; live 档 = <层名>/<文件名>
  std::string name_en;                                 // = 文件名主干 (去 .json)
  std::string name_cn;                                 // 基 name_cn 键 (BROKEN 可能为空)
  factor::stat::Ret ret = factor::stat::Ret::Excess;   // 基 type (收益口径)
  factor::stat::Frame frame = factor::stat::Frame::Cs; // 模板的口径 (root_frame, 模板与权重同根)
  std::string expr_raw;                                // 基 expr 原串 (可能不规范 / 不合法)
  std::string tmpl;                                    // 基 expr 规范串 (模板, 自由参数打裸键名); 空 = 解析失败
  std::string note;
  std::string error;                            // 非空 = 基 BROKEN (文件格式 / 表达式), 文件原样留着
  std::vector<FactorHold> holds;                // 有 Search 结局的档 (本层标签档, 档序)
  const FactorHold *find(rule::HoldId h) const; // 无 → nullptr
  FactorHold *find(rule::HoldId h) { return const_cast<FactorHold *>(std::as_const(*this).find(h)); }
  bool searchable() const { return error.empty() && !tmpl.empty(); }
};

// 唯一的读: 基 + 本池权重 → Factor; 基解析 / 校验失败 → error (基不动), 权重对不上基 → 强删
Factor load_factor(const FactorDir &dir, std::string_view file, const FeatureTable &ft);
// 唯一的写: 本池权重整份 (所对的基 + run + holds; 各档 stat 同一作用域)
void save_factor(const FactorDir &dir, const Factor &f);

// 行身份 (选中 / 锚点): "<file>#<档 token>" (文件级行 "<file>#-")
inline std::string row_key(std::string_view file, int hold) { return std::string(file) + "#" + std::string(hold < 0 ? "-" : hold_token(static_cast<rule::HoldId>(hold))); }
// 表的一行 = 一个因子的一档权重 (holds[hold_src]); 文件级问题 (BROKEN / 未搜索 / 无权重) 的因子只出一行 hold_src = −1, 无可评估表达式.
// 文件级字段 (file / name_* / expr_raw / tmpl / note / ret / searched) 同文件各行相同
struct FactorRow : EvalStat {
  FactorLevelId lv = 0;                                // = Factor::lv
  std::string file;                                    // = Factor::file
  int hold_src = -1;                                   // 本行权重的档 (HoldId, 搜它时的持有期); −1 = 文件级行
  std::string key;                                     // row_key(file, hold_src)
  std::string name_en;                                 // = Factor::name_en
  std::string name_cn;                                 // = Factor::name_cn
  factor::stat::Ret ret = factor::stat::Ret::Excess;   // = Factor::ret
  factor::stat::Frame frame = factor::stat::Frame::Cs; // = Factor::frame
  std::string expr_raw;                                // = Factor::expr_raw
  std::string tmpl;                                    // = Factor::tmpl
  std::string expr;                                    // 该权重的具体规范串 (评估对象, 含方向); 空 = 无 (文件级行)
  std::string note;
  std::vector<SearchMark> searched; // 各档的 Search 结局 (档序)
  std::string error;                // 非空 = BROKEN (基 / 该档权重 / 该档 Run)
  std::string lack;                 // 非空 = 本池缺所用的特征库 (lack_of): 不评不搜
  std::string dup_of;               // 非空 = 与该文件 (Factor::file) 同一模板 (不看参数 / 方向 / 持有期)
  int n_ops = 0, n_features = 0, n_slots = 0;
  bool has_stat = false; // EvalStat 有内容
};
// 一个因子 → 行追加进 out (每档有效权重一行, 统计 = 择时口径取 peak 否则 stat; 无 → 一行文件级). 缺库 lack / 跨行查重 dup_of 不在这里
void rows_of(const Factor &f, const FeatureTable &ft, std::vector<FactorRow> &out);
// 有效权重行 = 可 Inspect (有具体串且解析通过, 本池库齐; 文件级"未搜索"行不算)
inline bool inspectable(const FactorRow &r) { return r.error.empty() && r.lack.empty() && !r.expr.empty(); }
// 可 Search 行 = 模板解析过且本池库齐 (有自由参数的搜参数; 无自由参数的只评模板本身定方向)
inline bool searchable(const FactorRow &r) { return r.error.empty() && r.lack.empty() && !r.tmpl.empty(); }
// 有效权重行 → 评估对象 (Inspect / 视图键)
inline FactorRef factor_ref(const FactorRow &r) { return {r.expr, r.frame, r.ret}; }

// 因子表的目标 (stat/Roll.hpp, 与 Search 打分同一份 score_of): stat 在持有期 hold 下的滚动窗统计 (中位窗目标 = score).
// stat 无该持有期 / 无窗 → nullptr
const factor::stat::Roll *roll_of(const EvalStat &st, rule::HoldId hold);
inline const factor::stat::Roll *row_roll(const FactorRow &r, rule::HoldId hold) { return r.has_stat ? roll_of(r, hold) : nullptr; }

// 行 r 所在基在本池还没搜过的持有期 (hd = 本层全部标签档 ft.y.holds; 不可搜的行 = 空): 因子表 "未搜" 标记
rule::Holds unsearched(const FactorRow &r, rule::Holds hd);

// 英文名 = 文件名主干: 非空, ≤64, 仅 [A-Za-z0-9_]
bool valid_factor_name(std::string_view name);
// 中文名 (文件 name_cn 键): 合法 UTF-8, 每字为汉字 (CJK 统一表意文字 U+4E00..U+9FFF) 或 [A-Za-z0-9#], 1..10 字
bool valid_factor_name_cn(std::string_view name);

// 新因子基: 两个名字合法 (调用方保证, 断言) 且模板合法 (parse 过 + 不带方向 + root_frame 过) →
// <基目录>/<name>.json = {"type": "excess", "name_cn": …, "expr": canon, "note"?}.
// 返回文件名; 表达式不合法 / 同名已存在 → 空串 + err. GUI 线程调 (随后重扫)
std::string add_factor_file(const FactorDir &dir, const FeatureTable &features, std::string_view name, std::string_view name_cn,
                            std::string_view expr_src, std::string_view note, std::string &err);

// 编辑已有基 (file = 表格里的文件名, 含 .json): expr 换成 canon (模板规范串变了 → 删各池权重: 都是旧模板的实例), name_cn / note 覆盖
// (note 空 = 删键), 其他键保留 (BROKEN 非对象文件从空重建, type 不合 → excess); new_name ≠ 主干 → 改名 (各池权重随之改名). 返回新文件名; 表达式不合法 / 改名目标已存在 → "" + err.
// 删除: 删基 + 各池权重. 换 type: 写新 type, 删各池权重 (旧口径的结果). 三者只在服务空闲时调 (作业会写回权重)
std::string update_factor_file(const FactorDir &dir, const FeatureTable &features, std::string_view file, std::string_view new_name,
                               std::string_view name_cn, std::string_view expr_src, std::string_view note, std::string &err);
void delete_factor_file(const FactorDir &dir, std::string_view file);
void set_factor_type(const FactorDir &dir, std::string_view file, factor::stat::Ret ret);

// 目录维护 (扫目录前调): 本池没有对应基的权重 / Search 日志全部删掉
void prune_factor_dir(const FactorDir &dir);

// ---- 层汇总 (Alpha 页顶层条) ⇄ live 档 (Table.hpp【提频】); 每次现读, 不落盘 ----
// 搜全 = 本池该层每个因子基都在本层全部标签档上有 Search 结局 (搜过无权重也算, 评估期不论; BROKEN / 缺库搜不了 = 没搜全): 没搜全的层在层条标警示色
// live 档的行 = 搜全的层里过线的权重 (与各层共用的过滤条件无关): 在其搜出的持有期 h (须在网格层标签里) 下, 原层统计 (择时口径取 peak, 同因子表)
//   mono > kLiveMono 且 调仓缓冲本最优净多头 (Config 费率 × 成本口径段, 同因子表 buf~) > kLiveBuf; live 页只出 h = 当前 Hold 的行
inline constexpr double kLiveMono = 0.9, kLiveBuf = 0.10;
struct LevelScan {
  PerFactorLevel<size_t> unsearched; // [层] 没搜全的因子基数 (live 档恒 0)
  std::vector<Factor> live;          // live 档底稿: 过线权重按 (层, 基) 归成 Factor (lv = 层, file = <层名>/<基>, 基的文件级字段照抄), 一条一档 (mark / expr 照抄);
                                     //   模板 / 权重在提频表上解析不成 (lift_parse) → error
};
LevelScan scan_levels(const features::Feature &feature, const std::string &pool, const rule::Fee &fee, rule::AmountId amount);

} // namespace alpha::factors
