#pragma once

// =============================================================================
// 观察 (view_*) 的结果: 每个工具一个 Res (view_holders 常客 / 截面, view_stock 一天 / 多日 按参数各两种); 计算与节在 tools/look/<工具>.cpp (计算核 tools/look/Kernel.hpp), 展示的图在 ui/look/<工具>.cpp
// =============================================================================
//   全部纯后台 (Pure 形): 读台面 Bay 的观察口径, 在本件的计算流上分块流式全核归约; view_book 逐笔重放进 worker 线程常驻的订单簿
//   收益一律是超额 (毛 − 本行在池均值); 分位 / 组号已定向 (高 = 做多端 G20)
//   原文 ⇄ 展示同一组节 (同 eval_factor): 各工具只给 标题 headline + 节 secs + 展示的图 plot; 原文 text / 展示 draw 由 LookRes 按节统一成文 / 画
//     原文骨架: [日段提示] ## 标题 → 各节 (### 节名 → "- " 概况行 → 字符图行 → 表); 结果里只有数与短标签, 口径与读法写在工具说明里
//     折叠后留的一行 gist 缺省 = 标题行 title
// =============================================================================

#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Kit.hpp"

#include <array>
#include <cmath>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Agent {

inline constexpr int kGroupN = 20; // 分层组数
inline constexpr const char *kBookKinds[] = {"新挂", "撤单", "被吃完", "扫单"};

// ---- 节 ----
struct Num { // 表的一格: 原文 = s; 展示 = s, tint 有限时按它的号着色 (正红负绿)
  std::string s;
  double tint = NAN;
  Num(std::string x, double t = NAN) : s(std::move(x)), tint(t) {}
  Num(const char *x) : s(x) {}
};
inline Num nbp(double r) { return {text::bp(r), r}; }   // 收益 bp
inline Num nr3(double x) { return {text::r3(x), x}; }   // 相关 / rIC / mono
inline Num nchg(double x) { return {text::chg(x), x}; } // 涨跌 %
struct Tab {
  std::vector<std::string> head; // 空 = 没有表
  std::vector<std::vector<Num>> rows;
  int mark = -1; // 展示: 底色标出的一行 (对照行; -1 = 无)
};
struct Sec {
  std::string title;               // 节名 (空 = 接在标题下)
  std::vector<std::string> lines;  // 概况行
  std::vector<std::string> sparks; // 只进原文的字符图行 (展示换成 plot)
  int plot = -1;                   // 展示: 本节的图 (LookRes::plot 的编号; -1 = 无)
  Tab tab;
  bool warn = false; // 概况行是 没算成 / 没有数 的说明
};

// 一行分层 (分时段 / 分月 / 条件段 / 剥离对照同一口径)
struct LayerRow {
  std::string name;
  int rows = 0, ok = 0;
  double mono = NAN, ls = NAN, ric = NAN;
  std::vector<double> grp; // [kGroupN] 每期超额 G1 → G20
};
// 分层行的表 (列: 名 / 行 / 有统计 / mono / 多空 / rIC / G1 / G10 / G20 / 20 组字符柱)
inline Tab LayerTab(const char *first, const std::vector<LayerRow> &rows) {
  Tab t{{first, "行", "有统计", "mono", "多空 bp", "rIC", "G1 bp", "G10 bp", "G20 bp", "20 组"}, {}};
  for (const LayerRow &b : rows)
    t.rows.push_back({b.name, std::to_string(b.rows), std::to_string(b.ok), nr3(b.mono), nbp(b.ls), nr3(b.ric), nbp(b.grp[0]), nbp(b.grp[kGroupN / 2 - 1]),
                      nbp(b.grp[kGroupN - 1]), "`" + text::bars(b.grp) + "`"});
  return t;
}

struct LookRes : Res {
  std::string period;                       // 日段提示 (给了 from / to, 或观察的日段与评估期不同; 都不是 = 空)
  virtual std::string headline() const = 0; // 标题一行
  virtual std::vector<Sec> secs() const = 0;
  virtual void plot(int) const {} // 展示: 节里点名的图 (ui/look/<工具>.cpp)
  std::string text_head() const { return period + "## " + headline() + "\n"; }
  std::string text() const final {
    std::string s = text_head();
    for (const Sec &x : secs()) {
      s += x.title.empty() ? "" : "\n### " + x.title + "\n";
      for (const std::string &l : x.lines)
        s += "- " + l + "\n";
      for (const std::string &l : x.sparks)
        s += "- " + l + "\n";
      if (x.tab.head.empty())
        continue;
      text::Table t(x.tab.head);
      for (const std::vector<Num> &r : x.tab.rows) {
        std::vector<std::string> v;
        for (const Num &c : r)
          v.push_back(c.s);
        t.add(v);
      }
      s += t.str();
    }
    return s;
  }
  std::string gist() const override { return title(); }
  void draw() const final; // ui/look/Look.cpp
};

struct FeatureRes : LookRes {
  struct Feat {
    std::string raw, err;  // err = 没算成的原因
    size_t in = 0, ok = 0; // 池内格 / 有效格 (不到 100 只报个数)
    double mean = NAN, sd = NAN;
    std::array<double, 7> q{}; // 分位 1/5/25/50/75/95/99%
    size_t levels = 0;         // 抽样里的取值种数 (≤ 20 才记)
    double zero = 0.0;         // 零值占比
    bool var = false;          // 方差可分解 (总方差 > 0)
    double v_asset = NAN, v_day = NAN, v_intra = NAN;
    std::array<double, 3> lag{}; // 三档滞后的同一资产自相关 (名见 lags)
    double day1 = NAN;           // 隔 1 日自相关
    bool slow = false;           // 日内方差太小 (日频慢变量), 不列日内轮廓
    std::vector<double> prof;    // 日内层: 日内轮廓 [seg]; 日层: 截面中位数逐日
    double ric = NAN, ric_t = NAN, ric_up = NAN;
    std::vector<double> ric_part; // 分时段 rIC (日内层)
    double h_lo = NAN, h_hi = NAN;
    std::vector<double> hist; // 1~99% 分位间等宽分箱的抽样频数
  };
  int seg = 1;
  std::vector<std::string> clock, parts; // 本层行末时刻 / 时段名
  std::vector<int> part_end;             // 各时段末行
  std::vector<std::string> lags;
  std::vector<Feat> feats;
  std::vector<size_t> good; // 有统计的式子
  std::vector<double> corr; // [good × good] 两两截面秩相关
  std::string headline() const override;
  std::vector<Sec> secs() const override;
  void plot(int i) const override; // i = 式子下标
  std::string gist() const override;
  std::string title() const override;
};

struct LayersRes : LookRes {
  std::string label, split, cond;
  int seg = 1;
  LayerRow all;
  double ric_t = NAN, ric_up = NAN;
  std::vector<double> held; // [kGroupN] 各组行均真持有只数
  struct Tail {
    double frac = 0.0; // 占组比例
    double top = NAN, top_n = NAN, bot = NAN, bot_n = NAN;
  };
  std::vector<Tail> tails;
  std::vector<LayerRow> splits; // 切分的各段 (tod / month)
  std::string cond_err;         // 条件没算成
  bool has_cond = false;        // 条件三段有可用的行
  double cond_rho = NAN, cond_ric = NAN;
  std::vector<LayerRow> conds; // 全体 (同口径) / 低 / 中 / 高
  std::string headline() const override;
  std::vector<Sec> secs() const override;
  void plot(int i) const override; // 0 = 20 组 + 各组只数 / 1 = 各段 mono / 2 = 条件三段的 20 组
  std::string gist() const override;
  std::string title() const override;
};

struct TradesRes : LookRes {
  std::string label, side, merge, sort, win; // win = " · 只看 … 的行 (N 行)" 或空
  int seg = 1, win_rows = 0;
  size_t cells = 0, segs = 0;
  double cell_mean = NAN, cell_up = NAN, seg_mean = NAN, seg_med = NAN, seg_p10 = NAN, seg_p90 = NAN, seg_up = NAN, worst = NAN, best = NAN;
  double h_lo = NAN, h_hi = NAN;
  std::vector<double> hist; // 段超额 p1~p99 分箱的段数
  struct Part {
    std::string name;
    size_t n = 0;                             // 段数
    double share = NAN, mean = NAN, up = NAN; // 段占比 / 格超额均值 (按格加权) / 段胜率
  };
  std::vector<Part> parts;
  struct Tag {
    std::string name;
    double held = NAN, base = NAN, with = NAN, without = NAN; // with / without = 格超额均值 (按格加权)
  };
  std::vector<Tag> tags;
  struct Seg {
    std::string code, date, time, tags;
    int rows = 0;
    double rank = NAN, ex = NAN, chg = NAN, pos = NAN;
  };
  std::vector<Seg> list;
  std::string headline() const override;
  std::vector<Sec> secs() const override;
  void plot(int) const override; // 段超额分布
  std::string title() const override;
};

struct HoldersRes : LookRes {
  std::string label, side;
  size_t total = 0, any = 0, half = 0;
  int active = 0;
  double top10 = NAN;
  struct Row {
    std::string code;
    int side = 0, in = 0, days = 0;
    double share = NAN, run = NAN;
    size_t held = 0;
    double ex = NAN;
  };
  std::vector<Row> rows;
  std::string headline() const override;
  std::vector<Sec> secs() const override;
  void plot(int) const override; // 各资产本端行数
  std::string title() const override;
};

struct ResponseRes : LookRes {
  std::string label, side;
  size_t events = 0, kept = 0;
  struct Pt {
    std::string name;
    bool zero = false;
    size_t n = 0;
    double ex = NAN, se = NAN, up = NAN, rank = NAN;
  };
  std::vector<Pt> pts;
  std::vector<std::pair<std::string, double>> lags; // 开仓行因子分位与此前收益的截面秩相关
  bool tod = false;
  struct Part {
    std::string name;
    size_t n = 0;
    std::vector<double> ex; // [pts]
  };
  std::vector<Part> parts;
  std::string headline() const override;
  std::vector<Sec> secs() const override;
  void plot(int) const override; // 累计超额路径 (± 标准误, 各开仓时段) + 各时点因子分位
  std::string title() const override;
};

struct ExplainRes : LookRes {
  std::string label;
  std::vector<std::string> exprs; // E 行 (没算成的写原因)
  size_t rows = 0;
  double fric = NAN, r2 = NAN, rric = NAN;
  struct Base {
    std::string name;
    double corr = NAN, ric = NAN, rest = NAN;
  };
  std::vector<Base> bases;
  LayerRow orig, rest;
  std::string headline() const override;
  std::vector<Sec> secs() const override;
  void plot(int i) const override; // 0 = 与因子的相关 / 1 = 原因子与剩余部分的 20 组
  std::string gist() const override;
  std::string title() const override;
};

struct SnapshotRes : LookRes {
  std::string label, when, level;
  int seg = 1;
  size_t n = 0;
  bool row_ok = false;
  double ric = NAN, g20 = NAN, g1 = NAN;
  int c20 = 0, c1 = 0;
  std::vector<std::string> exprs;
  std::vector<std::pair<std::string, double>> corr; // 与因子分位的截面秩相关
  struct Cell {
    std::string end, code, tags;
    bool mid = false; // 池中位那行
    double rank = NAN;
    int grp = -1, held = 0;
    double chg = NAN, step = NAN, pos = NAN, amt = NAN, ex = NAN;
    std::vector<double> fv;
  };
  std::vector<Cell> cells; // 高 n 只 + 池中位 + 低 n 只
  std::string headline() const override;
  std::vector<Sec> secs() const override;
  void plot(int) const override; // 与因子分位的相关
  std::string title() const override;
};

struct StockDayRes : LookRes {
  std::string code, date, level;
  int seg = 1;
  std::vector<std::string> clock;
  double pre = NAN, hi = NAN, lo = NAN, last = NAN, lim_up = NAN, lim_dn = NAN;
  int first = -1, in = 0;
  double amt_sum = 0.0;
  size_t amt_n = 0;
  std::vector<std::string> exprs;
  bool has_fac = false;
  std::string fac;
  std::vector<double> close, high, low, vol, amt, ex, rank; // [seg]
  std::vector<int> grp;
  std::vector<std::vector<double>> fv; // [式子][seg]
  struct Part {
    std::string name;
    double chg = NAN, hi = NAN, lo = NAN, vol = NAN, rank = NAN, ex = NAN;
    int up = 0, dn = 0;
    std::vector<double> end; // 各式子段末值
  };
  std::vector<Part> parts;
  std::string rows; // 逐行时段 (空 = 不附逐行表)
  int r0 = 0, r1 = 0;
  std::string headline() const override;
  std::vector<Sec> secs() const override;
  void plot(int) const override; // 价 (高低带) / 量 / 因子分位 / 特征的逐行图
  std::string title() const override;
};

struct StockDaysRes : LookRes {
  std::string code, level;
  std::vector<std::string> exprs;
  bool has_fac = false;
  std::string fac;
  struct Day {
    std::string date;
    double close = NAN, chg = NAN, amp = NAN, amt = NAN;
    int in = 0, up = 0, dn = 0;
    double rank = NAN, rank_close = NAN, ex = NAN;
    std::vector<double> fv;
  };
  std::vector<Day> days;
  size_t n_feats = 0;
  std::string headline() const override;
  std::vector<Sec> secs() const override;
  void plot(int) const override; // 收盘价 / 当日涨跌 / 因子日均分位的日级图
  std::string title() const override;
};

struct BookRes : LookRes {
  std::string what; // 代码 · 日 · 窗口
  size_t orders = 0;
  bool traded = false;
  double open = 0, high = 0, low = 0, close = 0, amt = 0;
  double big = 0;
  bool big_given = false;
  double taker[2]{}, maker[2]{}, cancel[2]{};
  double first = 0, last = 0, spread = NAN;
  int from = 0;                   // 窗口起 (日内秒)
  std::vector<double> price, net; // 逐秒成交价 (前值延续) / 累计主动买 − 主动卖 (万)
  int step = 1;
  bool call = false; // 窗口含集合竞价段
  struct Row {
    int clock = 0;
    double last = NAN, bid = 0, ask = 0;
    double taker[2]{}, maker[2]{}, cancel[2]{}, depth[2]{};
    double ref = 0, matched = 0, imbalance = 0;
  };
  std::vector<Row> rows;
  int count[4][2]{};
  double amount[4][2]{}, levels[2]{};
  double life[2] = {NAN, NAN}; // 撤单寿命中位 (买 / 卖)
  size_t events = 0;
  struct Event {
    int clock = 0, cs = 0, kind = 0, side = 0, levels = 0;
    double price = 0, first = 0, amount = 0, life = -1, best = 0; // best = 上一秒末同侧最优价
  };
  std::vector<Event> top; // 额最大的若干起 (按时序)
  int at = 0;
  double book_bid = 0, book_ask = 0;
  struct Level {
    bool bid = false;
    int rank = 0;
    double price = 0, amount = 0;
  };
  std::vector<Level> profile; // 卖 (远 → 近) 再买 (近 → 远)
  std::string headline() const override;
  std::vector<Sec> secs() const override;
  void plot(int i) const override; // 0 = 逐秒成交价 / 累计主动净额; 1 = 全簿剖面
  std::string title() const override;
};

} // namespace GUI::Agent
