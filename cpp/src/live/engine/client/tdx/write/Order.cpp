#include "live/engine/client/tdx/write/Order.hpp"

#include "live/engine/broker/Trace.hpp"
#include "live/engine/client/tdx/link/Until.hpp"
#include "live/engine/client/tdx/ui/Ui.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <map>
#include <optional>

namespace live::tdx::order {

using win::Hwnd;

namespace {

const std::vector<std::string> kConfirmTitles = {"买入交易确认", "卖出交易确认", "交易确认"};
// 敲代码后客户端随即按本地码表填名称, 默认价与最大量另查 (实测 0.3s 内齐); 一轮等 kRound 秒不齐即重敲, 至多 kCodeWait 秒.
//   刚切过来的页约 1.5s 内敲了不认 (客户端换页后自己清一遍表单), 靠重敲过去
constexpr double kRound = 0.6, kCodeWait = 6;
// 页上已是要下的这只时先敲的别的一只 (两只取与要下的不同的那只)
constexpr const char *kOther[] = {"000001", "600000"};

// 下单页: 功能树上的名 / 上级 (顶层 = 空), 认页的标签 (id / 字); 各控件 id
//   (证券代码 / 名称 / 价格 / 数量 / 数量单位 / 最大可买·可卖·可融 (股) / 下单 / 报价方式: 随市场换框, 显示着的那个)
//   普通买卖两页同一套 id, 代码框是客户端自绘的 (只认键盘消息), 报价方式沪 1133 / 深 1129; 信用交易各页共用另一套, 代码框是标准 Edit
struct Kind {
  int side;
  Credit credit;
  const char *page, *parent;
  long mark;
  const char *mark_text;
  long code, name, price, qty, unit, max, ok;
  std::array<long, 2> quote;
};
constexpr Kind kKinds[] = {
    {kBuy, Credit::Plain, "普通买入", "", 8139, "买入价格:", 12005, 2021, 12006, 12007, 12016, 2022, 2010, {1133, 1129}},
    {kBuy, Credit::Margin, "融资买入", "融资业务", 202, "买入价格:", 313, 198, 314, 315, 320, 209, 196, {274, 274}},
    {kSell, Credit::Plain, "普通卖出", "", 8151, "卖出价格:", 12005, 2021, 12006, 12007, 12016, 2065, 2010, {1133, 1129}},
};

const Kind *kind_of(int side, Credit credit) {
  for (const Kind &k : kKinds)
    if (k.side == side && k.credit == credit)
      return &k;
  return nullptr;
}

// 本适配开的框: 确认框 / 回报框 (客户端别的提示框同标题)
const std::vector<std::string> kOurs = [] {
  std::vector<std::string> t = kConfirmTitles;
  t.emplace_back(ui::kRes);
  return t;
}();

// 本单上下文: 各步依次填写 (dlg ids 开页 / price_s price n 填单 / box 确认 / msg sent 回报)
struct Ctx {
  const OrderReq &o;
  const Kind &k;
  Hwnd dlg, box;
  std::map<std::string, Hwnd> ids;
  std::string price_s;
  double price = 0;
  int64_t n = 0;
  std::string msg;
  bool sent = false; // 已点确认: 此后的 Fail = 委托可能已提交
};

// 整串是非负整数 → 值; 否则 → -1
int64_t whole(const std::string &t) {
  const std::optional<double> v = parse_num(t);
  return v && *v >= 0 && *v == std::floor(*v) ? static_cast<int64_t>(*v) : -1;
}

int64_t max_qty(const Hwnd &h) {
  const std::string t = win::text(h);
  const int64_t n = whole(t);
  need(n >= 0, "最大可买 / 可卖读到「" + t + "」");
  return n;
}

// 股数以页上的最大可买 / 可卖 cap 封顶 (钱或券不够就按能做的最大量): 买入须够起买量、封顶按步长取整; 卖出可卖不足即全卖 (零股只能一次卖完)
int64_t order_qty(const OrderReq &o, int64_t cap) {
  if (o.side == kBuy) {
    const auto [first, step] = rule::kBoardDefs[rule::board_of(o.code)].lot;
    need(o.qty >= first, "%lld 股不足起买量 %lld 股", static_cast<long long>(o.qty), static_cast<long long>(first));
    cap = cap / step * step;
    need(cap >= first, "最大可买 %lld 股, 不足起买量 %lld 股", static_cast<long long>(cap), static_cast<long long>(first));
  }
  need(cap >= 1, "最大可卖为 0");
  return std::min(o.qty, cap);
}

// 写入后客户端的 EN_CHANGE 处理会先改写一下, 等读回恰为 s
void settext(const Hwnd &h, const std::string &s) {
  win::settext(h, s);
  until([&] { return "写入「" + s + "」后读回「" + win::text(h) + "」"; }, [&] { return win::text(h) == s; }, 1);
}

// 页上的名称与 name 认作同一只: 去掉除权除息前缀 (XD / XR / DR) 后一方是另一方的开头 (客户端名称限 8 字节, 加了前缀即截掉尾字)
bool same_name(std::string a, std::string b) {
  const auto strip = [](std::string &s) {
    for (const char *p : {"XD", "XR", "DR"})
      if (s.starts_with(p))
        return void(s.erase(0, 2));
  };
  strip(a);
  strip(b);
  return !a.empty() && !b.empty() && (a.starts_with(b) || b.starts_with(a));
}

// 向 h 投一键 (WM_KEYDOWN + WM_KEYUP, lParam 带扫描码: 客户端自己译成字符); 只用到数字与几个编辑键
constexpr unsigned kWmKeydown = 0x100, kWmKeyup = 0x101;
constexpr unsigned kVkBack = 0x08, kVkEnd = 0x23, kVkHome = 0x24, kVkDelete = 0x2E;
void press(const Hwnd &h, unsigned vk) {
  unsigned long sc = 0;
  switch (vk) {
  case kVkBack:
    sc = 0x0E;
    break;
  case kVkEnd:
    sc = 0x4F | 0x100;
    break;
  case kVkHome:
    sc = 0x47 | 0x100;
    break;
  case kVkDelete:
    sc = 0x53 | 0x100;
    break;
  default:
    assert(vk >= '0' && vk <= '9');
    sc = vk == '0' ? 0x0B : 0x02 + (vk - '1');
  }
  const unsigned long lp = 1 | sc << 16; // 0x100 = 扩展键位, 落在 lParam 第 24 位
  win::post(h, kWmKeydown, vk, strf("%#lx", lp));
  win::post(h, kWmKeyup, vk, strf("%#lx", lp | 0xC0000000UL));
}

// 代码框换成 code: 标准 Edit 直接写; 自绘框 (至多 6 位, 满了不收) 先删光再一口气敲完 (逐位隔开敲客户端会半途另作处理, 实测不认)
void type(const Hwnd &h, bool edit, const std::string &code) {
  if (edit)
    return win::settext(h, code);
  constexpr int kClear = 8;
  press(h, kVkHome);
  for (int i = 0; i < kClear; ++i)
    press(h, kVkDelete);
  press(h, kVkEnd);
  for (int i = 0; i < kClear; ++i)
    press(h, kVkBack);
  for (const char d : code)
    press(h, static_cast<unsigned>(d));
}

void open_page(Ctx &c) {
  c.dlg = ui::form(c.k.page, c.k.parent, c.k.mark, c.k.mark_text);
  c.ids = win::ctls(c.dlg, {{"code", c.k.code}, {"name", c.k.name}, {"price", c.k.price}, {"qty", c.k.qty}, {"unit", c.k.unit}, {"max", c.k.max}});
}

// 显示着的报价方式框 (敲过代码才定是哪个)
Hwnd quote_box(const Ctx &c) {
  std::vector<Hwnd> hits;
  for (const win::Node &n : win::enum_(c.dlg))
    if (n.depth == 1 && n.vis && std::ranges::find(c.k.quote, n.id) != c.k.quote.end())
      hits.push_back(n.hwnd);
  need(hits.size() == 1, "报价方式框 (%ld / %ld) 显示着 %zu 个", c.k.quote[0], c.k.quote[1], hits.size());
  return hits[0];
}

// 一轮: 页上已是这只即先敲别的一只、等名称换走; 清空名称 / 默认价 / 最大量, 敲 code, 等三处都由客户端重填且名称是这只
void enter(Ctx &c) {
  const Hwnd box = c.ids.at("code"), name = c.ids.at("name"), price = c.ids.at("price"), max = c.ids.at("max");
  const bool edit = win::node(box).cls == "Edit";
  const std::string want = win::bare(c.o.name);
  const auto is = [&](const std::string &t) { return same_name(win::bare(t), want); };
  const std::string other = c.o.code == kOther[0] ? kOther[1] : kOther[0];
  int rounds = 0;
  until([&] { return strf("敲 %s 后页上填齐「%s」(%d 轮), 现为名称「%s」默认价「%s」最大量「%s」", c.o.code.c_str(), c.o.name.c_str(), rounds,
                          win::text(name).c_str(), win::text(price).c_str(), win::text(max).c_str()); },
        [&] {
          ++rounds;
          if (is(win::text(name))) {
            type(box, edit, other);
            if (!poll([&] { const std::string t = win::text(name); return !t.empty() && !is(t); }, kRound))
              return false;
          }
          for (const Hwnd &h : {name, price, max})
            win::settext(h, "");
          type(box, edit, c.o.code);
          return poll([&] { return is(win::text(name)) && !win::text(price).empty() && !win::text(max).empty(); }, kRound);
        },
        kCodeWait, 0);
  trace::ev("code", {{"rounds", rounds}, {"name", win::text(name)}});
}

void form(Ctx &c) {
  const std::string quote = win::text(quote_box(c));
  need(quote.find("限价") != std::string::npos, "报价方式为「" + quote + "」, 需限价委托");
  const std::string unit = win::text(c.ids.at("unit"));
  need(unit == "股", "数量单位为「" + unit + "」, 需按股");
  const std::string dflt = win::text(c.ids.at("price"));
  const size_t dot = dflt.find('.');
  need(dot != std::string::npos, "默认价「" + dflt + "」定不出小数位");
  c.price_s = strf("%.*f", static_cast<int>(dflt.size() - dot - 1), c.o.price);
  c.price = std::stod(c.price_s);
  // 最大量按默认价算, 改价后客户端不重算: 买入按价反比折
  const int64_t cap0 = max_qty(c.ids.at("max"));
  const int64_t cap = c.o.side == kBuy ? static_cast<int64_t>(static_cast<double>(cap0) * std::stod(dflt) / c.price) : cap0;
  c.n = order_qty(c.o, cap);
  settext(c.ids.at("price"), c.price_s);
  settext(c.ids.at("qty"), std::to_string(c.n));
  trace::ev("form", {{"px", c.price_s}, {"dflt", dflt}, {"cap0", cap0}, {"cap", cap}, {"n", c.n}});
  trace::live(strf("%lld股 @ %s (最大 %lld)", static_cast<long long>(c.n), c.price_s.c_str(), static_cast<long long>(cap)));
}

void confirm(Ctx &c) {
  c.box = ui::popup(kConfirmTitles, 5, [&] { win::command(c.dlg, c.k.ok); });
  const std::string b = ui::body(c.box);
  const std::string code = ui::field(b, "股票代码:", false, 6);
  const std::string price = ui::field(b, "委托价格:", true);
  const std::string qty = ui::field(b, "委托数量:", false, 0, "股");
  need(code == c.o.code && parse_num(price) == std::stod(c.price_s) && whole(qty) == c.n, "确认框 (%s, %s, %s) ≠ 预期 (%s, %s, %lld): %s", code.c_str(), price.c_str(), qty.c_str(), c.o.code.c_str(), c.price_s.c_str(), static_cast<long long>(c.n), b.c_str());
}

// 提交、读回报; 等回报框、确认框都关了才算完 (下一单紧接着敲代码)
void reply(Ctx &c) { c.msg = ui::submit(c.box, c.sent, "合同号", "委托"); }

constexpr ui::Stage<Ctx> kStages[] = {{"开页", open_page}, {"填码", enter}, {"填单", form}, {"确认", confirm}, {"回报", reply}};
static_assert(kStages[std::size(kStages) - 1].name == "回报"); // 只有末步报出委托 (Driver::steps)

} // namespace

std::vector<std::string> steps() { return ui::names(kStages); }

Placed place(const OrderReq &o) {
  const Kind *k = kind_of(o.side, o.credit);
  need(k != nullptr, "没有%s%s的下单页", credit_name(o.credit), side_name(o.side));
  need(o.qty > 0 && o.price > 0, "委托量 %lld / 价 %g 不为正", static_cast<long long>(o.qty), o.price);
  Ctx c{.o = o, .k = *k};
  ui::sweep(kOurs);
  const std::string err = ui::attempt(c.sent, "先查委托再重下", [&] { ui::run(c, kStages); });
  need(err.empty(), err);
  trace::ev("placed", {{"qty", c.n}, {"price", c.price}, {"msg", c.msg}});
  return {c.n, c.price, c.msg};
}

} // namespace live::tdx::order
