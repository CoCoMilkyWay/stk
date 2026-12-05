#include "disk/Disk.hpp"
#include "misc/cross_platform.hpp"

#include "define/Label.hpp"                   // hold_parse
#include "features/Storage/FeatureLevels.hpp" // TIER_IDS / has_level
#include "features/Storage/FeatureLib.hpp"    // feature_pools
#include "fundamental/Spec.hpp"               // SPECS
#include "gui/engine/File.hpp"                // ValidFactorName
#include "gui/engine/Table.hpp"               // kFactorLevels
#include "gui/quote/Foreign.hpp"              // kLvlName / kForeignDefs (外盘 K 的级 / 品种码)
#include "gui/task_agent/Notes.hpp"           // kNoteKinds

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <ctime>
#include <exception>
#include <fstream>
#include <functional>
#include <optional>

// 断言 c; 不成立时先把现场 ctx (仅此时求值) 打到 stderr
#ifdef NDEBUG
#define DISK_ASSERT(c, msg, ctx) ((void)0)
#else
#define DISK_ASSERT(c, msg, ctx) \
  ((c) ? (void)0 : (std::fprintf(stderr, "[disk] %s | %s\n", msg, std::string(ctx).c_str()), std::fflush(stderr), assert(!msg)))
#endif

namespace disk {

namespace fs = std::filesystem;

namespace {

fs::path find_root() {
  fs::path p = fs::current_path();
  while (!fs::exists(p / ".git")) {
    DISK_ASSERT(p != p.parent_path(), "仓库根找不到 (cwd 之上无 .git)", "cwd=" + fs::current_path().string());
    p = p.parent_path();
  }
  return p;
}

// 键的已定段, 供断言现场
[[maybe_unused]] std::string dump(const Key &k) {
  std::string s;
  const auto field = [&](const char *f, const std::string &v) {
    if (!v.empty())
      s += std::string(s.empty() ? "" : " ") + f + "=\"" + v + "\"";
  };
  field("pool", k.pool);
  field("tier", k.tier);
  field("lvl", k.lvl);
  field("level", k.level);
  field("hold", k.hold);
  field("test", k.test ? "1" : "");
  field("date", k.date ? std::to_string(k.date) : "");
  field("stamp", k.stamp);
  field("name", k.name);
  return "{" + s + "}";
}
[[maybe_unused]] std::string where(Node n, const Key &k) { return std::string("节点 ") + def(n).id + " 键 " + dump(k); }

// ---- 写法 ----

enum class Form : std::uint8_t { Lit,
                                 Flag,
                                 Date,
                                 Shape,
                                 Word,
                                 Dotted };

struct SegDef {
  Form form;
  std::string_view pat;
  std::string Key::*str; // Shape / Word / Dotted 的字段
};
constexpr SegDef kSegs[] = {
#define DISK_SEG_DEF(id, form, pat, field) {Form::form, pat, field},
    DISK_SEGS(DISK_SEG_DEF)
#undef DISK_SEG_DEF
};
const SegDef &seg(Node n) { return kSegs[static_cast<size_t>(def(n).seg)]; }

bool digit(char c) { return c >= '0' && c <= '9'; }
bool word(std::string_view s) {
  return !s.empty() && std::all_of(s.begin(), s.end(), [](char c) { return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || digit(c) || c == '_'; });
}
bool dotted(std::string_view s) {
  for (size_t i = 0, j = 0; i <= s.size(); j = ++i) {
    i = std::min(s.find_first_of(".+", i), s.size());
    if (const std::string_view w = s.substr(j, i - j); w != "-" && !word(w))
      return false;
  }
  return true;
}
// 模式串的一位: 日期分量 (年 0 / 月 1 / 日 2), 数字 (-1), 字面 (-2)
int slot(char p) { return p == 'Y' ? 0 : p == 'M' ? 1
                                     : p == 'D'   ? 2
                                     : p == '#'   ? -1
                                                  : -2; }
bool shaped(std::string_view v, std::string_view pat) {
  return v.size() == pat.size() && std::equal(v.begin(), v.end(), pat.begin(), [](char c, char p) { return slot(p) == -2 ? c == p : digit(c); });
}

using Ymd3 = std::array<int, 3>; // [年, 月, 日]; 0 = 未定
Ymd3 split(misc::Ymd d) { return {d / 10000, d / 100 % 100, d % 100}; }
bool dated(const Ymd3 &v) { return v[0] >= 1900 && v[1] <= 12 && v[2] <= 31 && (v[2] == 0 || v[1] > 0); }

// 段值由 k 定得出
bool has(const SegDef &s, const Key &k) {
  switch (s.form) {
  case Form::Lit:
  case Form::Flag:
    return true;
  case Form::Date: {
    const Ymd3 v = split(k.date);
    return std::all_of(s.pat.begin(), s.pat.end(), [&](char p) { return slot(p) < 0 || v[slot(p)] > 0; });
  }
  default:
    return !(k.*s.str).empty();
  }
}

// 段值 → 写法
std::string put(const SegDef &s, const Key &k) {
  switch (s.form) {
  case Form::Lit:
    return {};
  case Form::Flag:
    return k.test ? "test" : "main";
  case Form::Date: {
    Ymd3 v = split(k.date);
    std::string out(s.pat);
    for (size_t i = out.size(); i-- > 0;)
      if (const int a = slot(out[i]); a >= 0)
        out[i] = static_cast<char>('0' + v[a] % 10), v[a] /= 10;
    return out;
  }
  default:
    return k.*s.str;
  }
}

// 写法 → 段值, 记进 k
bool take(const SegDef &s, std::string_view v, Key &k) {
  switch (s.form) {
  case Form::Lit:
    return v.empty();
  case Form::Flag:
    if (v != "main" && v != "test")
      return false;
    k.test = v == "test";
    return true;
  case Form::Date: {
    if (!shaped(v, s.pat))
      return false;
    Ymd3 got{}, had = split(k.date);
    unsigned carried = 0;
    for (size_t i = 0; i < v.size(); ++i)
      if (const int a = slot(s.pat[i]); a >= 0)
        got[a] = got[a] * 10 + (v[i] - '0'), carried |= 1u << a;
    for (int a = 0; a < 3; ++a) {
      if (!(carried >> a & 1))
        continue;
      if (got[a] == 0 || (had[a] && had[a] != got[a]))
        return false;
      had[a] = got[a];
    }
    if (!dated(had))
      return false;
    k.date = had[0] * 10000 + had[1] * 100 + had[2];
    return true;
  }
  case Form::Shape:
    if (!shaped(v, s.pat))
      return false;
    break;
  case Form::Word:
    if (!word(v))
      return false;
    break;
  case Form::Dotted:
    if (!dotted(v))
      return false;
    break;
  }
  k.*s.str = v;
  return true;
}

// ---- 值域 ----

// <因子>_w<权重号>_top<N>_{log,snap}
bool export_name(std::string_view s) {
  const auto digits = [](std::string_view x) { return !x.empty() && std::all_of(x.begin(), x.end(), digit); };
  for (const std::string_view tail : {"_log", "_snap"}) {
    if (!s.ends_with(tail))
      continue;
    std::string_view r = s.substr(0, s.size() - tail.size());
    const size_t top = r.rfind("_top"), w = top == std::string_view::npos ? top : r.rfind("_w", top);
    return w != std::string_view::npos && digits(r.substr(top + 4)) && digits(r.substr(w + 2, top - w - 2)) && GUI::Engine::ValidFactorName(r.substr(0, w));
  }
  return false;
}

std::optional<TierId> tier_of(std::string_view name) {
  for (const TierId t : TIER_IDS)
    if (name == tier_name(t))
      return t;
  return std::nullopt;
}

fundamental::Shape table_shape(Node n) {
  switch (n) {
  case FundShard:
    return fundamental::Shape::Month;
  case FundDaily:
    return fundamental::Shape::Daily;
  default:
    return fundamental::Shape::Meta;
  }
}

// 段值在各模块的真相表里
bool known(Node n, const Key &k) {
  switch (def(n).seg) {
  case Seg::Pool: {
    const auto pools = feature_pools();
    return std::any_of(pools.begin(), pools.end(), [&](const PoolDef &p) { return k.pool == p.name; });
  }
  case Seg::Tier:
    return tier_of(k.tier).has_value();
  case Seg::Lvl: {
    const std::optional<TierId> t = tier_of(k.tier);
    for (size_t l = 0; t && l < LEVEL_COUNT; ++l)
      if (has_level(*t, l) && k.lvl == level_name(l))
        return true;
    return false;
  }
  case Seg::Level:
    return std::any_of(GUI::Engine::kFactorLevels.begin(), GUI::Engine::kFactorLevels.end(), [&](const auto &l) { return k.level == l.name; });
  case Seg::Hold: {
    HoldId h = kHoldT1;
    return hold_parse(k.hold, h);
  }
  case Seg::Table:
    return std::any_of(fundamental::SPECS.begin(), fundamental::SPECS.end(), [&](const fundamental::Spec &s) {
      return s.name == k.name && (n == FundAuditSheet ? fundamental::audited(s) : s.shape == table_shape(n));
    });
  case Seg::Factor:
  case Seg::Portfolio:
    return GUI::Engine::ValidFactorName(k.name);
  case Seg::Export:
    return export_name(k.name);
  case Seg::Note:
    return std::any_of(std::begin(GUI::Agent::kNoteKinds), std::end(GUI::Agent::kNoteKinds), [&](const auto &d) { return k.name == d.id; });
  case Seg::FgnLvl:
    return std::any_of(std::begin(GUI::Quote::kLvlName), std::end(GUI::Quote::kLvlName), [&](const char *l) { return k.level == l; });
  case Seg::FgnCode:
    return std::any_of(std::begin(GUI::Quote::kForeignDefs), std::end(GUI::Quote::kForeignDefs), [&](const auto &d) { return k.name == d.code; });
  default:
    return true;
  }
}

// ---- 盘 ----

bool is(Node n, const fs::path &p) { return is_dir(n) ? fs::is_directory(p) : fs::is_regular_file(p); }
bool is(Node n, const fs::directory_entry &e) { return is_dir(n) ? e.is_directory() : e.is_regular_file(); }

// 盘上 n 的实例 (k 已定的段照用, 未定的逐级展开), 按路径序逐个交 f(键, 路径)
using Visit = std::function<void(const Key &, const fs::path &)>;
void each(Node n, const Key &k, const Visit &f) {
  if (n == Root) {
    f(k, root());
    return;
  }
  each(def(n).parent, k, [&](const Key &up, const fs::path &dir) {
    if (has(seg(n), up)) {
      if (const fs::path p = dir / name(n, up); is(n, p))
        f(up, p);
      return;
    }
    std::vector<fs::directory_entry> entries;
    std::error_code ec; // 别的线程可能正把这层整个删掉: 读到哪算哪
    for (fs::directory_iterator it(dir, ec), end; !ec && it != end; it.increment(ec))
      entries.push_back(*it);
    std::sort(entries.begin(), entries.end());
    for (const fs::directory_entry &e : entries)
      if (Key kk = up; is(n, e) && parse(n, e.path().filename().string(), kk))
        f(kk, e.path());
  });
}

} // namespace

fs::path root() {
  static const fs::path r = find_root();
  return r;
}

std::string name(Node n, const Key &k) {
  DISK_ASSERT(has(seg(n), k), "路径段未定", where(n, k));
  const std::string v = put(seg(n), k);
  [[maybe_unused]] Key probe = k;
  DISK_ASSERT(take(seg(n), v, probe), "路径段写法不合模式", where(n, k) + " 段=\"" + v + "\" 模式=\"" + std::string(seg(n).pat) + "\"");
  DISK_ASSERT(known(n, probe), "路径段值域外", where(n, k) + " 段=\"" + v + "\"");
  DISK_ASSERT(probe == k, "路径段写回后变了", where(n, k) + " 写回 " + dump(probe));
  return def(n).prefix + v + def(n).suffix;
}

bool parse(Node n, std::string_view name, Key &k) {
  const std::string_view pre = def(n).prefix, suf = def(n).suffix;
  if (name.size() < pre.size() + suf.size() || !name.starts_with(pre) || !name.ends_with(suf))
    return false;
  Key kk = k;
  if (!take(seg(n), name.substr(pre.size(), name.size() - pre.size() - suf.size()), kk) || !known(n, kk))
    return false;
  k = std::move(kk);
  return true;
}

fs::path path(Node n, const Key &k) { return n == Root ? root() : path(def(n).parent, k) / name(n, k); }

std::vector<Key> list(Node n, const Key &k) {
  std::vector<Key> out;
  each(n, k, [&](const Key &kk, const fs::path &) { out.push_back(kk); });
  return out;
}

std::string stamp_now() {
  const std::time_t t = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  const std::tm tm = safe_localtime(&t);
  char b[32];
  std::strftime(b, sizeof(b), "%Y%m%d-%H%M%S", &tm);
  return b;
}

bool exists(Node n, const Key &k) { return is(n, path(n, k)); }

std::string read(Node n, const Key &k) {
  DISK_ASSERT(def(n).kind == Kind::File, "disk::read: 节点不是文件", where(n, k));
  const fs::path p = path(n, k);
  std::ifstream f(p, std::ios::binary);
  DISK_ASSERT(f.is_open(), "disk::read: 文件不在", p.string());
  return {std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>()};
}

void write(Node n, const Key &k, std::string_view bytes) {
  DISK_ASSERT(def(n).kind == Kind::File, "disk::write: 节点不是文件", where(n, k));
  const fs::path p = path(n, k);
  fs::create_directories(p.parent_path());
  fs::path tmp = p;
  tmp += ".tmp";
  {
    std::ofstream f(tmp, std::ios::binary | std::ios::trunc);
    DISK_ASSERT(f.is_open(), "disk::write: 临时文件建不出来", tmp.string());
    f.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    DISK_ASSERT(f.good(), "disk::write: 写入失败", tmp.string() + " (" + std::to_string(bytes.size()) + " 字节)");
  }
  fs::rename(tmp, p);
}

void append(Node n, const Key &k, std::string_view line) {
  DISK_ASSERT(def(n).kind == Kind::File, "disk::append: 节点不是文件", where(n, k));
  const fs::path p = path(n, k);
  fs::create_directories(p.parent_path());
  std::ofstream f(p, std::ios::binary | std::ios::app);
  DISK_ASSERT(f.is_open(), "disk::append: 文件打不开", p.string());
  f << line << '\n';
  DISK_ASSERT(f.good(), "disk::append: 写入失败", p.string());
}

void extend(Node n, const Key &k, std::string_view bytes) {
  DISK_ASSERT(def(n).kind == Kind::File, "disk::extend: 节点不是文件", where(n, k));
  const fs::path p = path(n, k);
  DISK_ASSERT(fs::exists(p), "disk::extend: 文件不在", p.string());
  std::ofstream f(p, std::ios::binary | std::ios::app);
  DISK_ASSERT(f.is_open(), "disk::extend: 文件打不开", p.string());
  f.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  DISK_ASSERT(f.good(), "disk::extend: 写入失败", p.string());
}

void remove(Node n, const Key &k) {
  const fs::path p = path(n, k);
  if (def(n).kind == Kind::File) {
    fs::remove(p);
    return;
  }
  static std::atomic<std::uint64_t> seq{0};
  fs::path grave = p;
  grave += ".trash." + std::to_string(std::chrono::system_clock::now().time_since_epoch().count()) + "." + std::to_string(seq.fetch_add(1));
  std::error_code ec;
  fs::rename(p, grave, ec);
  if (ec) {
    DISK_ASSERT(ec == std::errc::no_such_file_or_directory, "disk::remove: rename 成墓碑失败", p.string() + " → " + grave.string() + ": " + ec.message());
    return;
  }
  fs::remove_all(grave);
}

bool load_config(Node n, const std::function<bool(const std::string &)> &apply) {
  Node up = n;
  while (up != Config && up != Root)
    up = def(up).parent;
  DISK_ASSERT(def(n).kind == Kind::File && up == Config, "disk::load_config: 节点不是 config/ 下的文件", where(n, {}));
  if (!exists(n))
    return false;
  std::string why = "形状或值域不合";
  try {
    if (apply(read(n)))
      return true;
  } catch (const std::exception &e) {
    why = e.what();
  }
  std::fprintf(stderr, "[disk] %s 读不回 (%s), 已删, 用默认值\n", path(n).string().c_str(), why.c_str());
  std::fflush(stderr);
  remove(n);
  return false;
}

void rename(Node n, const Key &from, const Key &to) {
  const fs::path a = path(n, from), b = path(n, to);
  DISK_ASSERT(fs::exists(a), "disk::rename: 源不在", a.string());
  DISK_ASSERT(!fs::exists(b), "disk::rename: 目标已在", b.string());
  fs::create_directories(b.parent_path());
  fs::rename(a, b);
}

fs::path ensure(Node n, const Key &k) {
  DISK_ASSERT(is_dir(n), "disk::ensure: 节点不是目录", where(n, k));
  const fs::path p = path(n, k);
  fs::create_directories(p);
  return p;
}

} // namespace disk
