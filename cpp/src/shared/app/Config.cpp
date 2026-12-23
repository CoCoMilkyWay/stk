#include "shared/app/Config.hpp"
#include "lib/disk/Disk.hpp"
#include "nlohmann/json.hpp"

#include <iostream>
#include <type_traits>

namespace state {

using json = nlohmann::json;
namespace fs = std::filesystem;

namespace {

// 道 l 的同步开关键 "sync.<tag>"
std::string sync_key(std::size_t l) { return std::string("sync.") + data::fund::kLaneDefs[l].tag; }

// settings.json 的规范形状: 存盘照它写, 读盘按它规范化
json to_json(const Config &c) {
  json j;
  j["start_date"] = base::dash(c.start_date);
  j["archive_dir"] = c.archive_dir;
  j["csv_market_data"] = c.csv_market_data;
  j["csv_market_trade"] = c.csv_market_trade;
  j["csv_market_order"] = c.csv_market_order;
  for (std::size_t l = 0; l < data::fund::kLanes; ++l)
    j[sync_key(l)] = c.sync[l];
  j["proxy"] = c.proxy;
  j["commission"] = c.fee.commission;
  j["stamp"] = c.fee.stamp;
  j["transfer"] = c.fee.transfer;
  j["cost_amt"] = amount_wan(c.cost.amount);
  j["cost_top"] = c.cost.top;
  return j;
}

template <class T>
bool typed(const json &v) {
  if constexpr (std::is_same_v<T, bool>)
    return v.is_boolean();
  else if constexpr (std::is_same_v<T, std::string>)
    return v.is_string();
  else if constexpr (std::is_integral_v<T>)
    return v.is_number_integer();
  else
    return v.is_number();
}

// 字段 key: 缺 / 型不对 / ok 不过 → def
template <class T, class Ok>
T field(const json &j, const char *key, T def, Ok ok) {
  const auto it = j.find(key);
  if (it == j.end() || !typed<T>(*it))
    return def;
  T v = it->get<T>();
  return ok(v) ? v : def;
}
template <class T>
T field(const json &j, const char *key, T def) {
  return field(j, key, std::move(def), [](const T &) { return true; });
}

} // namespace

void Config::init() {
  filepath = disk::path(disk::SettingsFile).string();
  load(); // 无件: load 已按默认值落新件; 读不回 (人写坏了): 只报不动, 按默认值跑
  last_file_time = fs::last_write_time(filepath);
}

void Config::mark_dirty() {
  dirty = true;
  last_modified = std::chrono::steady_clock::now();
}

bool Config::auto_sync() {
  if (fs::exists(filepath) && fs::last_write_time(filepath) != last_file_time) {
    std::cout << "Config file changed externally, reloading..." << std::endl;
    load();                                         // 读不回: 只报不动, 按内存里的现值跑 (下次存盘覆盖)
    last_file_time = fs::last_write_time(filepath); // 读回时可能已按规范形状重写
    dirty = false;
    return false;
  }
  if (!dirty || std::chrono::steady_clock::now() - last_modified < std::chrono::milliseconds(200))
    return false;
  save();
  last_file_time = fs::last_write_time(filepath);
  dirty = false;
  return true;
}

// 与规范形状不符 (多余字段 / 换成了默认值) → 按规范形状重写; 无件 → 按现值 (初读 = 默认值) 落新件; 坏 JSON → 只报不动 (人写的件)
bool Config::load() {
  return disk::load(
      disk::SettingsFile, {},
      [&](const std::string &text) {
        const json j = json::parse(text);
        const Config d{}; // 默认值
        Config c = *this; // 读完再提交

        c.start_date = base::parse_ymd(field(j, "start_date", base::dash(d.start_date), [](const std::string &s) { return base::parse_ymd(s) != 0; }));
        c.archive_dir = field(j, "archive_dir", d.archive_dir);
        c.csv_market_data = field(j, "csv_market_data", d.csv_market_data);
        c.csv_market_trade = field(j, "csv_market_trade", d.csv_market_trade);
        c.csv_market_order = field(j, "csv_market_order", d.csv_market_order);
        for (std::size_t l = 0; l < data::fund::kLanes; ++l)
          c.sync[l] = field(j, sync_key(l).c_str(), d.sync[l]);
        c.proxy = field(j, "proxy", d.proxy);
        const auto fee = [](double v) { return rule::kFeeRange.has(v); };
        c.fee.commission = field(j, "commission", d.fee.commission, fee);                               // 万 1 = 0.0001
        c.fee.stamp = field(j, "stamp", d.fee.stamp, fee);                                              // 万 5 = 0.0005
        c.fee.transfer = field(j, "transfer", d.fee.transfer, fee);                                     // 0.001% = 0.00001
        c.cost.top = field(j, "cost_top", d.cost.top, [](double v) { return rule::kTopRange.has(v); }); // 1% = 0.01
        c.cost.amount = d.cost.amount;
        amount_of_wan(field(j, "cost_amt", amount_wan(d.cost.amount)), c.cost.amount); // 不在 LABEL_AMTS 里 → 留默认

        *this = std::move(c);
        if (const json canon = to_json(*this); canon != j)
          disk::write(disk::SettingsFile, {}, canon.dump(2));
        return true;
      },
      [&] { return to_json(*this).dump(2); });
}

void Config::save() {
  disk::write(disk::SettingsFile, {}, to_json(*this).dump(2));
  std::cout << "Config auto-saved to: " << filepath << std::endl;
}

} // namespace state
