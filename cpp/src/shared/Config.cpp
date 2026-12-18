#include "shared/Config.hpp"
#include "disk/Disk.hpp"
#include "nlohmann/json.hpp"

#include <type_traits>

using json = nlohmann::json;
namespace fs = std::filesystem;

namespace {

// 道 l 的同步开关键 "sync.<tag>"
std::string sync_key(std::size_t l) { return std::string("sync.") + fundamental::kLaneDef[l].tag; }

// settings.json 的规范形状: 存盘照它写, 读盘按它规范化
json to_json(const Config &c) {
  json j;
  j["start_date"] = misc::dash(c.start_date);
  j["archive_dir"] = c.archive_dir;
  j["csv_market_data"] = c.csv_market_data;
  j["csv_market_trade"] = c.csv_market_trade;
  j["csv_market_order"] = c.csv_market_order;
  for (std::size_t l = 0; l < fundamental::kLanes; ++l)
    j[sync_key(l)] = c.sync[l];
  j["commission"] = c.fee.commission;
  j["stamp"] = c.fee.stamp;
  j["transfer"] = c.fee.transfer;
  j["cost_amt"] = amt_wan(c.cost.amt);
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

void Config::Initialize() {
  filepath = disk::path(disk::SettingsFile).string();
  // Try to load existing file
  if (fs::exists(filepath)) {
    if (LoadFromFile()) {
      SyncStringBuffers();
      // Track file modification time
      last_file_time = fs::last_write_time(filepath);
      return;
    }
  }

  // File doesn't exist, create with default values
  if (log_callback) {
    log_callback("Config file not found, creating with default values: " + filepath);
  }
  SaveToFile();
  SyncStringBuffers();
  if (fs::exists(filepath)) {
    last_file_time = fs::last_write_time(filepath);
  }
}

void Config::MarkDirty() {
  dirty = true;
  last_modified = std::chrono::steady_clock::now();
}

void Config::SyncStringBuffers() {
  snprintf(start_date_buf, sizeof(start_date_buf), "%s", misc::dash(start_date).c_str());
  snprintf(archive_dir_buf, sizeof(archive_dir_buf), "%s", archive_dir.c_str());
  snprintf(csv_market_data_buf, sizeof(csv_market_data_buf), "%s", csv_market_data.c_str());
  snprintf(csv_market_trade_buf, sizeof(csv_market_trade_buf), "%s", csv_market_trade.c_str());
  snprintf(csv_market_order_buf, sizeof(csv_market_order_buf), "%s", csv_market_order.c_str());
}

void Config::AutoSync() {
  // Check if file was modified externally
  if (fs::exists(filepath)) {
    auto current_file_time = fs::last_write_time(filepath);
    if (current_file_time != last_file_time) {
      if (log_callback) {
        log_callback("Config file changed externally, reloading...");
      }
      if (!LoadFromFile()) // 读不回已删件: 按内存里的现值重新生成
        SaveToFile();
      last_file_time = fs::last_write_time(filepath); // 读回时可能已按规范形状重写
      SyncStringBuffers();
      dirty = false; // Reset dirty flag since we just loaded
      return;
    }
  }

  // Debounced auto-save (200ms after last modification)
  if (dirty) {
    auto now = std::chrono::steady_clock::now();
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_modified);
    if (elapsed.count() >= 200) {
      SaveToFile();
      dirty = false;
      if (fs::exists(filepath)) {
        last_file_time = fs::last_write_time(filepath);
      }
    }
  }
}

// 按字段读回 (缺 / 型不对 / 值域不合 → 默认值); 与规范形状不符 (多余字段 / 换成了默认值) → 按规范形状重写
bool Config::LoadFromFile() {
  return disk::load_config(disk::SettingsFile, [&](const std::string &text) {
    const json j = json::parse(text);
    const Config d{}; // 默认值
    Config c = *this; // 读完再提交

    c.start_date = misc::parse_ymd(field(j, "start_date", misc::dash(d.start_date), [](const std::string &s) { return misc::parse_ymd(s) != 0; }));
    c.archive_dir = field(j, "archive_dir", d.archive_dir);
    c.csv_market_data = field(j, "csv_market_data", d.csv_market_data);
    c.csv_market_trade = field(j, "csv_market_trade", d.csv_market_trade);
    c.csv_market_order = field(j, "csv_market_order", d.csv_market_order);
    for (std::size_t l = 0; l < fundamental::kLanes; ++l)
      c.sync[l] = field(j, sync_key(l).c_str(), d.sync[l]);
    const auto rate = [](double v) { return v >= 0.0 && v < 0.01; };
    c.fee.commission = field(j, "commission", d.fee.commission, rate);                           // 万 1 = 0.0001
    c.fee.stamp = field(j, "stamp", d.fee.stamp, rate);                                          // 万 5 = 0.0005
    c.fee.transfer = field(j, "transfer", d.fee.transfer, rate);                                 // 0.001% = 0.00001
    c.cost.top = field(j, "cost_top", d.cost.top, [](double v) { return v > 0.0 && v <= 0.2; }); // 1% = 0.01
    c.cost.amt = d.cost.amt;
    amt_of_wan(field(j, "cost_amt", amt_wan(d.cost.amt)), c.cost.amt); // 不在 LABEL_AMTS 里 → 留默认

    *this = std::move(c);
    if (const json canon = to_json(*this); canon != j)
      disk::write(disk::SettingsFile, {}, canon.dump(2));
    return true;
  });
}

bool Config::SaveToFile() {
  disk::write(disk::SettingsFile, {}, to_json(*this).dump(2));
  if (log_callback) {
    log_callback("Config auto-saved to: " + filepath);
  }

  // Trigger GUI reinitialization after config save
  if (reinit_callback) {
    reinit_callback();
  }

  return true;
}
