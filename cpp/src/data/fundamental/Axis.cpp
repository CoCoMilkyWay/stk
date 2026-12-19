#include "data/fundamental/Axis.hpp"

#include "base/Epoch.hpp"
#include "disk/Json.hpp"

#include <algorithm>
#include <cassert>
#include <functional>

namespace {

// 注册表件 output/data/fundamental/asset_axis.json: 版本 + 码数 + 全量累积 hash + 码表 (下标 = 全局 id; 读写同一份清单)
struct AxisDoc {
  int version = 0;
  std::size_t count = 0;
  std::uint64_t hash = 0;
  std::vector<std::string> assets;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(AxisDoc, version, count, hash, assets)

} // namespace

namespace data::fundamental {

void AssetAxis::load() {
  loaded_ = true;
  codes_.clear();
  index_.clear();
  prefix_hash_.assign(1, kAxisChain0);
  dirty_ = false;

  if (!disk::exists(disk::AssetAxisFile))
    return; // 首次建库, 空轴

  AxisDoc d = disk::read_json<AxisDoc>(disk::AssetAxisFile);
  assert(d.version == kVersion && "AssetAxis: 注册表版本不认识");
  assert(d.count == d.assets.size() && "AssetAxis: count 与 assets 长度不符 (注册表损坏)");

  codes_.reserve(d.count);
  index_.reserve(d.count * 2);
  prefix_hash_.reserve(d.count + 1);

  for (std::string &code_ex : d.assets) {
    assert(!code_ex.empty() && "AssetAxis: 空资产码 (注册表损坏)");
    const std::size_t idx = codes_.size();
    index_.emplace(code_ex, idx);
    assert(index_.size() == idx + 1 && "AssetAxis: 注册表内重复资产码 (损坏)");
    prefix_hash_.push_back(axis_chain(prefix_hash_.back(), code_ex));
    codes_.push_back(std::move(code_ex));
  }

  // 全量累积 hash 自校验: 名单被外部改动/截断/重排 → 立刻暴露
  assert(d.hash == prefix_hash_.back() &&
         "AssetAxis: 注册表 hash 不符 (内容被改动或损坏)");
}

std::size_t AssetAxis::intern(const std::string &code_ex) {
  assert(!code_ex.empty() && "AssetAxis::intern: 空资产码");
  auto it = index_.find(code_ex);
  if (it != index_.end())
    return it->second;

  const std::size_t idx = codes_.size();
  index_.emplace(code_ex, idx);
  prefix_hash_.push_back(axis_chain(prefix_hash_.back(), code_ex));
  codes_.push_back(code_ex);
  dirty_ = true;
  return idx;
}

void AssetAxis::save() const {
  if (!dirty_)
    return;
  assert(loaded_ && "AssetAxis::save: 未 load");

  disk::write_json(disk::AssetAxisFile, {}, AxisDoc{kVersion, codes_.size(), prefix_hash_.back(), codes_}); // 原子替换: 崩在中途也不会留半截注册表
  dirty_ = false;
}

const std::string &AssetAxis::code(std::size_t i) const {
  assert(i < codes_.size() && "AssetAxis::code: 下标越界");
  return codes_[i];
}

std::uint64_t AssetAxis::hash_at(std::size_t n) const {
  assert(n < prefix_hash_.size() && "AssetAxis::hash_at: n 超过轴长度");
  return prefix_hash_[n];
}

std::size_t AssetAxis::find(const std::string &code_ex) const {
  auto it = index_.find(code_ex);
  return it == index_.end() ? codes_.size() : it->second;
}

AssetAxis &asset_axis() {
  struct Loaded : AssetAxis {
    Loaded() { load(); }
  };
  static base::Epochal<Loaded> instance;
  return instance.get();
}

PoolAxis pool_axis(std::vector<uint32_t> ids) {
  const AssetAxis &table = asset_axis();
  assert(!ids.empty() && "池轴为空");
  assert(std::adjacent_find(ids.begin(), ids.end(), std::greater_equal<>()) == ids.end() && "池轴 ids 须升序去重");
  assert(ids.back() < table.size() && "池轴资产不在 A 轴上");

  PoolAxis out;
  out.ids = std::move(ids);
  out.hash = kAxisChain0;
  for (const uint32_t a : out.ids)
    out.hash = axis_chain(out.hash, table.code(a));
  return out;
}

} // namespace data::fundamental
