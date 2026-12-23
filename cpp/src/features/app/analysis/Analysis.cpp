// 流式分析目标的 GUI 侧请求 (Target::request): SharedData 参数快照 → 读取范围 + Spec (形状见 Analysis.hpp)
//   库集未建 / 输入不足 → 空 (不提交); worker 只消费请求, 不碰 config
#include "features/app/analysis/Correlation.hpp"
#include "features/app/analysis/Distribution.hpp"
#include "features/app/analysis/Preview.hpp"
#include "features/app/analysis/Transform.hpp"
#include "shared/app/SharedData.hpp"

#include <algorithm>

#define TF_STR_(x) #x
#define TF_STR(x) TF_STR_(x)

namespace features::app {

// 网格 = 特征自己的层; 门控按特征元数据的 valid_type 决定是否带 ts_valid (L_1min 全列 ALL, L_sec 按 DATA / DEPTH)
std::optional<Distribution::Req> Distribution::request(const state::SharedData &data) {
  const ColRef *feature = data.feature.selection.primary();
  if (!feature)
    return std::nullopt;
  Req req;
  if (!store::read_req(data.feature, {.level = feature->level, .cols = {*feature}}, req.scope, req.spec.plan))
    return std::nullopt;
  return req;
}

// 网格 = 特征自己的层; 门控: 各列按自己的 valid_type, 任一需门控才带 ts_valid
std::optional<Transform::Req> Transform::request(const state::SharedData &data, const Params &params, int focus) {
  const ColRef *feature = data.feature.selection.primary();
  if (!feature)
    return std::nullopt;
  Req req;
  req.spec.params = params;
  if (feature->level == L_1day)
    req.spec.params.season = Season::None; // L_1day 无日内轮廓
  std::vector<ColRef> cols{*feature};
  // NeutralRank 上下文 (市值 / 行业) 读 all Bar 库各自声明层 (method/Cs.hpp): 全轴旁读, as-of 投影到特征层
  if (params.cs_neutral()) {
    cols.push_back(data.feature.ref(kAllBar, NEUTRAL_RANK_MCAP_LEVEL, TF_STR(NEUTRAL_RANK_MCAP)));
    cols.push_back(data.feature.ref(kAllBar, NEUTRAL_RANK_INDUSTRY_LEVEL, TF_STR(NEUTRAL_RANK_INDUSTRY)));
  }
  if (!store::read_req(data.feature, {.level = feature->level, .cols = std::move(cols)}, req.scope, req.spec.plan))
    return std::nullopt;
  // 焦点按新 A 轴 clamp: UI 槽位可能来自上一个库 (切库后池轴大小已变)
  req.spec.focus = static_cast<uint32_t>(std::clamp<int>(focus, 0, static_cast<int>(req.scope.axis.size()) - 1));
  return req;
}

// 当前档每层全部非 META 特征 (各层网格 = 该层), 不看选中; price 笼两列读 all Bar 库 (全轴, 子池经旁读)
std::optional<Preview::Req> Preview::request(const state::SharedData &data) {
  const TierId tier = data.feature.selection.tier;
  const LibId lib = data.feature.selection.lib();
  const auto &meta = data.feature.meta(tier);
  Req req;
  const std::vector<ColRef> cage = {data.feature.ref(kAllBar, L_1day, "lim_dn"), data.feature.ref(kAllBar, L_1day, "lim_up")};
  req.spec.cage = {cage[0].col, cage[1].col};
  req.scope = store::read_scope(lib, cage);
  if (req.scope.months.empty())
    return std::nullopt;
  req.spec.tier = tier;
  for (size_t l = 0; l < kLevelCount; ++l) {
    const auto &meta_list = meta.features[l];
    req.spec.n_features[l] = meta_list.size();
    std::vector<ColRef> cols;
    for (size_t i = 0; i < meta_list.size(); ++i) {
      if (meta_list[i].data_type == FeatureDataType::META)
        continue; // 元数据列不预览 (含 ts_valid 自身)
      cols.push_back({lib, static_cast<uint8_t>(l), static_cast<uint16_t>(i)});
    }
    if (!cols.empty())
      req.spec.plans[l] = store::read_plan(data.feature, l, store::Rows::AsOf, true, std::move(cols));
  }
  return req;
}

// 去 META (ts_valid 是门控不是特征), 升序去重, 网格 = 最细层; 主库 = 列所在库里池轴最短者 (store::read_req)
std::optional<CorrelationRequest> CorrMatrix::request(const state::SharedData &data, const std::vector<ColRef> &in) {
  std::vector<ColRef> cols;
  for (const ColRef &c : in)
    if (data.feature.meta(c).data_type != FeatureDataType::META)
      cols.push_back(c);
  std::sort(cols.begin(), cols.end());
  cols.erase(std::unique(cols.begin(), cols.end()), cols.end());
  if (cols.size() < 2)
    return std::nullopt; // 可算的列不足 (如 L_sec 只落 ts_valid / cs_valid)
  size_t level = L_1day;
  for (const ColRef &c : cols)
    level = std::min<size_t>(level, c.level);
  CorrelationRequest req;
  if (!store::read_req(data.feature, {.level = level, .cols = std::move(cols)}, req.scope, req.spec.plan))
    return std::nullopt;
  req.spec.main = req.scope.main;
  return req;
}

// 按序: a 在前 (lag > 0 = a 领先); 主库 / 网格 = 矩阵的
std::optional<CorrelationRequest> CorrPair::request(const state::SharedData &data, LibId main, size_t level, const ColRef &a, const ColRef &b) {
  assert(a != b && level <= std::min(a.level, b.level));
  CorrelationRequest req;
  if (!store::read_req(data.feature, {.main = main, .level = level, .cols = {a, b}}, req.scope, req.spec.plan))
    return std::nullopt;
  req.spec.main = req.scope.main;
  return req;
}

} // namespace features::app
