// TabEncode — L2 逐笔编码: 归档核验 ⇄ 修复 / 逐笔覆盖 / 编码 (确认弹窗 + 全屏进度) / 资产覆盖 (按资产 · 按日期)
#include "data/gui/tab/TabEncode.hpp"
#include "data/app/hub/DataHub.hpp"
#include "data/gui/tab/encode/Common.hpp"

#include <cassert>

namespace data::gui {

state::TaskStatus encode_status(const app::DataHub &hub) {
  const auto &encode_service = hub.encode_service;
  const auto &scan_service = hub.scan_service;
  if (encode_service.cancelling())
    return {state::TaskStatus::Kind::Busy, "cancelling"};
  if (encode_service.busy())
    return state::progress_status(encode_service, "encoding");
  if (hub.encoding())
    return {state::TaskStatus::Kind::Busy, "encoding"};
  if (scan_service.busy())
    return state::progress_status(scan_service, "scanning");
  if (hub.scanning())
    return {state::TaskStatus::Kind::Busy, "scanning"};
  switch (hub.state().coverage.status) {
  case app::CoverageStatus::Unchecked:
    return {state::TaskStatus::Kind::Muted, "waiting"};
  case app::CoverageStatus::Pending:
    return {state::TaskStatus::Kind::Warn, "pending"};
  case app::CoverageStatus::Done:
    return {state::TaskStatus::Kind::Ready, "done"};
  case app::CoverageStatus::NoData:
    return {state::TaskStatus::Kind::Error, "no data"};
  }
  assert(false && "unknown CoverageStatus");
  return {};
}

void render_tab_encode(app::DataHub &hub, const asset::Asset &asset, TabEncodeState &ui) {
  detail::checks(hub, ui, asset);
  detail::controls(hub, ui, asset);
  if (!ui.show_progress_fullscreen)
    detail::gap_tables(ui, asset);
}

} // namespace data::gui
